"""Batches and every way of getting audio in: multipart form, raw stream, presigned S3 multipart, prefix import."""
import math
import tempfile

from fastapi import APIRouter, Depends, File, Query, Request, UploadFile
from fastapi.concurrency import run_in_threadpool
from sqlalchemy import select
from sqlalchemy.orm import Session

from ..config import get_settings
from ..db import get_db
from ..deps import ApiError, require
from ..dispatch import dispatch_item
from ..ingest import TooLarge, batch_progress, create_item_for_key, ingest_file, safe_filename, storage_key
from ..models import Batch, ImportJob, Upload
from ..schemas import BatchIn, BatchOut, ImportIn, UploadComplete, UploadInit
from ..storage import NotSupported, get_store

router = APIRouter(prefix="/api/v1", tags=["ingest"])


def _batch(db: Session, batch_id: str) -> Batch:
    b = db.get(Batch, batch_id)
    if b is None:
        raise ApiError(404, "not_found", "Batch not found")
    return b


@router.post("/batches", response_model=BatchOut, status_code=201, dependencies=[Depends(require("write"))])
def create_batch(body: BatchIn, db: Session = Depends(get_db)):
    b = Batch(name=body.name)
    db.add(b)
    db.commit()
    return b


@router.get("/batches", dependencies=[Depends(require("read"))])
def list_batches(limit: int = Query(default=50, ge=1, le=200), db: Session = Depends(get_db)):
    rows = db.execute(select(Batch).order_by(Batch.created_at.desc()).limit(limit)).scalars().all()
    return [{**BatchOut.model_validate(b).model_dump(), "progress": batch_progress(db, b.id)} for b in rows]


@router.get("/batches/{batch_id}", dependencies=[Depends(require("read"))])
def get_batch(batch_id: str, db: Session = Depends(get_db)):
    b = _batch(db, batch_id)
    return {**BatchOut.model_validate(b).model_dump(), "progress": batch_progress(db, b.id)}


@router.post("/batches/{batch_id}/files", status_code=202, dependencies=[Depends(require("write"))])
def upload_files(batch_id: str, files: list[UploadFile] = File(...), db: Session = Depends(get_db)):
    """Bulk upload. Starlette spools each part to disk, we hash and store it in 1 MB chunks: memory stays flat."""
    _batch(db, batch_id)
    results = []
    for f in files:
        try:
            results.append(ingest_file(batch_id, f.filename or "audio", f.file, f.content_type or "application/octet-stream"))
        except TooLarge as exc:
            results.append({"filename": f.filename, "status": "error", "error": str(exc)})
    return {"accepted": sum(r["status"] == "uploaded" for r in results), "results": results}


@router.put("/batches/{batch_id}/stream", status_code=202, dependencies=[Depends(require("write"))])
async def stream_upload(batch_id: str, request: Request, filename: str = Query(min_length=1, max_length=300)):
    """Raw-body upload for very large files: `curl -T big.wav ...`. Chunks go straight to a temp file, never into RAM."""
    s = get_settings()
    declared = int(request.headers.get("content-length") or 0)
    if declared > s.max_upload_bytes:
        raise ApiError(413, "too_large", f"Limit is {s.max_upload_bytes} bytes")
    with tempfile.TemporaryFile() as tmp:
        size = 0
        async for chunk in request.stream():
            size += len(chunk)
            if size > s.max_upload_bytes:
                raise ApiError(413, "too_large", f"Limit is {s.max_upload_bytes} bytes")
            tmp.write(chunk)
        tmp.seek(0)
        try:
            return await run_in_threadpool(ingest_file, batch_id, filename, tmp, request.headers.get("content-type", "application/octet-stream"))
        except LookupError:
            raise ApiError(404, "not_found", "Batch not found") from None


# ------------------------------------------------------------------ resumable multipart (S3)
@router.post("/batches/{batch_id}/uploads", status_code=201, dependencies=[Depends(require("write"))])
def init_multipart(batch_id: str, body: UploadInit, db: Session = Depends(get_db)):
    """Step 1 of a client-direct upload: the client PUTs each part straight to S3 with a presigned URL,
    so the file never passes through this API."""
    _batch(db, batch_id)
    s = get_settings()
    if body.size_bytes > s.max_upload_bytes:
        raise ApiError(413, "too_large", f"Limit is {s.max_upload_bytes} bytes")
    part_size = max(s.multipart_part_size, math.ceil(body.size_bytes / 10_000))  # S3 allows at most 10,000 parts
    store = get_store()
    up = Upload(batch_id=batch_id, filename=safe_filename(body.filename), size_bytes=body.size_bytes, content_type=body.content_type, part_size=part_size,
                storage_key="", s3_upload_id="")
    db.add(up)
    db.flush()
    up.storage_key = storage_key(batch_id, up.id, up.filename)
    try:
        up.s3_upload_id = store.create_multipart(up.storage_key, body.content_type)
    except NotSupported as exc:
        db.rollback()
        raise ApiError(501, "not_supported", str(exc)) from exc
    db.commit()
    n = math.ceil(body.size_bytes / part_size)
    return {"upload_id": up.id, "part_size": part_size, "part_count": n,
            "parts": [{"part_number": i, "url": store.presign_part(up.storage_key, up.s3_upload_id, i)} for i in range(1, n + 1)]}


@router.get("/uploads/{upload_id}", dependencies=[Depends(require("read"))])
def upload_status(upload_id: str, db: Session = Depends(get_db)):
    """The remote part list *is* the checkpoint: resume by re-sending only `missing`."""
    up = db.get(Upload, upload_id)
    if up is None:
        raise ApiError(404, "not_found", "Upload not found")
    total = math.ceil(up.size_bytes / up.part_size)
    done = get_store().list_parts(up.storage_key, up.s3_upload_id) if up.status == "initiated" else []
    have = {p["part_number"] for p in done}
    return {"upload_id": up.id, "status": up.status, "part_size": up.part_size, "uploaded_parts": sorted(have),
            "missing": [i for i in range(1, total + 1) if i not in have], "item_id": up.item_id}


@router.post("/uploads/{upload_id}/complete", status_code=202, dependencies=[Depends(require("write"))])
def complete_upload(upload_id: str, body: UploadComplete | None = None, db: Session = Depends(get_db)):
    up = db.get(Upload, upload_id)
    if up is None:
        raise ApiError(404, "not_found", "Upload not found")
    if up.status == "completed":  # idempotent
        return {"item_id": up.item_id, "status": "uploaded"}
    store = get_store()
    parts = [p.model_dump() for p in body.parts] if body and body.parts else store.list_parts(up.storage_key, up.s3_upload_id)
    total = math.ceil(up.size_bytes / up.part_size)
    if {p["part_number"] for p in parts} != set(range(1, total + 1)):
        raise ApiError(409, "incomplete", "Not all parts have been uploaded")
    store.complete_multipart(up.storage_key, up.s3_upload_id, parts)
    item = create_item_for_key(db, up.batch_id, up.storage_key, up.size_bytes)
    up.status = "completed"
    up.item_id = item.id if item else None
    db.commit()
    if item:
        dispatch_item(item.id, up.batch_id)
    return {"item_id": up.item_id, "status": "uploaded"}


@router.delete("/uploads/{upload_id}", status_code=204, dependencies=[Depends(require("write"))])
def abort_upload(upload_id: str, db: Session = Depends(get_db)):
    up = db.get(Upload, upload_id)
    if up and up.status == "initiated":
        get_store().abort_multipart(up.storage_key, up.s3_upload_id)
        up.status = "aborted"
        db.commit()


# ------------------------------------------------------------------ prefix import
@router.post("/batches/{batch_id}/imports", status_code=202, dependencies=[Depends(require("write"))])
def start_import(batch_id: str, body: ImportIn, db: Session = Depends(get_db)):
    _batch(db, batch_id)
    job = ImportJob(batch_id=batch_id, prefix=body.prefix)
    db.add(job)
    db.commit()
    from worker.tasks import import_prefix

    import_prefix.apply_async((job.id,), queue="maintenance")
    db.refresh(job)
    return {"import_id": job.id, "status": job.status}


@router.get("/imports/{import_id}", dependencies=[Depends(require("read"))])
def import_status(import_id: str, db: Session = Depends(get_db)):
    j = db.get(ImportJob, import_id)
    if j is None:
        raise ApiError(404, "not_found", "Import not found")
    return {"import_id": j.id, "status": j.status, "listed": j.listed, "created_items": j.created_items, "cursor": j.cursor, "error": j.error}
