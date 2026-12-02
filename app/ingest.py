"""Getting audio into the system: streaming uploads, multipart completion, prefix import, retries."""
import hashlib
import re
from typing import BinaryIO

from sqlalchemy import func, select, update
from sqlalchemy.orm import Session

from .config import get_settings
from .db import session_scope
from .dispatch import dispatch_item
from .events import get_bus, make_event
from .models import AudioItem, Batch, ImportJob, ProcessingEvent, utcnow
from .storage import get_store

AUDIO_EXT = {".wav", ".mp3", ".flac", ".ogg", ".opus", ".m4a", ".aac", ".webm", ".wma", ".aiff", ".aif"}


class TooLarge(Exception):
    pass


def safe_filename(name: str) -> str:
    name = re.sub(r"[^\w.\- ]", "_", name.replace("\\", "/").split("/")[-1]).strip() or "audio"
    return name[:200]


def storage_key(batch_id: str, item_id: str, filename: str) -> str:
    return f"raw/{batch_id}/{item_id}/{filename}"


def hash_stream(fileobj: BinaryIO, limit: int) -> tuple[str, int]:
    h, size = hashlib.sha256(), 0
    for chunk in iter(lambda: fileobj.read(1024 * 1024), b""):
        size += len(chunk)
        if size > limit:
            raise TooLarge(f"file exceeds {limit} bytes")
        h.update(chunk)
    fileobj.seek(0)
    return h.hexdigest(), size


def ingest_file(batch_id: str, filename: str, fileobj: BinaryIO, content_type: str = "application/octet-stream") -> dict:
    """Hash while reading (bounded memory), reject exact duplicates before spending storage, store, create the item, dispatch."""
    s = get_settings()
    filename = safe_filename(filename)
    sha, size = hash_stream(fileobj, s.max_upload_bytes)
    with session_scope() as db:
        if db.get(Batch, batch_id) is None:
            raise LookupError("batch not found")
        canon = db.execute(select(AudioItem).where(AudioItem.sha256 == sha, AudioItem.status.in_(("ready", "uploaded", "processing")))
                           .order_by(AudioItem.created_at).limit(1)).scalar_one_or_none()
        item = AudioItem(batch_id=batch_id, filename=filename, size_bytes=size, sha256=sha)
        db.add(item)
        db.flush()
        if canon:  # early exact-duplicate rejection: the bytes are never stored twice
            item.status, item.reject_reason, item.duplicate_of = "rejected", "duplicate_exact", canon.id
            item.checkpoints = {"ingest": {"early_duplicate": True}}
            db.add(ProcessingEvent(item_id=item.id, stage="ingest", status="rejected", error=f"duplicate of {canon.id}"))
            result = {"item_id": item.id, "filename": filename, "status": "rejected", "reason": "duplicate_exact", "duplicate_of": canon.id}
            get_bus().publish(make_event("audio.rejected", item.id, batch_id=batch_id, reason="duplicate_exact", stage="ingest"))
            return result
        item.storage_key = storage_key(batch_id, item.id, filename)
        item_id = item.id
    get_store().put_stream(storage_key(batch_id, item_id, filename), fileobj, content_type)
    dispatch_item(item_id, batch_id)
    return {"item_id": item_id, "filename": filename, "status": "uploaded", "sha256": sha, "size_bytes": size}


def create_item_for_key(db: Session, batch_id: str, key: str, size: int) -> AudioItem | None:
    """Register an object that is already in storage (multipart completion / prefix import). Idempotent per key."""
    if db.execute(select(AudioItem.id).where(AudioItem.storage_key == key)).first():
        return None
    item = AudioItem(batch_id=batch_id, filename=safe_filename(key), storage_key=key, size_bytes=size)
    db.add(item)
    db.flush()
    return item


def run_import(job_id: str, page_size: int = 500) -> dict:
    """List a storage prefix page by page. The continuation token is committed after every page, so a crash resumes there."""
    store = get_store()
    while True:
        with session_scope() as db:
            job = db.get(ImportJob, job_id)
            if job is None or job.status != "running":
                return {"status": job.status if job else "missing"}
            keys, nxt = store.list(job.prefix, job.cursor, page_size)
            new_ids = []
            for key, size in keys:
                if any(key.lower().endswith(e) for e in AUDIO_EXT):
                    it = create_item_for_key(db, job.batch_id, key, size)
                    if it:
                        new_ids.append(it.id)
            job.listed += len(keys)
            job.created_items += len(new_ids)
            job.cursor = nxt
            if nxt is None:
                job.status = "completed"
            batch_id, status = job.batch_id, job.status
        for item_id in new_ids:  # dispatch after the page is durable
            dispatch_item(item_id, batch_id)
        if status != "running":
            return {"status": status}


def retry_failed(db: Session, *, kind: str | None = None, batch_id: str | None = None, limit: int = 1000) -> list[str]:
    """Return failed items to the queue. Checkpoints are kept, so only the stage that failed runs again."""
    q = select(AudioItem.id).where(AudioItem.status == "failed")
    if kind:
        q = q.where(AudioItem.failure_kind == kind)
    if batch_id:
        q = q.where(AudioItem.batch_id == batch_id)
    ids = list(db.execute(q.order_by(AudioItem.created_at).limit(limit)).scalars())
    if ids:
        db.execute(update(AudioItem).where(AudioItem.id.in_(ids)).values(status="uploaded", failures=0, failure_kind=None, locked_until=None, locked_by=None,
                                                                         updated_at=utcnow()).execution_options(synchronize_session=False))
        db.commit()
    return ids


def batch_progress(db: Session, batch_id: str) -> dict:
    rows = db.execute(select(AudioItem.status, func.count()).where(AudioItem.batch_id == batch_id).group_by(AudioItem.status)).all()
    counts = {st: n for st, n in rows}
    total = sum(counts.values())
    done = counts.get("ready", 0) + counts.get("rejected", 0) + counts.get("failed", 0)
    state = "empty" if total == 0 else "processing" if done < total else "completed_with_failures" if counts.get("failed") else "completed"
    return {"total": total, "by_status": counts, "state": state, "percent": round(100 * done / total, 1) if total else 0.0}
