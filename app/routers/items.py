from fastapi import APIRouter, Depends, Query
from sqlalchemy import func, select
from sqlalchemy.orm import Session, selectinload

from ..db import get_db
from ..deps import ApiError, require
from ..dispatch import dispatch_item
from ..ingest import retry_failed
from ..models import AudioItem
from ..schemas import ItemDetail, ItemOut, RetryIn
from ..storage import get_store

router = APIRouter(prefix="/api/v1", tags=["items"])


@router.get("/items", dependencies=[Depends(require("read"))])
def list_items(status: str | None = None, language: str | None = None, quality_tier: str | None = None, duration_bucket: str | None = None,
               rate_bucket: str | None = None, batch_id: str | None = None, reject_reason: str | None = None, failure_kind: str | None = None,
               q: str | None = Query(default=None, max_length=100), min_duration_s: float | None = None, max_duration_s: float | None = None,
               limit: int = Query(default=50, ge=1, le=500), offset: int = Query(default=0, ge=0), db: Session = Depends(get_db)):
    stmt = select(AudioItem)
    for col, val in (("status", status), ("language", language), ("quality_tier", quality_tier), ("duration_bucket", duration_bucket),
                     ("rate_bucket", rate_bucket), ("batch_id", batch_id), ("reject_reason", reject_reason), ("failure_kind", failure_kind)):
        if val:
            stmt = stmt.where(getattr(AudioItem, col) == val)
    if q:
        like = f"%{q}%"
        stmt = stmt.where(AudioItem.transcript.ilike(like) | AudioItem.filename.ilike(like))
    if min_duration_s is not None:
        stmt = stmt.where(AudioItem.duration_s >= min_duration_s)
    if max_duration_s is not None:
        stmt = stmt.where(AudioItem.duration_s <= max_duration_s)
    total = db.execute(select(func.count()).select_from(stmt.subquery())).scalar_one()
    rows = db.execute(stmt.order_by(AudioItem.created_at.desc(), AudioItem.id).limit(limit).offset(offset)).scalars().all()
    return {"total": total, "items": [ItemOut.model_validate(r) for r in rows]}


def _item(db: Session, item_id: str) -> AudioItem:
    it = db.execute(select(AudioItem).where(AudioItem.id == item_id).options(selectinload(AudioItem.events))).scalar_one_or_none()
    if it is None:
        raise ApiError(404, "not_found", "Item not found")
    return it


@router.get("/items/{item_id}", response_model=ItemDetail, dependencies=[Depends(require("read"))])
def get_item(item_id: str, db: Session = Depends(get_db)):
    return _item(db, item_id)


@router.get("/items/{item_id}/download", dependencies=[Depends(require("read"))])
def download_url(item_id: str, db: Session = Depends(get_db)):
    it = _item(db, item_id)
    if not it.storage_key:
        raise ApiError(404, "no_object", "This item has no stored audio (rejected before upload)")
    url = get_store().presigned_get(it.storage_key)
    return {"url": url, "storage_key": it.storage_key, "expires_in": 300 if url else None}


@router.post("/items/{item_id}/retry", status_code=202, dependencies=[Depends(require("write"))])
def retry_item(item_id: str, db: Session = Depends(get_db)):
    it = _item(db, item_id)
    if it.status != "failed":
        raise ApiError(409, "not_failed", f"Only failed items can be retried (status is {it.status})")
    ids = retry_failed(db, kind=it.failure_kind, batch_id=it.batch_id, limit=10_000)
    ids = [i for i in ids if i == item_id] or ids[:0]
    for i in ids:
        dispatch_item(i)
    return {"requeued": len(ids)}


@router.get("/jobs/failures", dependencies=[Depends(require("read"))])
def failures(db: Session = Depends(get_db)):
    rows = db.execute(select(AudioItem.failure_kind, func.count(), func.max(AudioItem.last_error)).where(AudioItem.status == "failed")
                      .group_by(AudioItem.failure_kind)).all()
    return [{"kind": k, "count": n, "sample_error": e} for k, n, e in rows]


@router.post("/jobs/retry-failed", status_code=202, dependencies=[Depends(require("write"))])
def retry_all(body: RetryIn, db: Session = Depends(get_db)):
    ids = retry_failed(db, kind=body.kind, batch_id=body.batch_id, limit=body.limit)
    for i in ids:
        dispatch_item(i)
    return {"requeued": len(ids)}
