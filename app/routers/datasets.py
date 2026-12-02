from fastapi import APIRouter, Depends, Query
from fastapi.responses import StreamingResponse
from sqlalchemy import select
from sqlalchemy.orm import Session

from .. import datasets as svc
from ..db import get_db
from ..deps import ApiError, require
from ..models import Dataset, DatasetVersion
from ..schemas import DatasetIn, ItemOut, VersionFilters

router = APIRouter(prefix="/api/v1/datasets", tags=["datasets"])


def _ds(db: Session, ds_id: str) -> Dataset:
    d = db.get(Dataset, ds_id) or db.execute(select(Dataset).where(Dataset.name == ds_id)).scalar_one_or_none()
    if d is None:
        raise ApiError(404, "not_found", "Dataset not found")
    return d


def _ver(db: Session, d: Dataset, n: int) -> DatasetVersion:
    v = db.execute(select(DatasetVersion).where(DatasetVersion.dataset_id == d.id, DatasetVersion.version == n)).scalar_one_or_none()
    if v is None:
        raise ApiError(404, "not_found", f"Version {n} not found")
    return v


def _out(v: DatasetVersion) -> dict:
    return {"version": v.version, "item_count": v.item_count, "total_hours": round(v.total_duration_s / 3600, 4), "filters": v.filters,
            "manifest_sha256": v.manifest_sha256, "created_at": v.created_at}


@router.post("", status_code=201, dependencies=[Depends(require("write"))])
def create_dataset(body: DatasetIn, db: Session = Depends(get_db)):
    if db.execute(select(Dataset).where(Dataset.name == body.name)).scalar_one_or_none():
        raise ApiError(409, "exists", "A dataset with this name already exists")
    d = Dataset(name=body.name, description=body.description)
    db.add(d)
    db.commit()
    return {"id": d.id, "name": d.name, "description": d.description}


@router.get("", dependencies=[Depends(require("read"))])
def list_datasets(db: Session = Depends(get_db)):
    return [{"id": d.id, "name": d.name, "description": d.description, "latest_version": d.versions[-1].version if d.versions else None}
            for d in db.execute(select(Dataset).order_by(Dataset.name)).scalars()]


@router.post("/{ds}/versions", status_code=201, dependencies=[Depends(require("write"))])
def create_version(ds: str, filters: VersionFilters, db: Session = Depends(get_db)):
    return _out(svc.create_version(db, _ds(db, ds), filters.model_dump(exclude_none=True)))


@router.get("/{ds}/versions", dependencies=[Depends(require("read"))])
def list_versions(ds: str, db: Session = Depends(get_db)):
    return [_out(v) for v in _ds(db, ds).versions]


@router.get("/{ds}/versions/{n}", dependencies=[Depends(require("read"))])
def get_version(ds: str, n: int, db: Session = Depends(get_db)):
    return _out(_ver(db, _ds(db, ds), n))


@router.get("/{ds}/versions/{n}/items", dependencies=[Depends(require("read"))])
def version_items(ds: str, n: int, limit: int = Query(default=100, ge=1, le=1000), offset: int = Query(default=0, ge=0), db: Session = Depends(get_db)):
    total, items = svc.version_items(db, _ver(db, _ds(db, ds), n), limit, offset)
    return {"total": total, "items": [ItemOut.model_validate(i) for i in items]}


@router.get("/{ds}/versions/{n}/manifest", dependencies=[Depends(require("read"))])
def manifest(ds: str, n: int, format: str = Query(default="jsonl", pattern="^(jsonl|csv)$"), db: Session = Depends(get_db)):
    v = _ver(db, _ds(db, ds), n)
    media = "text/csv" if format == "csv" else "application/x-ndjson"
    return StreamingResponse(svc.iter_manifest(db, v, format), media_type=media, headers={"X-Manifest-SHA256": v.manifest_sha256 or ""})


@router.get("/{ds}/versions/{n}/stats", dependencies=[Depends(require("read"))])
def version_stats(ds: str, n: int, db: Session = Depends(get_db)):
    import pandas as pd

    total, items = svc.version_items(db, _ver(db, _ds(db, ds), n), 1_000_000, 0)
    df = svc.items_frame(items)
    if df.empty:
        return {"items": 0}
    return {"items": total, "hours": round(float(df.duration_s.sum()) / 3600, 4),
            "duration_s": {k: round(float(v), 2) for k, v in df.duration_s.describe()[["mean", "min", "50%", "max"]].items()},
            "by_language": df.language.value_counts().to_dict(), "by_quality": df.quality_tier.value_counts().to_dict(),
            "by_partition": pd.Series(df.partition).value_counts().to_dict()}


@router.get("/{ds}/diff", dependencies=[Depends(require("read"))])
def diff(ds: str, from_: int = Query(alias="from"), to: int = Query(), db: Session = Depends(get_db)):
    d = _ds(db, ds)
    return svc.diff_versions(db, _ver(db, d, from_), _ver(db, d, to))
