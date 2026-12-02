"""Dataset versions: immutable snapshots, manifests (pandas), statistics and diffs."""
import hashlib
import io

import pandas as pd
from sqlalchemy import func, select
from sqlalchemy.orm import Session

from .models import AudioItem, Dataset, DatasetVersion, DatasetVersionItem, ProcessingEvent, utcnow
from .storage import get_store

MANIFEST_COLUMNS = ["item_id", "filename", "storage_key", "sha256", "duration_s", "sample_rate", "channels", "format", "language",
                    "transcript", "quality_score", "quality_tier", "partition", "tags"]
FILTER_FIELDS = {"language", "quality_tier", "duration_bucket", "rate_bucket", "batch_id"}


def apply_filters(q, f: dict):
    for field in FILTER_FIELDS:
        v = f.get(field)
        if v:
            q = q.where(getattr(AudioItem, field).in_(v if isinstance(v, list) else [v]))
    if f.get("min_duration_s") is not None:
        q = q.where(AudioItem.duration_s >= f["min_duration_s"])
    if f.get("max_duration_s") is not None:
        q = q.where(AudioItem.duration_s <= f["max_duration_s"])
    if f.get("min_quality_score") is not None:
        q = q.where(AudioItem.quality_score >= f["min_quality_score"])
    return q


def items_frame(items: list[AudioItem]) -> pd.DataFrame:
    rows = [{"item_id": i.id, "filename": i.filename, "storage_key": i.storage_key, "sha256": i.sha256, "duration_s": i.duration_s,
             "sample_rate": i.sample_rate, "channels": i.channels, "format": i.format, "language": i.language, "transcript": i.transcript,
             "quality_score": i.quality_score, "quality_tier": i.quality_tier, "partition": i.partition, "tags": ",".join(i.tags or [])}
            for i in items]
    return pd.DataFrame(rows, columns=MANIFEST_COLUMNS).sort_values("item_id").reset_index(drop=True)


def create_version(db: Session, dataset: Dataset, filters: dict) -> DatasetVersion:
    """Freeze every *ready* item matching the filters. Items are never mutated after they are ready, and each
    snapshot row stores the content hash, so a version always reproduces exactly the data it was created with."""
    items = db.execute(apply_filters(select(AudioItem).where(AudioItem.status == "ready"), filters)).scalars().all()
    n = (db.execute(select(func.coalesce(func.max(DatasetVersion.version), 0)).where(DatasetVersion.dataset_id == dataset.id)).scalar_one()) + 1
    df = items_frame(items)
    body = df.to_json(orient="records", lines=True, force_ascii=False) if len(df) else ""
    digest = hashlib.sha256(body.encode()).hexdigest()
    key = f"manifests/{dataset.name}/v{n}.jsonl"
    get_store().put_stream(key, io.BytesIO(body.encode()), "application/x-ndjson")
    v = DatasetVersion(dataset_id=dataset.id, version=n, filters=filters, item_count=len(items), total_duration_s=float(df["duration_s"].sum()) if len(df) else 0.0,
                       manifest_key=key, manifest_sha256=digest)
    db.add(v)
    db.flush()
    db.bulk_save_objects([DatasetVersionItem(version_id=v.id, item_id=i.id, sha256=i.sha256 or "") for i in items])
    db.commit()
    return v


def version_items(db: Session, v: DatasetVersion, limit: int, offset: int) -> tuple[int, list[AudioItem]]:
    base = select(AudioItem).join(DatasetVersionItem, DatasetVersionItem.item_id == AudioItem.id).where(DatasetVersionItem.version_id == v.id)
    total = db.execute(select(func.count()).select_from(base.subquery())).scalar_one()
    return total, list(db.execute(base.order_by(AudioItem.id).limit(limit).offset(offset)).scalars())


def iter_manifest(db: Session, v: DatasetVersion, fmt: str, chunk: int = 1000):
    """Stream a manifest page by page so very large datasets don't load into memory."""
    offset, first = 0, True
    while True:
        _, items = version_items(db, v, chunk, offset)
        if not items:
            break
        df = items_frame(items)
        if fmt == "csv":
            yield df.to_csv(index=False, header=first)
        else:
            yield df.to_json(orient="records", lines=True, force_ascii=False) + "\n"
        first, offset = False, offset + chunk


def diff_versions(db: Session, a: DatasetVersion, b: DatasetVersion) -> dict:
    def ids(v):
        return {r for r in db.execute(select(DatasetVersionItem.item_id).where(DatasetVersionItem.version_id == v.id)).scalars()}
    ia, ib = ids(a), ids(b)
    return {"from": a.version, "to": b.version, "added": sorted(ib - ia), "removed": sorted(ia - ib), "unchanged": len(ia & ib)}


def overview(db: Session) -> dict:
    df = pd.read_sql(select(AudioItem.status, AudioItem.language, AudioItem.quality_tier, AudioItem.rate_bucket, AudioItem.duration_bucket,
                            AudioItem.duration_s, AudioItem.reject_reason, AudioItem.failure_kind), db.get_bind())
    if df.empty:
        return {"items": 0, "hours_ready": 0, "by_status": {}, "by_language": {}, "by_quality": {}, "by_sample_rate": {}, "by_duration": {}, "rejections": {}, "failures": {}}
    ready = df[df.status == "ready"]
    return {
        "items": int(len(df)),
        "hours_ready": round(float(ready.duration_s.sum()) / 3600, 4),
        "by_status": df.status.value_counts().to_dict(),
        "by_language": ready.language.value_counts().to_dict(),
        "by_quality": ready.quality_tier.value_counts().to_dict(),
        "by_sample_rate": ready.rate_bucket.value_counts().to_dict(),
        "by_duration": ready.duration_bucket.value_counts().to_dict(),
        "rejections": df.reject_reason.dropna().value_counts().to_dict(),
        "failures": df.failure_kind.dropna().value_counts().to_dict(),
    }


def throughput(db: Session, minutes: int) -> dict:
    """Items finished per minute (pandas resample over the processing history)."""
    since = utcnow() - pd.Timedelta(minutes=minutes)
    df = pd.read_sql(select(ProcessingEvent.stage, ProcessingEvent.status, ProcessingEvent.duration_ms, ProcessingEvent.created_at)
                     .where(ProcessingEvent.created_at >= since), db.get_bind(), parse_dates=["created_at"])
    if df.empty:
        return {"minutes": minutes, "series": [], "stages": {}}
    df["created_at"] = pd.to_datetime(df["created_at"], utc=True)
    ok = df[df.status == "succeeded"]
    series = ok[ok.stage == "organize"].set_index("created_at").resample("1min").size()
    stages = {st: {"count": int(len(g)), "avg_ms": round(float(g.duration_ms.mean()), 1), "p95_ms": round(float(g.duration_ms.quantile(0.95)), 1)}
              for st, g in ok.groupby("stage")}
    return {"minutes": minutes, "series": [{"minute": ts.isoformat(), "items": int(n)} for ts, n in series.items()], "stages": stages,
            "failed_events": int((df.status == "failed").sum())}
