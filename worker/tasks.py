"""Celery tasks. `analyze` (CPU/disk bound: FFmpeg, NumPy) and `transcribe` (network bound: AI APIs) are separate
queues so each pool is sized for its workload and a provider outage can't starve decoding."""
import os
import socket
from datetime import timedelta

from sqlalchemy import select

from app import pipeline
from app.config import get_settings
from app.db import session_scope
from app.dispatch import enqueue_processing
from app.ingest import run_import
from app.models import AudioItem, utcnow

from .celery_app import celery

WORKER = f"{socket.gethostname()}:{os.getpid()}"


@celery.task(bind=True, name="audioforge.process_item", max_retries=None)
def process_item(self, item_id: str, queue: str = "analyze") -> str:
    try:
        out = pipeline.process(item_id, queue, worker=WORKER)
    except pipeline.RetryLater as r:
        # failures are counted in the database; once the cap is hit the pipeline stops raising RetryLater
        # failures are counted in the database, so this chain ends: after max_failures the pipeline marks the item failed
        raise self.retry(exc=r, countdown=r.countdown) from r
    if out.state == "requeue":
        enqueue_processing(item_id, out.queue)  # hand over to the other worker pool
    return out.state


@celery.task(name="audioforge.import_prefix", acks_late=True, autoretry_for=(Exception,), retry_backoff=5, retry_jitter=True, max_retries=5)
def import_prefix(job_id: str) -> dict:
    return run_import(job_id)  # resumes from the stored cursor on every retry


@celery.task(name="audioforge.sweep")
def sweep() -> int:
    """Safety net for lost events/messages: re-dispatch items that are waiting or whose worker died (lease expired)."""
    s = get_settings()
    cutoff = utcnow() - timedelta(minutes=s.sweeper_stale_minutes)
    now = utcnow()
    with session_scope() as db:
        ids = list(db.execute(select(AudioItem.id).where(AudioItem.status.in_(("uploaded", "processing")), AudioItem.updated_at < cutoff)
                              .limit(5000)).scalars())
        dispatched = 0
        for item_id in ids:
            it = db.get(AudioItem, item_id)
            if it.locked_until is None or it.locked_until.replace(tzinfo=None) < now.replace(tzinfo=None):
                pending = [st for st in pipeline.STAGES if st not in it.checkpoints]
                enqueue_processing(item_id, pipeline.QUEUE_OF[pending[0]] if pending else "analyze")
                dispatched += 1
    return dispatched
