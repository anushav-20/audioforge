from celery import Celery
from kombu import Queue

from app.config import get_settings

s = get_settings()
celery = Celery("audioforge", broker=s.redis_url, include=["worker.tasks"])
celery.conf.update(
    task_acks_late=True,                  # ack after the task finishes: a crashed worker's task is redelivered
    task_reject_on_worker_lost=True,
    worker_prefetch_multiplier=1,         # long tasks: don't hoard work a sibling could do
    task_always_eager=s.celery_eager,
    task_eager_propagates=False,  # eager mode (tests/dev): retries re-run inline; real errors are re-raised in enqueue_processing
    task_default_queue="analyze",
    task_queues=[Queue("analyze"), Queue("transcribe"), Queue("maintenance")],
    broker_connection_retry_on_startup=True,
    beat_schedule={"sweep-stuck-items": {"task": "audioforge.sweep", "schedule": 120.0, "options": {"queue": "maintenance"}}},
)
