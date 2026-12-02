"""Kafka → Celery dispatcher: `python -m app.consumer`.

Reads `audio.uploaded` events and enqueues the processing task. Offsets are committed *after* the task is enqueued
(at-least-once). Duplicates are harmless because the pipeline claims each item with an atomic lease. Scale out by
adding consumers in the same group (partitions are keyed by item id).
"""
import json
import logging
import signal

from .config import get_settings
from .dispatch import enqueue_processing

log = logging.getLogger("audioforge.consumer")


def handle(event: dict) -> bool:
    """Returns True if the event was dispatched. Pure function: unit-testable without a broker."""
    if event.get("type") != "audio.uploaded" or not event.get("item_id"):
        return False
    enqueue_processing(event["item_id"])
    return True


def run() -> None:  # pragma: no cover - needs a broker
    from confluent_kafka import Consumer

    s = get_settings()
    c = Consumer({"bootstrap.servers": s.kafka_bootstrap, "group.id": s.kafka_group, "enable.auto.commit": False, "auto.offset.reset": "earliest"})
    c.subscribe([s.kafka_topic])
    stop = False

    def _stop(*_):
        nonlocal stop
        stop = True

    signal.signal(signal.SIGTERM, _stop)
    signal.signal(signal.SIGINT, _stop)
    try:
        while not stop:
            msg = c.poll(1.0)
            if msg is None:
                continue
            if msg.error():
                log.error("kafka error: %s", msg.error())
                continue
            try:
                handle(json.loads(msg.value()))
            except Exception:  # noqa: BLE001 - poison message: log and skip rather than block the partition
                log.exception("could not handle message at offset %s", msg.offset())
            c.commit(message=msg, asynchronous=False)
    finally:
        c.close()


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    run()
