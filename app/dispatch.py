"""Hand an item to the pipeline: publish to the event bus, with a direct-to-Celery fallback."""
import logging

from .events import get_bus, make_event

log = logging.getLogger("audioforge.dispatch")


def enqueue_processing(item_id: str, queue: str = "analyze") -> None:
    from worker.tasks import process_item

    result = process_item.apply_async((item_id, queue), queue=queue)
    if getattr(result, "failed", None) and result.failed():  # eager mode only: surface real errors, retries already ran
        result.get()


def dispatch_item(item_id: str, batch_id: str | None = None) -> None:
    bus = get_bus()
    try:
        bus.publish(make_event("audio.uploaded", item_id, batch_id=batch_id))
        if bus.external:
            return  # the dispatcher consumer turns the event into a Celery task
    except Exception:  # noqa: BLE001 - Kafka down must never block ingestion
        log.warning("event bus unavailable; dispatching %s directly", item_id)
    enqueue_processing(item_id)
