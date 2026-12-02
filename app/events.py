"""Event bus. Kafka in production; an in-memory bus for development and tests.

Upload → `audio.uploaded` event → dispatcher consumer → Celery. The log decouples ingestion from
processing: uploads keep succeeding when workers are slow, and events can be replayed or consumed by other systems.
"""
import json
import logging
import time
from typing import Protocol

from .config import get_settings

log = logging.getLogger("audioforge.events")


def make_event(kind: str, item_id: str, **data) -> dict:
    return {"type": kind, "item_id": item_id, "ts": time.time(), **data}


class EventBus(Protocol):
    external: bool

    def publish(self, event: dict) -> None: ...


class MemoryBus:
    external = False

    def __init__(self):
        self.events: list[dict] = []

    def publish(self, event: dict) -> None:
        self.events.append(event)


class KafkaBus:
    external = True

    def __init__(self, producer=None):
        s = get_settings()
        self.topic = s.kafka_topic
        if producer is None:
            from confluent_kafka import Producer

            producer = Producer({"bootstrap.servers": s.kafka_bootstrap, "enable.idempotence": True, "acks": "all",
                                 "linger.ms": 20, "compression.type": "lz4", "message.timeout.ms": 10_000})
        self.producer = producer

    def publish(self, event: dict) -> None:
        # keyed by item id: all events of one item land in one partition, preserving their order
        self.producer.produce(self.topic, key=event["item_id"].encode(), value=json.dumps(event).encode())
        self.producer.poll(0)

    def flush(self, timeout: float = 5.0) -> int:
        return self.producer.flush(timeout)


_bus: EventBus | None = None


def get_bus() -> EventBus:
    global _bus
    if _bus is None:
        _bus = KafkaBus() if get_settings().kafka_bootstrap else MemoryBus()
    return _bus


def set_bus(bus: EventBus | None) -> None:
    global _bus
    _bus = bus
