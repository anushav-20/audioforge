"""Prometheus metrics for a *distributed* pipeline.

Workers are many short-lived processes across many machines, so per-process counters would need a push gateway or
multiprocess files. The database already records every stage attempt, so we derive the pipeline metrics from it at
scrape time (cached for a few seconds). One scrape of any API instance gives the whole fleet's throughput.
"""
import time

from prometheus_client import CollectorRegistry, Counter, Histogram
from prometheus_client.core import CounterMetricFamily, GaugeMetricFamily, SummaryMetricFamily
from sqlalchemy import func, select

from .db import session_scope
from .models import AudioItem, ProcessingEvent

registry = CollectorRegistry()
HTTP_REQUESTS = Counter("af_http_requests_total", "HTTP requests", ["method", "route", "status"], registry=registry)
HTTP_LATENCY = Histogram("af_http_request_seconds", "HTTP latency", ["route"], registry=registry)
INGESTED_FILES = Counter("af_ingest_files_total", "Files accepted by this API instance", ["outcome"], registry=registry)

_QUEUE_OF_STATUS = ("uploaded", "processing")


class PipelineCollector:
    def __init__(self, ttl: float = 5.0):
        self.ttl, self._at, self._cache = ttl, 0.0, []

    def collect(self):
        if time.monotonic() - self._at > self.ttl:
            try:
                self._cache, self._at = self._build(), time.monotonic()
            except Exception:  # noqa: BLE001 - a broken DB must not break /metrics for the HTTP metrics
                pass
        yield from self._cache

    def _build(self):
        items = GaugeMetricFamily("af_items", "Items by status", labels=["status"])
        reasons = GaugeMetricFamily("af_items_rejected", "Rejected items by reason", labels=["reason"])
        failures = GaugeMetricFamily("af_items_failed", "Failed items by kind", labels=["kind"])
        audio_s = GaugeMetricFamily("af_ready_audio_seconds", "Total duration of ready audio")
        bytes_g = GaugeMetricFamily("af_ingested_bytes", "Bytes of stored audio")
        stage_c = CounterMetricFamily("af_stage_events", "Stage attempts", labels=["stage", "status"])
        stage_d = SummaryMetricFamily("af_stage_duration_seconds", "Stage duration", labels=["stage"])
        backlog = GaugeMetricFamily("af_queue_backlog", "Items waiting for a worker (uploaded or processing)")
        with session_scope() as db:
            by_status = dict(db.execute(select(AudioItem.status, func.count()).group_by(AudioItem.status)).all())
            for st in ("uploaded", "processing", "ready", "rejected", "failed"):
                items.add_metric([st], by_status.get(st, 0))
            for r, n in db.execute(select(AudioItem.reject_reason, func.count()).where(AudioItem.reject_reason.is_not(None)).group_by(AudioItem.reject_reason)):
                reasons.add_metric([r], n)
            for k, n in db.execute(select(AudioItem.failure_kind, func.count()).where(AudioItem.status == "failed").group_by(AudioItem.failure_kind)):
                failures.add_metric([k or "unknown"], n)
            audio_s.add_metric([], float(db.execute(select(func.coalesce(func.sum(AudioItem.duration_s), 0.0)).where(AudioItem.status == "ready")).scalar_one()))
            bytes_g.add_metric([], float(db.execute(select(func.coalesce(func.sum(AudioItem.size_bytes), 0))).scalar_one()))
            backlog.add_metric([], sum(by_status.get(s, 0) for s in _QUEUE_OF_STATUS))
            for stage, status, n, total_ms in db.execute(select(ProcessingEvent.stage, ProcessingEvent.status, func.count(), func.coalesce(func.sum(ProcessingEvent.duration_ms), 0.0))
                                                         .group_by(ProcessingEvent.stage, ProcessingEvent.status)):
                stage_c.add_metric([stage, status], n)
                if status == "succeeded":
                    stage_d.add_metric([stage], n, total_ms / 1000)
        return [items, reasons, failures, audio_s, bytes_g, backlog, stage_c, stage_d]


registry.register(PipelineCollector())
