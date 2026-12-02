import json

from conftest import READ, upload
from app import consumer, dispatch, events


def test_pipeline_publishes_lifecycle_events(client, batch, mkaudio, tmp_path):
    bad = tmp_path / "bad.wav"
    bad.write_bytes(b"not audio at all" * 50)
    upload(client, batch, mkaudio("ok.wav", 6), bad)
    kinds = [e["type"] for e in events.get_bus().events]
    assert kinds.count("audio.uploaded") == 2 and kinds.count("audio.processed") == 1 and kinds.count("audio.rejected") == 1
    rejected = next(e for e in events.get_bus().events if e["type"] == "audio.rejected")
    assert rejected["reason"] == "corrupted" and rejected["stage"] == "probe"


class FakeProducer:
    def __init__(self, fail=False):
        self.sent, self.fail = [], fail

    def produce(self, topic, key, value):
        if self.fail:
            raise BufferError("queue full / broker down")
        self.sent.append((topic, key, json.loads(value)))

    def poll(self, t): ...
    def flush(self, t=5.0): return 0


def test_kafka_bus_keys_events_by_item_and_defers_processing(client, batch, mkaudio, monkeypatch):
    producer = FakeProducer()
    events.set_bus(events.KafkaBus(producer))
    ran = []
    monkeypatch.setattr(dispatch, "enqueue_processing", lambda item_id, queue="analyze": ran.append(item_id))
    monkeypatch.setattr(consumer, "enqueue_processing", dispatch.enqueue_processing)
    [r] = upload(client, batch, mkaudio("a.wav", 6))
    topic, key, body = producer.sent[0]
    assert key == r["item_id"].encode() and body["type"] == "audio.uploaded" and topic == "audioforge.events"
    assert ran == []                                    # with Kafka, the consumer (not the API) enqueues the work
    assert consumer.handle(body) is True and ran == [r["item_id"]]
    assert consumer.handle({"type": "audio.processed", "item_id": "x"}) is False


def test_kafka_outage_never_blocks_ingestion(client, batch, mkaudio):
    events.set_bus(events.KafkaBus(FakeProducer(fail=True)))
    [r] = upload(client, batch, mkaudio("a.wav", 6))
    assert client.get(f"/api/v1/items/{r['item_id']}", headers=READ).json()["status"] == "ready"   # fell back to direct dispatch


def test_metrics_expose_fleet_wide_pipeline_state(client, batch, mkaudio, tmp_path):
    bad = tmp_path / "bad.wav"
    bad.write_bytes(b"junk" * 500)
    upload(client, batch, mkaudio("a.wav", 6), bad)
    from app import collector
    collector.registry._collector_to_names  # noqa: B018 - registry exists
    for c in list(collector.registry._collector_to_names):
        if isinstance(c, collector.PipelineCollector):
            c._at = 0
    body = client.get("/metrics").text
    assert 'af_items{status="ready"} 1.0' in body and 'af_items{status="rejected"} 1.0' in body
    assert 'af_items_rejected{reason="corrupted"} 1.0' in body
    assert 'af_stage_duration_seconds_count{stage="probe"} 1.0' in body
    assert 'af_stage_events_total{stage="probe",status="rejected"} 1.0' in body
    assert 'af_stage_events_total{stage="transcribe",status="succeeded"} 1.0' in body
    assert "af_ready_audio_seconds 6" in body and "af_queue_backlog 0.0" in body
    assert "af_http_requests_total" in body


def test_health(client):
    assert client.get("/health").json() == {"status": "ok"}
