"""Retries, checkpoints, leases, failure tracking and recovery."""
import threading
from datetime import timedelta

from sqlalchemy import select

from conftest import READ, WRITE, item, upload
from app import audio, pipeline
from app.db import session_scope
from app.models import AudioItem, utcnow
from app.providers import Transcription
from app.resilience import ProviderError


class FlakyTranscriber:
    name = "flaky"

    def __init__(self, failures: int, error: Exception | None = None):
        self.calls, self.failures = 0, failures
        self.error = error or ProviderError("503 busy", retryable=True)

    def transcribe(self, path, filename):
        self.calls += 1
        if self.calls <= self.failures:
            raise self.error
        return Transcription("hello world from the flaky provider", "en", 0.9)


def _stage_counts(client, item_id, status="succeeded"):
    counts = {}
    for e in item(client, item_id)["events"]:
        if e["status"] == status:
            counts[e["stage"]] = counts.get(e["stage"], 0) + 1
    return counts


def test_transient_failure_resumes_from_checkpoint(client, batch, mkaudio, monkeypatch):
    t = FlakyTranscriber(failures=2)
    monkeypatch.setattr(pipeline, "get_transcriber", lambda: t)
    probes = []
    real_probe = audio.ffprobe
    monkeypatch.setattr(audio, "ffprobe", lambda p: probes.append(1) or real_probe(p))

    [r] = upload(client, batch, mkaudio("a.wav", 6))  # eager Celery: retries run back to back
    it = item(client, r["item_id"])
    assert it["status"] == "ready" and t.calls == 3
    assert len(probes) == 1                                    # decoding stages ran once, not once per retry
    assert _stage_counts(client, r["item_id"], "failed") == {"transcribe": 2}
    assert _stage_counts(client, r["item_id"])["probe"] == 1 and it["failures"] == 2


def test_exhausted_retries_end_as_failed_then_can_be_retried(client, batch, mkaudio, monkeypatch):
    from app.config import get_settings
    monkeypatch.setattr(get_settings(), "max_failures", 3)
    t = FlakyTranscriber(failures=10)
    monkeypatch.setattr(pipeline, "get_transcriber", lambda: t)

    [r] = upload(client, batch, mkaudio("a.wav", 6))
    it = item(client, r["item_id"])
    assert it["status"] == "failed" and it["failure_kind"] == "transient_exhausted" and t.calls == 3
    assert "probe" in it["checkpoints"] and "transcribe" not in it["checkpoints"]

    f = client.get("/api/v1/jobs/failures", headers=READ).json()
    assert f == [{"kind": "transient_exhausted", "count": 1, "sample_error": f[0]["sample_error"]}]
    assert client.get(f"/api/v1/batches/{batch}", headers=READ).json()["progress"]["state"] == "completed_with_failures"

    t.failures = 0  # the provider recovers
    assert client.post("/api/v1/jobs/retry-failed", json={"kind": "transient_exhausted"}, headers=WRITE).json() == {"requeued": 1}
    it = item(client, r["item_id"])
    assert it["status"] == "ready" and it["failure_kind"] is None
    assert _stage_counts(client, r["item_id"])["probe"] == 1    # only the failed stage ran again
    assert client.post(f"/api/v1/items/{r['item_id']}/retry", headers=WRITE).status_code == 409  # not failed any more


def test_provider_client_errors_are_permanent_not_retried(client, batch, mkaudio, monkeypatch):
    t = FlakyTranscriber(failures=99, error=ProviderError("400 unsupported file", retryable=False))
    monkeypatch.setattr(pipeline, "get_transcriber", lambda: t)
    [r] = upload(client, batch, mkaudio("a.wav", 6))
    it = item(client, r["item_id"])
    assert it["status"] == "failed" and it["failure_kind"] == "provider_rejected" and t.calls == 1


def test_metadata_provider_outage_degrades_instead_of_failing(client, batch, mkaudio, monkeypatch):
    class DownLLM:
        def describe(self, text):
            raise ProviderError("llm down", retryable=True)
    monkeypatch.setattr(pipeline, "get_metadata_provider", lambda: DownLLM())
    [r] = upload(client, batch, mkaudio("a.wav", 6))
    it = item(client, r["item_id"])
    assert it["status"] == "ready" and it["tags"]            # heuristic tags were used


def test_unexpected_bugs_fail_fast_after_two_attempts(client, batch, mkaudio, monkeypatch):
    monkeypatch.setattr(pipeline, "STAGE_FN", {**pipeline.STAGE_FN, "quality": lambda c: (_ for _ in ()).throw(ZeroDivisionError("bug"))})
    [r] = upload(client, batch, mkaudio("a.wav", 6))
    it = item(client, r["item_id"])
    assert it["status"] == "failed" and it["failure_kind"] == "unexpected" and it["failures"] == 2


def _new_item():
    with session_scope() as db:
        from app.models import Batch
        b = Batch(name="x")
        db.add(b)
        db.flush()
        it = AudioItem(batch_id=b.id, filename="x.wav", storage_key="raw/x")
        db.add(it)
        db.flush()
        return it.id


def test_lease_gives_exactly_one_worker_the_item(client):
    item_id = _new_item()
    winners, barrier = [], threading.Barrier(8)

    def worker(n):
        barrier.wait()
        with session_scope() as db:
            if pipeline.claim(db, item_id, f"w{n}"):
                winners.append(n)

    threads = [threading.Thread(target=worker, args=(n,)) for n in range(8)]
    [t.start() for t in threads]
    [t.join() for t in threads]
    assert len(winners) == 1


def test_expired_lease_lets_another_worker_take_over(client):
    item_id = _new_item()
    with session_scope() as db:
        assert pipeline.claim(db, item_id, "dead-worker")
        assert pipeline.claim(db, item_id, "other") is None              # still leased
        db.get(AudioItem, item_id).locked_until = utcnow() - timedelta(seconds=1)   # the worker died
    with session_scope() as db:
        taken = pipeline.claim(db, item_id, "rescuer")
        assert taken is not None and taken.locked_by == "rescuer"


def test_finished_items_are_never_reprocessed(client, batch, mkaudio):
    [r] = upload(client, batch, mkaudio("a.wav", 6))
    assert pipeline.process(r["item_id"], "analyze").state == "skipped"      # a duplicate delivery is a no-op
    assert _stage_counts(client, r["item_id"])["probe"] == 1


def test_sweeper_redispatches_orphaned_items(client, batch, mkaudio, monkeypatch):
    from worker.tasks import sweep
    from app.config import get_settings
    monkeypatch.setattr(get_settings(), "celery_eager", False)             # simulate: event lost, nothing processed the upload
    from app import dispatch
    monkeypatch.setattr(dispatch, "enqueue_processing", lambda *a, **k: None)
    [r] = upload(client, batch, mkaudio("a.wav", 6))
    assert item(client, r["item_id"])["status"] == "uploaded"
    with session_scope() as db:
        db.get(AudioItem, r["item_id"]).updated_at = utcnow() - timedelta(minutes=30)
    seen = []
    monkeypatch.setattr("worker.tasks.enqueue_processing", lambda item_id, queue="analyze": seen.append((item_id, queue)))
    assert sweep.apply().get() == 1 and seen == [(r["item_id"], "analyze")]


def test_requeue_between_worker_pools():
    """The analyze pool hands over to the transcribe pool at the right stage, and vice versa."""
    assert [pipeline.QUEUE_OF[s] for s in pipeline.STAGES] == ["analyze"] * 4 + ["transcribe"] * 2


def test_concurrent_twins_leave_exactly_one_survivor(client, batch, mkaudio):
    """Two identical files processed at the same time must not both become ready."""
    base = mkaudio("a.wav", 6, seed=21)
    twin = mkaudio.transcode(base, "b.mp3", "-b:a", "64k")
    from app.ingest import create_item_for_key
    from app.storage import get_store
    ids = []
    with session_scope() as db:
        for p in (base, twin):
            key = f"raw/{batch}/{p.name}"
            with open(p, "rb") as fh:
                get_store().put_stream(key, fh)
            ids.append(create_item_for_key(db, batch, key, p.stat().st_size).id)
    barrier = threading.Barrier(2)

    def run(item_id):
        barrier.wait()
        queue = "analyze"
        while True:  # what the two Celery worker pools do between them
            out = pipeline.process(item_id, queue)
            if out.state != "requeue":
                return
            queue = out.queue

    ts = [threading.Thread(target=run, args=(i,)) for i in ids]
    [t.start() for t in ts]
    [t.join() for t in ts]
    with session_scope() as db:
        rows = db.execute(select(AudioItem.status, AudioItem.reject_reason).where(AudioItem.id.in_(ids))).all()
    assert sorted(rows) == [("ready", None), ("rejected", "duplicate_near")]
