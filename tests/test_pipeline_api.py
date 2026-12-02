"""End to end through the HTTP API (Celery runs eagerly, so uploading also processes)."""
import hashlib

from conftest import READ, WRITE, item, upload
from app.synth import write_wav


def test_valid_file_goes_through_every_stage(client, batch, mkaudio):
    [r] = upload(client, batch, mkaudio("speaker_lang-fr_001.wav", 6))
    assert r["status"] == "uploaded"
    it = item(client, r["item_id"])
    assert it["status"] == "ready"
    assert (it["format"], it["sample_rate"], it["channels"]) == ("wav", 16000, 1) and abs(it["duration_s"] - 6) < 0.1
    assert it["quality_tier"] == "high" and it["quality_score"] >= 80
    assert it["language"] == "fr" and it["transcript"].startswith("[mock transcript]") and it["tags"] is not None
    assert it["partition"] == "language=fr/rate=16k/duration=5-15s/quality=high"
    assert set(it["checkpoints"]) == {"probe", "validate", "quality", "dedupe", "transcribe", "organize"}
    # processing history: one succeeded event per stage, in order
    assert [e["stage"] for e in it["events"] if e["status"] == "succeeded"] == ["probe", "validate", "quality", "dedupe", "transcribe", "organize"]
    assert all(e["duration_ms"] >= 0 for e in it["events"])


def test_bulk_upload_sorts_good_from_bad(client, batch, mkaudio, tmp_path):
    good = mkaudio("good.wav", 6, seed=1)
    near = mkaudio.transcode(good, "good_reencoded.mp3", "-b:a", "48k")          # same audio, different bytes
    other = mkaudio("other_lang-de.wav", 7, seed=2)
    corrupt = tmp_path / "corrupt.wav"
    corrupt.write_bytes(b"RIFF" + bytes(range(256)) * 10)
    tiny = mkaudio("tiny.wav", 0.2, seed=3)
    silent = write_wav(tmp_path / "silent.wav", __import__("numpy").zeros(16000 * 3, dtype="float32"))
    exact = tmp_path / "copy_of_other.wav"
    exact.write_bytes((tmp_path / "other_lang-de.wav").read_bytes())

    res = {r["filename"]: r for r in upload(client, batch, good, near, other, corrupt, tiny, silent, exact)}
    status = lambda name: (item(client, res[name]["item_id"])["status"], item(client, res[name]["item_id"])["reject_reason"]) if "item_id" in res[name] else None  # noqa: E731
    assert status("good.wav") == ("ready", None)
    assert status("other_lang-de.wav") == ("ready", None)
    assert status("good_reencoded.mp3") == ("rejected", "duplicate_near")
    assert status("corrupt.wav") == ("rejected", "corrupted")
    assert status("tiny.wav") == ("rejected", "too_short")
    assert status("silent.wav") == ("rejected", "silent")
    assert res["copy_of_other.wav"]["reason"] == "duplicate_exact" and res["copy_of_other.wav"]["duplicate_of"] == res["other_lang-de.wav"]["item_id"]
    # the exact duplicate was rejected before any bytes were stored
    assert item(client, res["copy_of_other.wav"]["item_id"])["checkpoints"] == {"ingest": {"early_duplicate": True}}

    progress = client.get(f"/api/v1/batches/{batch}", headers=READ).json()["progress"]
    assert progress["total"] == 7 and progress["by_status"] == {"ready": 2, "rejected": 5} and progress["state"] == "completed"
    near_item = item(client, res["good_reencoded.mp3"]["item_id"])
    assert near_item["duplicate_of"] == res["good.wav"]["item_id"]


def test_organisation_by_language_and_characteristics(client, batch, mkaudio):
    paths = [mkaudio("a_lang-en.wav", 6, seed=10), mkaudio("b_lang-en.wav", 20, seed=11), mkaudio("c_lang-es.wav", 6, seed=12)]
    paths.append(mkaudio.transcode(mkaudio("d_lang-es_src.wav", 6, seed=13), "d_lang-es.wav", "-ar", "8000"))
    upload(client, batch, *paths)
    overview = client.get("/api/v1/stats/overview", headers=READ).json()
    assert overview["by_language"] == {"en": 2, "es": 2}
    assert overview["by_sample_rate"] == {"16k": 3, "8k": 1}
    assert overview["by_duration"] == {"5-15s": 3, "15-30s": 1}
    by_lang = client.get("/api/v1/items?language=es&status=ready", headers=READ).json()
    assert by_lang["total"] == 2
    assert client.get("/api/v1/items?duration_bucket=15-30s", headers=READ).json()["total"] == 1
    assert client.get("/api/v1/items?rate_bucket=8k", headers=READ).json()["items"][0]["filename"] == "d_lang-es.wav"
    assert client.get("/api/v1/items?q=mock&limit=2", headers=READ).json()["total"] == 4
    assert len(client.get("/api/v1/items?limit=2&offset=2", headers=READ).json()["items"]) == 2


def test_streaming_upload_for_large_files(client, batch, mkaudio):
    data = mkaudio("big.wav", 30).read_bytes()
    r = client.put(f"/api/v1/batches/{batch}/stream?filename=big_lang-it.wav", content=data, headers=WRITE)
    assert r.status_code == 202 and r.json()["sha256"] == hashlib.sha256(data).hexdigest() and r.json()["size_bytes"] == len(data)
    it = item(client, r.json()["item_id"])
    assert it["status"] == "ready" and it["language"] == "it" and it["duration_bucket"] == "30-60s"


def test_size_limit_is_enforced_while_streaming(client, batch, monkeypatch):
    from app.config import get_settings
    monkeypatch.setattr(get_settings(), "max_upload_bytes", 1000)
    r = client.put(f"/api/v1/batches/{batch}/stream?filename=x.wav", content=b"x" * 5000, headers=WRITE)
    assert r.status_code == 413 and r.json()["error"]["code"] == "too_large"


def test_roles_are_enforced(client, batch, mkaudio):
    assert client.get("/api/v1/items").status_code == 401
    assert client.get("/api/v1/items", headers={"X-API-Key": "nope"}).status_code == 401
    assert client.get("/api/v1/items", headers=READ).status_code == 200
    assert client.post("/api/v1/batches", json={"name": "x"}, headers=READ).status_code == 403
    p = mkaudio("a.wav", 3)
    with open(p, "rb") as fh:
        assert client.post(f"/api/v1/batches/{batch}/files", files=[("files", ("a.wav", fh))], headers=READ).status_code == 403
    assert client.post("/api/v1/batches", json={"name": ""}, headers=WRITE).status_code == 422
    assert client.get("/api/v1/batches/nope", headers=READ).status_code == 404
    assert client.get("/api/v1/items/nope", headers=READ).status_code == 404


def test_filenames_cannot_escape_storage(client, batch, mkaudio):
    p = mkaudio("evil.wav", 3)
    with open(p, "rb") as fh:
        r = client.post(f"/api/v1/batches/{batch}/files", files=[("files", ("../../etc/passwd.wav", fh))], headers=WRITE).json()["results"][0]
    assert r["filename"] == "passwd.wav"
    it = item(client, r["item_id"])
    assert it["status"] in ("ready", "rejected")
    dl = client.get(f"/api/v1/items/{r['item_id']}/download", headers=READ).json()
    assert dl["storage_key"].startswith(f"raw/{batch}/") and ".." not in dl["storage_key"]
