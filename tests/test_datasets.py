import hashlib
import json

from conftest import READ, WRITE, upload


def _make_corpus(client, batch, mkaudio):
    upload(client, batch, mkaudio("a_lang-en.wav", 6, seed=31), mkaudio("b_lang-en.wav", 8, seed=32), mkaudio("c_lang-fr.wav", 6, seed=33))


def test_versions_are_immutable_snapshots(client, batch, mkaudio):
    _make_corpus(client, batch, mkaudio)
    assert client.post("/api/v1/datasets", json={"name": "speech-en", "description": "English speech"}, headers=WRITE).status_code == 201
    assert client.post("/api/v1/datasets", json={"name": "speech-en"}, headers=WRITE).status_code == 409
    assert client.post("/api/v1/datasets", json={"name": "bad name!"}, headers=WRITE).status_code == 422

    v1 = client.post("/api/v1/datasets/speech-en/versions", json={"language": ["en"], "quality_tier": ["high"]}, headers=WRITE).json()
    assert v1["version"] == 1 and v1["item_count"] == 2 and v1["filters"] == {"language": ["en"], "quality_tier": ["high"]}

    upload(client, batch, mkaudio("d_lang-en.wav", 7, seed=34))                      # new data arrives
    v2 = client.post("/api/v1/datasets/speech-en/versions", json={"language": ["en"]}, headers=WRITE).json()
    assert v2["version"] == 2 and v2["item_count"] == 3
    assert client.get("/api/v1/datasets/speech-en/versions/1", headers=READ).json()["item_count"] == 2   # v1 did not change
    assert client.get("/api/v1/datasets/speech-en/versions/1/items", headers=READ).json()["total"] == 2

    diff = client.get("/api/v1/datasets/speech-en/diff?from=1&to=2", headers=READ).json()
    assert len(diff["added"]) == 1 and diff["removed"] == [] and diff["unchanged"] == 2
    assert [v["version"] for v in client.get("/api/v1/datasets/speech-en/versions", headers=READ).json()] == [1, 2]
    assert client.get("/api/v1/datasets", headers=READ).json()[0]["latest_version"] == 2
    assert client.get("/api/v1/datasets/speech-en/versions/9", headers=READ).status_code == 404


def test_manifest_is_reproducible_and_checksummed(client, batch, mkaudio):
    _make_corpus(client, batch, mkaudio)
    client.post("/api/v1/datasets", json={"name": "all"}, headers=WRITE)
    v = client.post("/api/v1/datasets/all/versions", json={}, headers=WRITE).json()
    r = client.get("/api/v1/datasets/all/versions/1/manifest", headers=READ)
    rows = [json.loads(line) for line in r.text.strip().splitlines()]
    assert len(rows) == 3 == v["item_count"]
    assert {"item_id", "sha256", "duration_s", "language", "transcript", "partition", "storage_key"} <= set(rows[0])
    assert [x["item_id"] for x in rows] == sorted(x["item_id"] for x in rows)             # deterministic order
    assert r.headers["x-manifest-sha256"] == v["manifest_sha256"]
    # the manifest object stored at creation time hashes to the same value (reproducible)
    from app.storage import get_store
    import tempfile
    import os
    with tempfile.NamedTemporaryFile(delete=False) as t:
        get_store().download("manifests/all/v1.jsonl", t.name)
        stored = open(t.name, "rb").read()
    os.unlink(t.name)
    assert hashlib.sha256(stored).hexdigest() == v["manifest_sha256"]
    csv = client.get("/api/v1/datasets/all/versions/1/manifest?format=csv", headers=READ).text.splitlines()
    assert csv[0].startswith("item_id,filename") and len(csv) == 4
    assert client.get("/api/v1/datasets/all/versions/1/manifest?format=xml", headers=READ).status_code == 422


def test_filters_and_stats(client, batch, mkaudio):
    _make_corpus(client, batch, mkaudio)
    client.post("/api/v1/datasets", json={"name": "d"}, headers=WRITE)
    assert client.post("/api/v1/datasets/d/versions", json={"language": ["fr"]}, headers=WRITE).json()["item_count"] == 1
    assert client.post("/api/v1/datasets/d/versions", json={"min_duration_s": 7}, headers=WRITE).json()["item_count"] == 1
    assert client.post("/api/v1/datasets/d/versions", json={"min_quality_score": 101}, headers=WRITE).status_code == 422
    assert client.post("/api/v1/datasets/d/versions", json={"quality_tier": ["bogus"]}, headers=WRITE).status_code == 422
    empty = client.post("/api/v1/datasets/d/versions", json={"language": ["zz"]}, headers=WRITE).json()
    assert empty["item_count"] == 0
    s = client.post("/api/v1/datasets/d/versions", json={}, headers=WRITE).json()["version"]
    stats = client.get(f"/api/v1/datasets/d/versions/{s}/stats", headers=READ).json()
    assert stats["items"] == 3 and stats["by_language"] == {"en": 2, "fr": 1} and stats["hours"] > 0 and stats["duration_s"]["max"] >= 8


def test_throughput_and_overview(client, batch, mkaudio):
    _make_corpus(client, batch, mkaudio)
    t = client.get("/api/v1/stats/throughput?minutes=30", headers=READ).json()
    assert sum(p["items"] for p in t["series"]) == 3
    assert set(t["stages"]) == {"probe", "validate", "quality", "dedupe", "transcribe", "organize"}
    assert t["stages"]["probe"]["count"] == 3 and t["stages"]["quality"]["p95_ms"] > 0
    o = client.get("/api/v1/stats/overview", headers=READ).json()
    assert o["items"] == 3 and o["by_status"] == {"ready": 3} and o["hours_ready"] > 0
