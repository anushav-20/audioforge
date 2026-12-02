import os
import tempfile

_TMP = tempfile.mkdtemp(prefix="af-tests-")
os.environ.update({"ENV": "test", "CELERY_EAGER": "true", "LOCAL_STORAGE_DIR": os.path.join(_TMP, "store"), "ELEVENLABS_API_KEY": "",
                   "OPENAI_API_KEY": "", "KAFKA_BOOTSTRAP": "", "S3_BUCKET": "", "API_KEYS": "admin-key:admin,write-key:write,read-key:read"})

import pytest  # noqa: E402
from fastapi.testclient import TestClient  # noqa: E402

from app import events, resilience  # noqa: E402
from app.config import get_settings  # noqa: E402
from app.db import init_engine  # noqa: E402
from app.main import create_app  # noqa: E402
from app.synth import speechlike, transcode, write_wav  # noqa: E402

ADMIN = {"X-API-Key": "admin-key"}
WRITE = {"X-API-Key": "write-key"}
READ = {"X-API-Key": "read-key"}


@pytest.fixture
def client(tmp_path, monkeypatch):
    init_engine(f"sqlite:///{tmp_path / 'test.db'}")
    monkeypatch.setattr(get_settings(), "local_storage_dir", str(tmp_path / "store"))
    events.set_bus(events.MemoryBus())
    resilience.reset_breakers()
    with TestClient(create_app()) as c:
        yield c


@pytest.fixture
def batch(client):
    r = client.post("/api/v1/batches", json={"name": "test batch"}, headers=WRITE)
    assert r.status_code == 201, r.text
    return r.json()["id"]


@pytest.fixture
def mkaudio(tmp_path):
    """Factory for synthetic audio files."""
    def make(name="clip.wav", seconds=6.0, seed=1, sr=16_000, **kw):
        return write_wav(tmp_path / name, speechlike(seconds, sr, seed, **kw), sr)
    make.transcode = lambda src, dst, *a: transcode(src, tmp_path / dst, *a)  # type: ignore[attr-defined]
    make.dir = tmp_path  # type: ignore[attr-defined]
    return make


def upload(client, batch_id, *paths, headers=WRITE):
    files = [("files", (p.name, open(p, "rb"), "audio/wav")) for p in paths]
    try:
        r = client.post(f"/api/v1/batches/{batch_id}/files", files=files, headers=headers)
    finally:
        for _, (_, fh, _) in files:
            fh.close()
    assert r.status_code == 202, r.text
    return r.json()["results"]


def item(client, item_id):
    return client.get(f"/api/v1/items/{item_id}", headers=READ).json()
