"""Resumable multipart uploads and checkpointed prefix imports against S3 (moto)."""

import boto3
import pytest
from moto import mock_aws

from conftest import READ, WRITE, item
from app import ingest, storage
from app.config import get_settings
from app.db import session_scope
from app.models import ImportJob

BUCKET = "af-test"


@pytest.fixture
def s3(monkeypatch):
    with mock_aws():
        boto3.client("s3", region_name="us-east-1").create_bucket(Bucket=BUCKET)
        monkeypatch.setattr(get_settings(), "s3_bucket", BUCKET)
        monkeypatch.setattr(get_settings(), "multipart_part_size", 5 * 1024 * 1024)  # S3's minimum
        yield boto3.client("s3", region_name="us-east-1")


def _big_wav(mkaudio):
    return mkaudio("big_lang-de.wav", 175, seed=5)          # ~5.6 MB -> two parts


def test_multipart_upload_can_resume_after_an_interruption(client, batch, mkaudio, s3):
    data = _big_wav(mkaudio).read_bytes()
    ps = 5 * 1024 * 1024
    assert len(data) > ps
    init = client.post(f"/api/v1/batches/{batch}/uploads", json={"filename": "big_lang-de.wav", "size_bytes": len(data)}, headers=WRITE)
    assert init.status_code == 201, init.text
    up = init.json()
    assert up["part_count"] == 2 and up["parts"][0]["url"].startswith("https://") and "partNumber=1" in up["parts"][0]["url"]

    # the client uploads part 1 straight to S3, then "crashes"
    from app.models import Upload
    with session_scope() as db:
        row = db.get(Upload, up["upload_id"])
        key, uid = row.storage_key, row.s3_upload_id
    s3.upload_part(Bucket=BUCKET, Key=key, UploadId=uid, PartNumber=1, Body=data[:ps])

    status = client.get(f"/api/v1/uploads/{up['upload_id']}", headers=READ).json()
    assert status["uploaded_parts"] == [1] and status["missing"] == [2]             # the checkpoint
    assert client.post(f"/api/v1/uploads/{up['upload_id']}/complete", json={}, headers=WRITE).status_code == 409   # can't finish yet

    s3.upload_part(Bucket=BUCKET, Key=key, UploadId=uid, PartNumber=2, Body=data[ps:])   # resume: only the missing part
    done = client.post(f"/api/v1/uploads/{up['upload_id']}/complete", json={}, headers=WRITE)
    assert done.status_code == 202
    again = client.post(f"/api/v1/uploads/{up['upload_id']}/complete", json={}, headers=WRITE).json()
    assert again["item_id"] == done.json()["item_id"]                                # idempotent

    it = item(client, done.json()["item_id"])
    assert it["status"] == "ready" and it["language"] == "de" and it["size_bytes"] == len(data)
    assert it["sha256"]                                                              # hashed by the worker for client-direct uploads
    assert s3.head_object(Bucket=BUCKET, Key=key)["ContentLength"] == len(data)
    url = client.get(f"/api/v1/items/{it['id']}/download", headers=READ).json()["url"]
    assert "X-Amz-Signature" in url or "Signature" in url


def test_abort_and_limits(client, batch, s3):
    r = client.post(f"/api/v1/batches/{batch}/uploads", json={"filename": "x.wav", "size_bytes": 6 * 1024 * 1024}, headers=WRITE).json()
    assert client.delete(f"/api/v1/uploads/{r['upload_id']}", headers=WRITE).status_code == 204
    assert client.get(f"/api/v1/uploads/{r['upload_id']}", headers=READ).json()["status"] == "aborted"
    big = get_settings().max_upload_bytes + 1
    assert client.post(f"/api/v1/batches/{batch}/uploads", json={"filename": "x.wav", "size_bytes": big}, headers=WRITE).status_code == 413


def test_local_storage_rejects_multipart_clearly(client, batch):
    r = client.post(f"/api/v1/batches/{batch}/uploads", json={"filename": "x.wav", "size_bytes": 1000}, headers=WRITE)
    assert r.status_code == 501 and r.json()["error"]["code"] == "not_supported"


def _put_objects(s3, mkaudio, n):
    for i in range(n):
        s3.put_object(Bucket=BUCKET, Key=f"incoming/2026/clip{i:02d}_lang-en.wav", Body=mkaudio(f"s{i}.wav", 5, seed=100 + i).read_bytes())
    s3.put_object(Bucket=BUCKET, Key="incoming/2026/readme.txt", Body=b"not audio")


def test_prefix_import_resumes_from_its_checkpoint(client, batch, mkaudio, s3, monkeypatch):
    _put_objects(s3, mkaudio, 5)
    with session_scope() as db:
        job = ImportJob(batch_id=batch, prefix="incoming/")
        db.add(job)
        db.flush()
        job_id = job.id

    real_list = storage.S3Store.list
    calls = {"n": 0}

    def crashing_list(self, prefix, token, limit):
        calls["n"] += 1
        if calls["n"] == 2:
            raise ConnectionError("worker died mid-import")
        return real_list(self, prefix, token, limit)

    monkeypatch.setattr(storage.S3Store, "list", crashing_list)
    with pytest.raises(ConnectionError):
        ingest.run_import(job_id, page_size=2)
    with session_scope() as db:
        j = db.get(ImportJob, job_id)
        assert j.status == "running" and j.cursor and j.created_items == 2                # page 1 is safe

    monkeypatch.setattr(storage.S3Store, "list", real_list)
    assert ingest.run_import(job_id, page_size=2)["status"] == "completed"                # resumes, doesn't start over
    with session_scope() as db:
        j = db.get(ImportJob, job_id)
        assert j.created_items == 5 and j.listed == 6                                      # 5 audio + readme.txt skipped
    r = client.get(f"/api/v1/batches/{batch}", headers=READ).json()["progress"]
    assert r["total"] == 5 and r["by_status"] == {"ready": 5}
    assert ingest.run_import(job_id)["status"] == "completed"                               # re-running creates nothing new
    assert client.get(f"/api/v1/batches/{batch}", headers=READ).json()["progress"]["total"] == 5


def test_import_endpoint_end_to_end(client, batch, mkaudio, s3):
    _put_objects(s3, mkaudio, 3)
    r = client.post(f"/api/v1/batches/{batch}/imports", json={"prefix": "incoming/"}, headers=WRITE)
    assert r.status_code == 202
    st = client.get(f"/api/v1/imports/{r.json()['import_id']}", headers=READ).json()
    assert st["status"] == "completed" and st["created_items"] == 3
    assert client.get("/api/v1/stats/overview", headers=READ).json()["by_status"] == {"ready": 3}
    assert client.get("/api/v1/imports/nope", headers=READ).status_code == 404
