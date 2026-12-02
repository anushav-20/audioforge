"""Object storage: S3 in production (multipart + presigned URLs), a local directory in development."""
from __future__ import annotations

import hashlib
import os
import shutil
from pathlib import Path
from typing import BinaryIO, Protocol

from .config import get_settings


class NotSupported(Exception):
    pass


class ObjectStore(Protocol):
    def put_stream(self, key: str, fileobj: BinaryIO, content_type: str = ...) -> None: ...
    def download(self, key: str, dest: str) -> None: ...
    def size(self, key: str) -> int | None: ...
    def delete(self, key: str) -> None: ...
    def list(self, prefix: str, token: str | None, limit: int) -> tuple[list[tuple[str, int]], str | None]: ...
    def presigned_get(self, key: str, expires: int = 300) -> str | None: ...
    def create_multipart(self, key: str, content_type: str) -> str: ...
    def presign_part(self, key: str, upload_id: str, part_number: int, expires: int = 3600) -> str: ...
    def list_parts(self, key: str, upload_id: str) -> list[dict]: ...
    def complete_multipart(self, key: str, upload_id: str, parts: list[dict]) -> None: ...
    def abort_multipart(self, key: str, upload_id: str) -> None: ...


class LocalStore:
    def __init__(self, root: str):
        self.root = Path(root)

    def _p(self, key: str) -> Path:
        p = (self.root / key).resolve()
        if not str(p).startswith(str(self.root.resolve())):  # path traversal guard
            raise ValueError("invalid key")
        return p

    def put_stream(self, key, fileobj, content_type="application/octet-stream"):
        p = self._p(key)
        p.parent.mkdir(parents=True, exist_ok=True)
        tmp = p.with_suffix(p.suffix + ".part")
        with open(tmp, "wb") as out:
            shutil.copyfileobj(fileobj, out, 1024 * 1024)
        os.replace(tmp, p)  # atomic: readers never see a half-written object

    def download(self, key, dest):
        shutil.copyfile(self._p(key), dest)

    def size(self, key):
        p = self._p(key)
        return p.stat().st_size if p.exists() else None

    def delete(self, key):
        self._p(key).unlink(missing_ok=True)

    def list(self, prefix, token, limit):
        base = self.root.resolve()
        keys = sorted(str(p.relative_to(base)) for p in base.rglob("*") if p.is_file() and not p.name.endswith(".part"))
        keys = [k for k in keys if k.startswith(prefix) and (token is None or k > token)]
        page = keys[:limit]
        return [(k, self._p(k).stat().st_size) for k in page], (page[-1] if len(keys) > limit else None)

    def presigned_get(self, key, expires=300):
        return None

    def create_multipart(self, *a, **k): raise NotSupported("multipart uploads need S3; use the streaming endpoint locally")
    presign_part = list_parts = complete_multipart = abort_multipart = create_multipart


class S3Store:
    def __init__(self, bucket: str):
        import boto3

        s = get_settings()
        kw = {"region_name": s.s3_region}
        if s.s3_endpoint_url:
            kw["endpoint_url"] = s.s3_endpoint_url
        self.bucket, self.c = bucket, boto3.client("s3", **kw)

    def put_stream(self, key, fileobj, content_type="application/octet-stream"):
        from boto3.s3.transfer import TransferConfig

        self.c.upload_fileobj(fileobj, self.bucket, key, ExtraArgs={"ContentType": content_type, "ServerSideEncryption": "AES256"},
                              Config=TransferConfig(multipart_threshold=64 * 1024 * 1024, multipart_chunksize=16 * 1024 * 1024))

    def download(self, key, dest):
        self.c.download_file(self.bucket, key, dest)

    def size(self, key):
        try:
            return self.c.head_object(Bucket=self.bucket, Key=key)["ContentLength"]
        except self.c.exceptions.ClientError:
            return None

    def delete(self, key):
        self.c.delete_object(Bucket=self.bucket, Key=key)

    def list(self, prefix, token, limit):
        kw = {"Bucket": self.bucket, "Prefix": prefix, "MaxKeys": limit}
        if token:
            kw["ContinuationToken"] = token
        r = self.c.list_objects_v2(**kw)
        return [(o["Key"], o["Size"]) for o in r.get("Contents", [])], r.get("NextContinuationToken")

    def presigned_get(self, key, expires=300):
        return self.c.generate_presigned_url("get_object", Params={"Bucket": self.bucket, "Key": key}, ExpiresIn=expires)

    def create_multipart(self, key, content_type):
        return self.c.create_multipart_upload(Bucket=self.bucket, Key=key, ContentType=content_type, ServerSideEncryption="AES256")["UploadId"]

    def presign_part(self, key, upload_id, part_number, expires=3600):
        return self.c.generate_presigned_url("upload_part", Params={"Bucket": self.bucket, "Key": key, "UploadId": upload_id, "PartNumber": part_number}, ExpiresIn=expires)

    def list_parts(self, key, upload_id):
        parts, marker = [], 0
        while True:
            r = self.c.list_parts(Bucket=self.bucket, Key=key, UploadId=upload_id, PartNumberMarker=marker)
            parts += [{"part_number": p["PartNumber"], "etag": p["ETag"], "size": p["Size"]} for p in r.get("Parts", [])]
            if not r.get("IsTruncated"):
                return parts
            marker = r["NextPartNumberMarker"]

    def complete_multipart(self, key, upload_id, parts):
        self.c.complete_multipart_upload(Bucket=self.bucket, Key=key, UploadId=upload_id,
                                         MultipartUpload={"Parts": [{"PartNumber": p["part_number"], "ETag": p["etag"]} for p in sorted(parts, key=lambda x: x["part_number"])]})

    def abort_multipart(self, key, upload_id):
        self.c.abort_multipart_upload(Bucket=self.bucket, Key=key, UploadId=upload_id)


def get_store() -> ObjectStore:
    s = get_settings()
    return S3Store(s.s3_bucket) if s.s3_bucket else LocalStore(s.local_storage_dir)


def sha256_file(path: str) -> str:
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(1024 * 1024), b""):
            h.update(chunk)
    return h.hexdigest()
