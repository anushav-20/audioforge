from datetime import datetime
from typing import Literal

from pydantic import BaseModel, ConfigDict, Field


class ORM(BaseModel):
    model_config = ConfigDict(from_attributes=True)


class BatchIn(BaseModel):
    name: str = Field(min_length=1, max_length=200)


class BatchOut(ORM):
    id: str
    name: str
    created_at: datetime


class EventOut(ORM):
    stage: str
    status: str
    attempt: int
    duration_ms: float
    error: str | None
    worker: str | None
    created_at: datetime


class ItemOut(ORM):
    id: str
    batch_id: str
    filename: str
    size_bytes: int
    sha256: str | None
    status: str
    reject_reason: str | None
    failure_kind: str | None
    last_error: str | None
    failures: int
    duplicate_of: str | None
    format: str | None
    codec: str | None
    duration_s: float | None
    sample_rate: int | None
    channels: int | None
    bit_rate: int | None
    rms_db: float | None
    peak_db: float | None
    silence_ratio: float | None
    clipping_ratio: float | None
    snr_db: float | None
    quality_score: int | None
    quality_tier: str | None
    transcript: str | None
    language: str | None
    language_confidence: float | None
    summary: str | None
    tags: list[str] | None
    duration_bucket: str | None
    rate_bucket: str | None
    partition: str | None
    created_at: datetime
    updated_at: datetime


class ItemDetail(ItemOut):
    checkpoints: dict
    events: list[EventOut]


class UploadInit(BaseModel):
    filename: str = Field(min_length=1, max_length=300)
    size_bytes: int = Field(gt=0)
    content_type: str = "application/octet-stream"


class PartIn(BaseModel):
    part_number: int = Field(ge=1, le=10_000)
    etag: str


class UploadComplete(BaseModel):
    parts: list[PartIn] | None = None


class ImportIn(BaseModel):
    prefix: str = Field(min_length=1, max_length=500)


class RetryIn(BaseModel):
    kind: str | None = None
    batch_id: str | None = None
    limit: int = Field(default=1000, ge=1, le=10_000)


class DatasetIn(BaseModel):
    name: str = Field(min_length=1, max_length=120, pattern=r"^[A-Za-z0-9._-]+$")
    description: str = Field(default="", max_length=500)


class VersionFilters(BaseModel):
    language: list[str] | None = None
    quality_tier: list[Literal["high", "medium", "low"]] | None = None
    duration_bucket: list[str] | None = None
    rate_bucket: list[str] | None = None
    batch_id: list[str] | None = None
    min_duration_s: float | None = Field(default=None, ge=0)
    max_duration_s: float | None = Field(default=None, ge=0)
    min_quality_score: int | None = Field(default=None, ge=0, le=100)
