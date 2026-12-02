"""SQLAlchemy models.

AudioItem is the unit of work. Its `checkpoints` column stores each finished pipeline stage's output,
so a retry or a crashed worker resumes after the last completed stage instead of starting over.
"""
import uuid
from datetime import datetime, timezone

from sqlalchemy import JSON, DateTime, Float, ForeignKey, Index, Integer, LargeBinary, String, Text, UniqueConstraint
from sqlalchemy.orm import Mapped, mapped_column, relationship

from .db import Base


def utcnow() -> datetime:
    return datetime.now(timezone.utc)


def uid() -> str:
    return uuid.uuid4().hex


class Batch(Base):
    __tablename__ = "batches"
    id: Mapped[str] = mapped_column(String(32), primary_key=True, default=uid)
    name: Mapped[str] = mapped_column(String(200))
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utcnow)
    items: Mapped[list["AudioItem"]] = relationship(back_populates="batch")


class Upload(Base):
    """A resumable S3 multipart upload. The remote part list is the checkpoint."""
    __tablename__ = "uploads"
    id: Mapped[str] = mapped_column(String(32), primary_key=True, default=uid)
    batch_id: Mapped[str] = mapped_column(ForeignKey("batches.id"), index=True)
    filename: Mapped[str] = mapped_column(String(300))
    size_bytes: Mapped[int] = mapped_column(Integer)
    content_type: Mapped[str] = mapped_column(String(100), default="application/octet-stream")
    storage_key: Mapped[str] = mapped_column(String(500))
    s3_upload_id: Mapped[str] = mapped_column(String(300))
    part_size: Mapped[int] = mapped_column(Integer)
    status: Mapped[str] = mapped_column(String(16), default="initiated")  # initiated | completed | aborted
    item_id: Mapped[str | None] = mapped_column(String(32), nullable=True)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utcnow)


class AudioItem(Base):
    __tablename__ = "audio_items"
    id: Mapped[str] = mapped_column(String(32), primary_key=True, default=uid)
    batch_id: Mapped[str] = mapped_column(ForeignKey("batches.id"), index=True)
    filename: Mapped[str] = mapped_column(String(300))
    storage_key: Mapped[str | None] = mapped_column(String(500), nullable=True)
    size_bytes: Mapped[int] = mapped_column(Integer, default=0)
    sha256: Mapped[str | None] = mapped_column(String(64), nullable=True, index=True)

    # uploaded -> processing -> ready | rejected | failed
    status: Mapped[str] = mapped_column(String(16), default="uploaded", index=True)
    reject_reason: Mapped[str | None] = mapped_column(String(32), nullable=True)
    failure_kind: Mapped[str | None] = mapped_column(String(32), nullable=True)
    last_error: Mapped[str | None] = mapped_column(Text, nullable=True)
    failures: Mapped[int] = mapped_column(Integer, default=0)
    duplicate_of: Mapped[str | None] = mapped_column(String(32), nullable=True)
    checkpoints: Mapped[dict] = mapped_column(JSON, default=dict)
    locked_by: Mapped[str | None] = mapped_column(String(64), nullable=True)
    locked_until: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)

    # extracted metadata
    format: Mapped[str | None] = mapped_column(String(40), nullable=True)
    codec: Mapped[str | None] = mapped_column(String(40), nullable=True)
    duration_s: Mapped[float | None] = mapped_column(Float, nullable=True, index=True)
    sample_rate: Mapped[int | None] = mapped_column(Integer, nullable=True)
    channels: Mapped[int | None] = mapped_column(Integer, nullable=True)
    bit_rate: Mapped[int | None] = mapped_column(Integer, nullable=True)

    # quality
    rms_db: Mapped[float | None] = mapped_column(Float, nullable=True)
    peak_db: Mapped[float | None] = mapped_column(Float, nullable=True)
    silence_ratio: Mapped[float | None] = mapped_column(Float, nullable=True)
    clipping_ratio: Mapped[float | None] = mapped_column(Float, nullable=True)
    snr_db: Mapped[float | None] = mapped_column(Float, nullable=True)
    quality_score: Mapped[int | None] = mapped_column(Integer, nullable=True)
    quality_tier: Mapped[str | None] = mapped_column(String(8), nullable=True, index=True)
    fingerprint: Mapped[bytes | None] = mapped_column(LargeBinary, nullable=True)

    # AI-generated
    transcript: Mapped[str | None] = mapped_column(Text, nullable=True)
    language: Mapped[str | None] = mapped_column(String(8), nullable=True, index=True)
    language_confidence: Mapped[float | None] = mapped_column(Float, nullable=True)
    summary: Mapped[str | None] = mapped_column(Text, nullable=True)
    tags: Mapped[list | None] = mapped_column(JSON, nullable=True)

    # organisation
    duration_bucket: Mapped[str | None] = mapped_column(String(12), nullable=True, index=True)
    rate_bucket: Mapped[str | None] = mapped_column(String(12), nullable=True, index=True)
    partition: Mapped[str | None] = mapped_column(String(120), nullable=True)

    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utcnow, index=True)
    updated_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utcnow, onupdate=utcnow)

    batch: Mapped[Batch] = relationship(back_populates="items")
    events: Mapped[list["ProcessingEvent"]] = relationship(back_populates="item", order_by="ProcessingEvent.created_at")
    __table_args__ = (Index("ix_items_status_lease", "status", "locked_until"),)


class ProcessingEvent(Base):
    """Append-only processing history: one row per stage attempt."""
    __tablename__ = "processing_events"
    id: Mapped[str] = mapped_column(String(32), primary_key=True, default=uid)
    item_id: Mapped[str] = mapped_column(ForeignKey("audio_items.id"), index=True)
    stage: Mapped[str] = mapped_column(String(24))
    status: Mapped[str] = mapped_column(String(12))  # succeeded | failed | skipped | rejected
    attempt: Mapped[int] = mapped_column(Integer, default=0)
    duration_ms: Mapped[float] = mapped_column(Float, default=0.0)
    error: Mapped[str | None] = mapped_column(Text, nullable=True)
    worker: Mapped[str | None] = mapped_column(String(64), nullable=True)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utcnow, index=True)
    item: Mapped[AudioItem] = relationship(back_populates="events")


class ImportJob(Base):
    """Bulk import of an existing object-storage prefix. `cursor` is the checkpoint."""
    __tablename__ = "import_jobs"
    id: Mapped[str] = mapped_column(String(32), primary_key=True, default=uid)
    batch_id: Mapped[str] = mapped_column(ForeignKey("batches.id"), index=True)
    prefix: Mapped[str] = mapped_column(String(500))
    status: Mapped[str] = mapped_column(String(16), default="running")  # running | completed | failed
    cursor: Mapped[str | None] = mapped_column(String(1000), nullable=True)
    listed: Mapped[int] = mapped_column(Integer, default=0)
    created_items: Mapped[int] = mapped_column(Integer, default=0)
    error: Mapped[str | None] = mapped_column(Text, nullable=True)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utcnow)


class Dataset(Base):
    __tablename__ = "datasets"
    id: Mapped[str] = mapped_column(String(32), primary_key=True, default=uid)
    name: Mapped[str] = mapped_column(String(120), unique=True)
    description: Mapped[str] = mapped_column(String(500), default="")
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utcnow)
    versions: Mapped[list["DatasetVersion"]] = relationship(back_populates="dataset", order_by="DatasetVersion.version")


class DatasetVersion(Base):
    """Immutable snapshot of items matching `filters` at creation time."""
    __tablename__ = "dataset_versions"
    id: Mapped[str] = mapped_column(String(32), primary_key=True, default=uid)
    dataset_id: Mapped[str] = mapped_column(ForeignKey("datasets.id"), index=True)
    version: Mapped[int] = mapped_column(Integer)
    filters: Mapped[dict] = mapped_column(JSON, default=dict)
    item_count: Mapped[int] = mapped_column(Integer, default=0)
    total_duration_s: Mapped[float] = mapped_column(Float, default=0.0)
    manifest_key: Mapped[str | None] = mapped_column(String(500), nullable=True)
    manifest_sha256: Mapped[str | None] = mapped_column(String(64), nullable=True)
    created_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), default=utcnow)
    dataset: Mapped[Dataset] = relationship(back_populates="versions")
    __table_args__ = (UniqueConstraint("dataset_id", "version"),)


class DatasetVersionItem(Base):
    __tablename__ = "dataset_version_items"
    version_id: Mapped[str] = mapped_column(ForeignKey("dataset_versions.id"), primary_key=True)
    item_id: Mapped[str] = mapped_column(ForeignKey("audio_items.id"), primary_key=True)
    sha256: Mapped[str] = mapped_column(String(64))  # content hash frozen at snapshot time
