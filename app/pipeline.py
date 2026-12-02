"""The per-item processing pipeline: probe → validate → quality → dedupe → transcribe → organize.

Reliability model
* **Checkpoints.** Each stage's output is committed to `audio_items.checkpoints` as soon as it finishes. A retry or
  a different worker resumes at the first stage without a checkpoint, so a transcription outage never re-runs decoding.
* **Leases.** A worker claims an item with one atomic conditional UPDATE and holds a time-limited lease. Two workers can
  never process the same item at once, and a dead worker's lease simply expires.
* **Failure taxonomy.** Permanent problems (corrupt file, duplicate, unusable quality) end as `rejected`, which is a
  correct outcome, not an error. Transient problems (provider/network/storage) are retried with backoff, then end as
  `failed` and are visible and retryable through the API.
"""
import logging
import os
import tempfile
import time
from dataclasses import dataclass
from datetime import timedelta

from sqlalchemy import or_, select, update
from sqlalchemy.orm import Session

from . import audio
from .config import get_settings
from .db import session_scope
from .events import get_bus, make_event
from .models import AudioItem, ProcessingEvent, utcnow
from .providers import HeuristicMetadata, get_metadata_provider, get_transcriber
from .resilience import ProviderError
from .storage import get_store, sha256_file

log = logging.getLogger("audioforge.pipeline")

STAGES = ["probe", "validate", "quality", "dedupe", "transcribe", "organize"]
QUEUE_OF = {"probe": "analyze", "validate": "analyze", "quality": "analyze", "dedupe": "analyze", "transcribe": "transcribe", "organize": "transcribe"}


class Reject(Exception):
    def __init__(self, reason: str, detail: str = ""):
        super().__init__(f"{reason}: {detail}")
        self.reason, self.detail = reason, detail


class PermanentFailure(Exception):
    def __init__(self, kind: str, detail: str):
        super().__init__(detail)
        self.kind = kind


class RetryLater(Exception):
    def __init__(self, countdown: int, cause: str):
        super().__init__(cause)
        self.countdown = countdown


@dataclass
class Outcome:
    state: str  # done | rejected | failed | skipped | requeue
    queue: str | None = None


def duration_bucket(d: float) -> str:
    return "lt5s" if d < 5 else "5-15s" if d < 15 else "15-30s" if d < 30 else "30-60s" if d < 60 else "gt60s"


def rate_bucket(sr: int) -> str:
    return "8k" if sr <= 8000 else "16k" if sr <= 16000 else "24k" if sr <= 24000 else "44-48k" if sr <= 48000 else "hi"


# --------------------------------------------------------------------------- leases
def claim(db: Session, item_id: str, worker: str) -> AudioItem | None:
    now = utcnow()
    res = db.execute(
        update(AudioItem)
        .where(AudioItem.id == item_id, AudioItem.status.in_(("uploaded", "processing")),
               or_(AudioItem.locked_until.is_(None), AudioItem.locked_until < now))
        .values(status="processing", locked_by=worker, locked_until=now + timedelta(seconds=get_settings().lease_seconds))
        .execution_options(synchronize_session=False)
    )
    db.commit()
    if res.rowcount != 1:
        return None
    db.expire_all()
    return db.get(AudioItem, item_id)


def _renew(db: Session, item: AudioItem) -> None:
    item.locked_until = utcnow() + timedelta(seconds=get_settings().lease_seconds)


def _release(item: AudioItem) -> None:
    item.locked_by, item.locked_until = None, None


def _event(db: Session, item: AudioItem, stage: str, status: str, started: float, worker: str, error: str | None = None):
    db.add(ProcessingEvent(item_id=item.id, stage=stage, status=status, attempt=item.failures + 1,
                           duration_ms=round((time.perf_counter() - started) * 1000, 1), worker=worker, error=(error or None) and error[:500]))


# --------------------------------------------------------------------------- stage context
class Ctx:
    def __init__(self, db: Session, item: AudioItem, workdir: str):
        self.db, self.item, self.workdir, self._path = db, item, workdir, None
        self.store = get_store()

    @property
    def path(self) -> str:
        if self._path is None:
            if not self.item.storage_key:
                raise PermanentFailure("missing_object", "item has no stored object")
            dest = os.path.join(self.workdir, "audio" + os.path.splitext(self.item.filename)[1][:10])
            self.store.download(self.item.storage_key, dest)
            self._path = dest
        return self._path


# --------------------------------------------------------------------------- stages
def stage_probe(c: Ctx) -> dict:
    meta = audio.ffprobe(c.path)  # CorruptAudio -> reject
    if not c.item.sha256:  # presigned/imported objects: hash while we have the file
        c.item.sha256 = sha256_file(c.path)
    for k, v in meta.items():
        setattr(c.item, k, v)
    return meta


def stage_validate(c: Ctx) -> dict:
    s = get_settings()
    if (c.item.duration_s or 0) < s.min_duration_s:
        raise Reject("too_short", f"{c.item.duration_s}s < {s.min_duration_s}s")
    errors = audio.decode_errors(c.path, c.item.duration_s)
    if errors:
        raise Reject("corrupted", "; ".join(errors)[:200])
    c.item.duration_bucket, c.item.rate_bucket = duration_bucket(c.item.duration_s), rate_bucket(c.item.sample_rate or 0)
    return {"duration_bucket": c.item.duration_bucket, "rate_bucket": c.item.rate_bucket}


def stage_quality(c: Ctx) -> dict:
    q = audio.analyze_quality(c.path, c.item.sample_rate or 16000)
    for k, v in (("rms_db", q.rms_db), ("peak_db", q.peak_db), ("silence_ratio", q.silence_ratio), ("clipping_ratio", q.clipping_ratio),
                 ("snr_db", q.snr_db), ("quality_score", q.score), ("quality_tier", q.tier)):
        setattr(c.item, k, v)
    out = {"score": q.score, "tier": q.tier}
    if q.silence_ratio >= 0.98:
        raise Reject("silent", "no audible content")
    if q.score < get_settings().reject_quality_below:
        raise Reject("low_quality", f"score {q.score}")
    return out


def _earlier(a: AudioItem, b: AudioItem) -> bool:
    """Deterministic total order: when two items are 'the same', the earlier one is canonical."""
    ca, cb = a.created_at.replace(tzinfo=None), b.created_at.replace(tzinfo=None)
    return (ca, a.id) < (cb, b.id)


def _canonical_duplicate(db: Session, item: AudioItem, near: bool) -> tuple[AudioItem, float] | None:
    s = get_settings()
    if not near:
        cands = db.execute(select(AudioItem).where(AudioItem.sha256 == item.sha256, AudioItem.id != item.id,
                                                   AudioItem.status.in_(("ready", "uploaded", "processing")))).scalars().all()
        wins = [c for c in cands if c.status == "ready" or _earlier(c, item)]
        return (min(wins, key=lambda c: (c.created_at.replace(tzinfo=None), c.id)), 0.0) if wins else None
    lo, hi = (item.duration_s or 0) * 0.97, (item.duration_s or 0) * 1.03
    cands = db.execute(select(AudioItem).where(AudioItem.id != item.id, AudioItem.fingerprint.is_not(None), AudioItem.duration_s.between(lo, hi),
                                               AudioItem.status.in_(("ready", "processing")))).scalars().all()
    mine = audio.fp_from_bytes(item.fingerprint)
    best: tuple[AudioItem, float] | None = None
    for c in cands:
        if not (c.status == "ready" or _earlier(c, item)):
            continue  # a later in-flight twin will deduplicate itself against us
        d = audio.fp_distance(mine, audio.fp_from_bytes(c.fingerprint))
        if d <= s.near_dup_max_ber and (best is None or (c.created_at.replace(tzinfo=None), c.id) < (best[0].created_at.replace(tzinfo=None), best[0].id)):
            best = (c, d)
    return best


def stage_dedupe(c: Ctx) -> dict:
    exact = _canonical_duplicate(c.db, c.item, near=False)
    if exact:
        c.item.duplicate_of = exact[0].id
        raise Reject("duplicate_exact", f"same bytes as {exact[0].id}")
    c.item.fingerprint = audio.fp_to_bytes(audio.fingerprint(c.path, get_settings().fingerprint_seconds))
    c.db.commit()  # publish our fingerprint now so concurrent twins can see it
    near = _canonical_duplicate(c.db, c.item, near=True)
    if near:
        c.item.duplicate_of = near[0].id
        raise Reject("duplicate_near", f"{near[1]:.2f} bit-error-rate vs {near[0].id}")
    return {"fingerprint_bytes": len(c.item.fingerprint)}


def stage_transcribe(c: Ctx) -> dict:
    try:
        t = get_transcriber().transcribe(c.path, c.item.filename)
    except ProviderError as exc:
        if exc.retryable:
            raise
        raise PermanentFailure("provider_rejected", str(exc)) from exc
    c.item.transcript, c.item.language, c.item.language_confidence = t.text, (t.language or "und")[:8], t.confidence
    try:
        meta = get_metadata_provider().describe(t.text) if t.text else HeuristicMetadata().describe("")
    except ProviderError:
        meta = HeuristicMetadata().describe(t.text)  # tags are best-effort: degrade, don't fail the item
    c.item.summary, c.item.tags = meta.summary, meta.tags
    return {"language": c.item.language, "chars": len(t.text)}


def stage_organize(c: Ctx) -> dict:
    near = _canonical_duplicate(c.db, c.item, near=True) if c.item.fingerprint else None  # last-chance race check
    if near:
        c.item.duplicate_of = near[0].id
        raise Reject("duplicate_near", f"late match vs {near[0].id}")
    lang = c.item.language if c.item.language and c.item.language != "und" else "unknown"
    c.item.partition = f"language={lang}/rate={c.item.rate_bucket}/duration={c.item.duration_bucket}/quality={c.item.quality_tier}"
    return {"partition": c.item.partition}


STAGE_FN = {"probe": stage_probe, "validate": stage_validate, "quality": stage_quality, "dedupe": stage_dedupe,
            "transcribe": stage_transcribe, "organize": stage_organize}


# --------------------------------------------------------------------------- runner
def _publish(event_type: str, item: AudioItem, **data) -> None:
    try:
        get_bus().publish(make_event(event_type, item.id, batch_id=item.batch_id, **data))
    except Exception:  # noqa: BLE001 - notifications are best effort
        log.warning("could not publish %s for %s", event_type, item.id)


def _is_transient(exc: Exception) -> bool:
    if isinstance(exc, ProviderError):
        return exc.retryable
    try:
        from botocore.exceptions import BotoCoreError, ClientError

        if isinstance(exc, (BotoCoreError, ClientError)):
            return True
    except ImportError:  # pragma: no cover
        pass
    return isinstance(exc, (OSError, TimeoutError, ConnectionError))


def process(item_id: str, queue: str, worker: str = "local") -> Outcome:
    s = get_settings()
    with session_scope() as db:
        item = claim(db, item_id, worker)
        if item is None:
            return Outcome("skipped")  # someone else owns it, or it is already finished
        pending = [st for st in STAGES if st not in item.checkpoints]
        if pending and QUEUE_OF[pending[0]] != queue:
            _release(item)
            return Outcome("requeue", QUEUE_OF[pending[0]])

        with tempfile.TemporaryDirectory(prefix="af-") as workdir:
            ctx = Ctx(db, item, workdir)
            for stage in pending:
                if QUEUE_OF[stage] != queue:
                    _release(item)
                    return Outcome("requeue", QUEUE_OF[stage])
                started = time.perf_counter()
                _renew(db, item)
                try:
                    out = STAGE_FN[stage](ctx)
                except (Reject, audio.CorruptAudio) as exc:
                    reason = exc.reason if isinstance(exc, Reject) else "corrupted"
                    item.status, item.reject_reason, item.last_error = "rejected", reason, str(exc)[:500]
                    _release(item)
                    _event(db, item, stage, "rejected", started, worker, str(exc))
                    db.commit()
                    _publish("audio.rejected", item, reason=reason, stage=stage)
                    return Outcome("rejected")
                except PermanentFailure as exc:
                    return _fail(db, item, stage, started, worker, exc.kind, str(exc))
                except Exception as exc:  # noqa: BLE001 - classified: transient (retry) vs unexpected
                    transient = _is_transient(exc)
                    item.failures += 1
                    item.last_error = f"{stage}: {exc!r}"[:500]
                    limit = s.max_failures if transient else 2
                    _event(db, item, stage, "failed", started, worker, repr(exc))
                    if item.failures >= limit:
                        return _fail(db, item, stage, started, worker, "transient_exhausted" if transient else "unexpected", repr(exc), event=False)
                    _release(item)
                    db.commit()
                    raise RetryLater(min(300, 5 * 2 ** item.failures), repr(exc)) from exc
                item.checkpoints = {**item.checkpoints, stage: out}  # reassign: JSON column change detection
                _event(db, item, stage, "succeeded", started, worker)
                db.commit()  # checkpoint is durable before the next stage starts

            item.status, item.reject_reason, item.failure_kind, item.last_error = "ready", None, None, None
            _release(item)
            db.commit()
            _publish("audio.processed", item, partition=item.partition, language=item.language)
            return Outcome("done")


def _fail(db: Session, item: AudioItem, stage: str, started: float, worker: str, kind: str, detail: str, event: bool = True) -> Outcome:
    item.status, item.failure_kind, item.last_error = "failed", kind, detail[:500]
    _release(item)
    if event:
        _event(db, item, stage, "failed", started, worker, detail)
    db.commit()
    _publish("audio.failed", item, kind=kind, stage=stage)
    return Outcome("failed")
