# Architecture decision records

## ADR-1: Per-item leases instead of "pop from a queue and hope"
**Context.** Celery and Kafka deliver at-least-once, workers die, and the same item can be enqueued twice (event + sweeper).
**Decision.** A worker must win an atomic conditional `UPDATE` to own an item, and holds a time-limited lease renewed per stage.
**Why.** Correctness doesn't depend on the broker delivering exactly once or on workers shutting down cleanly. An expired lease is also the failure detector.
**Rejected.** Redis locks (a second system that can disagree with the database); `SELECT … FOR UPDATE SKIP LOCKED` (holds a transaction open for the whole pipeline).

## ADR-2: Checkpoints stored on the item
**Decision.** Each stage's output is committed in `checkpoints` as soon as it finishes; a retry runs only the stages without one.
**Why.** Stages differ hugely in cost (decode and fingerprint vs. one API call). Re-running everything because transcription timed out would waste the expensive work and multiply cost on every provider incident.
**Trade-off.** Stage outputs must be JSON-serialisable and stages idempotent. Worth it.

## ADR-3: "Rejected" is not "failed"
**Decision.** A corrupt, silent or duplicate file is a successful decision, recorded with a reason. `failed` is reserved for things a human or a retry must fix.
**Why.** Otherwise dashboards and alerts drown in expected rejections, and "retry all failures" would pointlessly re-run files that can never pass.

## ADR-4: Perceptual fingerprint for near-duplicates
**Decision.** A Haitsma–Kalker-style fingerprint (sign of energy differences across frequency bands and time) of the first 60 s, compared with bit-error rate.
**Why.** A hash changes when audio is re-encoded or resampled, which is exactly how duplicates arrive in real collections. The fingerprint stays within a few percent bit-error for those transforms and near 50% for unrelated audio.
**Trade-offs.** Candidate comparison is linear in same-duration items (an LSH/ANN index is the next step); only the first minute is compared; the 0.20 threshold is a default tuned on synthetic audio and must be validated on real data.

## ADR-5: Early exact-duplicate rejection
**Decision.** The upload path hashes the stream while reading. If a live item has the same hash, the new item is recorded as rejected and **its bytes are never stored**.
**Why.** At scale, duplicates are common; storing and processing them wastes the most money. The history still records that the upload happened.

## ADR-6: Kafka as the event backbone, with a direct-dispatch fallback
**Decision.** Uploads publish `audio.uploaded` (keyed by item id); a dispatcher consumer enqueues Celery tasks, committing offsets after enqueueing. If publishing fails, the API enqueues directly.
**Why.** The log decouples ingestion from processing and lets other systems subscribe (`processed`, `rejected`, `failed`) without touching the API. Item-id keys keep one item's events ordered. The fallback means Kafka is never on the critical path for accepting data.
**Honest note.** Celery already provides a queue; Kafka earns its place through replay, fan-out to other consumers and back-pressure isolation, not because the pipeline can't run without it (it does, with `KAFKA_BOOTSTRAP` empty).

## ADR-7: Two worker pools
**Decision.** `analyze` (processes, CPU/disk) and `transcribe` (threads, network) are separate queues and deployments.
**Why.** Different bottlenecks need different concurrency and scaling. A provider slowdown fills only the transcribe pool and doesn't stop decoding.

## ADR-8: Derive metrics from the database
**Decision.** `/metrics` aggregates `processing_events` and item counts at scrape time.
**Why.** One source of truth across a fleet of short-lived workers, with no push gateway or multiprocess files. Cost: a few aggregate queries per scrape (cached).

## ADR-9: Synchronous SQLAlchemy
**Decision.** Plain sync sessions with FastAPI `def` endpoints (run in a thread pool) and Celery workers.
**Why.** The heavy work is blocking anyway (FFmpeg, file I/O, boto3), Celery is synchronous, and one session style across API and workers is simpler to reason about. The only `async` endpoint is the raw upload stream, which hands off to a thread.

## ADR-10: Immutable dataset versions
**Decision.** Versions snapshot item ids and content hashes; ready items are never mutated.
**Why.** Reproducibility: "which exact files trained this model?" must have one answer forever. A checksummed manifest proves it.
