# Architecture

## 1. System overview

```
Client ──bulk / stream──► FastAPI ──► S3 (raw/…)            ──► PostgreSQL (items, history, versions)
   │                         │  └─ event: audio.uploaded ──► Kafka ──► dispatcher ──► Celery (Redis)
   └─ presigned multipart ──────────────► S3                                         ├─ analyze pool    (FFmpeg, NumPy)
                                                                                      └─ transcribe pool (ElevenLabs, OpenAI)
Prometheus ◄── /metrics (derived from the processing history) ──► Grafana
```

The API is stateless and does only cheap work (hash, validate, store, record, publish). Everything expensive is done by
workers, which can be added or lost at any time without changing correctness.

## 2. The pipeline

| # | Stage        | Pool       | Does                                                                          | Can end the item as                      |
| - | ------------ | ---------- | ----------------------------------------------------------------------------- | ---------------------------------------- |
| 1 | `probe`      | analyze    | Download, FFprobe metadata, hash if not yet known                             | `rejected: corrupted`                    |
| 2 | `validate`   | analyze    | Minimum duration; full decode with error detection; decoded-vs-declared length | `rejected: too_short / corrupted`        |
| 3 | `quality`    | analyze    | Streamed RMS, peak, clipping, silence, SNR → score and tier                    | `rejected: silent / low_quality`         |
| 4 | `dedupe`     | analyze    | Exact (SHA-256) then near (fingerprint) duplicate check                        | `rejected: duplicate_exact / near`       |
| 5 | `transcribe` | transcribe | Speech-to-text, language, summary and tags                                     | `failed` (retries exhausted / rejected by provider) |
| 6 | `organize`   | transcribe | Last-chance duplicate re-check; partition path; mark `ready`                   | `rejected: duplicate_near`               |

Stages are ordered cheapest-first so that bad data is discarded before expensive work is spent on it.

### Outcomes

* **Success:** the stage returns a dict, stored under `checkpoints[stage]` and committed immediately.
* **`Reject(reason)`:** the file is correctly excluded from the dataset. Status `rejected`, reason recorded, event `audio.rejected`. Never retried.
* **Retryable error** (provider 429/5xx/timeout, open circuit, storage or network error): `failures += 1`, lease released, retry after `5·2^n` seconds (max 300). After `MAX_FAILURES` (5) the item is `failed` with kind `transient_exhausted`.
* **`PermanentFailure`** (provider 4xx, missing object): `failed` immediately, not retried.
* **Unexpected exception** (a bug): retried once more, then `failed` with kind `unexpected` so it surfaces quickly.

## 3. Concurrency control

**Leases.** `claim()` runs one conditional `UPDATE … SET status='processing', locked_by, locked_until WHERE id=? AND status IN ('uploaded','processing') AND (locked_until IS NULL OR locked_until < now)`. Exactly one caller sees `rowcount == 1`. The lease (default 300 s) is renewed before each stage. If a worker dies, its lease expires and the next claim succeeds; the new worker reads `checkpoints` and continues.

**Hand-off between pools.** When the next stage belongs to the other pool, the worker releases the lease and the task enqueues a new task on the other queue. Both pools share one task, `process_item(item_id, queue)`.

**Duplicate delivery.** Kafka and Celery are at-least-once. A second delivery for a finished item finds nothing claimable and returns `skipped`.

**Duplicates racing each other.** Two near-identical files processed simultaneously must not both survive. The rule is a deterministic total order, `(created_at, id)`: of two matching items the earlier is canonical. Each item commits its fingerprint *before* comparing, only defers to *earlier* items, and `organize` repeats the check just before marking `ready`. A threaded test confirms exactly one survivor.

## 4. Recovery

| Failure                                        | Recovery                                                                                     |
| ---------------------------------------------- | -------------------------------------------------------------------------------------------- |
| Worker killed mid-item                         | Lease expires → redelivery (`acks_late`) or sweeper → resume from checkpoints                |
| Provider outage                                | Backoff retries + circuit breaker; after the cap, `failed`; `POST /jobs/retry-failed` later  |
| Kafka unavailable at upload                    | API dispatches straight to Celery; ingestion never blocks                                     |
| Event or task lost                             | Beat-scheduled sweeper re-dispatches `uploaded`/`processing` items with no live lease         |
| Client drops mid multipart upload              | `GET /uploads/{id}` lists missing parts; re-send only those                                  |
| Prefix import crashes                          | Cursor (S3 continuation token) is committed per page; the task retries and resumes there      |
| Duplicate completion calls / duplicate imports | Idempotent: same item returned, no new items                                                 |

## 5. Dataset versioning

`create_version(filters)` selects `ready` items, writes `dataset_version_items(item_id, sha256)` and a sorted JSONL manifest to S3, and records the manifest's SHA-256. Ready items are never modified or deleted by the API, so a version is reproducible. `diff` compares item-id sets between versions. Manifests are streamed in pages of 1000.

## 6. Metrics without a push gateway

Workers are ephemeral and numerous. Per-process Prometheus counters would need multiprocess files or a push gateway. Every stage attempt is already recorded in `processing_events`, so a custom collector aggregates it at scrape time (5 s cache): counts by stage/status, summed durations, items by status, rejections by reason, failures by kind, ready audio seconds and backlog. Trade-off: scrape cost grows with the history table, so at very large scale the events should be rolled up or partitioned (see README).

## 7. Storage layout

```
raw/{batch_id}/{item_id}/{filename}          original audio (server-generated key)
manifests/{dataset}/v{n}.jsonl               dataset version manifests
```
