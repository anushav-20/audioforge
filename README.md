# AudioForge — Large-Scale Audio Dataset Processing Pipeline

[![CI](https://github.com/anushav-20/audioforge/actions/workflows/ci.yml/badge.svg)](https://github.com/anushav-20/audioforge/actions/workflows/ci.yml)
![Tests](https://img.shields.io/badge/tests-46%20passing-brightgreen)
![Python](https://img.shields.io/badge/Python-3.12-3776AB?logo=python&logoColor=white)
![FastAPI](https://img.shields.io/badge/FastAPI-Celery%20%2B%20Kafka-009688?logo=fastapi&logoColor=white)
![PostgreSQL](https://img.shields.io/badge/PostgreSQL-16-4169E1?logo=postgresql&logoColor=white)

**▶ See it work in one command:** `python scripts/demo.py` builds a synthetic audio corpus (good clips, duplicates, corrupt, silent and too-short files), pushes it through the real pipeline and prints what happened. No services, keys or GPUs needed; the output is shown [below](#sample-output).

AudioForge is a production-style backend for the unglamorous half of voice AI: **collecting, validating, processing and versioning large audio datasets** for model training and evaluation. It has three parts:

1. **Ingest API (`/app`):** FastAPI endpoints for bulk, streamed and resumable (S3 multipart) uploads, importing an existing bucket prefix, browsing items, retrying failures and serving versioned datasets.
2. **Processing pipeline (`/app/pipeline.py`, `/worker`):** a checkpointed, lease-protected pipeline that extracts metadata with FFmpeg, detects corrupt, silent, clipped, low-quality and duplicate audio with NumPy, transcribes with an AI API, and organises items by language and audio characteristics. It runs on Celery workers, fed by Kafka events.
3. **Infrastructure (`/infra`):** Docker Compose for the whole stack, Kubernetes manifests (separate CPU-bound and network-bound worker pools, HPA, PDB), Prometheus alerts and a Grafana dashboard.

The design question behind it: *how do you process millions of files with many workers, flaky AI APIs and crashes, and still end up with a dataset you can trust and reproduce?*

> **Stack:** Python 3.12 · FastAPI · Pydantic v2 · SQLAlchemy 2 · PostgreSQL · Redis · Celery · Kafka · AWS S3 · FFmpeg · NumPy · Pandas · ElevenLabs Speech-to-Text · OpenAI API · Docker · Kubernetes · Pytest · Prometheus · Grafana · GitHub Actions

**Two ways to run it:**

| Mode                      | What runs                                                                 | Use it for                                              |
| ------------------------- | ------------------------------------------------------------------------- | ------------------------------------------------------- |
| **Zero-config** (default) | SQLite, local storage folder, in-process Celery, in-memory events, mock AI | Reviewers: `pytest` and `scripts/demo.py`, nothing to install but FFmpeg |
| **Full stack**            | Postgres, Redis, Kafka, MinIO (S3), API, two worker pools, Prometheus, Grafana | The real architecture: `docker compose up --build`      |

---

## Contents

- [Why I built this](#why-i-built-this)
- [Sample output](#sample-output)
- [Features](#features)
- [Backend API](#backend-api)
- [How it works (diagrams)](#how-it-works)
- [Quick start](#quick-start)
- [Scripts](#scripts)
- [Project structure](#project-structure)
- [Architecture](#architecture)
- [Data model & state](#data-model--state)
- [API design](#api-design)
- [Performance](#performance)
- [Security](#security)
- [Testing](#testing)
- [Observability](#observability)
- [Deployment](#deployment)
- [Configuration](#configuration)
- [Extending the project](#extending-the-project)
- [Future improvements](#future-improvements)
- [Further documentation](#further-documentation)

---

## Why I built this

Training data quality is a systems problem long before it is a modelling problem. A dataset pipeline that works on 100 files tends to fall over at 100 million: files are huge, some are broken, many are duplicates, AI APIs time out, workers die halfway through, and six months later nobody can say exactly which files a model was trained on. I built AudioForge to show I can design for those failure modes:

- **Large-file uploads and object storage:** streaming uploads that hash while reading and never hold a file in memory, plus client-direct S3 multipart uploads with presigned URLs that **resume** after a dropped connection.
- **Distributed processing and concurrent job execution:** Celery pools for CPU-bound analysis and network-bound transcription, fed by Kafka, with an atomic **lease** so two workers can never process the same file.
- **Data validation and deduplication:** FFmpeg corruption and truncation checks, signal-level quality scoring, exact duplicates by SHA-256 (rejected before any bytes are stored) and **near-duplicates by a perceptual audio fingerprint** that survives re-encoding and resampling.
- **Checkpoint-based recovery:** every stage's output is committed as it finishes, so retries and crashes resume where they stopped; prefix imports and S3 uploads checkpoint too.
- **Dataset versioning and processing history:** immutable, content-hashed snapshots with checksummed manifests, diffs between versions, and an append-only record of every processing attempt.
- **Failure tracking:** failures are classified (rejected vs transient vs permanent), visible through the API, and retryable in bulk.
- **Throughput and performance monitoring:** fleet-wide Prometheus metrics derived from the processing history, with alert rules and a Grafana dashboard.

## Sample output

AudioForge is an API and a pipeline, so it has no UI. This is the real output of `python scripts/demo.py` (17 synthetic files; audio is generated with NumPy, transcription uses the offline mock, and the language comes from a `lang-xx` filename hint because the mock cannot detect it). The timings are from short clips on one development machine, so they say nothing about production throughput.

```text
Uploaded 17 files → accepted for processing: 16

file                              status    reason/tier       lang  rate   dur     partition
clipped_lang-en.wav               ready     medium            en    16k    8.0s    language=en/rate=16k/duration=5-15s/quality=medium
corrupted_upload.wav              rejected  corrupted         -     -      -
dead_air.wav                      rejected  silent            -     16k    4.0s
speaker00_lang-en.wav             ready     high              en    16k    6.0s    language=en/rate=16k/duration=5-15s/quality=high
speaker00_lang-en_copy.mp3        rejected  duplicate_near    -     16k    6.1s
speaker01_lang-en.wav             ready     high              en    16k    12.0s   language=en/rate=16k/duration=5-15s/quality=high
speaker02_lang-en.wav             ready     high              en    16k    24.0s   language=en/rate=16k/duration=15-30s/quality=high
speaker02_lang-en_exact_copy.wav  rejected  duplicate_exact   -     -      -
speaker03_lang-es.wav             ready     high              es    16k    7.0s    language=es/rate=16k/duration=5-15s/quality=high
speaker03_lang-es_8khz.wav        rejected  duplicate_near    -     8k     7.0s
speaker04_lang-es.wav             ready     high              es    16k    9.0s    language=es/rate=16k/duration=5-15s/quality=high
speaker05_lang-fr.wav             ready     high              fr    16k    8.0s    language=fr/rate=16k/duration=5-15s/quality=high
speaker06_lang-de.wav             ready     high              de    16k    11.0s   language=de/rate=16k/duration=5-15s/quality=high
speaker07_lang-hi.wav             ready     high              hi    16k    5.0s    language=hi/rate=16k/duration=5-15s/quality=high
speaker08_lang-en.wav             ready     high              en    16k    40.0s   language=en/rate=16k/duration=30-60s/quality=high
speaker09_lang-ja.wav             ready     high              ja    16k    6.0s    language=ja/rate=16k/duration=5-15s/quality=high
too_short.wav                     rejected  too_short         -     -      0.2s

17 items, 2.3 minutes of ready audio

by status
  ready                 11
  rejected              6

rejection reasons
  duplicate_near        2
  duplicate_exact       1
  corrupted             1
  too_short             1
  silent                1

ready by language
  en                    5
  es                    2
  fr                    1
  de                    1
  hi                    1
  ja                    1

ready by quality tier
  high                  10
  medium                1

ready by sample rate
  16k                   11

Dataset asr-english-hq v1: 4 items, 1.4 min, manifest sha256 16ac8c0dc7d4034d…
first manifest row: {"item_id":"684f120784104da3990a20748f930ba2","filename":"speaker00_lang-en.wav","storage_key":"raw\/19835ff72cb745fc9b8 …

stage timings (this machine, single process)
  dedupe      n=11  avg     73.1 ms   p95     85.8 ms
  organize    n=11  avg      1.3 ms   p95      1.8 ms
  probe       n=15  avg     55.7 ms   p95     67.0 ms
  quality     n=13  avg     64.8 ms   p95     73.9 ms
  transcribe  n=11  avg      0.7 ms   p95      1.2 ms
  validate    n=14  avg    133.3 ms   p95    174.1 ms

```

Reading the table: the two `duplicate_near` rows are an MP3 re-encode and an 8 kHz resample of clips that were already ingested; the exact byte-for-byte copy was rejected at upload time, before any storage was used; the truncated, silent and too-short files were identified without ever reaching transcription.

## Features

| Area                       | What you can do                                                                                                                                                                                                  |
| -------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| **Bulk upload**            | `multipart/form-data` with many files per request · raw streaming `PUT` for very large files (`curl -T`) · size limit enforced while streaming · filenames sanitised                                                |
| **Large files & S3**       | Client-direct **S3 multipart** uploads with presigned part URLs · `GET /uploads/{id}` returns the uploaded and missing parts so an interrupted upload **resumes** · idempotent completion · abort                           |
| **Bulk import**            | Point at an existing bucket prefix: listed page by page with the continuation token **checkpointed**, so a crashed import resumes and never double-creates items                                                    |
| **Async processing**       | Every item runs `probe → validate → quality → dedupe → transcribe → organize` on Celery workers · CPU-bound and network-bound stages run on separate worker pools                                                  |
| **Metadata**               | Duration, container format, codec, sample rate, channels and bit rate from FFprobe                                                                                                                                |
| **Corrupt audio**          | FFprobe failure · FFmpeg decode errors · truncated files (decoded duration vs declared duration) · files that are too short                                                                                        |
| **Quality**                | Streaming RMS / peak level, clipping ratio, silence ratio and an SNR estimate → a 0–100 score and a `high` / `medium` / `low` tier · silent or very low-scoring files are rejected                                 |
| **Duplicates**             | **Exact:** SHA-256, rejected at upload before storing · **Near:** perceptual fingerprint that survives re-encoding, resampling and gain changes · deterministic "earliest wins" rule that is safe under concurrency |
| **AI metadata**            | Transcript and detected language from ElevenLabs Speech-to-Text · summary and topic tags from OpenAI (falls back to keyword heuristics if the LLM is down) · deterministic mocks when no keys are set             |
| **Organisation**           | Partition path per item: `language=…/rate=…/duration=…/quality=…` · filter by language, tier, sample-rate bucket, duration bucket, batch, text search                                                              |
| **Dataset versions**       | Immutable, content-hashed snapshots from filters · checksummed JSONL/CSV manifests (streamed) · per-version stats · diff between versions                                                                           |
| **Processing history**     | One append-only event per stage attempt: stage, outcome, attempt, duration, worker, error                                                                                                                         |
| **Failures & retries**     | Rejected (correct outcome) vs failed (needs attention) · failures grouped by kind · retry one item or all failures · retries **resume after the last checkpoint**                                                   |
| **Monitoring**             | Throughput, backlog, stage latency, rejection reasons and failures as Prometheus metrics · alert rules · Grafana dashboard                                                                                         |

## Backend API

Interactive docs are served at `/docs`; the generated OpenAPI spec is committed as [`docs/openapi.json`](docs/openapi.json) (25 paths). All routes live under `/api/v1` and need an `X-API-Key` header.

| Group        | Endpoints                                                                                                                                                              |
| ------------ | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| **Batches**  | `POST/GET /batches` · `GET /batches/{id}` (progress by status)                                                                                                          |
| **Upload**   | `POST /batches/{id}/files` · `PUT /batches/{id}/stream?filename=` · `POST /batches/{id}/uploads` → `GET/DELETE /uploads/{id}` · `POST /uploads/{id}/complete`          |
| **Import**   | `POST /batches/{id}/imports` · `GET /imports/{id}`                                                                                                                      |
| **Items**    | `GET /items` (filters, search, pagination) · `GET /items/{id}` (with checkpoints and history) · `GET /items/{id}/download` · `POST /items/{id}/retry`                  |
| **Jobs**     | `GET /jobs/failures` · `POST /jobs/retry-failed`                                                                                                                        |
| **Datasets** | `POST/GET /datasets` · `POST/GET /datasets/{id}/versions` · `…/versions/{n}/items` · `…/manifest?format=jsonl\|csv` · `…/stats` · `GET /datasets/{id}/diff?from=&to=` |
| **Stats**    | `GET /stats/overview` · `GET /stats/throughput?minutes=`                                                                                                                |
| **Ops**      | `GET /health` · `GET /metrics`                                                                                                                                          |

| Concern             | Implementation                                                                                                                                                                                                                                                  |
| ------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| **Auth**            | API keys with three roles (`read` < `write` < `admin`), compared in constant time · the app refuses to start in production with the development keys                                                                                                              |
| **Validation**      | Pydantic v2 on every body and filter · one JSON error shape `{error: {code, message, fields?}}`                                                                                                                                                                  |
| **Uploads**         | Streamed to a temp file in 1 MB chunks, hashed while reading, size-limited · S3 `upload_fileobj` for storage · exact duplicates short-circuited before storage                                                                                                  |
| **Leases**          | One atomic `UPDATE … WHERE status IN (…) AND (locked_until IS NULL OR locked_until < now)` claims an item; the lease is renewed per stage; a dead worker's lease expires and another worker resumes from the checkpoints                                          |
| **Event backbone**  | `audio.uploaded` / `.processed` / `.rejected` / `.failed` events to Kafka (keyed by item id so one item's events stay ordered) · a dispatcher consumer turns uploads into Celery tasks · if Kafka is unreachable the API dispatches directly, so ingestion never blocks |
| **Jobs**            | Celery with `acks_late`, `reject_on_worker_lost`, prefetch 1, per-stage queues · exponential backoff counted in the database · a periodic sweeper re-dispatches orphaned items                                                                                   |
| **Resilience**      | Timeouts, retries with backoff and jitter, and a circuit breaker around ElevenLabs and OpenAI · metadata falls back to heuristics when the LLM is down                                                                                                           |
| **Ops**             | `/health` checks the database · `/metrics` is token-protected · non-root container with FFmpeg                                                                                                                                                                   |

**Database:** 8 tables in [`app/models.py`](app/models.py):

```
batches ─< audio_items ─< processing_events      (append-only history of every stage attempt)
   │            │
   │            ├─ checkpoints (JSON: output of each finished stage)
   │            ├─ locked_by / locked_until   (lease)
   │            └─ sha256, fingerprint, metadata, quality, transcript, partition
   ├─< uploads        (S3 multipart upload id; the remote part list is the checkpoint)
   └─< import_jobs    (prefix + continuation-token cursor)
datasets ─< dataset_versions ─< dataset_version_items   (item id + content hash frozen at snapshot time)
```

## How it works

This section explains AudioForge with diagrams, from the big picture down to individual mechanisms. GitHub renders these diagrams automatically.

### 1. The big picture

```mermaid
flowchart LR
    C([Client / data team]) -- "bulk · stream · presigned multipart" --> A[FastAPI<br/>ingest + query API]
    C -. "direct part uploads" .-> S3[(AWS S3<br/>raw audio · manifests)]
    A --> DB[(PostgreSQL<br/>items · history · versions)]
    A -- "audio.uploaded" --> K[[Kafka]]
    K --> D[Dispatcher<br/>consumer]
    D --> R[(Redis<br/>Celery broker)]
    R --> W1[Analyze workers<br/>FFmpeg · NumPy]
    R --> W2[Transcribe workers<br/>ElevenLabs · OpenAI]
    W1 --> S3
    W1 --> DB
    W2 --> DB
    A -. /metrics .-> P[Prometheus] --> G[Grafana]
```

The API only validates, hashes, stores and records an event, so it stays fast however slow the workers are. Kafka decouples the two: uploads keep succeeding during a worker or provider outage, and the backlog simply grows until capacity returns.

### 2. What happens to one file

```mermaid
flowchart TD
    U[Upload] --> H{Same SHA-256<br/>already known?}
    H -- yes --> X0[Rejected: duplicate_exact<br/>nothing stored]
    H -- no --> S[Store in S3 · create item · publish event]
    S --> P[probe<br/>FFprobe metadata]
    P -->|unreadable| R1[Rejected: corrupted]
    P --> V[validate<br/>decode check · min duration]
    V -->|damaged / truncated / too short| R1
    V --> Q[quality<br/>level · clipping · silence · SNR]
    Q -->|silent or score &lt; 30| R2[Rejected: silent / low_quality]
    Q --> D[dedupe<br/>fingerprint vs known audio]
    D -->|match| R3[Rejected: duplicate_near]
    D --> T[transcribe<br/>transcript + language + tags]
    T -->|provider down| RT[Retry with backoff<br/>resume at this stage]
    T --> O[organize<br/>partition path]
    O --> OK([ready])
```

The first four stages run on the analyze pool and the last two on the transcribe pool; the item is handed between pools through the queue. A rejection is a **correct outcome** (the file is not training data), recorded with a reason. Only unexpected or repeatedly transient problems end as `failed`.

### 3. Item lifecycle

```mermaid
stateDiagram-v2
    [*] --> uploaded
    uploaded --> processing: worker claims lease
    processing --> processing: stage done (checkpoint saved)
    processing --> uploaded: lease expires (worker died) → sweeper re-dispatches
    processing --> ready: all stages succeeded
    processing --> rejected: corrupted · duplicate · silent · low quality
    processing --> failed: retries exhausted · permanent provider error
    failed --> uploaded: POST /jobs/retry-failed (checkpoints kept)
    ready --> [*]
    rejected --> [*]
```

### 4. Resumable large-file upload

```mermaid
sequenceDiagram
    autonumber
    actor Client
    participant API as FastAPI
    participant S3 as AWS S3
    participant W as Worker

    Client->>API: POST /batches/{id}/uploads {filename, size}
    API->>S3: CreateMultipartUpload
    API-->>Client: upload_id + presigned URL per part (16 MB)
    Client->>S3: PUT part 1 (presigned URL)
    Note over Client,S3: connection drops here
    Client->>API: GET /uploads/{id}
    API->>S3: ListParts
    API-->>Client: uploaded [1] · missing [2, 3]
    Client->>S3: PUT part 2, PUT part 3
    Client->>API: POST /uploads/{id}/complete
    API->>S3: CompleteMultipartUpload
    API-->>Client: 202 item_id (calling again returns the same item)
    API-)W: audio.uploaded → process (worker hashes the object itself)
```

The file never passes through the API. S3's own part list is the checkpoint, so nothing extra has to be stored to resume.

### 5. Checkpoints and crash recovery

```mermaid
sequenceDiagram
    autonumber
    participant W1 as Worker A
    participant DB as PostgreSQL
    participant W2 as Worker B
    participant AI as ElevenLabs

    W1->>DB: claim lease (atomic UPDATE)
    W1->>DB: probe ✔ checkpoint · validate ✔ · quality ✔ · dedupe ✔
    W1->>AI: transcribe
    AI--xW1: 503
    W1->>DB: failures = 1, release lease, retry in 10 s
    Note over W1: …or the worker is killed here
    W2->>DB: claim lease (free or expired)
    W2->>DB: read checkpoints → skip probe…dedupe
    W2->>AI: transcribe
    AI-->>W2: transcript
    W2->>DB: transcribe ✔ · organize ✔ · status = ready
```

Decoding is the expensive part and it is never repeated: a transcription outage costs one API call per retry, not a re-run of FFmpeg.

### 6. Near-duplicate detection

```mermaid
flowchart LR
    A[Decode first 60 s<br/>to 8 kHz mono] --> B[1024-sample frames<br/>FFT → 17 log-spaced bands]
    B --> C["Bit = sign of energy difference<br/>across frequency and time"]
    C --> D[(16 bits per frame<br/>stored as bytes)]
    D --> E{Bit-error rate vs<br/>candidates of similar duration<br/>≤ 0.20 ?}
    E -- yes --> F[Duplicate of the earliest item]
    E -- no --> G[Unique]
```

A file hash changes if you re-encode or resample the audio; this fingerprint barely moves. In the tests, an MP3 re-encode and an 8 kHz resample of a clip score 0.04 and 0.00, while unrelated audio scores about 0.46 (0.5 is random). When two near-identical files are processed at the same moment, a deterministic "earliest wins" rule plus a late re-check means exactly one survives; a threaded test proves it.

### 7. Dataset versions

```mermaid
flowchart LR
    F[Filters<br/>language · tier · duration · rate · score] --> Q[ready items only]
    Q --> S[(dataset_version_items<br/>item id + sha256 frozen)]
    Q --> M[manifest.jsonl<br/>sorted by item id]
    M --> H[SHA-256 of manifest]
    M --> S3[(S3 manifests/…/vN.jsonl)]
    S --> V[Version N<br/>immutable]
    V --> D[diff N-1 → N<br/>added · removed · unchanged]
```

Ready items are never modified, so a version always reproduces exactly the data it was created with, and the manifest checksum lets you verify that later.

## Quick start

Requires **Python 3.12+** and **FFmpeg** (`ffmpeg` and `ffprobe` on the PATH). Docker is optional.

### 1. Zero-config (no services)

```bash
cd audioforge
python -m venv .venv && source .venv/bin/activate
pip install -r requirements-dev.txt
PYTHONPATH=. pytest -q                      # 46 tests
python scripts/demo.py                      # end-to-end run on a synthetic corpus
```

Run the API with in-process workers (everything happens inside the request, handy for exploring):

```bash
CELERY_EAGER=true uvicorn app.main:app --reload       # http://localhost:8000/docs  (key: dev-admin-key)
```

```bash
curl -s -X POST localhost:8000/api/v1/batches -H 'X-API-Key: dev-admin-key' -H 'Content-Type: application/json' -d '{"name":"first"}'
curl -s -X POST localhost:8000/api/v1/batches/<batch_id>/files -H 'X-API-Key: dev-admin-key' -F files=@clip1.wav -F files=@clip2.mp3
```

### 2. Real providers

```bash
export ELEVENLABS_API_KEY=...   # real transcription and language detection
export OPENAI_API_KEY=...       # real summaries and topic tags
```

### 3. Everything in Docker

```bash
docker compose up --build
# API → http://localhost:8000/docs      Grafana → http://localhost:3001 (admin/admin)
# Prometheus → http://localhost:9090     MinIO console → http://localhost:9001 (minio/minio12345)
```

The compose file starts PostgreSQL, Redis, Kafka (KRaft), MinIO, a migration job, the API, the Kafka dispatcher, an analyze worker pool, a transcribe worker pool, Celery beat, Prometheus and Grafana.

## Scripts

| Command                                                         | Description                                                    |
| --------------------------------------------------------------- | -------------------------------------------------------------- |
| `PYTHONPATH=. pytest -q`                                        | Run the 46 tests (real FFmpeg, moto S3)                        |
| `ruff check .`                                                  | Lint                                                           |
| `python scripts/demo.py`                                        | End-to-end demo on a synthetic corpus                          |
| `python -m app.migrate`                                         | Create the schema (production: run once as a Job)              |
| `python -m app.consumer`                                        | Kafka → Celery dispatcher                                      |
| `celery -A worker.celery_app.celery worker -Q analyze,maintenance -c 4` | CPU-bound worker pool                                  |
| `celery -A worker.celery_app.celery worker -Q transcribe -P threads -c 16` | Network-bound worker pool                           |
| `celery -A worker.celery_app.celery beat`                       | Scheduler (stuck-item sweeper)                                 |

## Project structure

```
app/
├── main.py              # App factory, middleware, error shapes, /health, /metrics
├── config.py            # Validated settings
├── models.py, db.py     # SQLAlchemy models, engine and session helpers
├── schemas.py           # Pydantic request / response models
├── deps.py              # API-key auth with roles
├── audio.py             # FFprobe / FFmpeg, streaming decode, quality metrics, fingerprinting
├── pipeline.py          # The stages, leases, checkpoints, failure classification
├── ingest.py            # Streaming ingest, exact-duplicate short-circuit, prefix import, retry
├── dispatch.py          # Publish event → (Kafka consumer →) Celery
├── events.py, consumer.py   # Event bus (Kafka / memory) and the dispatcher
├── storage.py           # S3 (multipart, presigned URLs) and local storage
├── providers.py, resilience.py  # ElevenLabs / OpenAI / mocks; retries and circuit breaker
├── datasets.py          # Versions, manifests, stats, diffs (pandas)
├── collector.py         # Prometheus collector built from the processing history
├── synth.py             # Synthetic audio for tests and the demo
└── routers/             # batches (all upload paths), items & jobs, datasets, stats
worker/                  # Celery app and tasks (process_item, import_prefix, sweep)
tests/                   # 46 tests
scripts/demo.py          # End-to-end demo
infra/                   # k8s manifests, Prometheus alerts, Grafana dashboard
docs/                    # ARCHITECTURE.md, DECISIONS.md, openapi.json
```

## Architecture

```mermaid
flowchart TD
    R["routers/<br/>HTTP, thin"] --> DEP["deps.py<br/>API-key auth"]
    R --> ING["ingest.py<br/>hash · dedupe · store"]
    R --> DS["datasets.py<br/>versions · manifests"]
    ING --> DISP["dispatch.py"] --> BUS["events.py<br/>Kafka / memory"]
    BUS --> CONS["consumer.py"] --> Q[["Celery queues<br/>analyze · transcribe · maintenance"]]
    Q --> TASK["worker/tasks.py"] --> PIPE["pipeline.py<br/>stages · leases · checkpoints"]
    PIPE --> AUD["audio.py<br/>FFmpeg · NumPy"]
    PIPE --> PROV["providers.py + resilience.py"] --> EXT(["ElevenLabs · OpenAI"])
    PIPE --> ST["storage.py<br/>S3 / local"]
    PIPE & ING & DS --> DB[("PostgreSQL")]
```

**Dependency rules**

1. Routers contain no pipeline logic; they validate, call a service and shape the response.
2. A stage reads and writes only through its `Ctx`, and returns a JSON-serialisable output that becomes its checkpoint.
3. Stage outcomes are explicit: return normally (success), raise `Reject` (correct outcome), raise a provider error (retry) or raise `PermanentFailure` (needs attention).
4. Everything a worker does must be safe to repeat, because delivery is at-least-once.
5. Tasks hold no logic; they call `pipeline.process`, `ingest.run_import` and the sweeper.

A deeper write-up is in [`docs/ARCHITECTURE.md`](docs/ARCHITECTURE.md).

## Data model & state

| State                         | Where it lives                                     | Why                                                                                        |
| ----------------------------- | -------------------------------------------------- | ------------------------------------------------------------------------------------------ |
| Item status, metadata, quality | `audio_items` (PostgreSQL)                        | Queryable source of truth                                                                  |
| Stage outputs                 | `audio_items.checkpoints` (JSON)                   | Resume after retry or crash without repeating completed stages                             |
| Who is working on an item     | `locked_by` / `locked_until` (the lease)           | Mutual exclusion that survives a worker dying                                              |
| Processing history            | `processing_events` (append-only)                  | Auditable record, and the basis for throughput and stage-latency metrics                   |
| Upload progress               | S3's part list + `uploads` row                     | The remote part list is the checkpoint for resumable uploads                               |
| Import progress               | `import_jobs.cursor`                               | Continuation token committed after each page                                               |
| Dataset membership            | `dataset_version_items` (item id + hash)           | Immutable snapshots, reproducible later                                                    |
| Raw audio, manifests          | S3 (`raw/{batch}/{item}/…`, `manifests/…`)         | Cheap, durable object storage outside the transactional database                           |
| Work in flight                | Celery broker (Redis) and Kafka                    | Transient by design; the database plus the sweeper can always reconstruct what is pending  |

## API design

- **Consistent errors.** Every failure has the shape `{error: {code, message, fields?}}`, and validation errors list the offending fields.
- **Pagination everywhere.** List endpoints take `limit` and `offset` (capped) and return `total`.
- **Streaming responses.** Manifests are generated page by page (`StreamingResponse`) so a very large dataset never has to fit in memory, and carry the checksum in an `X-Manifest-SHA256` header.
- **Idempotent writes.** Completing an upload twice returns the same item; importing a prefix twice creates nothing new; retrying only touches failed items.
- **Safe filenames.** Names are reduced to their basename and a safe character set, and the local store refuses keys that resolve outside its root.
- **Roles by route.** `read` for queries, `write` for ingest and retries; the dependency is declared on each route so it can't be forgotten.

## Performance

- **Flat memory.** Uploads are hashed and stored in 1 MB chunks; audio is decoded by FFmpeg and consumed in 10-second blocks, so a 3-hour recording costs the same RAM as a 3-second clip (a test pins the block size).
- **Cheap rejections first.** Cheap checks (hash, probe, duration) run before expensive ones (full decode, fingerprint, AI calls), and exact duplicates are rejected before storage, so wasted work is minimised.
- **Right-sized pools.** Analysis is CPU and disk bound, transcription is network bound. They run in separate worker pools with different concurrency models (processes vs threads), and a provider outage can't starve decoding.
- **Bounded fingerprints.** Only the first 60 seconds are fingerprinted (2 bytes per frame), and candidates are narrowed by duration (±3%) before any comparison.
- **Fair scheduling.** Workers prefetch one task at a time so long tasks don't hoard work a sibling could do.
- **Batch-friendly queries.** Indexed status, language, tier, duration and rate buckets; manifest streaming pages at 1000 rows.

The numbers in [Sample output](#sample-output) are from a single process on short synthetic clips. Real throughput depends on file length, hardware and provider latency, and I have not benchmarked a large-scale run; that is listed under Future improvements.

## Security

- **Authentication and roles:** API keys with `read` / `write` / `admin` roles, compared in constant time; the app refuses to start in production with the development keys.
- **Input safety:** upload size limits are enforced while streaming; filenames are sanitised and keys are generated server-side (`raw/{batch}/{item}/{name}`); the local store resolves paths and rejects anything outside its root.
- **Untrusted media:** files are only ever handed to FFprobe/FFmpeg with arguments built by the pipeline (never through a shell), with timeouts on probing and decode checks, inside the worker's temporary directory.
- **Presigned URLs:** short-lived (5 min for downloads, 1 h for upload parts); S3 objects use server-side encryption.
- **Secrets:** provider keys come from environment variables or Secrets Manager; nothing secret is stored in the database; `/metrics` is token-protected.
- **Containers:** non-root user; credentials come from Kubernetes Secrets, not the image.
- **Known limits:** API keys are static (no rotation or per-key audit trail yet) and there is no per-tenant isolation; datasets are shared across callers.

## Testing

**46 automated tests** (pytest) using real FFmpeg on synthetic audio, an in-process SQLite database, `moto` for S3 and Celery in eager mode.

| Layer                    | Examples                                                                                                                                                                                                       |
| ------------------------ | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| **Audio analysis**       | Metadata across WAV / MP3 / FLAC / 8 kHz · garbage and empty files · **truncated upload** that probes fine · quality tiers (clean, quiet, clipped, silent) · fingerprint survives MP3, resample and gain, rejects unrelated audio · bounded streaming blocks |
| **API pipeline**         | A file through every stage with checkpoints and history · a mixed bulk upload (good, near-duplicate, exact duplicate, corrupt, too short, silent) · language and characteristic organisation · filters and pagination · streamed upload · size limit · roles · filename traversal |
| **Reliability**          | **Resume from checkpoint** after transient failures (decode ran once) · retries exhausted → failed → retry-failed (only the failed stage reruns) · permanent provider errors not retried · LLM outage degrades · unexpected bug fails fast · **lease: 8 threads, one winner** · expired lease takeover · duplicate delivery is a no-op · sweeper recovers orphaned items · **two identical files at once leave exactly one survivor** |
| **Uploads & import**     | Multipart upload that **resumes** (part 1, "crash", part 2) · idempotent completion · abort · prefix import that **crashes mid-way and resumes from its cursor** without duplicates                                |
| **Datasets**             | Immutable versions · reproducible, checksummed manifests (stored object hash = reported hash) · JSONL and CSV · filters and validation · stats · diff · throughput and overview                                      |
| **Events & metrics**     | Lifecycle events · Kafka producer keyed by item id · **Kafka outage falls back to direct dispatch** · consumer · fleet-wide Prometheus metrics                                                                       |
| **Providers**            | ElevenLabs request shape and retry on 503 · 4xx not retried · OpenAI JSON mode · circuit breaker open / half-open / recovery · backoff growth and cap                                                                |

**What is and isn't verified.** The Kafka producer and consumer are tested with a fake producer; they have **not** been run against a real broker. Celery is tested in eager mode, not against a live Redis broker with separate worker processes. ElevenLabs and OpenAI request shapes are tested against mock HTTP transports, **not the live APIs**. Tests use SQLite; the schema uses portable types and the compose file wires up PostgreSQL, but the Postgres path has not been run in CI yet. Docker images and the Kubernetes manifests are syntax-validated, not deployed. Audio in tests and the demo is synthetic, so the quality thresholds and the near-duplicate threshold (0.20 bit-error rate) are sensible defaults that should be tuned on real recordings.

```bash
PYTHONPATH=. pytest -q
```

## Observability

`GET /metrics` exposes Prometheus metrics (protect with `METRICS_TOKEN`). Workers are many short-lived processes on many machines, so instead of per-process counters the pipeline metrics are **derived from the processing history in the database at scrape time** (cached for 5 s). One scrape of any API instance reports the whole fleet. The provisioned Grafana dashboard is [`infra/grafana/dashboards/audioforge.json`](infra/grafana/dashboards/audioforge.json).

| Metric                                       | Answers                                                         |
| -------------------------------------------- | --------------------------------------------------------------- |
| `af_queue_backlog`                           | How much work is waiting for a worker?                          |
| `af_stage_events_total{stage,status}`        | Throughput per stage; how often does each stage fail or reject? |
| `af_stage_duration_seconds_{sum,count}`      | Average duration per stage (`rate(sum)/rate(count)`)            |
| `af_items{status}`                           | How many items are ready, rejected, failed, in flight?          |
| `af_items_rejected{reason}`                  | Why is data being thrown away (duplicates, corruption, quality)? |
| `af_items_failed{kind}`                      | What is stuck and why?                                          |
| `af_ready_audio_seconds`, `af_ingested_bytes` | How much usable audio and storage do we have?                  |
| `af_http_requests_total`, `af_http_request_seconds` | Standard API rate, errors, latency by route              |

Alert rules in [`infra/prometheus/alerts.yml`](infra/prometheus/alerts.yml): processing stalled (backlog but no completions for 10 min), backlog growing above 1000, failed items present for 30 min, a stage failing more than 10%, API 5xx above 2%.

## Deployment

| Target             | How                                                                                                                                                                                                       |
| ------------------ | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| **Docker Compose** | `docker compose up --build` runs the full stack                                                                                                                                                            |
| **Kubernetes**     | `kubectl apply -k infra/k8s`: API (3+ replicas, HPA, PDB), **analyze** worker pool (HPA on CPU, scratch `emptyDir`), **transcribe** worker pool, Kafka dispatcher, a single Celery beat, migration Job, ALB Ingress |
| **AWS**            | RDS PostgreSQL, ElastiCache Redis, MSK (Kafka), S3 bucket (IAM role via IRSA, no static keys), Secrets Manager → Kubernetes Secret (see `infra/k8s/config.yaml`)                                           |

**CI** (`.github/workflows/ci.yml`): lint → tests (with FFmpeg installed) → the demo as a smoke test → Docker build and compose / Kustomize validation.

**Operational notes.** Run the migration Job before rolling out (`python -m app.migrate`). Run exactly one beat. Give analyze workers local scratch space (downloads land in `/tmp`). Scale the dispatcher up to the topic's partition count. CPU is a proxy for load; `af_queue_backlog` is the better autoscaling signal (see Future improvements).

## Configuration

| Variable                              | Default                           | Purpose                                                             |
| ------------------------------------- | --------------------------------- | ------------------------------------------------------------------- |
| `ENV`                                 | `development`                     | `production` refuses the development API keys                       |
| `DATABASE_URL`                        | `sqlite:///./audioforge.db`       | Use `postgresql+psycopg://…` in production                          |
| `REDIS_URL`                           | `memory://`                       | Celery broker                                                       |
| `KAFKA_BOOTSTRAP`                     | _(empty)_                         | Empty = in-memory event bus and direct dispatch                     |
| `S3_BUCKET`                           | _(empty)_                         | Empty = local `./data` directory                                    |
| `API_KEYS`                            | `dev-admin-key:admin,dev-read-key:read` | `key:role` pairs                                              |
| `ELEVENLABS_API_KEY` / `OPENAI_API_KEY` | _(empty)_                       | Empty = deterministic mock                                          |
| `MAX_UPLOAD_BYTES`                    | `2147483648`                      | Per-file upload limit                                               |
| `MIN_DURATION_S`                      | `0.5`                             | Shorter files are rejected                                          |
| `REJECT_QUALITY_BELOW`                | `30`                              | Score under which audio is rejected                                 |
| `NEAR_DUP_MAX_BER`                    | `0.20`                            | Fingerprint bit-error rate at or under which audio is a duplicate   |
| `MAX_FAILURES`                        | `5`                               | Transient failures before an item is marked failed                  |
| `LEASE_SECONDS`                       | `300`                             | How long a worker owns an item before another may take over         |

See [`.env.example`](.env.example) for the full list.

## Extending the project

- **New pipeline stage:** write a `stage_x(ctx) -> dict` in `pipeline.py`, add it to `STAGES`, `QUEUE_OF` and `STAGE_FN`. Checkpointing, history, metrics and retry come for free. Raise `Reject` for "not usable" outcomes.
- **New quality rule:** adjust `score_quality` in `audio.py` or add a `Reject` in `stage_quality`.
- **New transcription or LLM provider:** implement `transcribe(path, filename)` or `describe(text)`, wrap network calls in `call_provider`, and select it in `get_transcriber`.
- **New filter or partition key:** add the column and index to `AudioItem`, set it in `stage_organize`, and add it to `FILTER_FIELDS`.
- **New event consumer:** subscribe a new consumer group to the `audioforge.events` topic. Events are JSON with `type`, `item_id` and `batch_id`.
- **New metric:** add it to `PipelineCollector._build`.

## Future improvements

What I'd build next, roughly in priority order:

1. **Run against real infrastructure in CI:** PostgreSQL, Redis, Kafka and MinIO service containers, with real worker processes, so the paths that are only unit-tested today are exercised end to end.
2. **Alembic migrations** instead of `create_all`.
3. **Scalable near-duplicate search.** Candidate comparison is linear in the number of similar-duration items. An LSH index over fingerprint sub-hashes (or an ANN index) would keep it fast at hundreds of millions of items.
4. **Queue-depth autoscaling** (KEDA on `af_queue_backlog`) for the worker pools instead of CPU.
5. **Benchmark and tune at scale:** measure files per second per worker, set pool sizes and thresholds from data, and validate quality thresholds on real recordings.
6. **Smarter quality models:** voice-activity detection, speaker counting and a learned MOS/SNR estimator instead of percentile heuristics.
7. **Real language identification** as a fallback when the transcription API returns none, and per-language partition statistics.
8. **Per-tenant isolation and key management:** hashed, rotatable API keys with an audit trail.
9. **Parquet manifests and dataset cards** (schema, statistics, license, provenance) written next to each version.
10. **Dead-letter topic** in Kafka for poison events, and OpenTelemetry tracing across API → Kafka → worker.

## Further documentation

- [`docs/ARCHITECTURE.md`](docs/ARCHITECTURE.md): the pipeline, concurrency control, failure modes and recovery
- [`docs/DECISIONS.md`](docs/DECISIONS.md): architecture decision records (why leases, why fingerprints, why metrics from the database, and so on)
- [`docs/openapi.json`](docs/openapi.json): REST API reference (OpenAPI 3)
- [`CONTRIBUTING.md`](CONTRIBUTING.md): workflow, conventions and the checklist for a pull request
- [`CHANGELOG.md`](CHANGELOG.md)
