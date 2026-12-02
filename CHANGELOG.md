# Changelog

All notable changes to this project are documented here. Format based on [Keep a Changelog](https://keepachangelog.com/).

## [1.0.0] – 2026-12-02

### Added

- **Ingest API (FastAPI):** bulk multipart upload, raw streaming upload, resumable S3 multipart uploads with presigned part URLs, checkpointed prefix import, early exact-duplicate rejection
- **Pipeline:** `probe → validate → quality → dedupe → transcribe → organize` with per-stage checkpoints, atomic leases, failure classification and processing history
- **Audio analysis (FFmpeg + NumPy):** metadata, corruption and truncation detection, streaming quality metrics (level, clipping, silence, SNR, score), perceptual fingerprints for near-duplicates
- **AI metadata:** ElevenLabs Speech-to-Text transcripts and language, OpenAI summaries and tags, deterministic mocks, retries and a circuit breaker
- **Organisation:** language / sample-rate / duration / quality partitions with filters and search
- **Datasets:** immutable versions, checksummed JSONL/CSV manifests (streamed), stats, diffs
- **Failure handling:** bulk and per-item retry that resumes from checkpoints; sweeper for lost work
- **Events:** Kafka event bus with direct-dispatch fallback, dispatcher consumer
- **Workers:** Celery pools for analyze and transcribe, beat sweeper
- **Monitoring:** fleet-wide Prometheus metrics derived from the processing history, alert rules, Grafana dashboard
- **Infra:** Dockerfile (with FFmpeg), Docker Compose (Postgres, Redis, Kafka, MinIO), Kubernetes manifests, GitHub Actions CI
- **Tests:** 46 pytest tests; `scripts/demo.py` end-to-end demo
