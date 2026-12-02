"""End-to-end demo on a synthetic corpus: ingest → process → dataset version → stats.

    python scripts/demo.py

Runs fully offline (SQLite, local storage, eager Celery, mock transcription) and prints what the pipeline did.
"""
import os
import sys
import tempfile
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))
work = Path(tempfile.mkdtemp(prefix="audioforge-demo-"))
os.environ.update(CELERY_EAGER="true", DATABASE_URL=f"sqlite:///{work}/demo.db", LOCAL_STORAGE_DIR=str(work / "store"),
                  API_KEYS="demo-key:admin", ELEVENLABS_API_KEY="", OPENAI_API_KEY="")

import numpy as np  # noqa: E402
from fastapi.testclient import TestClient  # noqa: E402

from app.main import create_app  # noqa: E402
from app.synth import speechlike, transcode, write_wav  # noqa: E402

H = {"X-API-Key": "demo-key"}


def build_corpus(d: Path) -> list[Path]:
    files = []
    for i, (lang, secs) in enumerate([("en", 6), ("en", 12), ("en", 24), ("es", 7), ("es", 9), ("fr", 8), ("de", 11), ("hi", 5), ("en", 40), ("ja", 6)]):
        files.append(write_wav(d / f"speaker{i:02d}_lang-{lang}.wav", speechlike(secs, 16000, seed=200 + i)))
    files.append(transcode(files[3], d / "speaker03_lang-es_8khz.wav", "-ar", "8000"))                 # same audio, different rate
    files.append(transcode(files[0], d / "speaker00_lang-en_copy.mp3", "-b:a", "64k"))                  # near-duplicate (re-encoded)
    (d / "speaker02_lang-en_exact_copy.wav").write_bytes(files[2].read_bytes())                          # exact duplicate
    files.append(d / "speaker02_lang-en_exact_copy.wav")
    (d / "corrupted_upload.wav").write_bytes(os.urandom(6000))                                           # not audio
    files.append(d / "corrupted_upload.wav")
    files.append(write_wav(d / "too_short.wav", speechlike(0.2, 16000, seed=7)))                         # under 0.5 s
    files.append(write_wav(d / "dead_air.wav", np.zeros(16000 * 4, dtype="float32")))                    # silence
    files.append(write_wav(d / "clipped_lang-en.wav", np.clip(speechlike(8, 16000, 9) * 14, -1, 1)))     # heavily clipped
    return files


def table(title: str, mapping: dict) -> None:
    print(f"\n{title}")
    for k, v in sorted(mapping.items(), key=lambda kv: -kv[1]):
        print(f"  {k:<22}{v}")


with TestClient(create_app()) as c:
    corpus = build_corpus(work)
    batch = c.post("/api/v1/batches", json={"name": "demo corpus"}, headers=H).json()["id"]
    handles = [open(p, "rb") for p in corpus]
    res = c.post(f"/api/v1/batches/{batch}/files", files=[("files", (p.name, h)) for p, h in zip(corpus, handles, strict=True)], headers=H).json()
    [h.close() for h in handles]
    print(f"Uploaded {len(corpus)} files → accepted for processing: {res['accepted']}")

    print(f"\n{'file':<34}{'status':<10}{'reason/tier':<18}{'lang':<6}{'rate':<7}{'dur':<8}partition")
    items = c.get("/api/v1/items?limit=100", headers=H).json()["items"]
    for it in sorted(items, key=lambda x: x["filename"]):
        tail = it["reject_reason"] or it["quality_tier"] or "-"
        print(f"{it['filename']:<34}{it['status']:<10}{tail:<18}{(it['language'] or '-'):<6}{(it['rate_bucket'] or '-'):<7}{(f'{it['duration_s']:.1f}s' if it['duration_s'] else '-'):<8}{it['partition'] or ''}")

    o = c.get("/api/v1/stats/overview", headers=H).json()
    print(f"\n{o['items']} items, {o['hours_ready'] * 60:.1f} minutes of ready audio")
    table("by status", o["by_status"])
    table("rejection reasons", o["rejections"])
    table("ready by language", o["by_language"])
    table("ready by quality tier", o["by_quality"])
    table("ready by sample rate", o["by_sample_rate"])

    c.post("/api/v1/datasets", json={"name": "asr-english-hq", "description": "High-quality English"}, headers=H)
    v = c.post("/api/v1/datasets/asr-english-hq/versions", json={"language": ["en"], "quality_tier": ["high"]}, headers=H).json()
    print(f"\nDataset asr-english-hq v{v['version']}: {v['item_count']} items, {v['total_hours'] * 60:.1f} min, manifest sha256 {v['manifest_sha256'][:16]}…")
    print("first manifest row:", c.get("/api/v1/datasets/asr-english-hq/versions/1/manifest", headers=H).text.splitlines()[0][:230], "…")

    t = c.get("/api/v1/stats/throughput?minutes=30", headers=H).json()
    print("\nstage timings (this machine, single process)")
    for stage, s in t["stages"].items():
        print(f"  {stage:<12}n={s['count']:<3} avg {s['avg_ms']:>8.1f} ms   p95 {s['p95_ms']:>8.1f} ms")
