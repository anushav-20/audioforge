"""Synthetic audio for tests and demos (no real speech data is bundled)."""
import subprocess
import wave
from pathlib import Path

import numpy as np


def speechlike(seconds: float, sr: int = 16_000, seed: int = 0, level: float = 0.3, noise: float = 0.003) -> np.ndarray:
    """Voiced bursts with formant-like harmonics, pauses and a little background noise. Deterministic per seed."""
    rng = np.random.default_rng(seed)
    n = int(seconds * sr)
    t = np.arange(n) / sr
    out = np.zeros(n)
    pos = 0.0
    while pos < seconds:
        dur = rng.uniform(0.25, 0.8)
        f0 = rng.uniform(90, 240)
        sl = slice(int(pos * sr), min(n, int((pos + dur) * sr)))
        tt = t[sl]
        env = np.sin(np.pi * np.linspace(0, 1, len(tt))) ** 0.7
        sig = sum((1 / h) * np.sin(2 * np.pi * f0 * h * tt + rng.uniform(0, 6)) for h in range(1, 12))
        sig *= 1 + 0.4 * np.sin(2 * np.pi * rng.uniform(3, 6) * tt)
        out[sl] += env * sig
        pos += dur + rng.uniform(0.08, 0.35)
    out = out / (np.max(np.abs(out)) + 1e-9) * level
    return (out + rng.normal(0, noise, n)).astype(np.float32)


def write_wav(path: str | Path, x: np.ndarray, sr: int = 16_000) -> Path:
    path = Path(path)
    pcm = (np.clip(x, -1, 1) * 32767).astype("<i2")
    with wave.open(str(path), "wb") as w:
        w.setnchannels(1)
        w.setsampwidth(2)
        w.setframerate(sr)
        w.writeframes(pcm.tobytes())
    return path


def transcode(src: str | Path, dst: str | Path, *args: str) -> Path:
    subprocess.run(["ffmpeg", "-y", "-v", "error", "-i", str(src), *args, str(dst)], check=True)
    return Path(dst)
