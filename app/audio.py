"""Audio analysis with FFmpeg + NumPy: metadata, corruption checks, quality metrics, fingerprints.

Decoding is *streamed* from FFmpeg's stdout in blocks, so memory stays flat no matter how long the file
is (a 3-hour recording costs the same RAM as a 3-second clip).
"""
import json
import subprocess
from dataclasses import dataclass

import numpy as np


class CorruptAudio(Exception):
    """The file is not decodable audio (permanent: retrying will not help)."""


def ffprobe(path: str) -> dict:
    try:
        r = subprocess.run(["ffprobe", "-v", "error", "-print_format", "json", "-show_format", "-show_streams", path],
                           capture_output=True, text=True, timeout=120)
    except subprocess.TimeoutExpired as exc:
        raise CorruptAudio("ffprobe timed out") from exc
    if r.returncode != 0:
        raise CorruptAudio(f"ffprobe failed: {r.stderr.strip()[:200] or 'unrecognised format'}")
    info = json.loads(r.stdout or "{}")
    stream = next((s for s in info.get("streams", []) if s.get("codec_type") == "audio"), None)
    if stream is None:
        raise CorruptAudio("no audio stream")
    fmt = info.get("format", {})
    duration = stream.get("duration") or fmt.get("duration")
    if duration in (None, "N/A"):
        raise CorruptAudio("no duration")
    return {
        "format": (fmt.get("format_name") or "").split(",")[0],
        "codec": stream.get("codec_name"),
        "duration_s": round(float(duration), 3),
        "sample_rate": int(stream.get("sample_rate") or 0),
        "channels": int(stream.get("channels") or 0),
        "bit_rate": int(stream.get("bit_rate") or fmt.get("bit_rate") or 0),
    }


def decode_errors(path: str, declared_duration: float | None = None) -> list[str]:
    """Full decode to a null sink; any error output means a damaged stream. Also compares how much audio actually
    decoded with what the header promised, which catches truncated uploads that decode "cleanly" up to the cut."""
    r = subprocess.run(["ffmpeg", "-v", "error", "-nostdin", "-i", path, "-vn", "-f", "null", "-"],
                       capture_output=True, text=True, timeout=3600)
    problems = ([f"ffmpeg exit {r.returncode}"] if r.returncode else []) + [ln for ln in r.stderr.splitlines() if ln.strip()][:5]
    if declared_duration and not problems:
        decoded = sum(b.size for b in stream_pcm(path, 8000)) / 8000
        if abs(decoded - declared_duration) > max(0.25, 0.05 * declared_duration):
            problems.append(f"decoded {decoded:.1f}s of {declared_duration:.1f}s declared (truncated or damaged)")
    return problems


def stream_pcm(path: str, sample_rate: int, max_seconds: float | None = None, block_seconds: float = 10.0):
    """Yield float32 mono blocks decoded by FFmpeg."""
    cmd = ["ffmpeg", "-v", "error", "-nostdin", "-i", path, "-vn", "-ac", "1", "-ar", str(sample_rate)]
    if max_seconds:
        cmd += ["-t", str(max_seconds)]
    cmd += ["-f", "f32le", "-"]
    proc = subprocess.Popen(cmd, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL)
    block_bytes = int(sample_rate * block_seconds) * 4
    try:
        assert proc.stdout is not None
        while True:
            buf = proc.stdout.read(block_bytes)
            if not buf:
                break
            buf = buf[: len(buf) - len(buf) % 4]
            yield np.frombuffer(buf, dtype=np.float32)
    finally:
        proc.stdout.close()  # type: ignore[union-attr]
        proc.wait()


@dataclass
class Quality:
    rms_db: float
    peak_db: float
    silence_ratio: float
    clipping_ratio: float
    snr_db: float
    score: int
    tier: str


def _db(x: float) -> float:
    return float(20 * np.log10(max(x, 1e-9)))


def analyze_quality(path: str, source_sample_rate: int, sr: int = 16_000, frame_ms: int = 20) -> Quality:
    frame = sr * frame_ms // 1000
    frame_rms: list[np.ndarray] = []
    carry = np.empty(0, dtype=np.float32)
    peak = 0.0
    clipped = total = 0
    sumsq = 0.0
    for block in stream_pcm(path, sr):
        peak = max(peak, float(np.max(np.abs(block))))
        clipped += int(np.sum(np.abs(block) >= 0.99))
        total += block.size
        sumsq += float(np.sum(block.astype(np.float64) ** 2))
        x = np.concatenate([carry, block])
        n = len(x) // frame
        if n:
            frames = x[: n * frame].reshape(n, frame)
            frame_rms.append(np.sqrt(np.mean(frames.astype(np.float64) ** 2, axis=1)))
        carry = x[n * frame:]
    if total == 0 or not frame_rms:
        raise CorruptAudio("decoded zero samples")
    rms = np.concatenate(frame_rms)
    rms_db = _db(np.sqrt(sumsq / total))
    silence_ratio = float(np.mean(_db_arr(rms) < -50))
    clipping_ratio = clipped / total
    active = rms[_db_arr(rms) >= -60]
    if active.size >= 10:
        lo, hi = np.percentile(active, 10), np.percentile(active, 90)
        snr = float(max(0.0, 20 * np.log10(max(hi, 1e-9) / max(lo, 1e-9))))
    else:
        snr = 0.0
    score = score_quality(source_sample_rate, rms_db, clipping_ratio, silence_ratio, snr)
    return Quality(round(rms_db, 2), round(_db(peak), 2), round(silence_ratio, 4), round(clipping_ratio, 5), round(snr, 1), score,
                   "high" if score >= 80 else "medium" if score >= 50 else "low")


def _db_arr(x: np.ndarray) -> np.ndarray:
    return 20 * np.log10(np.maximum(x, 1e-9))


def score_quality(sample_rate: int, rms_db: float, clipping: float, silence: float, snr: float) -> int:
    score = 100
    score -= 30 if sample_rate < 8000 else 15 if sample_rate < 16000 else 0
    score -= 20 if rms_db < -40 else 10 if rms_db < -30 else 0
    score -= 30 if clipping > 0.01 else 10 if clipping > 0.001 else 0
    score -= 30 if silence > 0.5 else 15 if silence > 0.3 else 0
    score -= 25 if snr < 10 else 10 if snr < 20 else 0
    return max(0, min(100, score))


# --------------------------------------------------------------------------- fingerprinting
FP_SR, FP_FRAME, FP_HOP, FP_BANDS = 8000, 1024, 512, 17


def fingerprint(path: str, seconds: int = 60) -> np.ndarray:
    """Perceptual fingerprint (Haitsma–Kalker style): sign of the time/frequency energy-difference.

    Returns a (frames, 16) boolean matrix. Robust to re-encoding, gain changes and resampling, unlike a file hash.
    """
    x = np.concatenate(list(stream_pcm(path, FP_SR, max_seconds=seconds)) or [np.empty(0, np.float32)])
    if len(x) < FP_FRAME * 4:
        raise CorruptAudio("too short to fingerprint")
    n = 1 + (len(x) - FP_FRAME) // FP_HOP
    idx = np.arange(FP_FRAME)[None, :] + FP_HOP * np.arange(n)[:, None]
    spec = np.abs(np.fft.rfft(x[idx] * np.hanning(FP_FRAME), axis=1)) ** 2
    freqs = np.fft.rfftfreq(FP_FRAME, 1 / FP_SR)
    edges = np.geomspace(300, 3400, FP_BANDS + 1)
    energy = np.stack([spec[:, (freqs >= lo) & (freqs < hi)].sum(axis=1) for lo, hi in zip(edges[:-1], edges[1:])], axis=1)
    energy = np.log1p(energy)
    d = energy[:, :-1] - energy[:, 1:]            # energy difference across frequency
    bits = (d[1:] - d[:-1]) > 0                   # ... and across time
    return bits


def fp_to_bytes(bits: np.ndarray) -> bytes:
    return np.packbits(bits.astype(np.uint8), axis=1).tobytes()


def fp_from_bytes(blob: bytes) -> np.ndarray:
    return np.unpackbits(np.frombuffer(blob, dtype=np.uint8).reshape(-1, (FP_BANDS - 2 + 7) // 8), axis=1).astype(bool)


def fp_distance(a: np.ndarray, b: np.ndarray, max_shift: int = 6) -> float:
    """Smallest bit-error-rate over small time shifts (0 = identical, ~0.5 = unrelated)."""
    best = 1.0
    for s in range(-max_shift, max_shift + 1):
        aa, bb = (a[s:], b) if s >= 0 else (a, b[-s:])
        n = min(len(aa), len(bb))
        if n < 8:
            continue
        best = min(best, float(np.mean(aa[:n] != bb[:n])))
    return best
