import os

import numpy as np
import pytest

from app import audio as au
from app.synth import speechlike, write_wav


def test_metadata_across_formats(mkaudio):
    wav = mkaudio("a.wav", 4, sr=16000)
    mp3, flac, low = mkaudio.transcode(wav, "a.mp3", "-b:a", "96k"), mkaudio.transcode(wav, "a.flac"), mkaudio.transcode(wav, "low.wav", "-ar", "8000")
    m = au.ffprobe(str(wav))
    assert (m["format"], m["sample_rate"], m["channels"]) == ("wav", 16000, 1) and m["duration_s"] == pytest.approx(4, abs=0.05)
    assert au.ffprobe(str(mp3))["codec"] == "mp3"
    assert au.ffprobe(str(flac))["format"] == "flac"
    assert au.ffprobe(str(low))["sample_rate"] == 8000


def test_garbage_and_empty_files_are_corrupt(tmp_path):
    bad = tmp_path / "bad.wav"
    bad.write_bytes(os.urandom(4000))
    empty = tmp_path / "empty.mp3"
    empty.write_bytes(b"")
    for p in (bad, empty):
        with pytest.raises(au.CorruptAudio):
            au.ffprobe(str(p))


def test_truncated_upload_is_caught_even_though_it_probes_fine(mkaudio):
    """An interrupted upload keeps a valid header (so ffprobe passes) but holds only part of the audio."""
    flac = mkaudio.transcode(mkaudio("t.wav", 8), "t.flac")
    declared = au.ffprobe(str(flac))["duration_s"]
    assert au.decode_errors(str(flac), declared) == []
    data = flac.read_bytes()
    cut = flac.with_name("cut.flac")
    cut.write_bytes(data[: int(len(data) * 0.6)])
    assert au.ffprobe(str(cut))["duration_s"] == pytest.approx(declared, abs=0.1)
    assert au.decode_errors(str(cut), declared) != []  # FFmpeg's own decode errors, or the decoded-vs-declared duration check


def test_quality_tiers(mkaudio):
    q = au.analyze_quality(str(mkaudio("clean.wav", 8)), 16000)
    assert q.tier == "high" and q.clipping_ratio == 0 and q.snr_db > 20
    quiet = au.analyze_quality(str(mkaudio("quiet.wav", 8, level=0.003, noise=0.0002)), 16000)
    assert quiet.tier == "low" and quiet.rms_db < -40
    loud = write_wav(mkaudio.dir / "clip.wav", np.clip(speechlike(8, 16000, 1) * 12, -1, 1))
    c = au.analyze_quality(str(loud), 16000)
    assert c.clipping_ratio > 0.01 and c.tier != "high"
    silent = write_wav(mkaudio.dir / "sil.wav", np.random.default_rng(0).normal(0, 1e-5, 16000 * 3).astype("float32"))
    assert au.analyze_quality(str(silent), 16000).silence_ratio > 0.98


def test_low_sample_rate_lowers_the_score():
    assert au.score_quality(16000, -25, 0, 0.2, 30) == 100
    assert au.score_quality(8000, -25, 0, 0.2, 30) == 85
    assert au.score_quality(4000, -45, 0.02, 0.6, 5) == 0


def test_fingerprint_matches_reencoded_audio_but_not_different_audio(mkaudio):
    base = mkaudio("a.wav", 10, seed=1)
    fa = au.fingerprint(str(base))
    for variant in (mkaudio.transcode(base, "a.mp3", "-b:a", "48k"), mkaudio.transcode(base, "a8.wav", "-ar", "8000"),
                    mkaudio.transcode(base, "q.wav", "-af", "volume=0.4")):
        assert au.fp_distance(fa, au.fingerprint(str(variant))) < 0.2
    assert au.fp_distance(fa, au.fingerprint(str(mkaudio("o.wav", 10, seed=2)))) > 0.35


def test_fingerprint_serialization_roundtrip(mkaudio):
    fp = au.fingerprint(str(mkaudio("a.wav", 5)))
    assert (au.fp_from_bytes(au.fp_to_bytes(fp)) == fp).all()


def test_decoding_is_streamed_in_bounded_blocks(mkaudio):
    blocks = list(au.stream_pcm(str(mkaudio("long.wav", 120, seed=3)), 16000))
    assert len(blocks) == 12 and max(b.size for b in blocks) == 160_000  # 10 s blocks, regardless of file length
