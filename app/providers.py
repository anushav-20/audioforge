"""AI providers for transcription (ElevenLabs Speech-to-Text) and metadata (OpenAI). Mocks when no key is set."""
import hashlib
import re
from collections import Counter
from dataclasses import dataclass
from pathlib import Path

import httpx

from .config import get_settings
from .resilience import ProviderError, call_provider


@dataclass
class Transcription:
    text: str
    language: str
    confidence: float | None


@dataclass
class Meta:
    summary: str
    tags: list[str]


def _check(resp: httpx.Response, name: str):
    if resp.status_code < 400:
        return
    raise ProviderError(f"{name} HTTP {resp.status_code}: {resp.text[:200]}", retryable=resp.status_code == 429 or resp.status_code >= 500)


class ElevenLabsTranscriber:
    name = "elevenlabs"

    def __init__(self, api_key: str, client: httpx.Client | None = None):
        s = get_settings()
        self.client = client or httpx.Client(base_url=s.elevenlabs_base_url, timeout=s.provider_timeout_seconds)
        self.key, self.model = api_key, s.elevenlabs_stt_model

    def transcribe(self, path: str, filename: str) -> Transcription:
        def _do() -> Transcription:
            with open(path, "rb") as f:  # streamed from disk, never fully in memory
                resp = self.client.post("/v1/speech-to-text", headers={"xi-api-key": self.key}, data={"model_id": self.model},
                                        files={"file": (filename, f, "application/octet-stream")})
            _check(resp, self.name)
            body = resp.json()
            return Transcription((body.get("text") or "").strip(), body.get("language_code") or "und", body.get("language_probability"))

        return call_provider(self.name, _do)


class MockTranscriber:
    """Deterministic offline stand-in. Language hint: a `lang-xx` token in the filename (default `en`)."""
    name = "mock-stt"

    def transcribe(self, path: str, filename: str) -> Transcription:
        m = re.search(r"lang-([a-z]{2})", filename.lower())
        lang = m.group(1) if m else "en"
        digest = hashlib.sha256(Path(path).read_bytes()[:65536]).hexdigest()
        words = ["audio", "sample", "voice", "dataset", "recording", "speaker", "clip", "training"]
        picked = [words[int(digest[i:i + 2], 16) % len(words)] for i in range(0, 12, 2)]
        return Transcription(f"[mock transcript] {' '.join(picked)}", lang, 0.99)


class OpenAIMetadata:
    name = "openai"

    def __init__(self, api_key: str, client: httpx.Client | None = None):
        s = get_settings()
        self.client = client or httpx.Client(base_url=s.openai_base_url, timeout=s.provider_timeout_seconds)
        self.key, self.model = api_key, s.openai_model

    def describe(self, transcript: str) -> Meta:
        def _do() -> Meta:
            resp = self.client.post("/v1/chat/completions", headers={"Authorization": f"Bearer {self.key}"}, json={
                "model": self.model, "temperature": 0, "response_format": {"type": "json_object"},
                "messages": [{"role": "system", "content": 'Return JSON {"summary": one sentence, "tags": up to 5 lowercase topic keywords}.'},
                             {"role": "user", "content": transcript[:6000]}]})
            _check(resp, self.name)
            import json

            data = json.loads(resp.json()["choices"][0]["message"]["content"])
            return Meta(str(data.get("summary", ""))[:500], [str(t).lower() for t in data.get("tags", [])][:5])

        return call_provider(self.name, _do)


class HeuristicMetadata:
    name = "heuristic"
    STOP = set("the a an and or of to in is it that this for on with was are be as at by from".split())

    def describe(self, transcript: str) -> Meta:
        words = [w for w in re.findall(r"[a-zA-Z']{3,}", transcript.lower()) if w not in self.STOP and w != "mock" and w != "transcript"]
        tags = [w for w, _ in Counter(words).most_common(5)]
        return Meta(transcript[:160], tags)


def get_transcriber():
    s = get_settings()
    return ElevenLabsTranscriber(s.elevenlabs_api_key) if s.elevenlabs_api_key else MockTranscriber()


def get_metadata_provider():
    s = get_settings()
    return OpenAIMetadata(s.openai_api_key) if s.openai_api_key else HeuristicMetadata()
