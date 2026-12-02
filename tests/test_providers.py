import json

import httpx
import pytest

from app.providers import ElevenLabsTranscriber, MockTranscriber, OpenAIMetadata
from app.resilience import CircuitBreaker, CircuitOpenError, ProviderError, call_provider, reset_breakers


@pytest.fixture(autouse=True)
def _reset():
    reset_breakers()


def test_elevenlabs_request_shape_and_retry(tmp_path):
    audio = tmp_path / "clip.wav"
    audio.write_bytes(b"RIFFfake-audio-bytes")
    seen = []

    def handler(req: httpx.Request) -> httpx.Response:
        seen.append(req)
        if len(seen) == 1:
            return httpx.Response(503, text="busy")
        return httpx.Response(200, json={"text": " bonjour le monde ", "language_code": "fra", "language_probability": 0.97})

    client = httpx.Client(base_url="https://api.elevenlabs.io", transport=httpx.MockTransport(handler))
    t = ElevenLabsTranscriber("xi-key", client=client).transcribe(str(audio), "clip.wav")
    assert (t.text, t.language, t.confidence) == ("bonjour le monde", "fra", 0.97)
    req = seen[-1]
    assert req.url.path == "/v1/speech-to-text" and req.headers["xi-api-key"] == "xi-key"
    assert b'name="model_id"' in req.content and b"scribe_v1" in req.content and b"RIFFfake-audio-bytes" in req.content
    assert len(seen) == 2                                         # one 503, one retry


def test_client_errors_are_not_retried(tmp_path):
    audio = tmp_path / "a.wav"
    audio.write_bytes(b"x")
    calls = []
    client = httpx.Client(base_url="https://x", transport=httpx.MockTransport(lambda r: calls.append(1) or httpx.Response(422, text="unsupported")))
    with pytest.raises(ProviderError) as e:
        ElevenLabsTranscriber("k", client=client).transcribe(str(audio), "a.wav")
    assert e.value.retryable is False and len(calls) == 1


def test_openai_metadata_parses_json_mode():
    def handler(req):
        body = json.loads(req.content)
        assert body["response_format"] == {"type": "json_object"} and req.headers["authorization"] == "Bearer sk-x"
        return httpx.Response(200, json={"choices": [{"message": {"content": json.dumps({"summary": "A greeting.", "tags": ["Hello", "Greeting"]})}}]})
    meta = OpenAIMetadata("sk-x", client=httpx.Client(base_url="https://x", transport=httpx.MockTransport(handler))).describe("hello there")
    assert meta.summary == "A greeting." and meta.tags == ["hello", "greeting"]


def test_mock_transcriber_is_deterministic(tmp_path):
    p = tmp_path / "a.wav"
    p.write_bytes(b"abc" * 100)
    a, b = MockTranscriber().transcribe(str(p), "x_lang-pt.wav"), MockTranscriber().transcribe(str(p), "x_lang-pt.wav")
    assert a == b and a.language == "pt"


def test_breaker_opens_fails_fast_and_recovers():
    calls = []

    def down():
        calls.append(1)
        raise ProviderError("503", retryable=True)

    for _ in range(5):
        with pytest.raises(ProviderError):
            call_provider("p", down, retries=0)
    n = len(calls)
    with pytest.raises(CircuitOpenError):
        call_provider("p", down, retries=0)
    assert len(calls) == n

    now = [0.0]
    b = CircuitBreaker("x", threshold=2, reset_seconds=10, clock=lambda: now[0])
    b.failure(); b.failure()
    assert b.state == "open" and not b.allow()
    now[0] = 11
    assert b.state == "half_open" and b.allow() and not b.allow()      # one probe at a time
    b.success()
    assert b.state == "closed"


def test_backoff_delays_grow_and_are_capped():
    delays = []
    with pytest.raises(ProviderError):
        call_provider("q", lambda: (_ for _ in ()).throw(httpx.ConnectError("down")), retries=4, base_delay=1, max_delay=4, sleep=delays.append)
    assert len(delays) == 4 and all(0.5 * b <= d <= b for d, b in zip(delays, [1, 2, 4, 4], strict=True))
