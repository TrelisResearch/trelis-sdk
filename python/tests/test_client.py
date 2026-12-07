"""Unit tests for trelis Python SDK using offline httpx.MockTransport."""

from __future__ import annotations

import hashlib
import hmac
import json
import time

import httpx
import pytest

from trelis import AsyncTrelisClient, TrelisClient, WebhookVerificationError, verify_webhook_signature


def test_sync_separate_polls_and_downloads_artifacts():
    calls: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        calls.append(f"{request.method} {request.url.path}")
        if request.url.path == "/v1/audio/separate":
            return httpx.Response(202, json={"job_id": "job_sep_1", "service": "speaker-separation", "status": "queued"})
        if request.url.path == "/v1/jobs/job_sep_1":
            return httpx.Response(
                200,
                json={
                    "job_id": "job_sep_1",
                    "service": "speaker-separation",
                    "status": "completed",
                    "cost_usd": 0.002,
                    "artifacts": [{"name": "transcript.json"}, {"name": "spk0.flac"}],
                },
            )
        if request.url.path.endswith("/artifacts/transcript.json"):
            return httpx.Response(200, json={"turns": [{"speaker": "spk0", "text": "Hi"}]})
        if request.url.path.endswith("/artifacts/spk0.flac"):
            return httpx.Response(200, content=b"fLaC_mock")
        return httpx.Response(404)

    http = httpx.Client(base_url="https://api.trelis.com", transport=httpx.MockTransport(handler))
    with TrelisClient(api_key="tk_live_test", http_client=http) as client:
        res = client.audio.separate(b"RIFFdemo", wait=True, poll_interval=0.01)

    assert res.job_id == "job_sep_1"
    assert res.artifacts["transcript.json"]["turns"][0]["text"] == "Hi"
    assert res.artifacts["spk0.flac"] == b"fLaC_mock"
    assert calls[0] == "POST /v1/audio/separate"


def test_sync_transcribe_tts_and_chat():
    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/v1/audio/transcriptions":
            return httpx.Response(200, json={"text": "नमस्ते world", "model": "tara", "language": "hi-en", "duration_s": 2.0})
        if request.url.path == "/v1/audio/speech":
            return httpx.Response(200, content=b"ID3mockmp3")
        if request.url.path == "/v1/chat/completions":
            return httpx.Response(
                200,
                json={
                    "model": "gemma-4-e4b-conversational",
                    "choices": [{"message": {"content": "Your blue bike is ready."}}],
                    "usage": {"prompt_tokens": 120, "completion_tokens": 8, "prompt_tokens_details": {"cached_tokens": 80}},
                },
            )
        return httpx.Response(404)

    http = httpx.Client(base_url="https://api.trelis.com", transport=httpx.MockTransport(handler))
    with TrelisClient(api_key="tk_live_test", http_client=http) as client:
        asr = client.audio.transcribe(b"RIFFwav", model="tara")
        assert asr.text == "नमस्ते world"
        audio = client.audio.speech(input="Bonjour!", model="multilingual-eu-tts")
        assert audio == b"ID3mockmp3"
        chat = client.chat.complete([{"role": "user", "content": "Is bike B42 ready?"}])
        assert chat.text == "Your blue bike is ready."
        assert chat.cached_tokens == 80


async def test_async_client_and_realtime_urls():
    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.path == "/v1/audio/speech":
            return httpx.Response(200, content=b"wavdata")
        return httpx.Response(404)

    http = httpx.AsyncClient(base_url="https://api.trelis.com", transport=httpx.MockTransport(handler))
    async with AsyncTrelisClient(api_key="tk_live_test", http_client=http) as client:
        data = await client.audio.speech(input="أهلاً")
        assert data == b"wavdata"
        ws_asr = client.realtime.streaming_asr(language="en")
        assert ws_asr._ws_url.startswith("wss://api.trelis.com/v1/audio/transcriptions/stream?")
        ws_dup = client.realtime.duplex_text(input_mode="audio")
        assert ws_dup._ws_url.startswith("wss://api.trelis.com/v1/duplex/text?")
        assert "input_mode=audio" in ws_dup._ws_url


def test_webhook_signature_verification():
    payload = b'{"job_id":"job_1","status":"completed"}'
    secret = "whsec_test_secret_123456"
    ts = int(time.time())
    digest = hmac.new(secret.encode(), f"{ts}.".encode() + payload, hashlib.sha256).hexdigest()
    assert verify_webhook_signature(payload, f"t={ts},v1={digest}", secret, now_ts=ts) is True

    with pytest.raises(WebhookVerificationError):
        verify_webhook_signature(payload, f"t={ts},v1={'0'*64}", secret, now_ts=ts)
