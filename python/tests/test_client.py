"""Unit tests for trelis Python SDK using offline httpx.MockTransport."""

from __future__ import annotations

import base64
import hashlib
import hmac
import json
import time
from typing import Any

import httpx
import pytest

from trelis import (
    AsyncTrelisClient,
    TrelisClient,
    TrelisError,
    VoiceAgentSession,
    WebhookVerificationError,
    verify_webhook_signature,
)
import trelis.client as client_mod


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
        assert "model=streaming-transcription&" in ws_asr._ws_url
        ws_asr_pinned = client.realtime.streaming_asr(
            model="streaming-transcription-2.5",
            language="en",
            turn_detection="advisory",
            include_fillers=False,
            keywords=["Trelis", "Smith, Jones"],
            script="hinglish",
        )
        assert "model=streaming-transcription-2.5&" in ws_asr_pinned._ws_url
        assert "turn_detection=advisory" in ws_asr_pinned._ws_url
        assert "include_fillers=false" in ws_asr_pinned._ws_url
        assert "script=hinglish" in ws_asr_pinned._ws_url
        assert "keywords=" in ws_asr_pinned._ws_url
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


class _FakeWebSocket:
    def __init__(self, incoming: list[dict[str, Any]]) -> None:
        self._incoming = [json.dumps(item) for item in incoming]
        self.sent: list[Any] = []
        self.closed = False

    async def recv(self) -> str:
        if not self._incoming:
            raise EOFError("no more messages")
        return self._incoming.pop(0)

    async def send(self, data: Any) -> None:
        self.sent.append(data)

    async def close(self) -> None:
        self.closed = True

    def __aiter__(self):
        return self

    async def __anext__(self) -> str:
        if not self._incoming:
            raise StopAsyncIteration
        return self._incoming.pop(0)


async def test_voice_agent_handshake_streaming_and_tools(monkeypatch):
    audio_bytes = b"\x01\x02\x03\x04"
    fake_ws = _FakeWebSocket(
        [
            {"type": "ready", "model": "cascade-1", "output_sample_rate": 24000, "request_id": "req_va_1"},
            {"type": "session.started", "model": "cascade-1", "output_sample_rate": 24000, "request_id": "req_va_1"},
            {"type": "user.text.delta", "delta": "Where is order B42?"},
            {"type": "agent.tool_call", "call_id": "call_1", "name": "lookup_order", "arguments": {"order_id": "B42"}},
            {"type": "agent.text.delta", "delta": "It is out for delivery."},
            {"type": "agent.audio.delta", "audio": base64.b64encode(audio_bytes).decode("ascii"), "sample_rate": 24000},
            {"type": "done", "connected_seconds": 4.2, "cost_usd": 0.001},
        ]
    )
    connect_calls: list[tuple[str, dict[str, Any]]] = []

    async def fake_connect(url: str, **kwargs: Any) -> _FakeWebSocket:
        connect_calls.append((url, kwargs))
        return fake_ws

    monkeypatch.setattr(client_mod.websockets, "connect", fake_connect)

    tools = [
        {
            "type": "function",
            "function": {
                "name": "lookup_order",
                "description": "Look up an order.",
                "parameters": {"type": "object", "properties": {"order_id": {"type": "string"}}},
            },
        }
    ]
    async with AsyncTrelisClient(api_key="tk_live_test") as client:
        session = client.realtime.voice_agent(
            system_prompt="You answer calls for a bakery.",
            voice_preset="maya",
            greeting="Hello! How can I help?",
            tools=tools,
            playback_hold=True,
            turn_patience="patient",
            max_hold_s=10.0,
            input_encoding="mulaw",
            input_sample_rate=8000,
        )
        assert isinstance(session, VoiceAgentSession)
        async with session:
            assert session.request_id == "req_va_1"
            assert session.output_sample_rate == 24000
            await session.send_audio(b"\x00" * 160)
            await session.send_text("Hi")
            await session.ping()

            received_audio = bytearray()
            types_seen: list[str] = []
            async for ev in session:
                types_seen.append(ev["type"])
                if ev["type"] == "agent.tool_call":
                    await session.send_tool_result(ev["call_id"], {"status": "out for delivery"})
                    await session.cancel_tool(["call_other"])
                elif ev["type"] == "agent.audio.delta":
                    received_audio += VoiceAgentSession.decode_audio(ev)
            await session.finish()

    assert len(connect_calls) == 1
    ws_url, ws_kwargs = connect_calls[0]
    assert ws_url.startswith("wss://api.trelis.com/v1/duplex/speech?")
    assert "model=cascade" in ws_url
    assert "language=en" in ws_url
    assert "input_encoding=mulaw" in ws_url
    assert "input_sample_rate=8000" in ws_url
    assert ws_kwargs["additional_headers"] == {"Authorization": "Bearer tk_live_test"}

    start_msg = json.loads(fake_ws.sent[0])
    assert start_msg == {
        "type": "session.start",
        "system_prompt": "You answer calls for a bakery.",
        "voice_preset": "maya",
        "greeting": "Hello! How can I help?",
        "tools": tools,
        "playback_hold": True,
        "turn_patience": "patient",
        "max_hold_s": 10.0,
    }
    assert fake_ws.sent[1] == b"\x00" * 160
    assert json.loads(fake_ws.sent[2]) == {"type": "user.text", "delta": "Hi"}
    assert json.loads(fake_ws.sent[3]) == {"type": "ping"}
    assert json.loads(fake_ws.sent[4]) == {
        "type": "tool.result",
        "call_id": "call_1",
        "content": {"status": "out for delivery"},
    }
    assert json.loads(fake_ws.sent[5]) == {"type": "tool.cancel", "call_ids": ["call_other"]}
    assert json.loads(fake_ws.sent[6]) == {"type": "end"}
    assert bytes(received_audio) == audio_bytes
    assert types_seen == ["user.text.delta", "agent.tool_call", "agent.text.delta", "agent.audio.delta", "done"]
    assert fake_ws.closed is True


async def test_voice_agent_retries_transient_error_and_fails_on_config_error(monkeypatch):
    sockets = [
        _FakeWebSocket([{"type": "error", "code": "backend_unavailable", "detail": "Busy"}]),
        _FakeWebSocket(
            [
                {"type": "ready", "model": "cascade-1", "output_sample_rate": 24000},
                {"type": "session.started", "model": "cascade-1", "output_sample_rate": 24000, "request_id": "req_ok"},
            ]
        ),
    ]
    attempts = 0

    async def fake_connect(url: str, **kwargs: Any) -> _FakeWebSocket:
        nonlocal attempts
        attempts += 1
        return sockets.pop(0)

    monkeypatch.setattr(client_mod.websockets, "connect", fake_connect)

    async with AsyncTrelisClient(api_key="tk_live_test") as client:
        sess = client.realtime.voice_agent(max_retries=2)
        sess._retry_delays = (0.0,)
        async with sess:
            assert sess.request_id == "req_ok"
    assert attempts == 2

    # Non-retryable error fails on the first attempt without retrying.
    attempts = 0
    bad_ws = _FakeWebSocket(
        [
            {"type": "ready", "model": "cascade-1"},
            {"type": "error", "code": "invalid_config", "detail": "Bad voice_preset"},
        ]
    )

    async def fake_connect_bad(url: str, **kwargs: Any) -> _FakeWebSocket:
        nonlocal attempts
        attempts += 1
        return bad_ws

    monkeypatch.setattr(client_mod.websockets, "connect", fake_connect_bad)

    async with AsyncTrelisClient(api_key="tk_live_test") as client:
        sess = client.realtime.voice_agent(voice_preset="unknown", max_retries=2)
        sess._retry_delays = (0.0,)
        with pytest.raises(TrelisError) as exc_info:
            async with sess:
                pass
    assert exc_info.value.code == "invalid_config"
    assert attempts == 1
    assert bad_ws.closed is True
