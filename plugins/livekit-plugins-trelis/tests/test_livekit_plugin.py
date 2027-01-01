"""Offline unit tests for livekit-plugins-trelis."""

from __future__ import annotations

import asyncio
import json
from typing import Any
from urllib.parse import parse_qs, urlsplit

import httpx
import pytest
from livekit import rtc
from livekit.agents import APIConnectOptions, APIStatusError, APITimeoutError
from livekit.agents import stt as lk_stt
from livekit.agents import tts as lk_tts
from livekit.plugins.trelis import (
    STT,
    TTS,
    ChunkedStream,
    RecognizeStream,
    SpeechEventType,
    __version__,
    create_llm,
)
from livekit.plugins.trelis.stt import map_trelis_asr_event


class _FakeWebSocket:
    """Minimal in-memory WebSocket double for testing RecognizeStream and stream_pcm16."""

    def __init__(self, script: list[dict[str, Any]]) -> None:
        self.sent: list[Any] = []
        self.closed = False
        self._incoming: asyncio.Queue[str | None] = asyncio.Queue()
        self._script = list(script)
        self._done_delivered = False

    async def send(self, data: Any) -> None:
        self.sent.append(data)
        if data == "done" and not self._done_delivered:
            self._done_delivered = True
            for item in self._script:
                await self._incoming.put(json.dumps(item))
            await self._incoming.put(None)

    async def close(self) -> None:
        self.closed = True
        await self._incoming.put(None)

    def __aiter__(self):
        return self

    async def __anext__(self) -> str:
        item = await self._incoming.get()
        if item is None:
            raise StopAsyncIteration
        return item


def _pcm_frame(samples: int = 1600, sample_rate: int = 16000) -> rtc.AudioFrame:
    return rtc.AudioFrame(
        data=b"\x01\x00" * samples,
        sample_rate=sample_rate,
        num_channels=1,
        samples_per_channel=samples,
    )


def test_stt_inheritance_url_and_event_mapping():
    stt = STT(
        api_key="tk_live_test",
        language="en",
        turn_detection="auto",
        script="hinglish",
        keywords=["Trelis", "Smith, Jones"],
        extra={"silence_backstop_s": 5},
    )
    assert isinstance(stt, lk_stt.STT)
    assert stt.model == "streaming-transcription"
    assert stt.provider == "trelis"
    assert stt.capabilities.streaming is True
    assert stt.capabilities.interim_results is True
    assert stt.capabilities.diarization is False
    assert stt.capabilities.offline_recognize is True
    assert stt.capabilities.manual_flush is False

    url = stt.build_ws_url()
    assert url.startswith("wss://api.trelis.com/v1/audio/transcriptions/stream?")
    assert "model=streaming-transcription&" in url
    assert "language=en" in url
    assert "script=hinglish" in url
    query = parse_qs(urlsplit(url).query)
    assert json.loads(query["keywords"][0]) == ["Trelis", "Smith, Jones"]
    assert query["silence_backstop_s"] == ["5"]

    ms_stt = STT(
        api_key="tk_live_test",
        model="streaming-multispeaker-transcription-1",
        mode="clean",
    )
    assert ms_stt.capabilities.diarization is True
    ms_url = ms_stt.build_ws_url()
    assert "model=streaming-multispeaker-transcription-1" in ms_url
    assert "mode=clean" in ms_url
    assert "include_fillers" not in ms_url  # The API refuses the two together when they disagree.

    pinned_stt = STT(api_key="tk_live_test", model="streaming-transcription-2.5", turn_detection="advisory")
    assert "model=streaming-transcription-2.5&" in pinned_stt.build_ws_url()
    assert "turn_detection=advisory" in pinned_stt.build_ws_url()

    manual_stt = STT(api_key="tk_live_test", turn_detection="manual")
    assert manual_stt.capabilities.manual_flush is True

    ev_partial = map_trelis_asr_event(
        {"type": "turn.eager_end", "text": "check my balance"}
    )
    assert ev_partial is not None
    assert ev_partial.type is SpeechEventType.INTERIM_TRANSCRIPT
    assert ev_partial.is_eager_end is True

    ev_final = map_trelis_asr_event(
        {"type": "turn.end", "text": "Check my balance.", "language": "en"}
    )
    assert ev_final is not None
    assert ev_final.type is SpeechEventType.FINAL_TRANSCRIPT
    assert ev_final.text == "Check my balance."


async def test_stt_recognize_stream_lifecycle():
    fake_ws = _FakeWebSocket(
        [
            {"type": "connected", "request_id": "req_stream_1"},
            {"type": "turn.start"},
            {"type": "turn.update", "text": "check my", "language": "en"},
            {"type": "turn.eager_end", "text": "check my balance", "language": "en"},
            {"type": "turn.end", "text": "Check my balance.", "language": "en"},
            {"type": "done", "audio_s": 0.2},
        ]
    )
    connect_calls: list[tuple[str, dict[str, str]]] = []

    stt = STT(api_key="tk_live_test", language="en", turn_detection="manual")

    async def fake_connect(
        url: str, headers: dict[str, str], *, timeout: float
    ) -> _FakeWebSocket:
        del timeout
        connect_calls.append((url, headers))
        return fake_ws

    stt._connect_ws = fake_connect  # type: ignore[method-assign]

    stream = stt.stream(conn_options=APIConnectOptions(max_retry=0))
    assert isinstance(stream, RecognizeStream)
    assert isinstance(stream, lk_stt.RecognizeStream)

    stream.push_frame(_pcm_frame(1600, 16000))
    stream.flush()
    stream.end_input()

    events = [ev async for ev in stream]
    await stream.aclose()

    assert len(connect_calls) == 1
    assert connect_calls[0][1]["Authorization"] == "Bearer tk_live_test"
    assert "finalize" in fake_ws.sent
    assert "done" in fake_ws.sent
    assert fake_ws.closed is True

    types = [ev.type for ev in events]
    assert types == [
        lk_stt.SpeechEventType.START_OF_SPEECH,
        lk_stt.SpeechEventType.INTERIM_TRANSCRIPT,
        lk_stt.SpeechEventType.PREFLIGHT_TRANSCRIPT,
        lk_stt.SpeechEventType.FINAL_TRANSCRIPT,
        lk_stt.SpeechEventType.END_OF_SPEECH,
        lk_stt.SpeechEventType.RECOGNITION_USAGE,
    ]
    assert events[1].alternatives[0].text == "check my"
    assert events[2].alternatives[0].text == "check my balance"
    assert events[3].alternatives[0].text == "Check my balance."
    assert str(events[3].alternatives[0].language) == "en"
    assert events[3].request_id == "req_stream_1"
    assert events[5].recognition_usage is not None
    assert events[5].recognition_usage.audio_duration == pytest.approx(0.2)


async def test_stt_sync_recognize_and_legacy_stream_pcm16():
    captured_path: list[str] = []

    def handler(req: httpx.Request) -> httpx.Response:
        captured_path.append(req.url.path)
        assert req.headers["Authorization"] == "Bearer tk_live_test"
        return httpx.Response(
            200,
            json={
                "request_id": "req_sync_1",
                "model": "streaming-transcription-2.5",
                "language": "en",
                "text": "Hello Trelis.",
                "duration_s": 0.1,
                "cost_usd": 0.0001,
            },
        )

    http = httpx.AsyncClient(
        base_url="https://api.trelis.com", transport=httpx.MockTransport(handler)
    )
    stt = STT(api_key="tk_live_test", language="en", http_client=http)
    event = await stt.recognize(
        _pcm_frame(1600, 16000), conn_options=APIConnectOptions(max_retry=0)
    )
    assert captured_path == ["/v1/audio/transcriptions"]
    assert event.type is lk_stt.SpeechEventType.FINAL_TRANSCRIPT
    assert event.request_id == "req_sync_1"
    assert event.alternatives[0].text == "Hello Trelis."
    assert str(event.alternatives[0].language) == "en"

    fake_ws = _FakeWebSocket(
        [
            {"type": "turn.end", "text": "Legacy stream.", "language": "en"},
            {"type": "done"},
        ]
    )

    async def fake_connect(
        url: str, headers: dict[str, str], *, timeout: float
    ) -> _FakeWebSocket:
        del url, headers, timeout
        return fake_ws

    stt._connect_ws = fake_connect  # type: ignore[method-assign]

    async def _frames():
        yield b"\x00\x01" * 160

    legacy_events = [ev async for ev in stt.stream_pcm16(_frames())]
    assert [ev.type for ev in legacy_events] == [
        SpeechEventType.FINAL_TRANSCRIPT,
        SpeechEventType.END_OF_SPEECH,
    ]
    assert legacy_events[0].text == "Legacy stream."
    await http.aclose()


@pytest.mark.asyncio
async def test_multispeaker_uses_the_configured_connection_timeout():
    # A fallback adapter relies on this to move on to its next provider.
    timeouts: list[float] = []

    async def times_out(url: str, headers: dict[str, str], *, timeout: float) -> None:
        del url, headers
        timeouts.append(timeout)
        raise TimeoutError

    stt = STT(api_key="tk_live_test", model="streaming-multispeaker-transcription")
    stt._connect_ws = times_out  # type: ignore[method-assign]
    stream = stt.stream(conn_options=APIConnectOptions(max_retry=0, timeout=0.1))
    with pytest.raises(APITimeoutError):
        await asyncio.wait_for(anext(stream), timeout=5)
    await stream.aclose()
    assert timeouts == [0.1]


def test_tts_settings_and_request_body():
    assert __version__ == "0.3.2"

    tts_en = TTS(
        api_key="tk_live_test", model="streaming-text-to-speech-en", voice="aoife"
    )
    assert isinstance(tts_en, lk_tts.TTS)
    assert tts_en.sample_rate == 24000
    assert tts_en.num_channels == 1
    assert tts_en.model == "streaming-text-to-speech-en"
    assert tts_en.provider == "trelis"

    tts_eu = TTS(api_key="tk_live_test", model="multilingual-eu-tts", language="fr")
    assert tts_eu.sample_rate == 24000
    assert tts_eu.build_request_body("Bonjour!") == {
        "model": "multilingual-eu-tts",
        "voice": "default",
        "input": "Bonjour!",
        "response_format": "pcm",
        "stream": True,
        "language": "fr",
    }

    tts_override = TTS(
        api_key="tk_live_test", model="multilingual-eu-tts", sample_rate=48000, extra={"speed": 1.1}
    )
    assert tts_override.sample_rate == 48000
    assert tts_override.build_request_body("Hi")["speed"] == 1.1


@pytest.mark.parametrize("output_rate", [24000, 48000])
async def test_tts_sends_the_rate_it_announces(output_rate: int):
    """The API may change a model's rate. One second must stay one second."""

    def handler(_: httpx.Request) -> httpx.Response:
        return httpx.Response(
            200, content=bytes(48000 * 2), headers={"X-Trelis-Sample-Rate": "48000"}
        )

    http = httpx.AsyncClient(
        base_url="https://api.trelis.com", transport=httpx.MockTransport(handler)
    )
    tts = TTS(api_key="tk_live_test", model="tts", sample_rate=output_rate, http_client=http)
    frames = [ev.frame async for ev in tts.synthesize("Hello")]
    assert {frame.sample_rate for frame in frames} == {output_rate}
    assert sum(frame.duration for frame in frames) == pytest.approx(1.0, abs=0.02)


async def test_tts_chunked_stream_and_llm_config():
    seen_bodies: list[dict[str, Any]] = []
    pcm_payload = b"\x01\x02\x03\x04" * 240

    def handler(req: httpx.Request) -> httpx.Response:
        assert req.url.path == "/v1/audio/speech"
        assert req.headers["Authorization"] == "Bearer tk_live_test"
        seen_bodies.append(json.loads(req.content.decode("utf-8")))
        return httpx.Response(
            200,
            content=pcm_payload,
            headers={
                "X-Trelis-Request-Id": "req_tts_1",
                "X-Trelis-Sample-Rate": "24000",
            },
        )

    http = httpx.AsyncClient(
        base_url="https://api.trelis.com", transport=httpx.MockTransport(handler)
    )
    tts = TTS(
        api_key="tk_live_test",
        model="streaming-text-to-speech-en",
        voice="aoife",
        http_client=http,
    )
    stream = tts.synthesize(
        "Hello from Trelis!", conn_options=APIConnectOptions(max_retry=0)
    )
    assert isinstance(stream, ChunkedStream)
    assert isinstance(stream, lk_tts.ChunkedStream)

    audio_events = [ev async for ev in stream]
    await stream.aclose()

    assert len(seen_bodies) == 1
    assert seen_bodies[0]["model"] == "streaming-text-to-speech-en"
    assert seen_bodies[0]["voice"] == "aoife"
    assert seen_bodies[0]["input"] == "Hello from Trelis!"
    assert seen_bodies[0]["response_format"] == "pcm"
    assert seen_bodies[0]["stream"] is True

    combined = b"".join(bytes(ev.frame.data) for ev in audio_events)
    assert combined == pcm_payload
    assert all(ev.frame.sample_rate == 24000 for ev in audio_events)
    assert all(ev.frame.num_channels == 1 for ev in audio_events)
    assert audio_events[0].request_id == "req_tts_1"

    cfg = create_llm(api_key="tk_live_test")
    assert cfg.model == "gemma-4-e4b-conversational"
    assert cfg.base_url == "https://api.trelis.com/v1"
    await http.aclose()


async def test_tts_http_error_raises_api_status_error():
    def handler(_req: httpx.Request) -> httpx.Response:
        return httpx.Response(401, text="Invalid API key.")

    http = httpx.AsyncClient(
        base_url="https://api.trelis.com", transport=httpx.MockTransport(handler)
    )
    tts = TTS(
        api_key="tk_live_bad", model="streaming-text-to-speech-en", http_client=http
    )
    stream = tts.synthesize("Hello", conn_options=APIConnectOptions(max_retry=0))
    with pytest.raises(APIStatusError) as exc_info:
        await stream.collect()
    await stream.aclose()
    assert exc_info.value.status_code == 401
    await http.aclose()
