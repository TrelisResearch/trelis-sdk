"""Offline unit tests for pipecat-trelis."""

from __future__ import annotations

import asyncio
import json
import time
from typing import Any
from urllib.parse import parse_qs, urlsplit

import httpx
from pipecat.frames.frames import (
    EndFrame,
    ErrorFrame,
    Frame,
    InputAudioRawFrame,
    InterimTranscriptionFrame,
    MetricsFrame,
    TranscriptionFinalizedFrame,
    TranscriptionFrame,
    TTSAudioRawFrame,
    TTSSpeakFrame,
    TTSStartedFrame,
    TTSStoppedFrame,
    VADUserStartedSpeakingFrame,
    VADUserStoppedSpeakingFrame,
)
from pipecat.metrics.metrics import (
    STTUsageMetricsData,
    TTFBMetricsData,
    TTSUsageMetricsData,
)
from pipecat.observers.base_observer import BaseObserver, FramePushed
from pipecat.pipeline.pipeline import Pipeline
from pipecat.pipeline.worker import PipelineParams, PipelineWorker
from pipecat.processors.frame_processor import FrameDirection, FrameProcessor
from pipecat.services.stt_service import STTService
from pipecat.services.tts_service import TTSService
from pipecat.transcriptions.language import Language
from pipecat.workers.runner import WorkerRunner
from pipecat_trelis import (
    TrelisSTTService,
    TrelisSTTSettings,
    TrelisTTSService,
    TrelisTTSSettings,
    create_llm_service,
    default_sample_rate_for_model,
    map_ws_event_to_frame,
)
from websockets.protocol import State


class _FrameRecorder(FrameProcessor):
    def __init__(self) -> None:
        super().__init__()
        self.frames: list[Frame] = []

    async def process_frame(self, frame: Frame, direction: FrameDirection) -> None:
        await super().process_frame(frame, direction)
        self.frames.append(frame)
        await self.push_frame(frame, direction)


class _ErrorObserver(BaseObserver):
    def __init__(self, source_type: type = STTService) -> None:
        super().__init__()
        self._source_type = source_type
        self.errors: list[str] = []

    async def on_push_frame(self, data: FramePushed) -> None:
        if isinstance(data.frame, ErrorFrame) and isinstance(
            data.source, self._source_type
        ):
            self.errors.append(data.frame.error)


class _FakeWebsocket:
    def __init__(self) -> None:
        self.state = State.OPEN
        self.sent: list[Any] = []
        self.incoming: asyncio.Queue[str | None] = asyncio.Queue()
        self.closed = False
        self.response = None

    async def send(self, payload: Any) -> None:
        self.sent.append(payload)

    async def ping(self) -> None:
        return None

    async def close(self) -> None:
        self.closed = True
        self.state = State.CLOSED
        await self.incoming.put(None)

    def __aiter__(self):
        return self

    async def __anext__(self) -> str:
        item = await self.incoming.get()
        if item is None:
            raise StopAsyncIteration
        return item


def test_stt_ws_url_settings_and_frame_mapping():
    svc = TrelisSTTService(api_key="tk_live_test", language="en")
    assert isinstance(svc, STTService)
    url = svc.build_ws_url()
    assert url.startswith("wss://api.trelis.com/v1/audio/transcriptions/stream?")
    assert "model=streaming-transcription&" in url
    assert "language=en" in url
    assert "turn_detection=auto" in url
    assert "include_fillers=true" in url

    svc_settings = TrelisSTTService(
        api_key="tk_live_test",
        sample_rate=16000,
        settings=TrelisSTTSettings(
            model="streaming-transcription-1",
            language=Language.EN,
            turn_detection="manual",
            include_fillers=False,
            script="hinglish",
        ),
    )
    settings_url = svc_settings.build_ws_url()
    assert "turn_detection=manual" in settings_url
    assert "include_fillers=false" in settings_url
    assert "script=hinglish" in settings_url

    interim = map_ws_event_to_frame({"type": "turn.eager_end", "text": "hello there"})
    assert isinstance(interim, InterimTranscriptionFrame)
    assert interim.text == "hello there"
    assert interim.result == {"type": "turn.eager_end", "text": "hello there"}

    final = map_ws_event_to_frame(
        {"type": "turn.end", "text": "Hello there.", "language": "en"}
    )
    assert isinstance(final, TranscriptionFrame)
    assert final.text == "Hello there."
    assert final.language == Language.EN
    assert map_ws_event_to_frame({"type": "connected"}) is None

    speaker = map_ws_event_to_frame({"type": "transcript.final", "text": "Hi.", "speaker": "speaker_1"})
    assert isinstance(speaker, TranscriptionFrame)
    assert speaker.user_id == "speaker_1"


def test_stt_keywords_may_contain_commas():
    svc = TrelisSTTService(api_key="tk_live_test", keywords=["Trelis", "Smith, Jones"])
    query = parse_qs(urlsplit(svc.build_ws_url()).query)
    assert json.loads(query["keywords"][0]) == ["Trelis", "Smith, Jones"]


async def test_multispeaker_transcripts_carry_the_speaker():
    fake_ws = _FakeWebsocket()
    stt = TrelisSTTService(api_key="tk_live_test", model="streaming-multispeaker-transcription")

    async def fake_connect(uri: str, **kwargs: Any) -> _FakeWebsocket:
        return fake_ws

    stt._websocket_connect = fake_connect  # type: ignore[method-assign]
    recorder = _FrameRecorder()
    worker = PipelineWorker(Pipeline([stt, recorder]), params=PipelineParams(audio_in_sample_rate=16000))
    runner = WorkerRunner(handle_sigint=False)
    await runner.add_workers(worker)
    task = asyncio.create_task(runner.run())
    await asyncio.sleep(0.05)
    for kind, text, speaker in (
        ("transcript.partial", "Good", "speaker_0"),
        ("transcript.final", "Good morning.", "speaker_0"),
        ("transcript.final", "Hello.", "speaker_1"),
    ):
        await fake_ws.incoming.put(json.dumps({"type": kind, "text": text, "speaker": speaker}))
    await asyncio.sleep(0.05)
    await worker.queue_frame(EndFrame())
    await asyncio.wait_for(task, timeout=5.0)

    heard = [
        (type(f), f.user_id, f.text)
        for f in recorder.frames
        if isinstance(f, (InterimTranscriptionFrame, TranscriptionFrame))
    ]
    assert heard == [
        (InterimTranscriptionFrame, "speaker_0", "Good"),
        (TranscriptionFrame, "speaker_0", "Good morning."),
        (TranscriptionFrame, "speaker_1", "Hello."),
    ]


async def test_stt_pipeline_finalize_metrics_and_empty_flush():
    fake_ws = _FakeWebsocket()
    connect_calls: list[tuple[str, dict[str, Any]]] = []

    stt = TrelisSTTService(
        api_key="tk_live_test",
        language=Language.EN,
        turn_detection="manual",
        include_fillers=False,
        sample_rate=16000,
        reconnect_on_error=False,
    )

    async def fake_connect(uri: str, **kwargs: Any) -> _FakeWebsocket:
        connect_calls.append((uri, kwargs))
        return fake_ws

    stt._websocket_connect = fake_connect  # type: ignore[method-assign]
    recorder = _FrameRecorder()
    err_observer = _ErrorObserver(STTService)
    worker = PipelineWorker(
        Pipeline([stt, recorder]),
        params=PipelineParams(
            audio_in_sample_rate=16000, enable_metrics=True, enable_usage_metrics=True
        ),
        observers=[err_observer],
    )
    runner = WorkerRunner(handle_sigint=False)
    await runner.add_workers(worker)
    runner_task = asyncio.create_task(runner.run())

    try:
        await asyncio.sleep(0.05)
        assert len(connect_calls) == 1
        assert (
            connect_calls[0][1]["additional_headers"]["Authorization"]
            == "Bearer tk_live_test"
        )
        assert connect_calls[0][1]["open_timeout"] == 120.0

        await fake_ws.incoming.put(
            json.dumps({"type": "connected", "model": "streaming-transcription-1"})
        )
        await worker.queue_frame(VADUserStartedSpeakingFrame(timestamp=time.time()))
        pcm_chunk = b"\x01\x00" * 1600  # 100 ms @ 16 kHz
        await worker.queue_frame(
            InputAudioRawFrame(audio=pcm_chunk, sample_rate=16000, num_channels=1)
        )
        await fake_ws.incoming.put(
            json.dumps({"type": "turn.update", "text": "hello", "language": "en"})
        )
        await asyncio.sleep(0.05)

        await worker.queue_frame(
            VADUserStoppedSpeakingFrame(timestamp=time.time() + 0.15, stop_secs=0.2)
        )
        await asyncio.sleep(0.05)
        assert pcm_chunk in fake_ws.sent
        assert "finalize" in fake_ws.sent

        # Case 1: turn.end arrives for manual_flush, followed by flush_done
        await fake_ws.incoming.put(
            json.dumps(
                {
                    "type": "turn.end",
                    "reason": "manual_flush",
                    "text": "Hello world.",
                    "language": "en",
                }
            )
        )
        await fake_ws.incoming.put(json.dumps({"type": "flush_done"}))
        await asyncio.sleep(0.05)

        # Case 2: empty/pre-committed turn where flush_done arrives after finalize without turn.end
        await worker.queue_frame(VADUserStartedSpeakingFrame(timestamp=time.time()))
        await worker.queue_frame(
            VADUserStoppedSpeakingFrame(timestamp=time.time() + 0.15, stop_secs=0.2)
        )
        await asyncio.sleep(0.05)
        await fake_ws.incoming.put(json.dumps({"type": "flush_done"}))
        await asyncio.sleep(0.05)

        # Case 3: server error frame propagates as Pipecat ErrorFrame
        await fake_ws.incoming.put(
            json.dumps({"type": "error", "detail": "upstream busy"})
        )
        await asyncio.sleep(0.05)

        await worker.queue_frame(EndFrame())
        await asyncio.wait_for(runner_task, timeout=5.0)
    finally:
        if not runner_task.done():
            runner_task.cancel()
            await asyncio.gather(runner_task, return_exceptions=True)

    assert "done" in fake_ws.sent
    assert fake_ws.closed is True

    interims = [f for f in recorder.frames if isinstance(f, InterimTranscriptionFrame)]
    finals = [f for f in recorder.frames if isinstance(f, TranscriptionFrame)]
    finalized_only = [
        f for f in recorder.frames if isinstance(f, TranscriptionFinalizedFrame)
    ]
    metrics = [
        item for f in recorder.frames if isinstance(f, MetricsFrame) for item in f.data
    ]

    assert [f.text for f in interims] == ["hello"]
    assert len(finals) == 1
    assert finals[0].text == "Hello world."
    assert finals[0].finalized is True
    assert finals[0].language == Language.EN
    assert len(finalized_only) == 1
    assert any("upstream busy" in err for err in err_observer.errors)
    assert any(isinstance(m, TTFBMetricsData) and m.value > 0 for m in metrics)
    assert any(
        isinstance(m, STTUsageMetricsData) and m.value.audio_seconds > 0
        for m in metrics
    )


def test_tts_inheritance_settings_and_sample_rates():
    for model_24k in (
        "streaming-text-to-speech-en",
        "streaming-text-to-speech-1-en",
        "streaming-tts-en",
        "streaming-tts-1-en",
        "tts-en",
        "tts-en-1",
        "streaming-text-to-speech",
        "streaming-text-to-speech-2",
        "streaming-tts-2-en",
        "tts-en-2",
    ):
        assert default_sample_rate_for_model(model_24k) == 24000

    for model_48k in (
        "tts",
        "tts-1",
        "multilingual-eu-tts",
        "text-to-speech",
        "text-to-speech-1",
        "tts-egyptian",
        "tts-egyptian-1",
        "egyptian-arabic-tts",
        "text-to-speech-egyptian",
        "text-to-speech-egyptian-1",
    ):
        assert default_sample_rate_for_model(model_48k) == 48000

    tts_en = TrelisTTSService(
        api_key="tk_live_test",
        settings=TrelisTTSSettings(
            model="streaming-text-to-speech-en",
            voice="aoife",
            language=Language.EN,
        ),
    )
    assert isinstance(tts_en, TTSService)
    assert tts_en.model == "streaming-text-to-speech-en"
    assert tts_en.voice == "aoife"
    assert tts_en.language == "en"
    assert tts_en.native_sample_rate == 24000
    assert tts_en.build_request_body("Hello!") == {
        "model": "streaming-text-to-speech-en",
        "voice": "aoife",
        "input": "Hello!",
        "response_format": "pcm",
        "stream": True,
        "language": "en",
    }

    tts_eg = TrelisTTSService(api_key="tk_live_test", model="egyptian-arabic-tts")
    assert tts_eg.native_sample_rate == 48000


async def test_tts_pipeline_emits_started_audio_stopped_and_metrics():
    seen_requests: list[dict[str, Any]] = []
    pcm_payload = b"\x05\x06\x07\x08" * 240

    def handler(req: httpx.Request) -> httpx.Response:
        assert req.url.path == "/v1/audio/speech"
        assert req.headers["Authorization"] == "Bearer tk_live_test"
        seen_requests.append(json.loads(req.content.decode("utf-8")))
        return httpx.Response(
            200,
            content=pcm_payload,
            headers={"X-Trelis-Sample-Rate": "24000"},
        )

    http = httpx.AsyncClient(
        base_url="https://api.trelis.com", transport=httpx.MockTransport(handler)
    )
    tts = TrelisTTSService(
        api_key="tk_live_test",
        model="streaming-text-to-speech-en",
        voice="aoife",
        sample_rate=24000,
        http_client=http,
    )
    assert isinstance(tts, TTSService)

    recorder = _FrameRecorder()
    worker = PipelineWorker(
        Pipeline([tts, recorder]),
        params=PipelineParams(
            audio_out_sample_rate=24000, enable_metrics=True, enable_usage_metrics=True
        ),
    )
    runner = WorkerRunner(handle_sigint=False)
    await runner.add_workers(worker)
    await worker.queue_frames([TTSSpeakFrame("Hello from Trelis!"), EndFrame()])
    await asyncio.wait_for(runner.run(), timeout=5.0)

    assert len(seen_requests) == 1
    assert seen_requests[0]["model"] == "streaming-text-to-speech-en"
    assert seen_requests[0]["voice"] == "aoife"
    assert seen_requests[0]["input"] == "Hello from Trelis!"
    assert seen_requests[0]["response_format"] == "pcm"
    assert seen_requests[0]["stream"] is True

    started = [f for f in recorder.frames if isinstance(f, TTSStartedFrame)]
    audio_frames = [f for f in recorder.frames if isinstance(f, TTSAudioRawFrame)]
    stopped = [f for f in recorder.frames if isinstance(f, TTSStoppedFrame)]
    metrics = [
        item for f in recorder.frames if isinstance(f, MetricsFrame) for item in f.data
    ]

    assert len(started) == 1
    assert len(audio_frames) >= 1
    assert len(stopped) == 1
    assert b"".join(f.audio for f in audio_frames) == pcm_payload
    assert all(f.sample_rate == 24000 for f in audio_frames)
    assert all(f.num_channels == 1 for f in audio_frames)
    assert (
        recorder.frames.index(started[0])
        < recorder.frames.index(audio_frames[0])
        < recorder.frames.index(stopped[0])
    )
    assert any(isinstance(m, TTFBMetricsData) and m.value >= 0 for m in metrics)
    assert any(
        isinstance(m, TTSUsageMetricsData) and m.value == len("Hello from Trelis!")
        for m in metrics
    )

    llm = create_llm_service(api_key="tk_live_test")
    assert llm._settings.model == "gemma-4-e4b-conversational"
    assert str(llm._client.base_url).rstrip("/") == "https://api.trelis.com/v1"
    await http.aclose()


async def test_tts_pipeline_emits_error_frame_on_http_failure():
    def handler(_req: httpx.Request) -> httpx.Response:
        return httpx.Response(503, text="service busy")

    http = httpx.AsyncClient(
        base_url="https://api.trelis.com", transport=httpx.MockTransport(handler)
    )
    tts = TrelisTTSService(
        api_key="tk_live_test",
        model="multilingual-eu-tts",
        sample_rate=48000,
        http_client=http,
    )
    recorder = _FrameRecorder()
    err_observer = _ErrorObserver(TTSService)
    worker = PipelineWorker(
        Pipeline([tts, recorder]),
        params=PipelineParams(audio_out_sample_rate=48000),
        observers=[err_observer],
    )
    runner = WorkerRunner(handle_sigint=False)
    await runner.add_workers(worker)
    await worker.queue_frames([TTSSpeakFrame("Bonjour!"), EndFrame()])
    await asyncio.wait_for(runner.run(), timeout=5.0)

    assert any("503" in err and "service busy" in err for err in err_observer.errors)
    assert not any(isinstance(f, TTSAudioRawFrame) for f in recorder.frames)
    await http.aclose()
