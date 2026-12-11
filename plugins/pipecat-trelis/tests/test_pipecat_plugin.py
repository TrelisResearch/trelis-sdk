"""Offline unit tests for pipecat-trelis."""

from __future__ import annotations

import asyncio
import json
import time
from typing import Any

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
    VADUserStartedSpeakingFrame,
    VADUserStoppedSpeakingFrame,
)
from pipecat.metrics.metrics import STTUsageMetricsData, TTFBMetricsData
from pipecat.observers.base_observer import BaseObserver, FramePushed
from pipecat.pipeline.pipeline import Pipeline
from pipecat.pipeline.worker import PipelineParams, PipelineWorker
from pipecat.processors.frame_processor import FrameDirection, FrameProcessor
from pipecat.services.stt_service import STTService
from pipecat.transcriptions.language import Language
from pipecat.workers.runner import WorkerRunner
from websockets.protocol import State

from pipecat_trelis import (
    TrelisSTTService,
    TrelisSTTSettings,
    TrelisTTSService,
    create_llm_service,
    map_ws_event_to_frame,
)


class _FrameRecorder(FrameProcessor):
    def __init__(self) -> None:
        super().__init__()
        self.frames: list[Frame] = []

    async def process_frame(self, frame: Frame, direction: FrameDirection) -> None:
        await super().process_frame(frame, direction)
        self.frames.append(frame)
        await self.push_frame(frame, direction)


class _ErrorObserver(BaseObserver):
    def __init__(self) -> None:
        super().__init__()
        self.errors: list[str] = []

    async def on_push_frame(self, data: FramePushed) -> None:
        if isinstance(data.frame, ErrorFrame) and isinstance(data.source, STTService):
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
    assert "model=streaming-transcription-1" in url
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

    final = map_ws_event_to_frame({"type": "turn.end", "text": "Hello there.", "language": "en"})
    assert isinstance(final, TranscriptionFrame)
    assert final.text == "Hello there."
    assert final.language == Language.EN
    assert map_ws_event_to_frame({"type": "connected"}) is None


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
    err_observer = _ErrorObserver()
    worker = PipelineWorker(
        Pipeline([stt, recorder]),
        params=PipelineParams(audio_in_sample_rate=16000, enable_metrics=True, enable_usage_metrics=True),
        observers=[err_observer],
    )
    runner = WorkerRunner(handle_sigint=False)
    await runner.add_workers(worker)
    runner_task = asyncio.create_task(runner.run())

    try:
        await asyncio.sleep(0.05)
        assert len(connect_calls) == 1
        assert connect_calls[0][1]["additional_headers"]["Authorization"] == "Bearer tk_live_test"

        await fake_ws.incoming.put(json.dumps({"type": "connected", "model": "streaming-transcription-1"}))
        await worker.queue_frame(VADUserStartedSpeakingFrame(timestamp=time.time()))
        pcm_chunk = b"\x01\x00" * 1600  # 100 ms @ 16 kHz
        await worker.queue_frame(InputAudioRawFrame(audio=pcm_chunk, sample_rate=16000, num_channels=1))
        await fake_ws.incoming.put(
            json.dumps({"type": "turn.update", "text": "hello", "language": "en"})
        )
        await asyncio.sleep(0.05)

        await worker.queue_frame(VADUserStoppedSpeakingFrame(timestamp=time.time() + 0.15, stop_secs=0.2))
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
        await worker.queue_frame(VADUserStoppedSpeakingFrame(timestamp=time.time() + 0.15, stop_secs=0.2))
        await asyncio.sleep(0.05)
        await fake_ws.incoming.put(json.dumps({"type": "flush_done"}))
        await asyncio.sleep(0.05)

        # Case 3: server error frame propagates as Pipecat ErrorFrame
        await fake_ws.incoming.put(json.dumps({"type": "error", "detail": "upstream busy"}))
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
    finalized_only = [f for f in recorder.frames if isinstance(f, TranscriptionFinalizedFrame)]
    metrics = [
        item
        for f in recorder.frames
        if isinstance(f, MetricsFrame)
        for item in f.data
    ]

    assert [f.text for f in interims] == ["hello"]
    assert len(finals) == 1
    assert finals[0].text == "Hello world."
    assert finals[0].finalized is True
    assert finals[0].language == Language.EN
    assert len(finalized_only) == 1
    assert any("upstream busy" in err for err in err_observer.errors)
    assert any(isinstance(m, TTFBMetricsData) and m.value > 0 for m in metrics)
    assert any(isinstance(m, STTUsageMetricsData) and m.value.audio_seconds > 0 for m in metrics)


async def test_tts_stream_and_llm_helper():
    def handler(_req: httpx.Request) -> httpx.Response:
        return httpx.Response(200, content=b"\x05\x06\x07\x08")

    http = httpx.AsyncClient(base_url="https://api.trelis.com", transport=httpx.MockTransport(handler))
    tts = TrelisTTSService(api_key="tk_live_test", model="egyptian-arabic-tts", http_client=http)
    out = b"".join([c async for c in tts.run_tts("أهلاً")])
    assert out == b"\x05\x06\x07\x08"

    llm = create_llm_service(api_key="tk_live_test")
    assert llm._settings.model == "gemma-4-e4b-conversational"
    assert str(llm._client.base_url).rstrip("/") == "https://api.trelis.com/v1"
