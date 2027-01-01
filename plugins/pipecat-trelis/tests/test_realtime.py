"""Offline tests for the voice agent service, against a scripted server on this machine."""

from __future__ import annotations

import asyncio
import base64
import contextlib
import json
from collections.abc import AsyncIterator, Callable
from typing import Any

import pytest
from pipecat.adapters.llm.schemas.function_schema import FunctionSchema
from pipecat.adapters.llm.schemas.tools_schema import ToolsSchema
from pipecat.frames.frames import (
    EndFrame,
    ErrorFrame,
    Frame,
    InputAudioRawFrame,
    InterruptionFrame,
    LLMMessagesAppendFrame,
    LLMRunFrame,
    TTSAudioRawFrame,
    TTSStoppedFrame,
    UserStartedSpeakingFrame,
    UserStoppedSpeakingFrame,
)
from pipecat.observers.base_observer import BaseObserver, FramePushed
from pipecat.pipeline.pipeline import Pipeline
from pipecat.pipeline.worker import PipelineParams, PipelineWorker
from pipecat.processors.aggregators.llm_context import LLMContext
from pipecat.processors.aggregators.llm_response_universal import LLMContextAggregatorPair
from pipecat.processors.frame_processor import FrameDirection, FrameProcessor
from pipecat.services.llm_service import FunctionCallParams
from pipecat.workers.runner import WorkerRunner
from websockets.asyncio.server import ServerConnection, serve
from websockets.exceptions import ConnectionClosed

import pipecat_trelis.realtime as realtime
from pipecat_trelis import TrelisRealtimeLLMService

ORDER_TOOL = FunctionSchema(
    name="find_order",
    description="Look up an order.",
    properties={"order_id": {"type": "string"}},
    required=["order_id"],
)


async def until(condition: Callable[[], Any]) -> None:
    async with asyncio.timeout(5):
        while not condition():
            await asyncio.sleep(0.005)


class FakeServer:
    """Speaks the server side of the protocol. Tests send the events and read what arrived."""

    def __init__(self) -> None:
        self.refusals: list[str] = []  # Error codes for the first calls, before one is accepted.
        self.reject_status: int | None = None
        self.attempts = 0
        self.path = ""
        self.headers: Any = {}
        self.messages: list[dict[str, Any]] = []
        self.audio = bytearray()
        self.socket: ServerConnection | None = None
        self.hold_start: asyncio.Event | None = None

    def process_request(self, connection: ServerConnection, request: Any) -> Any:
        self.attempts += 1
        self.path, self.headers = request.path, request.headers
        if self.reject_status:
            return connection.respond(self.reject_status, "")
        return None

    async def handle(self, socket: ServerConnection) -> None:
        if self.refusals:
            code = self.refusals.pop(0)
            await socket.send(json.dumps({"type": "error", "code": code, "detail": f"Reason for {code}."}))
            await socket.close(1013 if code == "backend_unavailable" else 1008)
            return
        await socket.send(json.dumps({"type": "ready"}))
        with contextlib.suppress(ConnectionClosed):
            async for message in socket:
                if isinstance(message, bytes):
                    self.audio += message
                    continue
                event = json.loads(message)
                self.messages.append(event)
                if event["type"] == "session.start":
                    if self.hold_start:
                        await self.hold_start.wait()
                    await socket.send(json.dumps({"type": "session.started"}))
                    self.socket = socket
                elif event["type"] == "end":
                    await socket.send(json.dumps({"type": "done", "connected_seconds": 1.0}))
                    return

    async def send(self, kind: str, **fields: Any) -> None:
        assert self.socket
        await self.socket.send(json.dumps({"type": kind, **fields}))

    async def speak(self, text: str, level: int = 1) -> None:
        audio = base64.b64encode(level.to_bytes(2, "little") * 1920).decode()
        await self.send("agent.audio.delta", audio=audio, sample_rate=24000)
        await self.send("agent.text.delta", delta=text)

    async def caller_says(self, text: str) -> None:
        await self.send("user.text.delta", delta=text)
        await self.send("user.speech.pause")

    def received(self, kind: str) -> list[dict[str, Any]]:
        return [message for message in self.messages if message["type"] == kind]


class Recorder(FrameProcessor):
    def __init__(self) -> None:
        super().__init__()
        self.frames: list[Frame] = []

    async def process_frame(self, frame: Frame, direction: FrameDirection) -> None:
        await super().process_frame(frame, direction)
        if direction == FrameDirection.DOWNSTREAM:
            self.frames.append(frame)
        await self.push_frame(frame, direction)

    def levels(self) -> list[int]:
        return [int.from_bytes(f.audio[:2], "little") for f in self.frames if isinstance(f, TTSAudioRawFrame)]

    def count(self, kind: type[Frame]) -> int:
        return sum(isinstance(frame, kind) for frame in self.frames)

    def index(self, kind: type[Frame]) -> int:
        return next(i for i, frame in enumerate(self.frames) if isinstance(frame, kind))


class Errors(BaseObserver):
    def __init__(self) -> None:
        super().__init__()
        self.frames: dict[int, ErrorFrame] = {}

    async def on_push_frame(self, data: FramePushed) -> None:
        if isinstance(data.frame, ErrorFrame):
            self.frames[data.frame.id] = data.frame

    @property
    def texts(self) -> list[str]:
        return [frame.error for frame in self.frames.values()]


class Call:
    """A running pipeline: user aggregator, voice agent, recorder, assistant aggregator."""

    def __init__(self, service: TrelisRealtimeLLMService, context: LLMContext) -> None:
        self.service, self.context = service, context
        self.recorder, self.errors = Recorder(), Errors()
        pair = LLMContextAggregatorPair(context)
        self.worker = PipelineWorker(
            Pipeline([pair.user(), service, self.recorder, pair.assistant()]),
            params=PipelineParams(audio_in_sample_rate=16000),
            observers=[self.errors],
        )
        self.task: asyncio.Task | None = None

    async def start(self) -> None:
        runner = WorkerRunner(handle_sigint=False)
        await runner.add_workers(self.worker)
        self.task = asyncio.create_task(runner.run())
        await self.worker.queue_frame(LLMRunFrame())

    async def end(self) -> None:
        assert self.task
        await self.worker.queue_frame(EndFrame())
        await asyncio.wait_for(self.task, 5)

    def spoken(self) -> list[tuple[str, str]]:
        return [(m["role"], m["content"]) for m in self.context.get_messages() if m.get("content")]


@pytest.fixture
async def server(monkeypatch: pytest.MonkeyPatch) -> AsyncIterator[FakeServer]:
    monkeypatch.setattr(realtime, "RETRY_DELAYS_S", (0.0, 0.0))
    fake = FakeServer()
    async with serve(fake.handle, "127.0.0.1", 0, process_request=fake.process_request) as listener:
        fake.url = f"http://127.0.0.1:{listener.sockets[0].getsockname()[1]}"  # type: ignore[attr-defined]
        yield fake


@contextlib.asynccontextmanager
async def running(server: FakeServer, *, context: LLMContext | None = None, **kwargs: Any) -> AsyncIterator[Call]:
    service = TrelisRealtimeLLMService(api_key="tk_test", base_url=server.url, **kwargs)  # type: ignore[attr-defined]
    call = Call(service, context or LLMContext())
    await call.start()
    try:
        yield call
    finally:
        if call.task and not call.task.done():
            call.task.cancel()
            await asyncio.gather(call.task, return_exceptions=True)


async def test_whole_call_with_greeting_reply_interruption_and_clean_end(server: FakeServer):
    settings = TrelisRealtimeLLMService.Settings(system_instruction="Be brief.", voice="female")
    async with running(server, greeting="Hello.", settings=settings) as call:
        await until(lambda: server.socket)
        assert "model=cascade&language=en&input_sample_rate=16000" in server.path
        assert server.headers["Authorization"] == "Bearer tk_test"
        assert server.messages[0] == {
            "type": "session.start",
            "system_prompt": "Be brief.",
            "voice_preset": "female",
            "greeting": "Hello.",
        }

        await server.speak("Hello.")
        await server.send("agent.speech.pause", reason="turn_pause")
        await until(lambda: len(call.spoken()) == 1)  # A caller answers what they have heard.
        await call.worker.queue_frame(InputAudioRawFrame(b"\x01\x00" * 320, 16000, 1))
        await until(lambda: len(server.audio) == 640)
        await server.caller_says("What can you do?")
        await server.speak("I can look up", level=2)
        await until(lambda: call.recorder.levels() == [1, 2])
        assert call.recorder.count(InterruptionFrame) == 0

        await server.send("agent.speech.pause", reason="barge_in")
        await until(lambda: len(call.spoken()) == 3)
        frames = call.recorder.frames
        interruption = call.recorder.index(InterruptionFrame)
        assert isinstance(frames[interruption - 1], UserStartedSpeakingFrame)
        assert interruption < len(frames) - 1 - [type(f) for f in frames[::-1]].index(TTSStoppedFrame)

        await server.caller_says("Stop please.")
        await server.speak("Of course.", level=3)
        await server.send("agent.speech.pause", reason="turn_pause")
        await until(lambda: len(call.spoken()) >= 5)
        assert call.spoken() == [
            ("assistant", "Hello."),
            ("user", "What can you do?"),
            ("assistant", "I can look up"),
            ("user", "Stop please."),
            ("assistant", "Of course."),
        ]
        assert call.recorder.count(InterruptionFrame) == 1
        assert call.recorder.count(UserStartedSpeakingFrame) == call.recorder.count(UserStoppedSpeakingFrame) == 2
        await call.end()
    assert server.messages[-1] == {"type": "end"}
    assert call.errors.texts == []


@pytest.mark.parametrize("preamble", ["", "Let me check."])
async def test_tool_result_is_sent_once_and_the_reply_continues(server: FakeServer, preamble: str):
    context = LLMContext(
        messages=[{"role": "system", "content": "Be brief."}], tools=ToolsSchema(standard_tools=[ORDER_TOOL])
    )
    seen: list[Any] = []

    async def find_order(params: FunctionCallParams) -> None:
        seen.append(params.arguments)
        await params.result_callback({"status": "shipped"})

    async with running(server, context=context) as call:
        call.service.register_function("find_order", find_order)
        await until(lambda: server.socket)
        start = server.messages[0]
        assert start["system_prompt"] == "Be brief."
        assert [tool["function"]["name"] for tool in start["tools"]] == ["find_order"]
        assert "greeting" not in start

        await server.caller_says("Where is order seven?")
        if preamble:
            await server.speak(preamble)
        await server.send("agent.tool_call", call_id="c1", name="find_order", arguments={"order_id": "7"})
        await until(lambda: server.received("tool.result"))
        await server.speak(" It has shipped.")
        await server.send("agent.speech.pause", reason="turn_pause")
        await until(lambda: "It has shipped." in str(call.spoken()))
        roles = [message["role"] for message in context.get_messages()]
        assert roles == ["system", "user", "assistant", "tool", "assistant"]
        assert context.get_messages()[-1]["content"] == f"{preamble} It has shipped.".strip()
        assert seen == [{"order_id": "7"}]
        [result] = server.received("tool.result")
        assert result["call_id"] == "c1"
        assert json.loads(result["content"]) == {"status": "shipped"}
        assert call.recorder.count(InterruptionFrame) == 0
        # The result must not be taken for a request to speak.
        assert server.received("user.text") == []
        await call.end()


@pytest.mark.parametrize("cancel_on_interruption", [True, False])
async def test_interrupting_a_tool_call(server: FakeServer, cancel_on_interruption: bool):
    release = asyncio.Event()

    async def find_order(params: FunctionCallParams) -> None:
        await release.wait()
        await params.result_callback("late")

    context = LLMContext(tools=ToolsSchema(standard_tools=[ORDER_TOOL]))
    async with running(server, context=context) as call:
        call.service.register_function("find_order", find_order, cancel_on_interruption=cancel_on_interruption)
        await until(lambda: server.socket)
        await server.caller_says("Where is order seven?")
        await server.speak("Let me check.")
        await server.send("agent.tool_call", call_id="c1", name="find_order", arguments={"order_id": "7"})
        await until(lambda: call.service._open_calls)
        await server.send("agent.speech.pause", reason="barge_in")
        await until(lambda: call.recorder.count(InterruptionFrame))
        if cancel_on_interruption:
            await until(lambda: server.received("tool.cancel"))
            assert server.received("tool.cancel") == [{"type": "tool.cancel", "call_ids": ["c1"]}]
        release.set()
        if not cancel_on_interruption:
            await until(lambda: server.received("tool.result"))
        await call.end()
    assert len(server.received("tool.result")) == (0 if cancel_on_interruption else 1)
    assert len(server.received("tool.cancel")) == (1 if cancel_on_interruption else 0)


async def test_interruption_from_the_application_drops_the_rest_of_the_reply(server: FakeServer):
    async with running(server) as call:
        await until(lambda: server.socket)
        await server.speak("One.", level=1)
        await until(lambda: call.recorder.levels() == [1])
        await call.worker.queue_frame(InterruptionFrame())
        await until(lambda: call.recorder.count(TTSStoppedFrame) == 1)
        await server.speak("Two.", level=2)
        await server.send("agent.tool_call", call_id="c1", name="find_order", arguments={})
        await until(lambda: server.received("tool.cancel"))
        await server.send("agent.speech.pause", reason="turn_pause")
        await server.speak("Three.", level=3)
        await until(lambda: 3 in call.recorder.levels())
        assert call.recorder.levels() == [1, 3]
        await call.end()


async def test_history_first_message_and_later_messages(server: FakeServer):
    context = LLMContext(
        messages=[
            {"role": "system", "content": "Be brief."},
            {"role": "user", "content": "I am Sam."},
            {"role": "assistant", "content": "Hello Sam."},
            {"role": "user", "content": "Ask me how I am."},
        ]
    )
    async with running(server, context=context) as call:
        await until(lambda: server.received("user.text"))
        assert server.messages[0]["system_prompt"] == (
            "Be brief.\n\nThe conversation so far:\nCaller: I am Sam.\nAgent: Hello Sam."
        )
        assert server.received("user.text") == [{"type": "user.text", "delta": "Ask me how I am."}]

        await call.worker.queue_frame(
            LLMMessagesAppendFrame([{"role": "user", "content": "Say goodbye."}], run_llm=True)
        )
        await until(lambda: len(server.received("user.text")) == 2)
        assert server.received("user.text")[1]["delta"] == "Say goodbye."
        await call.end()


async def test_text_sent_during_a_reply_does_not_leave_the_caller_speaking(server: FakeServer):
    async with running(server) as call:
        await until(lambda: server.socket)
        await server.speak("One.", level=1)
        await server.send("agent.speech.pause", reason="barge_in")
        await server.speak("Two.", level=2)
        await until(lambda: call.recorder.levels() == [1, 2])
        assert call.recorder.count(UserStartedSpeakingFrame) == call.recorder.count(UserStoppedSpeakingFrame) == 1
        await server.send("agent.speech.pause", reason="turn_pause")
        await until(lambda: len(call.spoken()) == 2)
        assert call.spoken() == [("assistant", "One."), ("assistant", "Two.")]
        await call.end()


async def test_early_speech_is_kept_until_the_call_starts(server: FakeServer):
    server.hold_start = asyncio.Event()
    async with running(server) as call:
        await until(lambda: server.messages)
        await call.worker.queue_frame(InputAudioRawFrame(b"\x01\x00" * 320, 16000, 1))
        await asyncio.sleep(0.05)
        assert not server.audio
        server.hold_start.set()
        await until(lambda: len(server.audio) == 640)
        await call.end()


async def test_quiet_call_is_kept_open(server: FakeServer, monkeypatch: pytest.MonkeyPatch):
    monkeypatch.setattr(realtime, "PING_AFTER_S", 0.05)
    async with running(server) as call:
        await until(lambda: len(server.received("ping")) >= 2)
        await call.end()


async def test_busy_server_is_retried(server: FakeServer):
    server.refusals = ["backend_unavailable"] * 2
    async with running(server) as call:
        await until(lambda: server.socket)
        assert server.attempts == 3
        await call.end()
        assert call.errors.texts == []


async def test_refusal_gives_the_reason_and_is_not_retried(server: FakeServer):
    server.refusals = ["not_available"]
    async with running(server) as call:
        await until(lambda: call.errors.texts)
    assert server.attempts == 1
    assert "Reason for not_available." in call.errors.texts[0]


async def test_refused_call_is_reported_once(server: FakeServer):
    server.reject_status = 403
    async with running(server) as call:
        await until(lambda: call.errors.texts)
        assert server.attempts == 1
        assert len(call.errors.texts) == 1
        assert "HTTP 403" in call.errors.texts[0]
        assert "tk_test" not in call.errors.texts[0]


async def test_lost_connection_is_reported(server: FakeServer):
    async with running(server) as call:
        await until(lambda: server.socket)
        await server.speak("One moment")
        await until(lambda: call.recorder.levels())
        assert server.socket
        await server.socket.close(1011)
        await until(lambda: call.errors.texts)
        assert len(call.errors.texts) == 1
        assert call.recorder.count(TTSStoppedFrame) == 1


def test_long_history_keeps_its_latest_part():
    prompt = realtime.build_prompt("Be brief.", [("Caller", "old " * 10_000), ("Agent", "the latest words")])
    assert len(prompt) == realtime.MAX_PROMPT_CHARS
    assert prompt.startswith("Be brief.")
    assert prompt.endswith("the latest words")


async def test_call_options_are_sent(server: FakeServer):
    settings = realtime.TrelisRealtimeLLMSettings(
        language="fr", turn_patience="patient", max_hold_s=15.0, style_preset="warm", keywords=["Trelis"]
    )
    async with running(server, settings=settings, extra={"backchannels": True}) as call:
        await until(lambda: server.socket)
        await call.end()
    start = server.received("session.start")[0]
    assert start["turn_patience"] == "patient"
    assert start["max_hold_s"] == 15.0
    assert start["style_preset"] == "warm"
    assert start["backchannels"] is True
    assert start["keywords"] == ["Trelis"]
    assert "language=fr" in server.path


async def test_caller_turn_sent_in_pieces_is_one_message(server: FakeServer):
    async with running(server) as call:
        await until(lambda: server.socket)
        await server.send("user.text.delta", delta="Hold on.")
        await asyncio.sleep(0.05)
        await server.send("user.text.delta", delta="Where is order seven?")
        await server.send("user.speech.pause")
        await server.speak("It has shipped.")
        await server.send("agent.speech.pause", reason="turn_pause")
        await until(lambda: len(call.spoken()) == 2)
        assert call.spoken() == [
            ("user", "Hold on. Where is order seven?"),
            ("assistant", "It has shipped."),
        ]
        await call.end()


async def test_messages_keep_connection_alive_without_pongs(server: FakeServer, monkeypatch: pytest.MonkeyPatch):
    monkeypatch.setattr(realtime, "LIVENESS_TIMEOUT_S", 0.18)
    connect_kwargs: list[dict[str, Any]] = []
    real_connect = realtime.connect
    ping_calls = 0

    async def patched_connect(*args: Any, **kwargs: Any) -> Any:
        connect_kwargs.append(dict(kwargs))
        ws = await real_connect(*args, **kwargs)

        async def ignored_ping(*_pargs: Any, **_pkwargs: Any) -> asyncio.Future[float]:
            nonlocal ping_calls
            ping_calls += 1
            return asyncio.get_running_loop().create_future()

        monkeypatch.setattr(ws, "ping", ignored_ping)
        return ws

    monkeypatch.setattr(realtime, "connect", patched_connect)

    async with running(server) as call:
        await until(lambda: server.socket)
        for word in ("one", "two", "three"):
            await asyncio.sleep(0.09)
            await server.send("user.text.delta", delta=word)
        assert call.errors.texts == []
        await call.end()

    assert connect_kwargs
    assert connect_kwargs[0].get("ping_interval") is None
    assert connect_kwargs[0].get("ping_timeout") is None
    assert ping_calls >= 2


@pytest.mark.parametrize("send_blocks", [False, True])
async def test_silent_dead_connection_times_out(
    server: FakeServer, monkeypatch: pytest.MonkeyPatch, send_blocks: bool
):
    monkeypatch.setattr(realtime, "LIVENESS_TIMEOUT_S", 0.12)
    real_connect = realtime.connect
    ping_calls = 0

    async def patched_connect(*args: Any, **kwargs: Any) -> Any:
        ws = await real_connect(*args, **kwargs)

        async def ignored_ping(*_pargs: Any, **_pkwargs: Any) -> asyncio.Future[float]:
            nonlocal ping_calls
            ping_calls += 1
            if send_blocks:
                await asyncio.Event().wait()
            return asyncio.get_running_loop().create_future()

        monkeypatch.setattr(ws, "ping", ignored_ping)
        return ws

    monkeypatch.setattr(realtime, "connect", patched_connect)

    async with running(server) as call:
        await until(lambda: server.socket)
        await until(lambda: call.errors.texts)

    assert ping_calls == 1
    assert len(call.errors.texts) == 1
    assert "No messages received" in call.errors.texts[0]
