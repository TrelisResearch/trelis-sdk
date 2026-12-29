"""Offline tests for the voice agent model: a real AgentSession against a scripted server on this machine."""

from __future__ import annotations

import asyncio
import base64
import contextlib
import json
import time
from collections.abc import AsyncIterator, Callable
from typing import Any

import pytest
from livekit import rtc
from livekit.agents import Agent, AgentSession, RunContext, function_tool, llm
from livekit.agents.voice import io
from websockets.asyncio.server import ServerConnection, serve
from websockets.exceptions import ConnectionClosed

from livekit.plugins.trelis import realtime

CHUNK = 1920  # 80 ms at 24 kHz, as the server sends it.


async def until(condition: Callable[[], Any], timeout: float = 5) -> None:
    deadline = time.monotonic() + timeout
    while not condition():
        assert time.monotonic() < deadline, "timed out waiting for the condition"
        await asyncio.sleep(0.005)


class FakeServer:
    """Speaks the server side of the protocol. Tests send the events and read what arrived."""

    def __init__(self) -> None:
        self.url = ""
        self.refusals: list[str] = []  # Error codes for the first calls, before one is accepted.
        self.reject_status: int | None = None
        self.attempts = 0
        self.headers: Any = {}
        self.messages: list[dict[str, Any]] = []
        self.audio = bytearray()
        self.socket: ServerConnection | None = None

    def process_request(self, connection: ServerConnection, request: Any) -> Any:
        self.attempts += 1
        self.headers = request.headers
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
                    await socket.send(json.dumps({"type": "session.started"}))
                    self.socket = socket
                elif event["type"] == "end":
                    await socket.send(json.dumps({"type": "done", "connected_seconds": 1.0}))
                    return

    async def send(self, kind: str, **fields: Any) -> None:
        assert self.socket
        await self.socket.send(json.dumps({"type": kind, **fields}))

    async def speak(self, text: str, level: int = 1) -> None:
        audio = base64.b64encode(level.to_bytes(2, "little") * CHUNK).decode()
        await self.send("agent.audio.delta", audio=audio, sample_rate=24000)
        await self.send("agent.text.delta", delta=text)

    async def end_reply(self) -> None:
        await self.send("agent.speech.pause", reason="turn_pause")

    async def caller_says(self, text: str) -> None:
        await self.send("user.text.delta", delta=text)
        await self.send("user.speech.pause")

    def received(self, kind: str) -> list[dict[str, Any]]:
        return [message for message in self.messages if message["type"] == kind]


class Speaker(io.AudioOutput):
    """Plays in real time and records what it was given and when it was told to stop."""

    def __init__(self) -> None:
        super().__init__(label="test", capabilities=io.AudioOutputCapabilities(pause=False), sample_rate=24000)
        self.levels: list[int] = []
        self.cleared = 0
        self._played = 0.0
        self._ends = 0.0
        self._finish: asyncio.TimerHandle | None = None

    async def capture_frame(self, frame: rtc.AudioFrame) -> None:
        await super().capture_frame(frame)
        now = time.monotonic()
        if not self._played:
            self.on_playback_started(created_at=time.time())
        if frame.data[0] not in self.levels:
            self.levels.append(frame.data[0])
        self._played += frame.duration
        self._ends = max(now, self._ends) + frame.duration

    def flush(self) -> None:
        super().flush()
        if self._played and not self._finish:
            delay = max(0.0, self._ends - time.monotonic())
            self._finish = asyncio.get_running_loop().call_later(delay, self._done, False)

    def clear_buffer(self) -> None:
        self.cleared += 1
        if self._played:
            self._done(True)

    def _done(self, interrupted: bool) -> None:
        if self._finish:
            self._finish.cancel()
            self._finish = None
        played, self._played, self._ends = self._played, 0.0, 0.0
        self.on_playback_finished(playback_position=played, interrupted=interrupted)


class Microphone(io.AudioInput):
    def __init__(self) -> None:
        super().__init__(label="test")
        self.frames: asyncio.Queue[rtc.AudioFrame] = asyncio.Queue()

    async def __anext__(self) -> rtc.AudioFrame:
        return await self.frames.get()


class Call:
    def __init__(self, server: FakeServer, agent: Agent, **model: Any) -> None:
        self.speaker, self.microphone = Speaker(), Microphone()
        self.model = realtime.RealtimeModel(api_key="tk_test", base_url=server.url, **model)
        self.session: AgentSession = AgentSession(llm=self.model, aec_warmup_duration=None)
        self.session.input.audio, self.session.output.audio = self.microphone, self.speaker
        self.errors: list[Any] = []
        self.session.on("error", lambda event: self.errors.append(event.error))
        self.agent = agent

    def spoken(self) -> list[tuple[str, str, bool]]:
        return [
            (item.role, (item.text_content or "").strip(), item.interrupted)
            for item in self.session.history.items
            if item.type == "message"
        ]

    def outputs(self) -> list[str]:
        return [item.output for item in self.session.history.items if item.type == "function_call_output"]


@pytest.fixture
async def server(monkeypatch: pytest.MonkeyPatch) -> AsyncIterator[FakeServer]:
    monkeypatch.setattr(realtime, "RETRY_DELAYS_S", (0.0, 0.0))
    fake = FakeServer()
    async with serve(fake.handle, "127.0.0.1", 0, process_request=fake.process_request) as listener:
        fake.url = f"http://127.0.0.1:{listener.sockets[0].getsockname()[1]}"
        yield fake


@contextlib.asynccontextmanager
async def running(server: FakeServer, agent: Agent | None = None, **model: Any) -> AsyncIterator[Call]:
    call = Call(server, agent or Agent(instructions="Be brief."), **model)
    await call.session.start(call.agent)
    try:
        yield call
    finally:
        await call.session.aclose()


async def test_whole_call_with_greeting_reply_interruption_and_clean_end(server: FakeServer):
    async with running(server, greeting="Hello.", voice="female") as call:
        await until(lambda: server.socket)
        assert server.headers["Authorization"] == "Bearer tk_test"
        assert server.messages[0] == {
            "type": "session.start",
            "system_prompt": "Be brief.",
            "voice_preset": "female",
            "greeting": "Hello.",
        }
        await server.speak("Hello.")
        await server.end_reply()
        await until(lambda: call.spoken() == [("assistant", "Hello.", False)])

        call.microphone.frames.put_nowait(rtc.AudioFrame(b"\x01\x00" * 1200, 24000, 1, 1200))
        call.microphone.frames.put_nowait(rtc.AudioFrame(b"\x01\x00" * 1200, 24000, 1, 1200))
        await until(lambda: len(server.audio) > 1600)

        await server.caller_says("What can you do?")
        for _ in range(20):  # 1.6 s of speech, so that it is still playing when the caller cuts in.
            await server.speak("word ", level=2)
        await until(lambda: 2 in call.speaker.levels)
        before = call.speaker.cleared
        await server.send("agent.speech.pause", reason="barge_in")
        await until(lambda: call.speaker.cleared > before, timeout=0.5)

        await server.caller_says("Stop please.")
        await server.speak("Of course.", level=3)
        await server.end_reply()
        await until(lambda: len(call.spoken()) == 5)
        assert [(role, interrupted) for role, _, interrupted in call.spoken()] == [
            ("assistant", False),
            ("user", False),
            ("assistant", True),
            ("user", False),
            ("assistant", False),
        ]
        assert call.spoken()[3:] == [("user", "Stop please.", False), ("assistant", "Of course.", False)]
    assert server.messages[-1] == {"type": "end"}
    assert call.errors == []


class OrderAgent(Agent):
    def __init__(self, delay: float = 0.0) -> None:
        super().__init__(instructions="Be brief.")
        self.delay = delay
        self.seen: list[str] = []

    @function_tool
    async def find_order(self, context: RunContext, order_id: str) -> str:
        """Look up an order."""
        self.seen.append(order_id)
        await asyncio.sleep(self.delay)
        return "shipped"


@pytest.mark.parametrize("delay", [0.0, 1.0])
async def test_tool_result_is_sent_once_and_the_reply_continues(server: FakeServer, delay: float):
    agent = OrderAgent(delay)
    async with running(server, agent) as call:
        await until(lambda: server.socket)
        assert [tool["function"]["name"] for tool in server.messages[0]["tools"]] == ["find_order"]
        await server.caller_says("Where is order seven?")
        await server.speak("Let me check.")
        await server.send("agent.tool_call", call_id="c1", name="find_order", arguments={"order_id": "7"})
        await until(lambda: server.received("tool.result"))
        await server.speak("It has shipped.", level=2)
        await server.end_reply()
        await until(lambda: any("It has shipped." in text for _, text, _ in call.spoken()))
        assert agent.seen == ["7"]
        assert server.received("tool.result") == [{"type": "tool.result", "call_id": "c1", "content": "shipped"}]
        assert call.outputs() == ["shipped"]
        assert call.speaker.levels == [1, 2]
        assert server.received("user.text") == []


async def test_a_pause_in_speech_after_a_tool_does_not_split_the_reply(server: FakeServer):
    async with running(server, OrderAgent()) as call:
        await until(lambda: server.socket)
        await server.caller_says("Where is order seven?")
        await server.send("agent.tool_call", call_id="c1", name="find_order", arguments={"order_id": "7"})
        await until(lambda: server.received("tool.result"))
        await server.speak("It has")
        await asyncio.sleep(realtime.TOOL_GAP_S + 0.2)  # The server holds its voice while it listens.
        await server.speak(" shipped.")
        await server.end_reply()
        await until(lambda: len(call.spoken()) == 2)
        assert call.spoken()[1] == ("assistant", "It has shipped.", False)


async def test_interrupting_a_tool_call_still_answers_it(server: FakeServer):
    async with running(server, OrderAgent(0.5)) as call:
        await until(lambda: server.socket)
        await server.caller_says("Where is order seven?")
        await server.speak("Let me check.")
        await server.send("agent.tool_call", call_id="c1", name="find_order", arguments={"order_id": "7"})
        await until(lambda: call.agent.seen)
        await server.send("agent.speech.pause", reason="barge_in")
        await server.caller_says("Never mind.")
        await server.speak("All right.", level=2)
        await server.end_reply()
        await until(lambda: server.received("tool.result"))
        await until(lambda: any(text == "All right." for _, text, _ in call.spoken()))
        assert len(server.received("tool.result")) == 1


async def test_handoff_starts_a_new_call_that_carries_the_conversation(server: FakeServer):
    class Billing(Agent):
        def __init__(self, chat_ctx: llm.ChatContext) -> None:
            super().__init__(instructions="You do billing.", chat_ctx=chat_ctx)

    class Reception(Agent):
        def __init__(self) -> None:
            super().__init__(instructions="You greet people.")

        @function_tool
        async def to_billing(self, context: RunContext) -> Agent:
            """Pass the caller to billing."""
            return Billing(self.chat_ctx.copy(exclude_instructions=True))

    async with running(server, Reception(), greeting="Hello."):
        await until(lambda: server.socket)
        await server.caller_says("I have a billing question.")
        await server.send("agent.tool_call", call_id="c1", name="to_billing", arguments={})
        await until(lambda: len(server.received("session.start")) == 2)
        start = server.received("session.start")[1]
        assert start["system_prompt"].startswith("You do billing.")
        assert "Caller: I have a billing question." in start["system_prompt"]
        assert "greeting" not in start


async def test_generate_reply_and_typed_input(server: FakeServer):
    async with running(server) as call:
        await until(lambda: server.socket)
        handle = call.session.generate_reply(instructions="Say hello.")
        await until(lambda: server.received("user.text"))
        assert "Say hello." in server.received("user.text")[0]["delta"]
        await server.speak("Hello.")
        await server.end_reply()
        await asyncio.wait_for(handle.wait_for_playout(), 5)
        assert call.spoken() == [("assistant", "Hello.", False)]

        call.session.generate_reply(user_input="What time is it?")
        await until(lambda: len(server.received("user.text")) == 2)
        assert server.received("user.text")[1]["delta"] == "What time is it?"
        await server.speak("Noon.", level=2)
        await server.end_reply()
        await until(lambda: len(call.spoken()) == 3)
        assert call.spoken()[1:] == [("user", "What time is it?", False), ("assistant", "Noon.", False)]


async def test_interruption_from_the_application_drops_the_rest_of_the_reply(server: FakeServer):
    async with running(server) as call:
        await until(lambda: server.socket)
        await server.speak("One.", level=1)
        await until(lambda: call.speaker.levels == [1])
        await call.session.interrupt()
        await server.speak("Two.", level=2)
        await server.send("agent.tool_call", call_id="c1", name="find_order", arguments={})
        await until(lambda: server.received("tool.cancel"))

        # The server stops the old reply when it gets the new request. That is not the caller speaking.
        handle = call.session.generate_reply(instructions="Start over.")
        await until(lambda: server.received("user.text"))
        await server.send("agent.speech.pause", reason="barge_in")
        await server.speak("Three.", level=3)
        await server.end_reply()
        await asyncio.wait_for(handle.wait_for_playout(), 5)
        assert not handle.interrupted
        assert call.speaker.levels == [1, 3]


async def test_cancelled_request_is_not_spoken(server: FakeServer):
    async with running(server) as call:
        await until(lambda: server.socket)
        call.session.generate_reply(instructions="Say one.")
        await until(lambda: server.received("user.text"))
        await call.session.interrupt()
        await server.speak("One.", level=1)
        await server.end_reply()
        await server.caller_says("Hello?")
        await server.speak("Two.", level=2)
        await server.end_reply()
        await until(lambda: len(call.spoken()) == 2)
        assert call.speaker.levels == [2]


async def test_quiet_call_is_kept_open(server: FakeServer, monkeypatch: pytest.MonkeyPatch):
    monkeypatch.setattr(realtime, "PING_AFTER_S", 0.05)
    async with running(server):
        await until(lambda: len(server.received("ping")) >= 2)


async def test_busy_server_is_retried(server: FakeServer):
    server.refusals = ["backend_unavailable"] * 2
    async with running(server) as call:
        await until(lambda: server.socket)
        assert server.attempts == 3
    assert call.errors == []


async def test_refusal_gives_the_reason_and_is_not_retried(server: FakeServer):
    server.refusals = ["not_available"]
    async with running(server) as call:
        await until(lambda: call.errors)
    assert server.attempts == 1
    assert "Reason for not_available." in [str(error.error) for error in call.errors][0]


async def test_refused_call_ends_the_session(server: FakeServer):
    server.reject_status = 403
    async with running(server) as call:
        await until(lambda: call.errors)
    assert server.attempts == 1
    [error] = call.errors
    assert error.recoverable is False
    assert "HTTP 403" in str(error.error)
    assert "tk_test" not in str(error.error)


async def test_lost_connection_ends_the_session(server: FakeServer):
    async with running(server) as call:
        await until(lambda: server.socket)
        await server.speak("One moment")
        await until(lambda: call.speaker.levels)
        assert server.socket
        await server.socket.close(1011)
        await until(lambda: call.errors)
    assert [error.recoverable for error in call.errors] == [False]


def test_long_history_keeps_its_latest_part():
    prompt = realtime.build_prompt("Be brief.", ["Caller: " + "old " * 10_000, "Agent: the latest words"])
    assert len(prompt) == realtime.MAX_PROMPT_CHARS
    assert prompt.startswith("Be brief.")
    assert prompt.endswith("the latest words")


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
        assert call.errors == []

    assert connect_kwargs
    assert connect_kwargs[0].get("ping_interval") is None
    assert connect_kwargs[0].get("ping_timeout") is None
    assert ping_calls >= 2


async def test_caller_turn_sent_in_pieces_is_one_message(server: FakeServer) -> None:
    async with running(server) as call:
        transcripts: list[tuple[str, bool]] = []
        call.session.on(
            "user_input_transcribed",
            lambda event: transcripts.append((event.transcript, event.is_final)),
        )
        await until(lambda: server.socket)
        # The caller asks for a moment, so the server holds the turn open.
        await server.send("user.text.delta", delta="Hold on.")
        await until(lambda: transcripts)
        assert call.spoken() == []
        await server.send("user.text.delta", delta="Where is order seven?")
        await server.send("user.speech.pause")
        await server.speak("It has shipped.")
        await server.end_reply()
        await until(lambda: len(call.spoken()) == 2)
        assert call.spoken() == [
            ("user", "Hold on. Where is order seven?", False),
            ("assistant", "It has shipped.", False),
        ]
        assert transcripts == [
            ("Hold on.", False),
            ("Hold on. Where is order seven?", False),
            ("Hold on. Where is order seven?", True),
        ]


@pytest.mark.parametrize("send_blocks", [False, True])
async def test_silent_dead_connection_times_out(
    server: FakeServer, monkeypatch: pytest.MonkeyPatch, send_blocks: bool
) -> None:
    monkeypatch.setattr(realtime, "LIVENESS_TIMEOUT_S", 0.12)
    real_connect = realtime.connect
    ping_calls = 0

    async def patched_connect(*args: Any, **kwargs: Any) -> Any:
        ws = await real_connect(*args, **kwargs)

        async def ignored_ping(*_pargs: Any, **_pkwargs: Any) -> asyncio.Future[float]:
            nonlocal ping_calls
            ping_calls += 1
            if send_blocks:  # The peer has stopped reading and the write buffer is full.
                await asyncio.Event().wait()
            return asyncio.get_running_loop().create_future()

        monkeypatch.setattr(ws, "ping", ignored_ping)
        return ws

    monkeypatch.setattr(realtime, "connect", patched_connect)

    async with running(server) as call:
        await until(lambda: server.socket)
        await until(lambda: call.errors)

    assert ping_calls == 1
    assert [error.recoverable for error in call.errors] == [False]
    assert "No messages received" in str(call.errors[0].error)


async def test_usage_is_reported_for_each_reply_and_the_billed_time(server: FakeServer):
    collected: list[Any] = []
    async with running(server) as call:
        call.session.on("metrics_collected", lambda event: collected.append(event.metrics))
        await until(lambda: server.socket)
        await server.caller_says("Hello?")
        await server.speak("Hi.")
        await server.end_reply()
        await until(lambda: len(call.spoken()) == 2)
    usage = [item for item in collected if item.type == "realtime_model_metrics"]
    assert [item.session_duration for item in usage] == [0, 1.0]  # The server says how long it billed.
    assert usage[0].cancelled is False
    assert usage[0].metadata.model_provider == "trelis"


async def test_turn_patience_and_max_hold_are_sent_in_session_start(server: FakeServer) -> None:
    async with running(server, turn_patience="patient", max_hold_s=12.5):
        await until(lambda: server.socket)
    start = server.received("session.start")[0]
    assert start["turn_patience"] == "patient"
    assert start["max_hold_s"] == 12.5
