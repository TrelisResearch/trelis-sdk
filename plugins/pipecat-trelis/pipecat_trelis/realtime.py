"""Trelis voice agent for Pipecat: speech in, speech out, over one WebSocket.

The server transcribes, decides when the caller has finished or interrupted, replies and speaks. The
pipeline therefore needs no STT, TTS, VAD or turn detection of its own.
"""

from __future__ import annotations

import asyncio
import base64
import contextlib
import json
import os
from dataclasses import dataclass, field
from typing import Any, Literal
from urllib.parse import urlencode

from loguru import logger
from pipecat.audio.utils import create_stream_resampler
from pipecat.frames.frames import (
    CancelFrame,
    EndFrame,
    Frame,
    FunctionCallCancelFrame,
    FunctionCallResultFrame,
    InputAudioRawFrame,
    InputTextRawFrame,
    InterruptionFrame,
    LLMContextFrame,
    LLMFullResponseEndFrame,
    LLMFullResponseStartFrame,
    LLMMessagesAppendFrame,
    LLMServiceMetadataFrame,
    LLMSetToolsFrame,
    LLMTextFrame,
    TextType,
    TranscriptionFrame,
    TTSAudioRawFrame,
    TTSStartedFrame,
    TTSStoppedFrame,
    TTSTextFrame,
    UserStartedSpeakingFrame,
    UserStoppedSpeakingFrame,
)
from pipecat.processors.aggregators.llm_context import LLMContext
from pipecat.processors.frame_processor import FrameDirection
from pipecat.services.llm_service import FunctionCallFromLLM, LLMService
from pipecat.services.settings import NOT_GIVEN, LLMSettings, NotGiven, is_given
from pipecat.transcriptions.language import Language
from pipecat.turns.user_turn_strategies import ExternalUserTurnStrategies
from pipecat.utils.time import time_now_iso8601
from websockets.asyncio.client import ClientConnection, connect
from websockets.exceptions import ConnectionClosed, InvalidStatus

INPUT_SAMPLE_RATE = 16000
OPEN_TIMEOUT_S = 120.0  # Some languages start their speech server on demand.
START_TIMEOUT_S = 30.0
RETRY_DELAYS_S = (0.5, 1.0)
PING_AFTER_S = 60.0  # The server hangs up after 180 s without a message.
LIVENESS_TIMEOUT_S = 90.0  # Idle probe fires at 1/3; any inbound message or pong resets it.
END_TIMEOUT_S = 3.0
MAX_EARLY_AUDIO_BYTES = 5 * INPUT_SAMPLE_RATE * 2
MAX_PROMPT_CHARS = 32_768


class TrelisVoiceAgentError(Exception):
    """The voice agent refused or ended the call."""

    def __init__(self, message: str, *, code: str = "", retryable: bool = False) -> None:
        super().__init__(message)
        self.code = code
        self.retryable = retryable


@dataclass
class TrelisRealtimeLLMSettings(LLMSettings):
    """Settings for :class:`TrelisRealtimeLLMService`. They are fixed once the call has started."""

    voice: str | None | NotGiven = field(default_factory=lambda: NOT_GIVEN)
    language: Language | str | None | NotGiven = field(default_factory=lambda: NOT_GIVEN)
    turn_patience: Literal["eager", "balanced", "patient"] | None | NotGiven = field(
        default_factory=lambda: NOT_GIVEN
    )
    max_hold_s: float | None | NotGiven = field(default_factory=lambda: NOT_GIVEN)
    style_preset: str | None | NotGiven = field(default_factory=lambda: NOT_GIVEN)
    keywords: list[str] | None | NotGiven = field(default_factory=lambda: NOT_GIVEN)


def build_prompt(instructions: str, history: list[tuple[str, str]]) -> str:
    """Add an earlier conversation to the instructions, dropping its oldest part if it is too long."""
    if not history:
        return instructions
    head = f"{instructions}\n\nThe conversation so far:\n".lstrip()
    lines = "\n".join(f"{speaker}: {text}" for speaker, text in history)
    return head + lines[-max(1, MAX_PROMPT_CHARS - len(head)) :]


class TrelisRealtimeLLMService(LLMService):
    """The Trelis voice agent as one speech-to-speech service.

    The call starts with the first ``LLMContextFrame``, which is what queueing an ``LLMRunFrame``
    produces. Instructions, tools and any earlier messages are read from the context at that point and
    cannot change during the call. The agent speaks first if ``greeting`` is set, or if the context ends
    with a user or developer message. Otherwise it waits for the caller.

    Messages added later with ``LLMMessagesAppendFrame`` reach the agent when a frame asks it to run.
    """

    Settings = TrelisRealtimeLLMSettings
    _settings: TrelisRealtimeLLMSettings

    def __init__(
        self,
        *,
        api_key: str | None = None,
        base_url: str = "https://api.trelis.com",
        greeting: str | None = None,
        extra: dict[str, Any] | None = None,
        settings: TrelisRealtimeLLMSettings | None = None,
        **kwargs: Any,
    ) -> None:
        """Create the service.

        Args:
            api_key: Trelis API key. Defaults to the ``TRELIS_API_KEY`` environment variable.
            base_url: API root.
            greeting: Words the agent speaks as soon as the call starts.
            extra: Any other ``session.start`` option the API accepts, sent as it is.
            settings: Instructions (``system_instruction``), ``voice``, ``language``, ``model``,
                ``style_preset`` (``conversational``, ``concise``, ``formal`` or ``warm``),
                ``keywords`` to recognize, and the turn-taking options ``turn_patience`` and
                ``max_hold_s``.
            **kwargs: Passed to :class:`LLMService`.
        """
        merged = self.Settings(
            model="cascade",
            system_instruction=None,
            temperature=None,
            max_tokens=None,
            top_p=None,
            top_k=None,
            frequency_penalty=None,
            presence_penalty=None,
            seed=None,
            filter_incomplete_user_turns=False,
            user_turn_completion_config=None,
            voice=None,
            language="en",
            turn_patience=None,
            max_hold_s=None,
            style_preset=None,
            keywords=None,
        )
        if settings is not None:
            merged.apply_update(settings)
        super().__init__(settings=merged, **kwargs)
        self.api_key = (api_key or os.environ.get("TRELIS_API_KEY", "")).strip()
        self.base_url = base_url.rstrip("/")
        self._greeting = greeting
        self._extra = dict(extra or {})
        self._resampler = create_stream_resampler()

        self._context: LLMContext | None = None
        self._call_task: asyncio.Task | None = None
        self._websocket: ClientConnection | None = None  # Set once the call has started.
        self._ending = False
        self._early_audio = bytearray()
        self._pending_text: list[str] = []

        self._caller_turn_open = False
        self._words_to_record = False
        self._responding = False
        self._muted = False  # The pipeline interrupted this reply, so the rest of it is dropped.
        self._open_calls: set[str] = set()

    def service_metadata_frame(self) -> LLMServiceMetadataFrame:
        """Tell the aggregators that this service decides the caller's turns."""
        return LLMServiceMetadataFrame(
            service_name=self.name,
            is_realtime_service=True,
            user_turn_strategies=ExternalUserTurnStrategies(),
        )

    @property
    def accepts_intermediate_function_call_results(self) -> bool:
        """A tool call takes one result."""
        return False

    def build_ws_url(self) -> str:
        """Return the WebSocket address for this service's settings."""
        language = self._settings.language or "en"
        query = {
            "model": self._settings.model,
            "language": language.value if isinstance(language, Language) else language,
            "input_sample_rate": INPUT_SAMPLE_RATE,
        }
        return f"{self.base_url.replace('http', 'ws', 1)}/v1/duplex/speech?{urlencode(query)}"

    # Pipeline side.

    async def stop(self, frame: EndFrame) -> None:
        """End the call and wait for the server to confirm it."""
        await super().stop(frame)
        await self._end_call(wait=True)

    async def cancel(self, frame: CancelFrame) -> None:
        """End the call at once."""
        await super().cancel(frame)
        await self._end_call(wait=False)

    async def cleanup(self) -> None:
        """Release the connection."""
        await super().cleanup()
        await self._end_call(wait=False)

    async def process_frame(self, frame: Frame, direction: FrameDirection) -> None:
        """Send the caller's audio and text to the agent."""
        had_calls = bool(self._open_calls)
        await super().process_frame(frame, direction)
        if isinstance(frame, LLMContextFrame):
            await self._handle_context(frame.context)
            return
        if isinstance(frame, InputAudioRawFrame):
            await self._send_audio(frame)
        elif isinstance(frame, InputTextRawFrame):
            await self._send({"type": "user.text", "delta": frame.text})
        elif isinstance(frame, LLMMessagesAppendFrame):
            if self._call_task:
                self._pending_text += [text for _, text in _spoken_messages(frame.messages)]
        elif isinstance(frame, LLMSetToolsFrame):
            if self._call_task:
                logger.warning(f"{self}: tools cannot change during a call; ignoring the new ones")
        await self.push_frame(frame, direction)
        if isinstance(frame, InterruptionFrame) and (self._responding or (had_calls and not self._open_calls)):
            # Something other than the caller stopped the agent. The server will still send the whole reply.
            self._muted = True
            if self._responding:
                await self._end_response()

    async def push_frame(self, frame: Frame, direction: FrameDirection = FrameDirection.DOWNSTREAM) -> None:
        """Push a frame, answering the server's tool calls on the way."""
        if direction == FrameDirection.DOWNSTREAM:
            if isinstance(frame, FunctionCallResultFrame):
                await self._send_tool_result(frame)
            elif isinstance(frame, FunctionCallCancelFrame) and frame.tool_call_id in self._open_calls:
                self._open_calls.discard(frame.tool_call_id)
                await self._send({"type": "tool.cancel", "call_ids": [frame.tool_call_id]})
        await super().push_frame(frame, direction)

    async def _update_settings(self, delta: LLMSettings) -> dict[str, Any]:
        changed = await super()._update_settings(delta)
        if self._call_task and changed:
            self._warn_unhandled_updated_settings(changed.keys())
        return changed

    async def _handle_context(self, context: LLMContext) -> None:
        self._context = context
        if self._call_task is None:
            start, first_text = self._call_config(context)
            self._call_task = self.create_task(self._run_call(start, first_text))
        elif self._pending_text:
            text, self._pending_text = "\n".join(self._pending_text), []
            await self._send({"type": "user.text", "delta": text})

    def _call_config(self, context: LLMContext) -> tuple[dict[str, Any], str]:
        """Return the ``session.start`` message and the text the agent should answer first, if any."""
        messages = _spoken_messages(context.get_messages())
        instructions = [self._settings.system_instruction or ""]
        if messages and messages[0][0] == "system":
            instructions.append(messages.pop(0)[1])
        first_text = ""
        if messages and messages[-1][0] != "assistant" and not self._greeting:
            first_text = messages.pop()[1]
        speakers = {"user": "Caller", "assistant": "Agent"}
        history = [(speakers.get(role, "Note"), text) for role, text in messages]
        tools = self.get_llm_adapter().from_standard_tools(context.tools)
        start = {
            "type": "session.start",
            "system_prompt": build_prompt("\n\n".join(filter(None, instructions)), history),
            "tools": tools if is_given(tools) else None,
            "voice_preset": self._settings.voice,
            "greeting": self._greeting,
            "turn_patience": self._settings.turn_patience if is_given(self._settings.turn_patience) else None,
            "max_hold_s": self._settings.max_hold_s if is_given(self._settings.max_hold_s) else None,
            "style_preset": self._settings.style_preset if is_given(self._settings.style_preset) else None,
            "keywords": self._settings.keywords if is_given(self._settings.keywords) else None,
            # Keep playback_hold off: Pipecat transports clear queued audio on InterruptionFrame rather
            # than pausing and resuming it, and the server already pauses sending new chunks on speech.start.
            **self._extra,
        }
        return {key: value for key, value in start.items() if value is not None and value != "" and value != []}, first_text

    async def _send_audio(self, frame: InputAudioRawFrame) -> None:
        if not self._call_task or self._ending:
            return
        audio = await self._resampler.resample(frame.audio, frame.sample_rate, INPUT_SAMPLE_RATE)
        if self._websocket:
            await self._send(audio)
        elif not self._greeting:
            # Keep a caller's first words. With a greeting they would only interrupt it.
            self._early_audio += audio
            del self._early_audio[:-MAX_EARLY_AUDIO_BYTES]

    async def _send_tool_result(self, frame: FunctionCallResultFrame) -> None:
        if frame.tool_call_id not in self._open_calls:
            return
        if frame.properties and not frame.properties.is_final:
            logger.warning(f"{self}: intermediate tool results are not supported; waiting for the final one")
            return
        self._open_calls.discard(frame.tool_call_id)
        result = "COMPLETED" if frame.result is None else frame.result
        content = result if isinstance(result, str) else json.dumps(result, ensure_ascii=False, default=str)
        await self._send({"type": "tool.result", "call_id": frame.tool_call_id, "content": content})

    async def _send(self, message: bytes | dict[str, Any]) -> None:
        if not self._websocket or not message:
            return
        try:
            await self._websocket.send(message if isinstance(message, bytes) else json.dumps(message))
        except ConnectionClosed:
            pass  # The receiving side reports it.

    # Server side.

    async def _run_call(self, start: dict[str, Any], first_text: str) -> None:
        try:
            websocket = await self._open_call(start)
            self._websocket = websocket
            early, self._early_audio = bytes(self._early_audio), bytearray()
            await self._send(early)
            if first_text:
                await self._send({"type": "user.text", "delta": first_text})
            keepalive = asyncio.create_task(self._keepalive_loop())
            try:
                await self._receive_loop(websocket)
            finally:
                keepalive.cancel()
                await asyncio.gather(keepalive, return_exceptions=True)
        except Exception as exc:
            if self._ending:
                return
            if self._websocket:
                await self._websocket.close()
                self._websocket = None
            if self._responding:
                await self._end_response()
            await self.push_error(f"Trelis voice agent: {exc}", exc, force_treat_as_permanent=True)

    async def _keepalive_loop(self) -> None:
        with contextlib.suppress(ConnectionClosed):
            while True:
                await asyncio.sleep(PING_AFTER_S)
                await self._send({"type": "ping"})

    async def _receive_loop(self, websocket: ClientConnection) -> None:
        loop = asyncio.get_running_loop()
        liveness_timeout = LIVENESS_TIMEOUT_S
        ping_interval = liveness_timeout / 3
        last_received = loop.time()
        recv_task: asyncio.Task[str | bytes] = asyncio.create_task(websocket.recv())
        probe: asyncio.Task[None] | None = None

        async def _probe() -> None:
            # Sending can block too, when the peer has stopped reading and the write buffer is full.
            await (await websocket.ping())

        try:
            while True:
                deadline = last_received + (liveness_timeout if probe else ping_interval)
                tasks: list[asyncio.Task[Any]] = [recv_task]
                if probe is not None:
                    tasks.append(probe)
                done, _ = await asyncio.wait(
                    tasks,
                    timeout=max(0.0, deadline - loop.time()),
                    return_when=asyncio.FIRST_COMPLETED,
                )
                if recv_task in done:
                    try:
                        message = recv_task.result()
                    except ConnectionClosed:
                        break
                    last_received = loop.time()
                    if probe is not None:
                        probe.cancel()
                        await asyncio.gather(probe, return_exceptions=True)
                        probe = None
                    if await self._handle_event(json.loads(message)):
                        return
                    recv_task = asyncio.create_task(websocket.recv())
                    continue

                if probe is not None and probe in done:
                    try:
                        probe.result()
                    except ConnectionClosed:
                        break
                    last_received = loop.time()
                    probe = None
                    continue

                if loop.time() - last_received >= liveness_timeout:
                    raise TrelisVoiceAgentError(
                        f"No messages received from the voice agent for {liveness_timeout:g} seconds."
                    )
                probe = asyncio.create_task(_probe())
        finally:
            pending = [task for task in (recv_task, probe) if task is not None]
            for task in pending:
                task.cancel()
            await asyncio.gather(*pending, return_exceptions=True)
        if not self._ending:
            raise TrelisVoiceAgentError("The server ended the call.")

    async def _open_call(self, start: dict[str, Any]) -> ClientConnection:
        if not self.api_key:
            raise TrelisVoiceAgentError("Missing API key. Pass api_key=... or set TRELIS_API_KEY.")
        for delay in (*RETRY_DELAYS_S, None):
            try:
                return await self._try_open_call(start)
            except (TrelisVoiceAgentError, InvalidStatus, OSError, TimeoutError) as exc:
                if isinstance(exc, InvalidStatus):
                    retryable = exc.response.status_code >= 500
                    if not retryable:
                        exc = TrelisVoiceAgentError(
                            f"The server refused the call (HTTP {exc.response.status_code}). Check that the API "
                            "key is valid and that the account has credit."
                        )
                else:
                    retryable = getattr(exc, "retryable", True)
                if delay is None or not retryable:
                    raise exc
                logger.warning(f"{self}: could not start the call ({exc}); trying again")
                await asyncio.sleep(delay)
        raise AssertionError("unreachable")

    async def _try_open_call(self, start: dict[str, Any]) -> ClientConnection:
        websocket = await connect(
            self.build_ws_url(),
            additional_headers={"Authorization": f"Bearer {self.api_key}"},
            open_timeout=OPEN_TIMEOUT_S,
            ping_interval=None,
            ping_timeout=None,
            max_size=None,
        )
        try:
            while True:
                event = json.loads(await asyncio.wait_for(websocket.recv(), START_TIMEOUT_S))
                if event["type"] == "ready":
                    await websocket.send(json.dumps(start))
                elif event["type"] == "session.started":
                    return websocket
                elif event["type"] == "error":
                    raise _error(event)
        except ConnectionClosed as exc:
            raise TrelisVoiceAgentError("The server closed the connection.", retryable=True) from exc
        except BaseException:
            await websocket.close()
            raise

    async def _handle_event(self, event: dict[str, Any]) -> bool:
        """Act on one server event. Returns True when the call is over."""
        kind = event["type"]
        if kind == "agent.audio.delta":
            if await self._start_response():
                audio = base64.b64decode(event["audio"])
                await self.push_frame(TTSAudioRawFrame(audio, event["sample_rate"], 1))
        elif kind == "agent.text.delta":
            if await self._start_response():
                await self._push_agent_text(event["delta"])
        elif kind == "agent.speech.pause":
            self._muted = False
            if event.get("reason") == "barge_in":
                await self._open_caller_turn(interrupt=True)
            if self._responding:
                await self._end_response()
        elif kind == "user.text.delta":
            # A reply the caller has not heard is dropped without a pause event, so it may still be open.
            self._muted = False
            await self._open_caller_turn(interrupt=self._responding or bool(self._open_calls))
            if self._responding:
                await self._end_response()
            frame = TranscriptionFrame(event["delta"], "", time_now_iso8601(), result=event)
            await self.push_frame(frame, FrameDirection.UPSTREAM)
            self._words_to_record = True
        elif kind == "user.speech.pause":
            await self._close_caller_turn()
        elif kind == "agent.tool_call":
            await self._handle_tool_call(event)
        elif kind == "error":
            error = _error(event)
            if error.code not in ("invalid_audio", "invalid_json", "invalid_payload", "unknown_type"):
                raise error
            await self.push_error(f"Trelis voice agent: {error}", error)
        elif kind == "done":
            logger.debug(f"{self}: call ended after {event.get('connected_seconds')} s")
            if not self._ending:
                raise TrelisVoiceAgentError("The server ended the call.")
            return True
        return False

    async def _open_caller_turn(self, *, interrupt: bool) -> None:
        """Announce that the caller has the floor and, if the agent had it, stop playback at once."""
        opened = not self._caller_turn_open
        self._caller_turn_open = True
        if opened:
            await self.broadcast_frame(UserStartedSpeakingFrame)
        if interrupt and (opened or self._responding):
            await self.broadcast_interruption()
            # The broadcast goes to other processors only. This cancels the tools that do not outlive one.
            await self._handle_interruptions(InterruptionFrame())

    async def _close_caller_turn(self) -> None:
        if self._caller_turn_open:
            self._caller_turn_open = False
            await self.broadcast_frame(UserStoppedSpeakingFrame)

    async def _start_response(self) -> bool:
        """Open a reply if none is open. Returns False while the rest of a reply is being dropped."""
        if self._muted:
            return False
        # Text sent during a reply also ends that reply with a barge-in, but no words of the caller follow.
        await self._close_caller_turn()
        if not self._responding:
            await self._record_caller_words()
            self._responding = True
            await self.push_frame(LLMFullResponseStartFrame())
            await self.push_frame(TTSStartedFrame())
        return True

    async def _record_caller_words(self) -> None:
        """Have the context record the caller's turn before anything the agent says or does about it.

        The aggregators write it some time after a response starts, so a tool call could overtake it. They
        write it at once when a response ends.
        """
        if self._words_to_record:
            self._words_to_record = False
            await self.push_frame(LLMFullResponseStartFrame())
            await self.push_frame(LLMFullResponseEndFrame())

    async def _end_response(self) -> None:
        self._responding = False
        await self.push_frame(TTSStoppedFrame())
        await self.push_frame(LLMFullResponseEndFrame())

    async def _push_agent_text(self, text: str) -> None:
        # The first frame is for observers such as RTVI, the second is what the context records.
        llm_text = LLMTextFrame(text)
        llm_text.append_to_context = False
        await self.push_frame(llm_text)
        spoken = TTSTextFrame(text, text_type=TextType.SENTENCE)
        spoken.includes_inter_frame_spaces = True
        await self.push_frame(spoken)

    async def _handle_tool_call(self, event: dict[str, Any]) -> None:
        call_id = event["call_id"]
        if self._muted:
            await self._send({"type": "tool.cancel", "call_ids": [call_id]})
            return
        self._open_calls.add(call_id)
        await self._record_caller_words()
        await self.run_function_calls(
            [
                FunctionCallFromLLM(
                    function_name=event["name"],
                    tool_call_id=call_id,
                    arguments=event.get("arguments") or {},
                    context=self._context,
                )
            ]
        )

    async def _end_call(self, *, wait: bool) -> None:
        """Say goodbye to the server, then close. Safe to call more than once."""
        if self._ending:
            return
        self._ending = True
        if self._call_task:
            await self._send({"type": "end"})
            if wait and self._websocket:
                await asyncio.wait({self._call_task}, timeout=END_TIMEOUT_S)
            if not self._call_task.done():
                await self.cancel_task(self._call_task)
        if self._websocket:
            await self._websocket.close()
            self._websocket = None


def _error(event: dict[str, Any]) -> TrelisVoiceAgentError:
    code = str(event.get("code") or "")
    message = str(event.get("detail") or code or "Unknown error.")
    return TrelisVoiceAgentError(message, code=code, retryable=code == "backend_unavailable")


def _spoken_messages(messages: list[Any]) -> list[tuple[str, str]]:
    """Return the role and text of each message that has text, leaving out tool traffic."""
    spoken = []
    for message in messages:
        if not isinstance(message, dict) or message.get("role") == "tool":
            continue
        content = message.get("content")
        if isinstance(content, list):
            content = " ".join(part.get("text") or "" for part in content if isinstance(part, dict))
        if content and content.strip():
            spoken.append((message["role"], content.strip()))
    return spoken
