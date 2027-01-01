"""Trelis Streaming ASR service for Pipecat pipelines (`wss://api.trelis.com/v1/audio/transcriptions/stream`)."""

from __future__ import annotations

import json
import os
from collections.abc import AsyncGenerator
from dataclasses import dataclass, field
from typing import Any
from urllib.parse import urlencode

from loguru import logger
from pipecat.frames.frames import (
    CancelFrame,
    EndFrame,
    Frame,
    InterimTranscriptionFrame,
    TranscriptionFrame,
    VADUserStoppedSpeakingFrame,
)
from pipecat.processors.frame_processor import FrameDirection, FrameProcessorSetup
from pipecat.services.settings import NOT_GIVEN, NotGiven, STTSettings
from pipecat.services.stt_service import WebsocketSTTService
from pipecat.transcriptions.language import Language
from pipecat.utils.time import time_now_iso8601
from pipecat.utils.tracing.service_decorators import traced_stt
from websockets.protocol import State

_DEFAULT_MODEL = "streaming-transcription"
_DEFAULT_TTFS_P99 = 0.35
_OPEN_TIMEOUT_S = 120.0  # Some models start their server on demand.
_INTERIM_EVENTS = ("turn.update", "turn.eager_end", "turn.resume", "transcript.partial")
_FINAL_EVENTS = ("turn.end", "transcript.final")


@dataclass(frozen=True)
class TranscriptFrameEvent:
    """Lightweight representation of a Trelis Streaming ASR JSON event."""

    is_final: bool
    text: str
    language: str | None = None
    eager_end: bool = False


@dataclass
class TrelisSTTSettings(STTSettings):
    """Runtime-updatable settings for :class:`TrelisSTTService`.

    - ``model``: defaults to ``"streaming-transcription"`` (pinned ``"streaming-transcription-2.5"``).
    - ``turn_detection``: ``"auto"`` (default), ``"advisory"``, or ``"manual"``.
    - ``include_fillers``: keep verbal fillers when ``True`` (verbatim) or strip them when ``False`` (clean).
    - ``keywords``: up to 1,000 custom vocabulary terms.
    """

    turn_detection: str | NotGiven = field(default_factory=lambda: NOT_GIVEN)
    include_fillers: bool | NotGiven = field(default_factory=lambda: NOT_GIVEN)
    script: str | NotGiven = field(default_factory=lambda: NOT_GIVEN)
    keywords: list[str] | None | NotGiven = field(default_factory=lambda: NOT_GIVEN)


def _parse_language(value: Any) -> Language | None:
    """Best-effort conversion of a Trelis language code into a Pipecat :class:`Language`."""
    if isinstance(value, Language):
        return value
    if not value:
        return None
    cleaned = str(value).strip()
    if not cleaned or cleaned.lower() == "auto":
        return None
    try:
        return Language(cleaned)
    except ValueError:
        return None


def map_ws_event_to_frame(event: dict[str, Any]) -> Frame | None:
    """Convert a Trelis Streaming ASR JSON event into a Pipecat transcription frame."""
    etype = event.get("type")
    if etype not in _INTERIM_EVENTS + _FINAL_EVENTS:
        return None

    text = str(event.get("text") or "")
    language = _parse_language(event.get("language"))
    ts = str(event.get("timestamp") or "")
    speaker = str(event.get("speaker") or "")

    if etype in _FINAL_EVENTS:
        return TranscriptionFrame(text=text, user_id=speaker, timestamp=ts, language=language, result=event)
    return InterimTranscriptionFrame(
        text=text,
        user_id=speaker,
        timestamp=ts,
        language=language,
        result=event,
    )


class TrelisSTTService(WebsocketSTTService):
    """Streaming Speech-to-Text service backed by Trelis Streaming ASR WebSocket.

    With ``streaming-multispeaker-transcription``, each frame's ``user_id`` is the speaker label
    (for example ``speaker_0``).
    """

    Settings = TrelisSTTSettings
    _settings: TrelisSTTSettings

    def __init__(
        self,
        *,
        api_key: str | None = None,
        base_url: str = "https://api.trelis.com",
        model: str | None = None,
        language: Language | str | None = None,
        turn_detection: str | None = None,
        include_fillers: bool | None = None,
        script: str | None = None,
        keywords: list[str] | None = None,
        sample_rate: int | None = None,
        encoding: str = "pcm_s16le",
        extra: dict[str, Any] | None = None,
        extra_headers: dict[str, str] | None = None,
        settings: TrelisSTTSettings | None = None,
        ttfs_p99_latency: float | None = _DEFAULT_TTFS_P99,
        keepalive_timeout: float | None = 60.0,
        keepalive_interval: float = 20.0,
        **kwargs: Any,
    ) -> None:
        default_settings = self.Settings(
            model=_DEFAULT_MODEL,
            language=None,
            turn_detection="auto",
            include_fillers=True,
            script="default",
            keywords=None,
        )
        if model is not None:
            default_settings.model = model
        if language is not None:
            default_settings.language = (
                None if isinstance(language, str) and language.strip().lower() == "auto" else language
            )
        if turn_detection is not None:
            default_settings.turn_detection = turn_detection
        if include_fillers is not None:
            default_settings.include_fillers = include_fillers
        if script is not None:
            default_settings.script = script
        if keywords is not None:
            default_settings.keywords = keywords
        if settings is not None:
            default_settings.apply_update(settings)
            if isinstance(default_settings.language, str) and default_settings.language.strip().lower() == "auto":
                default_settings.language = None

        super().__init__(
            sample_rate=sample_rate,
            ttfs_p99_latency=ttfs_p99_latency,
            keepalive_timeout=keepalive_timeout,
            keepalive_interval=keepalive_interval,
            settings=default_settings,
            **kwargs,
        )

        self.api_key = (api_key or os.environ.get("TRELIS_API_KEY", "")).strip()
        self.base_url = base_url.rstrip("/")
        self._encoding = encoding
        self._extra = dict(extra or {})  # Any other streaming option the API accepts, sent as it is.
        self._extra_headers = dict(extra_headers) if extra_headers else {}
        self._receive_task = None

    @property
    def model(self) -> str:
        return str(self._settings.model or _DEFAULT_MODEL)

    @property
    def language(self) -> str | None:
        return self._settings.language  # type: ignore[return-value]

    @property
    def turn_detection(self) -> str:
        return str(self._settings.turn_detection or "auto")

    @property
    def include_fillers(self) -> bool:
        return bool(self._settings.include_fillers)

    @property
    def script(self) -> str:
        return str(self._settings.script or "default")

    @property
    def send_sample_rate(self) -> int:
        return self.sample_rate or self._init_sample_rate or 16000

    def can_generate_metrics(self) -> bool:
        return True

    def language_to_service_language(self, language: Language) -> str | None:
        return language.value

    def build_ws_url(self) -> str:
        ws_base = self.base_url.replace("https://", "wss://").replace("http://", "ws://")
        sample_rate = self._sample_rate or self._init_sample_rate or 16000
        params: dict[str, Any] = {
            "model": self.model,
            "turn_detection": self.turn_detection,
            "include_fillers": "true" if self.include_fillers else "false",
            "encoding": self._encoding,
            "sample_rate": sample_rate,
        }
        if self.language and str(self.language).strip().lower() != "auto":
            params["language"] = self.language
        if self.script and self.script != "default":
            params["script"] = self.script
        if self._settings.keywords:
            params["keywords"] = json.dumps(self._settings.keywords, ensure_ascii=False)
        params.update(self._extra)
        return f"{ws_base}/v1/audio/transcriptions/stream?{urlencode(params)}"

    async def setup(self, setup: FrameProcessorSetup) -> None:
        await super().setup(setup)
        await self._connect()

    async def stop(self, frame: EndFrame) -> None:
        await super().stop(frame)
        await self._disconnect()

    async def cancel(self, frame: CancelFrame) -> None:
        await super().cancel(frame)
        await self._disconnect()

    async def process_frame(self, frame: Frame, direction: FrameDirection) -> None:
        await super().process_frame(frame, direction)

        if isinstance(frame, VADUserStoppedSpeakingFrame):
            if self._websocket and self._websocket.state is State.OPEN:
                self.request_finalize()
                try:
                    await self._websocket.send("finalize")
                except Exception as exc:
                    self._finalize_requested = False
                    logger.warning(f"{self}: finalize send failed: {exc}")

    async def run_stt(self, audio: bytes) -> AsyncGenerator[Frame | None, None]:
        if not self._websocket or self._websocket.state is not State.OPEN:
            yield None
            return

        try:
            await self._websocket.send(audio)
        except Exception as exc:
            logger.warning(f"{self}: audio send failed: {exc}")
        yield None

    async def _send_keepalive(self, silence: bytes) -> None:
        del silence
        if self._websocket and self._websocket.state is State.OPEN:
            await self._websocket.send('{"type": "ping"}')

    async def _update_settings(self, delta: STTSettings) -> dict[str, Any]:
        changed = await super()._update_settings(delta)
        if not changed:
            return changed

        if changed.keys() & {"model", "language", "keywords"}:
            await self._request_reconnect()
            return changed

        if self._websocket and self._websocket.state is State.OPEN:
            payload: dict[str, Any] = {"type": "config"}
            if "turn_detection" in changed:
                payload["turn_detection"] = self.turn_detection
            if "include_fillers" in changed:
                payload["include_fillers"] = self.include_fillers
            if "script" in changed:
                payload["script"] = self.script
            await self._websocket.send(json.dumps(payload))
        return changed

    async def _connect(self) -> None:
        await self._connect_websocket()
        await super()._connect()
        if not self._receive_task:
            self._receive_task = self.create_task(self._receive_task_handler(self._report_error))

    async def _disconnect(self) -> None:
        await super()._disconnect()
        if self._receive_task:
            await self.cancel_task(self._receive_task)
            self._receive_task = None
        await self._disconnect_websocket()

    async def _connect_websocket(self) -> None:
        try:
            if self._websocket and self._websocket.state is State.OPEN:
                return
            if not self.api_key:
                raise ValueError("Missing Trelis API key. Pass api_key=... or set TRELIS_API_KEY.")

            headers = {
                "Authorization": f"Bearer {self.api_key}",
                **self._extra_headers,
            }
            self._websocket = await self._websocket_connect(
                self.build_ws_url(),
                additional_headers=headers,
                open_timeout=_OPEN_TIMEOUT_S,
            )
            await self._call_event_handler("on_connected")
        except Exception as exc:
            self._websocket = None
            await self.push_error(
                error_msg=f"Unable to connect to Trelis STT: {exc}",
                exception=exc,
                force_treat_as_permanent=isinstance(exc, ValueError),
            )

    async def _disconnect_websocket(self) -> None:
        ws = self._websocket
        try:
            if ws and ws.state is State.OPEN:
                try:
                    await ws.send("done")
                except Exception:
                    pass
                await ws.close()
        except Exception as exc:
            await self.push_error(error_msg=f"Error closing Trelis STT websocket: {exc}", exception=exc)
        finally:
            if self._websocket is ws:
                self._websocket = None
            await self._call_event_handler("on_disconnected")

    async def _receive_messages(self) -> None:
        ws = self._websocket
        if ws is None:
            return
        async for message in ws:
            try:
                data = json.loads(message)
            except json.JSONDecodeError:
                logger.warning(f"{self}: received non-JSON message: {message!r}")
                continue
            if not isinstance(data, dict):
                continue
            await self._process_message(data)

    @traced_stt
    async def _handle_transcription(
        self, transcript: str, is_final: bool, language: Language | None = None
    ) -> None:
        """Trace completed final transcription segments."""
        pass

    async def _process_message(self, data: dict[str, Any]) -> None:
        etype = str(data.get("type") or "")

        if etype in ("connected", "configured", "turn.start", "pong", "done"):
            return

        if etype == "error":
            err_msg = str(
                data.get("detail") or data.get("message") or data.get("error") or data.get("code") or "Trelis STT error"
            )
            await self.push_error(error_msg=err_msg)
            return

        text = str(data.get("text") or "").strip()
        language = _parse_language(data.get("language"))
        user_id = str(data.get("speaker") or self._user_id)

        if etype in _INTERIM_EVENTS:
            if text:
                await self.push_frame(
                    InterimTranscriptionFrame(
                        text=text,
                        user_id=user_id,
                        timestamp=time_now_iso8601(),
                        language=language,
                        result=data,
                    )
                )
            return

        if etype in _FINAL_EVENTS:
            reason = str(data.get("reason") or "")
            from_finalize = reason in ("manual_flush", "finalize")
            if from_finalize:
                self.confirm_finalize()
            if text:
                await self.emit_stt_usage_metrics()
                await self.push_frame(
                    TranscriptionFrame(
                        text=text,
                        user_id=user_id,
                        timestamp=time_now_iso8601(),
                        language=language,
                        result=data,
                    )
                )
                await self._handle_transcription(text, True, language)
            elif from_finalize:
                await self._push_transcription_finalized()
            return

        if etype == "flush_done":
            if self._finalize_requested:
                self.confirm_finalize()
            if self._finalize_pending:
                await self._push_transcription_finalized()
