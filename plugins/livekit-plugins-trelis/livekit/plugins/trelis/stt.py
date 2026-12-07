"""Trelis Streaming ASR adapter for LiveKit Agents (`wss://api.trelis.com/v1/audio/transcriptions/stream`)."""

from __future__ import annotations

import json
import os
from collections.abc import AsyncIterator
from dataclasses import dataclass
from enum import Enum
from typing import Any
from urllib.parse import urlencode

try:
    import websockets
except ImportError:  # pragma: no cover
    websockets = None  # type: ignore[assignment]


class SpeechEventType(str, Enum):
    START_OF_SPEECH = "start_of_speech"
    INTERIM_TRANSCRIPT = "interim_transcript"
    FINAL_TRANSCRIPT = "final_transcript"
    END_OF_SPEECH = "end_of_speech"


@dataclass(frozen=True)
class SpeechEvent:
    type: SpeechEventType
    text: str = ""
    language: str | None = None
    is_eager_end: bool = False
    raw: dict[str, Any] | None = None


def map_trelis_asr_event(event: dict[str, Any]) -> SpeechEvent | None:
    """Convert a Trelis Streaming ASR WebSocket JSON frame into a LiveKit-compatible SpeechEvent."""
    etype = event.get("type")
    if etype == "turn.start":
        return SpeechEvent(type=SpeechEventType.START_OF_SPEECH, raw=event)
    if etype in ("turn.update", "turn.resume"):
        return SpeechEvent(
            type=SpeechEventType.INTERIM_TRANSCRIPT,
            text=str(event.get("text") or ""),
            language=event.get("language"),
            raw=event,
        )
    if etype == "turn.eager_end":
        return SpeechEvent(
            type=SpeechEventType.INTERIM_TRANSCRIPT,
            text=str(event.get("text") or ""),
            language=event.get("language"),
            is_eager_end=True,
            raw=event,
        )
    if etype == "turn.end":
        return SpeechEvent(
            type=SpeechEventType.FINAL_TRANSCRIPT,
            text=str(event.get("text") or ""),
            language=event.get("language"),
            raw=event,
        )
    if etype == "done":
        return SpeechEvent(type=SpeechEventType.END_OF_SPEECH, raw=event)
    return None


class STT:
    """LiveKit-compatible Streaming ASR provider for Trelis."""

    def __init__(
        self,
        *,
        api_key: str | None = None,
        base_url: str = "https://api.trelis.com",
        model: str = "trelis-asr-turn-v1",
        language: str | None = None,
        turn_detection: str = "auto",
        include_fillers: bool = True,
        sample_rate: int = 16000,
    ) -> None:
        self.api_key = (api_key or os.environ.get("TRELIS_API_KEY", "")).strip()
        self.base_url = base_url.rstrip("/")
        self.model = model
        self.language = language
        self.turn_detection = turn_detection
        self.include_fillers = include_fillers
        self.sample_rate = sample_rate

    def build_ws_url(self) -> str:
        ws_base = self.base_url.replace("https://", "wss://").replace("http://", "ws://")
        params: dict[str, Any] = {
            "model": self.model,
            "turn_detection": self.turn_detection,
            "include_fillers": "true" if self.include_fillers else "false",
            "encoding": "pcm_s16le",
            "sample_rate": self.sample_rate,
        }
        if self.language:
            params["language"] = self.language
        return f"{ws_base}/v1/audio/transcriptions/stream?{urlencode(params)}"

    async def stream_pcm16(self, frames: AsyncIterator[bytes]) -> AsyncIterator[SpeechEvent]:
        """Stream 16 kHz mono PCM16 frames over Trelis Streaming ASR and yield SpeechEvent items."""
        if not self.api_key:
            raise ValueError("Missing API key. Pass api_key=... or set TRELIS_API_KEY.")
        assert websockets is not None
        headers = {"Authorization": f"Bearer {self.api_key}"}
        async with websockets.connect(self.build_ws_url(), additional_headers=headers) as ws:
            async for frame in frames:
                if frame:
                    await ws.send(frame)
            await ws.send("done")
            async for msg in ws:
                if isinstance(msg, bytes):
                    continue
                parsed = map_trelis_asr_event(json.loads(msg))
                if parsed is not None:
                    yield parsed
                    if parsed.type is SpeechEventType.END_OF_SPEECH:
                        break
