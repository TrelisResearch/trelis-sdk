"""Trelis Streaming ASR service for Pipecat pipelines (`wss://api.trelis.com/v1/audio/transcriptions/stream`)."""

from __future__ import annotations

import os
from dataclasses import dataclass
from typing import Any
from urllib.parse import urlencode


@dataclass(frozen=True)
class TranscriptFrameEvent:
    is_final: bool
    text: str
    language: str | None = None
    eager_end: bool = False


def map_ws_event_to_frame(event: dict[str, Any]) -> Any:
    """Convert a Trelis Streaming ASR JSON frame to a Pipecat TranscriptionFrame / InterimTranscriptionFrame."""
    etype = event.get("type")
    text = str(event.get("text") or "")
    language = event.get("language")

    if etype not in ("turn.update", "turn.eager_end", "turn.resume", "turn.end"):
        return None

    is_final = etype == "turn.end"
    try:  # Use native Pipecat frame objects when pipecat-ai is installed.
        from pipecat.frames.frames import InterimTranscriptionFrame, TranscriptionFrame  # type: ignore[import-not-found]

        cls = TranscriptionFrame if is_final else InterimTranscriptionFrame
        return cls(text=text, user_id="", timestamp="", language=language)
    except ImportError:
        return TranscriptFrameEvent(
            is_final=is_final,
            text=text,
            language=language,
            eager_end=(etype == "turn.eager_end"),
        )


class TrelisSTTService:
    """Pipecat-compatible STT service backing Trelis Streaming ASR WebSocket."""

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
