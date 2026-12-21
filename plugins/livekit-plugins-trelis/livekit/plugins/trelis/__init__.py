"""LiveKit Agents plugin exposing Trelis Streaming ASR, Streaming TTS, Conversational Gemma, and Voice Agent."""

from __future__ import annotations

import logging
import threading

from livekit.agents import Plugin
from livekit.plugins.trelis import realtime
from livekit.plugins.trelis.llm import ConversationalGemmaConfig, create_llm
from livekit.plugins.trelis.stt import (
    STT,
    RecognizeStream,
    SpeechEvent,
    SpeechEventType,
)
from livekit.plugins.trelis.tts import TTS, ChunkedStream, default_sample_rate_for_model

__version__ = "0.2.0"

logger = logging.getLogger("livekit.plugins.trelis")


class TrelisPlugin(Plugin):
    """LiveKit plugin registration entry point for Trelis Speech API services."""

    def __init__(self) -> None:
        super().__init__(
            __name__, __version__, __package__ or "livekit.plugins.trelis", logger
        )


if threading.current_thread() is threading.main_thread():
    Plugin.register_plugin(TrelisPlugin())

__all__ = [
    "STT",
    "TTS",
    "ChunkedStream",
    "ConversationalGemmaConfig",
    "RecognizeStream",
    "SpeechEvent",
    "SpeechEventType",
    "TrelisPlugin",
    "__version__",
    "create_llm",
    "default_sample_rate_for_model",
    "realtime",
]
