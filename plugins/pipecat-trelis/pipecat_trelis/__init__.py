"""Pipecat service adapters for Trelis Streaming ASR, Streaming TTS, and Conversational Gemma."""

from pipecat_trelis.llm import TrelisLLMConfig, create_llm_service
from pipecat_trelis.stt import (
    TrelisSTTService,
    TrelisSTTSettings,
    TranscriptFrameEvent,
    map_ws_event_to_frame,
)
from pipecat_trelis.tts import TrelisTTSService

__all__ = [
    "TrelisLLMConfig",
    "TrelisSTTService",
    "TrelisSTTSettings",
    "TrelisTTSService",
    "TranscriptFrameEvent",
    "create_llm_service",
    "map_ws_event_to_frame",
]
