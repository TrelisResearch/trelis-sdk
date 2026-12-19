"""Pipecat service adapters for Trelis Streaming ASR, Streaming TTS, Conversational Gemma and the voice agent."""

from pipecat_trelis.llm import TrelisLLMConfig, create_llm_service
from pipecat_trelis.realtime import (
    TrelisRealtimeLLMService,
    TrelisRealtimeLLMSettings,
    TrelisVoiceAgentError,
)
from pipecat_trelis.stt import (
    TrelisSTTService,
    TrelisSTTSettings,
    TranscriptFrameEvent,
    map_ws_event_to_frame,
)
from pipecat_trelis.tts import TrelisTTSService

__all__ = [
    "TrelisLLMConfig",
    "TrelisRealtimeLLMService",
    "TrelisRealtimeLLMSettings",
    "TrelisSTTService",
    "TrelisSTTSettings",
    "TrelisTTSService",
    "TrelisVoiceAgentError",
    "TranscriptFrameEvent",
    "create_llm_service",
    "map_ws_event_to_frame",
]
