"""Pipecat service adapters for Trelis Streaming ASR, Streaming TTS, Conversational Gemma, and Voice Agent."""

from pipecat_trelis.llm import TrelisLLMConfig, create_llm_service
from pipecat_trelis.realtime import (
    TrelisRealtimeLLMService,
    TrelisRealtimeLLMSettings,
    TrelisVoiceAgentError,
)
from pipecat_trelis.stt import (
    TranscriptFrameEvent,
    TrelisSTTService,
    TrelisSTTSettings,
    map_ws_event_to_frame,
)
from pipecat_trelis.tts import (
    TrelisTTSService,
    TrelisTTSSettings,
    default_sample_rate_for_model,
)

__all__ = [
    "TranscriptFrameEvent",
    "TrelisLLMConfig",
    "TrelisRealtimeLLMService",
    "TrelisRealtimeLLMSettings",
    "TrelisSTTService",
    "TrelisSTTSettings",
    "TrelisTTSService",
    "TrelisTTSSettings",
    "TrelisVoiceAgentError",
    "create_llm_service",
    "default_sample_rate_for_model",
    "map_ws_event_to_frame",
]
