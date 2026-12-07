"""Conversational Gemma OpenAI-compatible LLM helper for LiveKit Agents."""

from __future__ import annotations

import os
from dataclasses import dataclass
from typing import Any


@dataclass(frozen=True)
class ConversationalGemmaConfig:
    model: str = "gemma-4-e4b-conversational"
    base_url: str = "https://api.trelis.com/v1"
    api_key: str = ""
    temperature: float = 0.7


def create_llm(
    *,
    api_key: str | None = None,
    base_url: str = "https://api.trelis.com/v1",
    model: str = "gemma-4-e4b-conversational",
    temperature: float = 0.7,
) -> Any:
    """Return a `livekit.plugins.openai.LLM` when installed, else a ConversationalGemmaConfig."""
    resolved_key = (api_key or os.environ.get("TRELIS_API_KEY", "")).strip()
    try:
        from livekit.plugins import openai as lk_openai  # type: ignore[import-not-found]

        return lk_openai.LLM(
            model=model,
            base_url=base_url,
            api_key=resolved_key,
            temperature=temperature,
        )
    except ImportError:
        return ConversationalGemmaConfig(
            model=model,
            base_url=base_url,
            api_key=resolved_key,
            temperature=temperature,
        )
