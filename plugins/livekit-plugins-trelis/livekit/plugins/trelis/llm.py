"""Conversational Gemma OpenAI-compatible LLM helper for LiveKit Agents."""

from __future__ import annotations

import os
from dataclasses import dataclass
from typing import Any


@dataclass(frozen=True)
class ConversationalGemmaConfig:
    """Connection parameters for Trelis Conversational Gemma via OpenAI-compatible chat completions."""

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
    """Create a LiveKit OpenAI-compatible LLM configured for Trelis Conversational Gemma.

    Returns a ``livekit.plugins.openai.LLM`` instance when ``livekit-plugins-openai`` is
    installed, or a :class:`ConversationalGemmaConfig` dataclass otherwise.

    Args:
        api_key: Trelis API key. Defaults to the ``TRELIS_API_KEY`` environment variable.
        base_url: OpenAI-compatible Trelis API base URL.
        model: Conversational model identifier (default ``"gemma-4-e4b-conversational"``).
        temperature: Sampling temperature.

    Returns:
        A configured ``livekit.plugins.openai.LLM`` or :class:`ConversationalGemmaConfig`.
    """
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
