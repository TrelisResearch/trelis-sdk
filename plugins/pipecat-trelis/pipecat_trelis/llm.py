"""Conversational Gemma OpenAI-compatible LLM helper for Pipecat pipelines."""

from __future__ import annotations

import os
from dataclasses import dataclass
from typing import Any


@dataclass(frozen=True)
class TrelisLLMConfig:
    model: str = "gemma-4-e4b-conversational"
    base_url: str = "https://api.trelis.com/v1"
    api_key: str = ""


def create_llm_service(
    *,
    api_key: str | None = None,
    base_url: str = "https://api.trelis.com/v1",
    model: str = "gemma-4-e4b-conversational",
) -> Any:
    """Return Pipecat's `OpenAILLMService` when installed, else a `TrelisLLMConfig`."""
    resolved = (api_key or os.environ.get("TRELIS_API_KEY", "")).strip()
    try:
        from pipecat.services.openai.llm import OpenAILLMService  # type: ignore[import-not-found]

        return OpenAILLMService(api_key=resolved, base_url=base_url, model=model)
    except ImportError:
        return TrelisLLMConfig(model=model, base_url=base_url, api_key=resolved)
