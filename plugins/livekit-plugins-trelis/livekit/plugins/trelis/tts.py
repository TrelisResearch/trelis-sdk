"""Trelis Streaming TTS adapter for LiveKit Agents (`POST /v1/audio/speech`)."""

from __future__ import annotations

import os
from collections.abc import AsyncIterator
from typing import Any

import httpx


class TTS:
    """Streaming TTS provider for `multilingual-eu-tts` and `egyptian-arabic-tts`."""

    sample_rate = 48000
    num_channels = 1

    def __init__(
        self,
        *,
        api_key: str | None = None,
        base_url: str = "https://api.trelis.com",
        model: str = "multilingual-eu-tts",
        voice: str = "default",
        response_format: str = "pcm",
        language: str | None = None,
        http_client: httpx.AsyncClient | None = None,
    ) -> None:
        self.api_key = (api_key or os.environ.get("TRELIS_API_KEY", "")).strip()
        self.base_url = base_url.rstrip("/")
        self.model = model
        self.voice = voice
        self.response_format = response_format
        self.language = language
        self._http = http_client

    def build_request_body(self, text: str, *, stream: bool = True) -> dict[str, Any]:
        body: dict[str, Any] = {
            "model": self.model,
            "voice": self.voice,
            "input": text,
            "response_format": self.response_format,
            "stream": stream,
        }
        if self.language:
            body["language"] = self.language
        return body

    async def synthesize(self, text: str) -> AsyncIterator[bytes]:
        if not self.api_key:
            raise ValueError("Missing API key. Pass api_key=... or set TRELIS_API_KEY.")
        client = self._http or httpx.AsyncClient(
            base_url=self.base_url,
            headers={"Authorization": f"Bearer {self.api_key}"},
            timeout=60.0,
        )
        owns = self._http is None
        try:
            async with client.stream("POST", "/v1/audio/speech", json=self.build_request_body(text, stream=True)) as r:
                r.raise_for_status()
                async for chunk in r.aiter_bytes():
                    if chunk:
                        yield chunk
        finally:
            if owns:
                await client.aclose()
