"""Trelis Streaming TTS service for Pipecat pipelines (`POST /v1/audio/speech`)."""

from __future__ import annotations

import os
from collections.abc import AsyncGenerator
from dataclasses import dataclass, field
from typing import Any

import httpx
from loguru import logger
from pipecat.frames.frames import (
    CancelFrame,
    EndFrame,
    ErrorFrame,
    Frame,
    TTSAudioRawFrame,
)
from pipecat.services.settings import NOT_GIVEN, NotGiven, TTSSettings
from pipecat.services.tts_service import TTSService
from pipecat.transcriptions.language import Language
from pipecat.utils.tracing.service_decorators import traced_tts

DEFAULT_MODEL = "multilingual-eu-tts"
DEFAULT_VOICE = "default"

STREAMING_EN_TTS_MODELS = frozenset(
    {
        "streaming-text-to-speech-en",
        "streaming-text-to-speech-1-en",
        "streaming-tts-en",
        "streaming-tts-1-en",
        "tts-en",
        "tts-en-1",
    }
)


def default_sample_rate_for_model(model: str) -> int:
    """Return the native mono PCM16 sample rate in Hz for a Trelis TTS model.

    ``streaming-text-to-speech-en`` (and aliases) outputs ``24000`` Hz;
    ``tts`` (aliases ``tts-1``, ``multilingual-eu-tts``, ``text-to-speech``,
    ``text-to-speech-1``) and ``tts-egyptian`` (aliases ``tts-egyptian-1``,
    ``egyptian-arabic-tts``, ``text-to-speech-egyptian``) output ``48000`` Hz.
    """
    if model.strip().lower() in STREAMING_EN_TTS_MODELS:
        return 24000
    return 48000


@dataclass
class TrelisTTSSettings(TTSSettings):
    """Runtime-updatable settings for :class:`TrelisTTSService`."""

    response_format: str | NotGiven = field(default_factory=lambda: NOT_GIVEN)


class TrelisTTSService(TTSService):
    """Pipecat Streaming Text-to-Speech service backed by Trelis ``POST /v1/audio/speech``.

    Supports ``streaming-text-to-speech-en`` (24 kHz English voices such as ``aoife``,
    ``conor``, ``claire``, ``hannah``, ``oliver``, ``maya``, ``ethan``, and ``arjun``),
    ``tts`` (48 kHz multilingual European, alias ``multilingual-eu-tts``), and
    ``tts-egyptian`` (48 kHz Egyptian Arabic, alias ``egyptian-arabic-tts``).
    """

    Settings = TrelisTTSSettings
    _settings: TrelisTTSSettings

    def __init__(
        self,
        *,
        api_key: str | None = None,
        base_url: str = "https://api.trelis.com",
        model: str | None = None,
        voice: str | None = None,
        language: Language | str | None = None,
        response_format: str | None = None,
        sample_rate: int | None = None,
        http_client: httpx.AsyncClient | None = None,
        settings: TrelisTTSSettings | None = None,
        **kwargs: Any,
    ) -> None:
        """Initialize the Trelis TTS service.

        Args:
            api_key: Trelis API key. Defaults to the ``TRELIS_API_KEY`` environment variable.
            base_url: Trelis API root URL.
            model: TTS model identifier (``streaming-text-to-speech-en``, ``tts``,
                or ``tts-egyptian``, plus supported versioned IDs and aliases).
            voice: Voice preset identifier (default ``"default"``).
            language: Optional ISO-639-1 language hint or Pipecat :class:`Language`.
            response_format: Output audio format sent to ``POST /v1/audio/speech`` (default ``"pcm"``).
            sample_rate: Optional pipeline output sample rate in Hz. If ``None``, Pipecat uses the
                pipeline output sample rate and resamples from the model's native rate automatically.
            http_client: Optional externally managed ``httpx.AsyncClient`` (useful for testing).
            settings: Runtime-updatable :class:`TrelisTTSSettings`. Values here take precedence over
                direct constructor parameters.
            **kwargs: Additional keyword arguments forwarded to :class:`TTSService`.
        """
        default_settings = self.Settings(
            model=DEFAULT_MODEL,
            voice=DEFAULT_VOICE,
            language=None,
            response_format="pcm",
        )
        if model is not None:
            default_settings.model = model
        if voice is not None:
            default_settings.voice = voice
        if language is not None:
            default_settings.language = (
                language.value
                if isinstance(language, Language)
                else str(language).strip() or None
            )
        if response_format is not None:
            default_settings.response_format = response_format
        if settings is not None:
            default_settings.apply_update(settings)
            if isinstance(default_settings.language, Language):
                default_settings.language = default_settings.language.value

        super().__init__(
            sample_rate=sample_rate,
            push_start_frame=True,
            push_stop_frames=True,
            settings=default_settings,
            **kwargs,
        )

        self.api_key = (api_key or os.environ.get("TRELIS_API_KEY", "")).strip()
        self.base_url = base_url.rstrip("/")
        self._http = http_client
        self._owned_http: httpx.AsyncClient | None = None

    @property
    def model(self) -> str:
        """Configured Trelis TTS model identifier."""
        return str(self._settings.model or DEFAULT_MODEL)

    @property
    def voice(self) -> str:
        """Configured voice identifier."""
        return str(self._settings.voice or DEFAULT_VOICE)

    @property
    def language(self) -> str | None:
        """Configured ISO-639-1 language hint, if any."""
        lang = self._settings.language
        if isinstance(lang, Language):
            return lang.value
        return str(lang) if lang else None

    @property
    def response_format(self) -> str:
        """Configured audio response format (default ``"pcm"``)."""
        return str(self._settings.response_format or "pcm")

    @property
    def native_sample_rate(self) -> int:
        """Native output sample rate in Hz for the currently configured model."""
        return default_sample_rate_for_model(self.model)

    def can_generate_metrics(self) -> bool:
        """Enable TTFB and TTS character usage metrics."""
        return True

    def language_to_service_language(self, language: Language) -> str | None:
        """Convert a Pipecat :class:`Language` enum to a Trelis ISO-639-1 language string."""
        return language.value

    def build_request_body(self, text: str, *, stream: bool = True) -> dict[str, Any]:
        """Construct the JSON body for ``POST /v1/audio/speech``."""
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

    def _ensure_http_client(self) -> httpx.AsyncClient:
        if self._http is not None:
            return self._http
        if self._owned_http is None or self._owned_http.is_closed:
            self._owned_http = httpx.AsyncClient(base_url=self.base_url, timeout=60.0)
        return self._owned_http

    async def _close_owned_client(self) -> None:
        if self._owned_http is not None and not self._owned_http.is_closed:
            await self._owned_http.aclose()
            self._owned_http = None

    async def stop(self, frame: EndFrame) -> None:
        """Stop the service and release any internally managed HTTP client."""
        await super().stop(frame)
        await self._close_owned_client()

    async def cancel(self, frame: CancelFrame) -> None:
        """Cancel the service and release any internally managed HTTP client."""
        await super().cancel(frame)
        await self._close_owned_client()

    async def cleanup(self) -> None:
        """Release resources during pipeline teardown."""
        await super().cleanup()
        await self._close_owned_client()

    @traced_tts
    async def run_tts(self, text: str, context_id: str) -> AsyncGenerator[Frame, None]:
        """Stream synthesized PCM16 audio frames from Trelis ``POST /v1/audio/speech``.

        Args:
            text: UTF-8 text to synthesize.
            context_id: Audio context identifier managed by :class:`TTSService`.

        Yields:
            :class:`TTSAudioRawFrame` chunks on success, or :class:`ErrorFrame` on error.
        """
        if not self.api_key:
            yield ErrorFrame(
                error="Missing Trelis API key. Pass api_key=... or set TRELIS_API_KEY."
            )
            if self.audio_context_available(context_id):
                await self.remove_audio_context(context_id)
            return

        client = self._ensure_http_client()
        body = self.build_request_body(text, stream=True)
        headers = {"Authorization": f"Bearer {self.api_key}"}

        try:
            async with client.stream(
                "POST", "/v1/audio/speech", headers=headers, json=body
            ) as response:
                if response.status_code != 200:
                    err_text = (
                        (await response.aread())
                        .decode("utf-8", errors="replace")
                        .strip()
                    )
                    msg = f"Trelis TTS HTTP {response.status_code}: {err_text or 'request failed'}"
                    logger.error(f"{self} {msg}")
                    yield ErrorFrame(error=msg)
                    if self.audio_context_available(context_id):
                        await self.remove_audio_context(context_id)
                    return

                await self.start_tts_usage_metrics(text)

                header_sr = response.headers.get("X-Trelis-Sample-Rate")
                source_sample_rate = (
                    int(header_sr)
                    if header_sr and header_sr.isdigit() and int(header_sr) > 0
                    else self.native_sample_rate
                )

                chunk_size = max(2, self.chunk_size) if self.chunk_size > 0 else 4096
                if chunk_size % 2 != 0:
                    chunk_size += 1

                remainder = b""
                async for raw_chunk in response.aiter_bytes(chunk_size):
                    if not raw_chunk:
                        continue
                    data = remainder + raw_chunk
                    usable_len = len(data) - (len(data) % 2)
                    if usable_len == 0:
                        remainder = data
                        continue
                    pcm_chunk = data[:usable_len]
                    remainder = data[usable_len:]
                    await self.stop_ttfb_metrics()
                    yield TTSAudioRawFrame(
                        audio=pcm_chunk,
                        sample_rate=source_sample_rate,
                        num_channels=1,
                        context_id=context_id,
                    )
        except httpx.HTTPError as exc:
            msg = f"Trelis TTS request error: {exc}"
            logger.error(f"{self} {msg}")
            yield ErrorFrame(error=msg, exception=exc)
            if self.audio_context_available(context_id):
                await self.remove_audio_context(context_id)
