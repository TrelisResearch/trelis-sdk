"""Trelis Streaming TTS adapter for LiveKit Agents (`POST /v1/audio/speech`)."""

from __future__ import annotations

import os
from typing import Any

import httpx
from livekit import rtc
from livekit.agents import (
    DEFAULT_API_CONNECT_OPTIONS,
    APIConnectionError,
    APIConnectOptions,
    APIStatusError,
    APITimeoutError,
    utils,
)
from livekit.agents import tts as lk_tts

DEFAULT_MODEL = "multilingual-eu-tts"

DEFAULT_SAMPLE_RATE = 24000

_FORMAT_MIME_TYPES: dict[str, str] = {
    "pcm": "audio/pcm",
    "wav": "audio/wav",
    "mp3": "audio/mpeg",
}


class TTS(lk_tts.TTS):
    """LiveKit Agents Text-to-Speech plugin for Trelis ``POST /v1/audio/speech``.

    Supports ``streaming-text-to-speech-en`` (English voices such as ``aoife``,
    ``conor``, ``claire``, ``hannah``, ``oliver``, ``maya``, ``ethan``, and ``arjun``),
    ``tts`` (multilingual European, alias ``multilingual-eu-tts``), and
    ``tts-egyptian`` (Egyptian Arabic, alias ``egyptian-arabic-tts``).
    """

    def __init__(
        self,
        *,
        api_key: str | None = None,
        base_url: str = "https://api.trelis.com",
        model: str = DEFAULT_MODEL,
        voice: str = "default",
        response_format: str = "pcm",
        language: str | None = None,
        sample_rate: int = DEFAULT_SAMPLE_RATE,
        extra: dict[str, Any] | None = None,
        http_client: httpx.AsyncClient | None = None,
    ) -> None:
        """Create a Trelis TTS instance.

        Args:
            api_key: Trelis API key. Defaults to the ``TRELIS_API_KEY`` environment variable.
            base_url: Trelis API root URL.
            model: TTS model identifier (``streaming-text-to-speech-en``, ``tts``,
                or ``tts-egyptian``, plus supported versioned IDs and aliases).
            voice: Voice preset identifier (default ``"default"``; for English streaming TTS,
                use ``"aoife"``, ``"maya"``, ``"ethan"``, or any voice from ``GET /v1/audio/voices``).
            response_format: Output audio format (``"pcm"``, ``"wav"``, or ``"mp3"``).
            language: Optional ISO-639-1 language hint for multilingual normalization.
            sample_rate: Output rate in Hz. Audio that the API sends at another rate is resampled.
            extra: Any other option the API accepts, sent as it is.
            http_client: Optional externally managed ``httpx.AsyncClient``.
        """
        super().__init__(
            capabilities=lk_tts.TTSCapabilities(streaming=False),
            sample_rate=sample_rate,
            num_channels=1,
        )
        self.api_key = (api_key or os.environ.get("TRELIS_API_KEY", "")).strip()
        self.base_url = base_url.rstrip("/")
        self._model = model
        self.voice = voice
        self.response_format = response_format
        self.language = language
        self.extra = dict(extra or {})
        self._http = http_client
        self._owned_http: httpx.AsyncClient | None = None

    @property
    def model(self) -> str:
        """Configured Trelis TTS model identifier."""
        return self._model

    @property
    def provider(self) -> str:
        """Provider identifier reported in LiveKit telemetry."""
        return "trelis"

    def build_request_body(self, text: str, *, stream: bool = True) -> dict[str, Any]:
        """Construct the JSON payload for ``POST /v1/audio/speech``.

        Args:
            text: UTF-8 text to synthesize.
            stream: Whether to request chunked HTTP streaming.

        Returns:
            Dictionary ready to serialize as JSON.
        """
        body: dict[str, Any] = {
            "model": self._model,
            "voice": self.voice,
            "input": text,
            "response_format": self.response_format,
            "stream": stream,
        }
        if self.language:
            body["language"] = self.language
        body.update(self.extra)
        return body

    def _ensure_http_client(self) -> httpx.AsyncClient:
        if self._http is not None:
            return self._http
        if self._owned_http is None or self._owned_http.is_closed:
            self._owned_http = httpx.AsyncClient(base_url=self.base_url)
        return self._owned_http

    def synthesize(
        self,
        text: str,
        *,
        conn_options: APIConnectOptions = DEFAULT_API_CONNECT_OPTIONS,
    ) -> ChunkedStream:
        """Synthesize text into a LiveKit :class:`ChunkedStream` of audio frames.

        Args:
            text: UTF-8 text to synthesize.
            conn_options: Connection timeout and retry configuration.

        Returns:
            A LiveKit :class:`ChunkedStream` emitting :class:`livekit.agents.tts.SynthesizedAudio`.
        """
        return ChunkedStream(tts=self, input_text=text, conn_options=conn_options)

    async def aclose(self) -> None:
        """Close any internally owned HTTP resources."""
        if self._owned_http is not None and not self._owned_http.is_closed:
            await self._owned_http.aclose()
            self._owned_http = None


class ChunkedStream(lk_tts.ChunkedStream):
    """Chunked HTTP streaming synthesis session for :class:`TTS`."""

    def __init__(
        self,
        *,
        tts: TTS,
        input_text: str,
        conn_options: APIConnectOptions,
    ) -> None:
        super().__init__(tts=tts, input_text=input_text, conn_options=conn_options)
        self._trelis_tts = tts

    async def _run(self, output_emitter: lk_tts.AudioEmitter) -> None:
        if not self._trelis_tts.api_key:
            raise ValueError("Missing API key. Pass api_key=... or set TRELIS_API_KEY.")

        client = self._trelis_tts._ensure_http_client()
        body = self._trelis_tts.build_request_body(self._input_text, stream=True)
        headers = {"Authorization": f"Bearer {self._trelis_tts.api_key}"}

        try:
            async with client.stream(
                "POST",
                "/v1/audio/speech",
                headers=headers,
                json=body,
                timeout=self._conn_options.timeout,
            ) as response:
                if response.status_code >= 400:
                    err_body = (await response.aread()).decode(
                        "utf-8", errors="replace"
                    )
                    raise APIStatusError(
                        message=err_body or f"Trelis TTS HTTP {response.status_code}",
                        status_code=response.status_code,
                        request_id=response.headers.get("X-Trelis-Request-Id"),
                        body=err_body,
                        retryable=response.status_code == 429
                        or response.status_code >= 500,
                    )

                request_id = (
                    response.headers.get("X-Trelis-Request-Id") or utils.shortuuid()
                )
                header_sr = response.headers.get("X-Trelis-Sample-Rate")
                source_rate = (
                    int(header_sr)
                    if header_sr and header_sr.isdigit() and int(header_sr) > 0
                    else self._trelis_tts.sample_rate
                )
                mime_type = _FORMAT_MIME_TYPES.get(
                    self._trelis_tts.response_format.lower(), "audio/pcm"
                )

                output_emitter.initialize(
                    request_id=request_id,
                    sample_rate=self._trelis_tts.sample_rate,
                    num_channels=self._trelis_tts.num_channels,
                    mime_type=mime_type,
                )
                if (
                    mime_type != "audio/pcm"
                    or source_rate == self._trelis_tts.sample_rate
                ):
                    async for chunk in response.aiter_bytes():
                        if chunk:
                            output_emitter.push(chunk)
                    return
                resampler = rtc.AudioResampler(
                    source_rate, self._trelis_tts.sample_rate
                )
                # Rechunk at 20 ms so that HTTP boundaries cannot split a sample.
                pcm = utils.audio.AudioByteStream(source_rate, 1, source_rate // 50)
                async for chunk in response.aiter_bytes():
                    for source in pcm.push(chunk):
                        for frame in resampler.push(source):
                            output_emitter.push(bytes(frame.data))
                for source in pcm.flush():
                    for frame in resampler.push(source):
                        output_emitter.push(bytes(frame.data))
                for frame in resampler.flush():
                    output_emitter.push(bytes(frame.data))
        except httpx.TimeoutException as exc:
            raise APITimeoutError("Trelis TTS request timed out") from exc
        except httpx.HTTPError as exc:
            raise APIConnectionError(f"Trelis TTS connection error: {exc}") from exc
