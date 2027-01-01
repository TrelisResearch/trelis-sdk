"""Sync and async Python client for api.trelis.com."""

from __future__ import annotations

import asyncio
import base64
import json
import os
import time
from collections.abc import AsyncIterator, Iterator
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, BinaryIO
from urllib.parse import urlencode

import httpx

try:
    import websockets
except ImportError:  # pragma: no cover - optional runtime fallback
    websockets = None  # type: ignore[assignment]

DEFAULT_BASE_URL = "https://api.trelis.com"

AudioInput = str | Path | bytes | BinaryIO


class TrelisError(Exception):
    """Error raised when Trelis API returns a non-2xx response or job fails."""

    def __init__(
        self,
        message: str,
        *,
        status_code: int | None = None,
        code: str | None = None,
        payload: Any = None,
    ) -> None:
        super().__init__(message)
        self.status_code = status_code
        self.code = code
        self.payload = payload


@dataclass
class JobResult:
    """Batch job status plus optional auto-fetched decoded artifacts."""

    job_id: str
    service: str
    status: str
    input_duration_s: float | None = None
    cost_usd: float | None = None
    artifacts_meta: list[dict[str, Any]] = field(default_factory=list)
    artifacts: dict[str, Any] = field(default_factory=dict)
    raw: dict[str, Any] = field(default_factory=dict)


@dataclass
class TranscriptionResult:
    """Normalized result for sync or completed async audio transcription."""

    text: str
    model: str | None = None
    language: str | None = None
    duration_s: float | None = None
    cost_usd: float | None = None
    job_id: str | None = None
    turns: list[dict[str, Any]] | None = None
    artifacts: dict[str, Any] = field(default_factory=dict)
    raw: dict[str, Any] = field(default_factory=dict)


@dataclass
class ChatResult:
    """Response from Conversational Gemma (`/v1/chat/completions`)."""

    text: str
    model: str
    prompt_tokens: int = 0
    cached_tokens: int = 0
    completion_tokens: int = 0
    raw: dict[str, Any] = field(default_factory=dict)


def _resolve_api_key(api_key: str | None) -> str:
    key = (api_key or os.environ.get("TRELIS_API_KEY", "")).strip()
    if not key:
        raise TrelisError("Missing API key. Pass api_key=... or set TRELIS_API_KEY.")
    return key


def _ws_base_url(base_url: str) -> str:
    clean = base_url.rstrip("/")
    if clean.startswith("https://"):
        return "wss://" + clean[len("https://") :]
    if clean.startswith("http://"):
        return "ws://" + clean[len("http://") :]
    return clean


def _read_audio_input(file: AudioInput, default_name: str = "audio.wav") -> tuple[str, bytes]:
    if isinstance(file, (str, Path)):
        p = Path(file)
        return p.name, p.read_bytes()
    if isinstance(file, bytes):
        return default_name, file
    return getattr(file, "name", default_name), file.read()


def _raise_for_response(resp: httpx.Response) -> None:
    if resp.is_success:
        return
    try:
        data = resp.json()
        detail = data.get("detail") or data.get("error", {}).get("message") or resp.text
    except Exception:
        data = None
        detail = resp.text
    raise TrelisError(f"Trelis API error ({resp.status_code}): {detail}", status_code=resp.status_code, payload=data)


def _decode_artifact(name: str, content: bytes) -> Any:
    if name.endswith(".json"):
        return json.loads(content.decode("utf-8"))
    if name.endswith((".srt", ".vtt", ".txt")):
        return content.decode("utf-8")
    return content


def _build_job_result(data: dict[str, Any], artifacts: dict[str, Any] | None = None) -> JobResult:
    return JobResult(
        job_id=str(data.get("job_id") or ""),
        service=str(data.get("service") or ""),
        status=str(data.get("status") or ""),
        input_duration_s=data.get("input_duration_s"),
        cost_usd=data.get("cost_usd") if data.get("cost_usd") is not None else data.get("estimated_cost_usd"),
        artifacts_meta=list(data.get("artifacts") or []),
        artifacts=artifacts or {},
        raw=data,
    )


class _SyncJobs:
    def __init__(self, client: TrelisClient) -> None:
        self._c = client

    def get(self, job_id: str) -> JobResult:
        resp = self._c._http.get(f"/v1/jobs/{job_id}")
        _raise_for_response(resp)
        return _build_job_result(resp.json())

    def list(self, *, limit: int = 20, offset: int = 0, status: str | None = None, service: str | None = None) -> dict[str, Any]:
        params: dict[str, Any] = {"limit": limit, "offset": offset}
        if status:
            params["status"] = status
        if service:
            params["service"] = service
        resp = self._c._http.get("/v1/jobs", params=params)
        _raise_for_response(resp)
        return resp.json()

    def download_artifact(self, job_id: str, name: str) -> bytes:
        resp = self._c._http.get(f"/v1/jobs/{job_id}/artifacts/{name}")
        _raise_for_response(resp)
        return resp.content

    def wait(
        self,
        job_id: str,
        *,
        poll_interval: float = 2.0,
        timeout: float = 3600.0,
        download_artifacts: bool = True,
    ) -> JobResult:
        deadline = time.monotonic() + timeout
        while True:
            job = self.get(job_id)
            if job.status == "completed":
                decoded: dict[str, Any] = {}
                if download_artifacts:
                    for art in job.artifacts_meta:
                        name = str(art.get("name") or "")
                        if name:
                            decoded[name] = _decode_artifact(name, self.download_artifact(job_id, name))
                return _build_job_result(job.raw, decoded)
            if job.status in ("failed", "expired"):
                raise TrelisError(f"Job {job_id} ended with status '{job.status}': {job.raw.get('error')}", payload=job.raw)
            if time.monotonic() >= deadline:
                raise TrelisError(f"Timed out waiting for job {job_id} after {timeout}s.")
            time.sleep(poll_interval)


class _SyncAudio:
    def __init__(self, client: TrelisClient) -> None:
        self._c = client

    def separate(
        self,
        file: AudioInput,
        *,
        include_transcript: bool = True,
        language: str | None = None,
        webhook_url: str | None = None,
        webhook_secret: str | None = None,
        wait: bool = True,
        poll_interval: float = 2.0,
        timeout: float = 3600.0,
    ) -> JobResult:
        fname, data_bytes = _read_audio_input(file, "dialogue.wav")
        form: dict[str, str] = {"include_transcript": "true" if include_transcript else "false"}
        if language:
            form["language"] = language
        if webhook_url:
            form["webhook_url"] = webhook_url
        if webhook_secret:
            form["webhook_secret"] = webhook_secret
        resp = self._c._http.post("/v1/audio/separate", files={"file": (fname, data_bytes)}, data=form)
        _raise_for_response(resp)
        created = _build_job_result(resp.json())
        if not wait:
            return created
        return self._c.jobs.wait(created.job_id, poll_interval=poll_interval, timeout=timeout)

    def transcribe(
        self,
        file: AudioInput,
        *,
        model: str = "batch",
        language: str | None = None,
        mode: str | None = None,
        response_format: str = "json",
        include_fillers: bool = True,
        async_mode: bool = False,
        webhook_url: str | None = None,
        webhook_secret: str | None = None,
        wait: bool = True,
        poll_interval: float = 2.0,
        timeout: float = 3600.0,
    ) -> TranscriptionResult | JobResult:
        fname, data_bytes = _read_audio_input(file, "audio.wav")
        form: dict[str, str] = {
            "model": model,
            "response_format": response_format,
            "include_fillers": "true" if include_fillers else "false",
        }
        if async_mode:
            form["async_mode"] = "true"
        if language:
            form["language"] = language
        if mode:
            form["mode"] = mode
        if webhook_url:
            form["webhook_url"] = webhook_url
        if webhook_secret:
            form["webhook_secret"] = webhook_secret
        resp = self._c._http.post("/v1/audio/transcriptions", files={"file": (fname, data_bytes)}, data=form)
        _raise_for_response(resp)
        payload = resp.json()
        if resp.status_code == 200:
            return TranscriptionResult(
                text=str(payload.get("text") or ""),
                model=payload.get("model"),
                language=payload.get("language"),
                duration_s=payload.get("duration_s"),
                cost_usd=payload.get("cost_usd"),
                raw=payload,
            )
        job_id = str(payload.get("job_id") or "")
        if not wait:
            return _build_job_result(payload)
        job = self._c.jobs.wait(job_id, poll_interval=poll_interval, timeout=timeout)
        tr = job.artifacts.get("transcript.json")
        if isinstance(tr, dict):
            return TranscriptionResult(
                text=str(tr.get("text") or ""),
                model=model,
                language=tr.get("language"),
                duration_s=job.input_duration_s,
                cost_usd=job.cost_usd,
                job_id=job.job_id,
                turns=tr.get("turns"),
                artifacts=job.artifacts,
                raw=tr,
            )
        return TranscriptionResult(text="", model=model, job_id=job.job_id, artifacts=job.artifacts, raw=job.raw)

    def speech(
        self,
        *,
        input: str,  # noqa: A002 - matches API parameter name
        model: str = "multilingual-eu-tts",
        voice: str = "default",
        response_format: str = "mp3",
        language: str | None = None,
        stream: bool = False,
    ) -> bytes | Iterator[bytes]:
        body: dict[str, Any] = {
            "model": model,
            "voice": voice,
            "input": input,
            "response_format": response_format,
            "stream": stream,
        }
        if language:
            body["language"] = language
        if not stream:
            resp = self._c._http.post("/v1/audio/speech", json=body)
            _raise_for_response(resp)
            return resp.content

        def _iter_chunks() -> Iterator[bytes]:
            with self._c._http.stream("POST", "/v1/audio/speech", json=body) as sresp:
                _raise_for_response(sresp)
                yield from sresp.iter_bytes()

        return _iter_chunks()


class _SyncChat:
    def __init__(self, client: TrelisClient) -> None:
        self._c = client

    def complete(
        self,
        messages: list[dict[str, Any]],
        *,
        model: str = "gemma-4-e4b-conversational",
        system_prompt: str | None = None,
        max_tokens: int = 256,
        temperature: float = 0.7,
        tools: list[dict[str, Any]] | None = None,
    ) -> ChatResult:
        msgs = list(messages)
        if system_prompt:
            msgs = [{"role": "system", "content": system_prompt}, *msgs]
        body: dict[str, Any] = {
            "model": model,
            "messages": msgs,
            "max_tokens": max_tokens,
            "temperature": temperature,
            "stream": False,
        }
        if tools:
            body["tools"] = tools
        resp = self._c._http.post("/v1/chat/completions", json=body)
        _raise_for_response(resp)
        data = resp.json()
        text = ""
        choices = data.get("choices") or []
        if choices:
            text = str((choices[0].get("message") or {}).get("content") or "")
        usage = data.get("usage") or {}
        cached = int((usage.get("prompt_tokens_details") or {}).get("cached_tokens") or 0)
        return ChatResult(
            text=text,
            model=str(data.get("model") or model),
            prompt_tokens=int(usage.get("prompt_tokens") or 0),
            cached_tokens=cached,
            completion_tokens=int(usage.get("completion_tokens") or 0),
            raw=data,
        )


class TrelisClient:
    """Synchronous Python SDK for Trelis (`https://api.trelis.com`)."""

    def __init__(
        self,
        *,
        api_key: str | None = None,
        base_url: str = DEFAULT_BASE_URL,
        timeout: float = 120.0,
        http_client: httpx.Client | None = None,
    ) -> None:
        self.api_key = _resolve_api_key(api_key)
        self.base_url = base_url.rstrip("/")
        self._owns_http = http_client is None
        self._http = http_client or httpx.Client(
            base_url=self.base_url,
            headers={"Authorization": f"Bearer {self.api_key}"},
            timeout=timeout,
        )
        self.jobs = _SyncJobs(self)
        self.audio = _SyncAudio(self)
        self.chat = _SyncChat(self)

    def close(self) -> None:
        if self._owns_http:
            self._http.close()

    def __enter__(self) -> TrelisClient:
        return self

    def __exit__(self, *args: object) -> None:
        self.close()


class RealtimeStreamSession:
    """Async iterator wrapper around Trelis JSON + binary WebSocket sessions."""

    def __init__(self, ws_url: str, headers: dict[str, str], start_payload: dict[str, Any] | None = None) -> None:
        if websockets is None:
            raise TrelisError("The 'websockets' package is required for realtime sessions.")
        self._ws_url = ws_url
        self._headers = headers
        self._start_payload = start_payload
        self._ws: Any = None

    async def __aenter__(self) -> RealtimeStreamSession:
        assert websockets is not None
        self._ws = await websockets.connect(self._ws_url, additional_headers=self._headers)
        if self._start_payload is not None:
            await self._ws.send(json.dumps(self._start_payload))
        return self

    async def __aexit__(self, *args: object) -> None:
        if self._ws is not None:
            await self._ws.close()

    async def send_audio(self, pcm_bytes: bytes) -> None:
        await self._ws.send(pcm_bytes)

    async def send_text(self, delta: str) -> None:
        await self._ws.send(json.dumps({"type": "partner.text", "delta": delta}))

    async def flush(self) -> None:
        await self._ws.send("flush")

    async def finish(self) -> None:
        await self._ws.send("done" if self._start_payload is None else json.dumps({"type": "end"}))

    async def __aiter__(self) -> AsyncIterator[dict[str, Any]]:
        async for raw in self._ws:
            if isinstance(raw, bytes):
                continue
            ev = json.loads(raw)
            yield ev
            if ev.get("type") == "done":
                break


_VOICE_AGENT_RETRYABLE_CODES = frozenset({"backend_unavailable", "service_unavailable", "overloaded"})


class VoiceAgentSession(RealtimeStreamSession):
    """Async WebSocket session for the Trelis speech-to-speech voice agent (`/v1/duplex/speech`)."""

    def __init__(
        self,
        ws_url: str,
        headers: dict[str, str],
        start_payload: dict[str, Any],
        *,
        open_timeout: float = 120.0,
        start_timeout: float = 30.0,
        max_retries: int = 2,
        retry_delays: tuple[float, ...] = (0.5, 1.0),
    ) -> None:
        super().__init__(ws_url, headers, start_payload=start_payload)
        self._open_timeout = open_timeout
        self._start_timeout = start_timeout
        self._max_retries = max(0, max_retries)
        self._retry_delays = retry_delays
        self.ready_event: dict[str, Any] | None = None
        self.started_event: dict[str, Any] | None = None
        self.request_id: str | None = None
        self.output_sample_rate: int = 24000

    async def __aenter__(self) -> VoiceAgentSession:
        assert websockets is not None
        assert self._start_payload is not None
        attempts = self._max_retries + 1
        for attempt in range(attempts):
            ws: Any = None
            try:
                ws = await websockets.connect(
                    self._ws_url,
                    additional_headers=self._headers,
                    open_timeout=self._open_timeout,
                    max_size=None,
                )
                while True:
                    raw = await asyncio.wait_for(ws.recv(), timeout=self._start_timeout)
                    ev = json.loads(raw)
                    ev_type = ev.get("type")
                    if ev_type == "ready":
                        self.ready_event = ev
                        await ws.send(json.dumps(self._start_payload))
                    elif ev_type == "session.started":
                        self.started_event = ev
                        self.request_id = ev.get("request_id")
                        if ev.get("output_sample_rate"):
                            self.output_sample_rate = int(ev["output_sample_rate"])
                        self._ws = ws
                        return self
                    elif ev_type == "error":
                        code = str(ev.get("code") or "") or None
                        detail = str(ev.get("detail") or code or "Voice agent session failed.")
                        raise TrelisError(detail, code=code, payload=ev)
            except BaseException as exc:
                if ws is not None:
                    try:
                        await ws.close()
                    except Exception:
                        pass
                retryable = False
                wrapped: Exception = exc if isinstance(exc, Exception) else TrelisError(str(exc))
                if isinstance(exc, TrelisError):
                    retryable = (exc.code or "") in _VOICE_AGENT_RETRYABLE_CODES
                elif hasattr(exc, "response") and getattr(exc.response, "status_code", None) is not None:
                    status = int(exc.response.status_code)
                    retryable = status >= 500
                    wrapped = TrelisError(
                        f"Trelis voice agent refused the connection (HTTP {status}).",
                        status_code=status,
                    )
                elif isinstance(exc, (OSError, TimeoutError)):
                    retryable = True
                    wrapped = TrelisError(f"Trelis voice agent connection error: {exc}")
                elif type(exc).__name__.startswith("ConnectionClosed"):
                    retryable = True
                    wrapped = TrelisError("Trelis voice agent closed the connection during startup.")
                else:
                    raise

                if retryable and attempt + 1 < attempts:
                    delay = self._retry_delays[min(attempt, len(self._retry_delays) - 1)] if self._retry_delays else 0.0
                    if delay > 0:
                        await asyncio.sleep(delay)
                    continue
                raise wrapped from exc
        raise AssertionError("unreachable")

    async def send_text(self, delta: str) -> None:
        await self._ws.send(json.dumps({"type": "user.text", "delta": delta}))

    async def send_tool_result(self, call_id: str, content: Any) -> None:
        await self._ws.send(json.dumps({"type": "tool.result", "call_id": call_id, "content": content}))

    async def cancel_tool(self, call_ids: list[str] | None = None) -> None:
        payload: dict[str, Any] = {"type": "tool.cancel"}
        if call_ids is not None:
            payload["call_ids"] = list(call_ids)
        await self._ws.send(json.dumps(payload))

    async def ping(self) -> None:
        await self._ws.send(json.dumps({"type": "ping"}))

    async def finish(self) -> None:
        await self._ws.send(json.dumps({"type": "end"}))

    @staticmethod
    def decode_audio(event: dict[str, Any]) -> bytes:
        """Decode base64 24 kHz mono PCM16 audio from an `agent.audio.delta` event."""
        raw = event.get("audio")
        return base64.b64decode(raw) if raw else b""


class _AsyncJobs:
    def __init__(self, client: AsyncTrelisClient) -> None:
        self._c = client

    async def get(self, job_id: str) -> JobResult:
        resp = await self._c._http.get(f"/v1/jobs/{job_id}")
        _raise_for_response(resp)
        return _build_job_result(resp.json())

    async def download_artifact(self, job_id: str, name: str) -> bytes:
        resp = await self._c._http.get(f"/v1/jobs/{job_id}/artifacts/{name}")
        _raise_for_response(resp)
        return resp.content

    async def wait(
        self,
        job_id: str,
        *,
        poll_interval: float = 2.0,
        timeout: float = 3600.0,
        download_artifacts: bool = True,
    ) -> JobResult:
        deadline = time.monotonic() + timeout
        while True:
            job = await self.get(job_id)
            if job.status == "completed":
                decoded: dict[str, Any] = {}
                if download_artifacts:
                    for art in job.artifacts_meta:
                        name = str(art.get("name") or "")
                        if name:
                            decoded[name] = _decode_artifact(name, await self.download_artifact(job_id, name))
                return _build_job_result(job.raw, decoded)
            if job.status in ("failed", "expired"):
                raise TrelisError(f"Job {job_id} ended with status '{job.status}': {job.raw.get('error')}", payload=job.raw)
            if time.monotonic() >= deadline:
                raise TrelisError(f"Timed out waiting for job {job_id} after {timeout}s.")
            await asyncio.sleep(poll_interval)


class _AsyncAudio:
    def __init__(self, client: AsyncTrelisClient) -> None:
        self._c = client

    async def separate(
        self,
        file: AudioInput,
        *,
        include_transcript: bool = True,
        language: str | None = None,
        wait: bool = True,
        poll_interval: float = 2.0,
        timeout: float = 3600.0,
    ) -> JobResult:
        fname, data_bytes = _read_audio_input(file, "dialogue.wav")
        form: dict[str, str] = {"include_transcript": "true" if include_transcript else "false"}
        if language:
            form["language"] = language
        resp = await self._c._http.post("/v1/audio/separate", files={"file": (fname, data_bytes)}, data=form)
        _raise_for_response(resp)
        created = _build_job_result(resp.json())
        if not wait:
            return created
        return await self._c.jobs.wait(created.job_id, poll_interval=poll_interval, timeout=timeout)

    async def speech(
        self,
        *,
        input: str,  # noqa: A002
        model: str = "multilingual-eu-tts",
        voice: str = "default",
        response_format: str = "mp3",
        language: str | None = None,
    ) -> bytes:
        body: dict[str, Any] = {
            "model": model,
            "voice": voice,
            "input": input,
            "response_format": response_format,
            "stream": False,
        }
        if language:
            body["language"] = language
        resp = await self._c._http.post("/v1/audio/speech", json=body)
        _raise_for_response(resp)
        return resp.content


class _AsyncRealtime:
    def __init__(self, client: AsyncTrelisClient) -> None:
        self._c = client

    def streaming_asr(
        self,
        *,
        model: str = "streaming-transcription",
        language: str | None = None,
        turn_detection: str = "auto",
        include_fillers: bool = True,
        keywords: list[str] | None = None,
        script: str | None = None,
        encoding: str = "pcm_s16le",
        sample_rate: int = 16000,
    ) -> RealtimeStreamSession:
        """Open a streaming transcription session (`WS /v1/audio/transcriptions/stream`).

        Defaults to ``model="streaming-transcription"`` (pinned ``streaming-transcription-2.5``).
        Set ``turn_detection`` to ``"auto"``, ``"advisory"``, or ``"manual"``, toggle verbal fillers
        with ``include_fillers`` (verbatim when ``True``, clean when ``False``), and pass up to
        1,000 ``keywords`` to bias domain vocabulary.
        """
        params: dict[str, Any] = {
            "model": model,
            "turn_detection": turn_detection,
            "include_fillers": "true" if include_fillers else "false",
            "encoding": encoding,
            "sample_rate": sample_rate,
        }
        if language:
            params["language"] = language
        if script and script.strip() and script.strip().lower() != "default":
            params["script"] = script.strip()
        if keywords:
            cleaned = [kw.strip() for kw in keywords if kw and kw.strip()]
            if cleaned:
                params["keywords"] = json.dumps(cleaned, ensure_ascii=False)
        url = f"{_ws_base_url(self._c.base_url)}/v1/audio/transcriptions/stream?{urlencode(params)}"
        return RealtimeStreamSession(url, {"Authorization": f"Bearer {self._c.api_key}"})

    def duplex_text(
        self,
        *,
        model: str = "duplex-text-2",
        system_prompt: str = "You are a concise, helpful voice assistant.",
        input_mode: str = "text",
        input_sample_rate: int = 16000,
        tools: list[dict[str, Any]] | None = None,
    ) -> RealtimeStreamSession:
        params: dict[str, Any] = {"model": model, "input_mode": input_mode}
        if input_mode == "audio":
            params["input_sample_rate"] = input_sample_rate
        url = f"{_ws_base_url(self._c.base_url)}/v1/duplex/text?{urlencode(params)}"
        start: dict[str, Any] = {"type": "session.start", "system_prompt": system_prompt}
        if tools:
            start["tools"] = tools
        return RealtimeStreamSession(url, {"Authorization": f"Bearer {self._c.api_key}"}, start_payload=start)

    def voice_agent(
        self,
        *,
        model: str = "cascade",
        language: str = "en",
        input_encoding: str = "pcm_s16le",
        input_sample_rate: int = 16000,
        system_prompt: str = "You are a helpful, concise voice assistant.",
        voice_preset: str | None = None,
        greeting: str | None = None,
        tools: list[dict[str, Any]] | None = None,
        playback_hold: bool = False,
        turn_patience: str | None = None,
        max_hold_s: float | None = None,
        reference_audio_b64: str | None = None,
        reference_text: str | None = None,
        output_modalities: list[str] | None = None,
        include_user_transcript: bool = True,
        open_timeout: float = 120.0,
        start_timeout: float = 30.0,
        max_retries: int = 2,
    ) -> VoiceAgentSession:
        params: dict[str, Any] = {
            "model": model,
            "language": language,
            "input_encoding": input_encoding,
            "input_sample_rate": input_sample_rate,
        }
        url = f"{_ws_base_url(self._c.base_url)}/v1/duplex/speech?{urlencode(params)}"
        start: dict[str, Any] = {"type": "session.start", "system_prompt": system_prompt}
        if voice_preset:
            start["voice_preset"] = voice_preset
        if greeting is not None:
            start["greeting"] = greeting
        if tools:
            start["tools"] = tools
        if playback_hold:
            start["playback_hold"] = True
        if turn_patience is not None:
            start["turn_patience"] = turn_patience
        if max_hold_s is not None:
            start["max_hold_s"] = max_hold_s
        if reference_audio_b64 is not None:
            start["reference_audio_b64"] = reference_audio_b64
        if reference_text is not None:
            start["reference_text"] = reference_text
        if output_modalities is not None:
            start["output_modalities"] = list(output_modalities)
        if not include_user_transcript:
            start["include_user_transcript"] = False
        return VoiceAgentSession(
            url,
            {"Authorization": f"Bearer {self._c.api_key}"},
            start,
            open_timeout=open_timeout,
            start_timeout=start_timeout,
            max_retries=max_retries,
        )


class AsyncTrelisClient:
    """Asynchronous Python SDK for Trelis (`https://api.trelis.com`)."""

    def __init__(
        self,
        *,
        api_key: str | None = None,
        base_url: str = DEFAULT_BASE_URL,
        timeout: float = 120.0,
        http_client: httpx.AsyncClient | None = None,
    ) -> None:
        self.api_key = _resolve_api_key(api_key)
        self.base_url = base_url.rstrip("/")
        self._owns_http = http_client is None
        self._http = http_client or httpx.AsyncClient(
            base_url=self.base_url,
            headers={"Authorization": f"Bearer {self.api_key}"},
            timeout=timeout,
        )
        self.jobs = _AsyncJobs(self)
        self.audio = _AsyncAudio(self)
        self.realtime = _AsyncRealtime(self)

    async def aclose(self) -> None:
        if self._owns_http:
            await self._http.aclose()

    async def __aenter__(self) -> AsyncTrelisClient:
        return self

    async def __aexit__(self, *args: object) -> None:
        await self.aclose()
