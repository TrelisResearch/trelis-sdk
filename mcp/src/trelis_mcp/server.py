"""Stdio MCP server exposing Trelis Speech API transcription, speaker separation, pricing, and models."""

from __future__ import annotations

import json
import mimetypes
import os
import time
from pathlib import Path
from typing import Any

import httpx
try:
    from mcp.server.mcpserver import MCPServer
except ImportError:  # pragma: no cover - mcp 1.x compatibility
    from mcp.server.fastmcp import FastMCP as MCPServer  # type: ignore[assignment]

DEFAULT_BASE_URL = "https://api.trelis.com"
_DIRECT_UPLOAD_THRESHOLD_BYTES = 20 * 1024 * 1024
_POLL_INTERVAL_S = 1.5
_MAX_POLL_SECONDS = 900.0

ALLOWED_TRANSCRIPTION_MODELS = frozenset(
    {
        "single-speaker-transcription",
        "single-speaker-transcription-1",
        "multispeaker-transcription",
        "multispeaker-transcription-1",
        "tara",
        "tara-1",
        "batch",
        "multispeaker",
    }
)


class TrelisMcpError(RuntimeError):
    """Structured error returned cleanly to MCP callers."""


class TrelisSpeechApi:
    """Thin HTTP client for api.trelis.com supporting direct uploads, async job polling, and artifact downloads."""

    def __init__(
        self,
        *,
        api_key: str | None = None,
        base_url: str | None = None,
        client: httpx.Client | None = None,
        poll_interval_s: float = _POLL_INTERVAL_S,
        max_poll_s: float = _MAX_POLL_SECONDS,
    ) -> None:
        self._api_key = (api_key if api_key is not None else os.environ.get("TRELIS_API_KEY", "")).strip()
        self.base_url = (base_url or os.environ.get("TRELIS_BASE_URL") or DEFAULT_BASE_URL).rstrip("/")
        self._external_client = client
        self._poll_interval_s = poll_interval_s
        self._max_poll_s = max_poll_s

    def _client(self) -> httpx.Client:
        if self._external_client is not None:
            return self._external_client
        return httpx.Client(timeout=120.0)

    def _close_if_owned(self, client: httpx.Client) -> None:
        if self._external_client is None:
            client.close()

    def _auth_headers(self) -> dict[str, str]:
        if not self._api_key:
            raise TrelisMcpError(
                "TRELIS_API_KEY is not set. Create a free no-card sandbox key ($0.25 starter credits = "
                "12.5 h batch ASR or 4+ h speaker separation) at https://console.trelis.com."
            )
        return {"Authorization": f"Bearer {self._api_key}"}

    @staticmethod
    def _raise_for_api_error(resp: httpx.Response) -> None:
        if 200 <= resp.status_code < 300:
            return
        try:
            body = resp.json()
            detail = body.get("detail") if isinstance(body, dict) else body
        except Exception:
            detail = resp.text[:400]
        raise TrelisMcpError(f"Trelis API HTTP {resp.status_code}: {detail}")

    def get_pricing(self) -> dict[str, Any]:
        client = self._client()
        try:
            resp = client.get(f"{self.base_url}/v1/pricing")
            self._raise_for_api_error(resp)
            return resp.json()
        finally:
            self._close_if_owned(client)

    def list_models(self) -> dict[str, Any]:
        client = self._client()
        try:
            resp = client.get(f"{self.base_url}/v1/models")
            self._raise_for_api_error(resp)
            return resp.json()
        finally:
            self._close_if_owned(client)

    def get_account_balance(self) -> dict[str, Any]:
        headers = self._auth_headers()
        client = self._client()
        try:
            resp = client.get(f"{self.base_url}/v1/account", headers=headers)
            self._raise_for_api_error(resp)
            data = resp.json()
            return {
                "account_id": data.get("account_id"),
                "name": data.get("name"),
                "balance_usd": data.get("balance_usd"),
                "current_month_spend_usd": data.get("current_month_spend_usd"),
                "rpm_tier": data.get("rpm_tier"),
                "rpm_limit": data.get("rpm_limit"),
            }
        finally:
            self._close_if_owned(client)

    def _upload_large_file(self, client: httpx.Client, path: Path, content_type: str) -> str:
        size_bytes = path.stat().st_size
        init_resp = client.post(
            f"{self.base_url}/v1/uploads",
            headers=self._auth_headers(),
            json={"filename": path.name, "content_type": content_type, "size_bytes": size_bytes},
        )
        self._raise_for_api_error(init_resp)
        meta = init_resp.json()
        upload_url = str(meta["upload_url"])
        put_headers = dict(meta.get("headers") or {"Content-Type": content_type})
        with path.open("rb") as fh:
            put_resp = client.put(upload_url, content=fh.read(), headers=put_headers)
        self._raise_for_api_error(put_resp)
        return str(meta["upload_id"])

    def _poll_job(self, client: httpx.Client, job_id: str) -> dict[str, Any]:
        deadline = time.monotonic() + self._max_poll_s
        headers = self._auth_headers()
        while True:
            resp = client.get(f"{self.base_url}/v1/jobs/{job_id}", headers=headers)
            self._raise_for_api_error(resp)
            job = resp.json()
            status = str(job.get("status") or "")
            if status == "completed":
                return job
            if status in {"failed", "expired"}:
                raise TrelisMcpError(f"Trelis job {job_id} ended with status '{status}': {job.get('error')}")
            if time.monotonic() >= deadline:
                raise TrelisMcpError(f"Timed out waiting for Trelis job {job_id} (last status: {status}).")
            time.sleep(self._poll_interval_s)

    def _download_artifact(self, client: httpx.Client, art: dict[str, Any]) -> bytes:
        url = str(art.get("download_url") or "")
        headers: dict[str, str] = {}
        if not url:
            api_url = str(art.get("api_url") or "")
            url = api_url if api_url.startswith("http") else f"{self.base_url}{api_url}"
            headers = self._auth_headers()
        resp = client.get(url, headers=headers)
        self._raise_for_api_error(resp)
        return resp.content

    def transcribe(
        self,
        *,
        file_path: str,
        model: str = "single-speaker-transcription",
        language: str | None = None,
        include_fillers: bool = False,
        mode: str | None = None,
        response_format: str = "json",
        output_dir: str | None = None,
    ) -> dict[str, Any]:
        clean_model = model.strip().lower()
        if clean_model not in ALLOWED_TRANSCRIPTION_MODELS:
            raise TrelisMcpError(
                f"Unsupported model '{model}'. Choose one of: single-speaker-transcription, "
                "multispeaker-transcription, or tara."
            )
        path = Path(file_path).expanduser().resolve()
        if not path.is_file():
            raise TrelisMcpError(f"Audio file not found: {path}")

        content_type = mimetypes.guess_type(path.name)[0] or "application/octet-stream"
        headers = self._auth_headers()
        form_data: dict[str, str] = {
            "model": clean_model,
            "include_fillers": "true" if include_fillers else "false",
            "response_format": response_format,
        }
        if language:
            form_data["language"] = language.strip()
        if mode:
            form_data["mode"] = mode.strip()

        client = self._client()
        try:
            if path.stat().st_size > _DIRECT_UPLOAD_THRESHOLD_BYTES:
                form_data["upload_id"] = self._upload_large_file(client, path, content_type)
                resp = client.post(f"{self.base_url}/v1/audio/transcriptions", headers=headers, data=form_data)
            else:
                with path.open("rb") as fh:
                    resp = client.post(
                        f"{self.base_url}/v1/audio/transcriptions",
                        headers=headers,
                        data=form_data,
                        files={"file": (path.name, fh, content_type)},
                    )
            self._raise_for_api_error(resp)
            if resp.status_code == 200:
                ctype = resp.headers.get("content-type", "")
                if "application/json" in ctype:
                    return {"mode": "sync", **resp.json()}
                return {"mode": "sync", "model": clean_model, "text": resp.text}

            created = resp.json()
            job = self._poll_job(client, str(created["job_id"]))
            saved_files: list[str] = []
            transcript_payload: dict[str, Any] | None = None
            text_outputs: dict[str, str] = {}
            out_path = Path(output_dir).expanduser().resolve() if output_dir else None
            if out_path:
                out_path.mkdir(parents=True, exist_ok=True)

            for art in job.get("artifacts") or []:
                name = Path(str(art.get("name") or "artifact")).name
                raw_bytes = self._download_artifact(client, art)
                if out_path:
                    dest = out_path / name
                    dest.write_bytes(raw_bytes)
                    saved_files.append(str(dest))
                if name.endswith(".json"):
                    try:
                        parsed = json.loads(raw_bytes.decode("utf-8"))
                        if isinstance(parsed, dict):
                            transcript_payload = parsed
                    except Exception:
                        pass
                elif name.endswith((".srt", ".vtt", ".txt")):
                    text_outputs[name] = raw_bytes.decode("utf-8", errors="replace")

            result: dict[str, Any] = {
                "mode": "async_batch",
                "job_id": job.get("job_id"),
                "service": job.get("service"),
                "duration_s": job.get("input_duration_s"),
                "cost_usd": job.get("cost_usd"),
            }
            if transcript_payload is not None:
                if "text" in transcript_payload:
                    result["text"] = transcript_payload["text"]
                if "language" in transcript_payload:
                    result["language"] = transcript_payload["language"]
                if "turns" in transcript_payload:
                    result["turns"] = transcript_payload["turns"]
            if text_outputs:
                result["text_artifacts"] = text_outputs
            if saved_files:
                result["saved_files"] = saved_files
            return result
        finally:
            self._close_if_owned(client)

    def separate_speakers(
        self,
        *,
        file_path: str,
        output_dir: str | None = None,
        turns_json_path: str | None = None,
    ) -> dict[str, Any]:
        path = Path(file_path).expanduser().resolve()
        if not path.is_file():
            raise TrelisMcpError(f"Audio file not found: {path}")

        out_path = (
            Path(output_dir).expanduser().resolve()
            if output_dir
            else path.parent / f"{path.stem}_speakers"
        )
        out_path.mkdir(parents=True, exist_ok=True)

        content_type = mimetypes.guess_type(path.name)[0] or "application/octet-stream"
        headers = self._auth_headers()
        form_data: dict[str, str] = {"model": "speaker-separation"}
        if turns_json_path:
            tpath = Path(turns_json_path).expanduser().resolve()
            if not tpath.is_file():
                raise TrelisMcpError(f"turns_json_path not found: {tpath}")
            form_data["turns"] = tpath.read_text(encoding="utf-8")

        client = self._client()
        try:
            if path.stat().st_size > _DIRECT_UPLOAD_THRESHOLD_BYTES:
                form_data["upload_id"] = self._upload_large_file(client, path, content_type)
                resp = client.post(f"{self.base_url}/v1/audio/separate", headers=headers, data=form_data)
            else:
                with path.open("rb") as fh:
                    resp = client.post(
                        f"{self.base_url}/v1/audio/separate",
                        headers=headers,
                        data=form_data,
                        files={"file": (path.name, fh, content_type)},
                    )
            self._raise_for_api_error(resp)
            created = resp.json()
            job = self._poll_job(client, str(created["job_id"]))

            tracks: list[dict[str, Any]] = []
            for art in job.get("artifacts") or []:
                name = Path(str(art.get("name") or "track.flac")).name
                raw_bytes = self._download_artifact(client, art)
                dest = out_path / name
                dest.write_bytes(raw_bytes)
                tracks.append(
                    {
                        "name": name,
                        "speaker": art.get("speaker"),
                        "path": str(dest),
                        "bytes": len(raw_bytes),
                        "content_type": art.get("content_type"),
                    }
                )
            return {
                "job_id": job.get("job_id"),
                "duration_s": job.get("input_duration_s"),
                "cost_usd": job.get("cost_usd"),
                "output_dir": str(out_path),
                "tracks": tracks,
            }
        finally:
            self._close_if_owned(client)


mcp = MCPServer(
    "trelis-speech",
    instructions=(
        "Official MCP server for Trelis Speech API (https://api.trelis.com) with strict Zero Data Retention. "
        "Supports single-speaker batch ASR ($0.02/hr, 46 languages), multi-speaker diarized ASR ($0.04/hr, up to 14 speakers), "
        "Hindi/Hinglish Tara ASR ($0.02/hr), and 48 kHz isolated speaker separation ($0.06/hr, 1 to 14 speakers). "
        "Pricing and model lookup tools require no API key; transcription and separation use TRELIS_API_KEY."
    ),
)


@mcp.tool()
def trelis_get_pricing() -> dict[str, Any]:
    """Fetch the live Trelis Speech API rate card from https://api.trelis.com/v1/pricing (no API key required)."""
    return TrelisSpeechApi().get_pricing()


@mcp.tool()
def trelis_list_models() -> dict[str, Any]:
    """List hosted Trelis Speech API models, aliases, pricing, datacenter regions, and ZDR policy (no API key required)."""
    return TrelisSpeechApi().list_models()


@mcp.tool()
def trelis_account_balance() -> dict[str, Any]:
    """Check prepaid credit balance, current month spend, and RPM tier for the configured TRELIS_API_KEY."""
    return TrelisSpeechApi().get_account_balance()


@mcp.tool()
def trelis_transcribe(
    file_path: str,
    model: str = "single-speaker-transcription",
    language: str | None = None,
    include_fillers: bool = False,
    mode: str | None = None,
    response_format: str = "json",
    output_dir: str | None = None,
) -> dict[str, Any]:
    """Transcribe a local audio file (WAV, FLAC, MP3, or Opus, up to 4 hours) using Trelis Speech API.

    Args:
        file_path: Path to the local audio file.
        model: 'single-speaker-transcription' ($0.02/hr, 46 langs incl. Irish),
               'multispeaker-transcription' ($0.04/hr, up to 14 speakers with speaker labels and timestamps),
               or 'tara' ($0.02/hr, Hindi & Hinglish).
        language: Optional ISO-639-1 language code (omit or 'auto' for auto-detection; pass 'ga' for Irish).
        include_fillers: Include verbal fillers ('um', 'uh') when true; clean output when false (default).
        mode: Optional Tara decoding mode ('mixed', 'hindi', 'english', or 'auto').
        response_format: 'json', 'verbose_json', 'srt', 'vtt', 'all', or comma-separated batch formats.
        output_dir: Optional directory to save downloaded batch artifacts (JSON/SRT/VTT).
    """
    return TrelisSpeechApi().transcribe(
        file_path=file_path,
        model=model,
        language=language,
        include_fillers=include_fillers,
        mode=mode,
        response_format=response_format,
        output_dir=output_dir,
    )


@mcp.tool()
def trelis_separate_speakers(
    file_path: str,
    output_dir: str | None = None,
    turns_json_path: str | None = None,
) -> dict[str, Any]:
    """Separate a mono multi-speaker audio recording (WAV or FLAC, up to 4 hours) into isolated 48 kHz 24-bit FLAC tracks.

    Handles 1 to 14 speakers across 9 languages at $0.06/audio hour with zero caller hints, or accepts an optional
    turns JSON file (such as transcript.json from trelis_transcribe) to anchor speaker labels.
    """
    return TrelisSpeechApi().separate_speakers(
        file_path=file_path,
        output_dir=output_dir,
        turns_json_path=turns_json_path,
    )


def main() -> None:
    mcp.run(transport="stdio")


if __name__ == "__main__":
    main()
