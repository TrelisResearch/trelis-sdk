"""Offline unit tests for trelis-mcp tools using httpx.MockTransport."""

from __future__ import annotations

import json
from pathlib import Path

import httpx
import pytest

from trelis_mcp.server import TrelisMcpError, TrelisSpeechApi


def test_public_pricing_and_models_require_no_api_key() -> None:
    def handler(req: httpx.Request) -> httpx.Response:
        if req.url.path == "/v1/pricing":
            return httpx.Response(200, json={"currency": "USD", "services": [{"service": "batch-transcription", "price_usd": 0.02}]})
        if req.url.path == "/v1/models":
            return httpx.Response(200, json={"object": "list", "data": [{"id": "speaker-separation"}]})
        raise AssertionError(f"Unexpected path: {req.url.path}")

    api = TrelisSpeechApi(api_key="", client=httpx.Client(transport=httpx.MockTransport(handler)))
    assert api.get_pricing()["services"][0]["price_usd"] == 0.02
    assert api.list_models()["data"][0]["id"] == "speaker-separation"
    with pytest.raises(TrelisMcpError, match="TRELIS_API_KEY is not set"):
        api.get_account_balance()


def test_sync_and_async_transcribe(tmp_path: Path) -> None:
    clip = tmp_path / "sample.mp3"
    clip.write_bytes(b"ID3" + b"\x00" * 64)

    def sync_handler(req: httpx.Request) -> httpx.Response:
        assert req.url.path == "/v1/audio/transcriptions"
        assert req.headers["Authorization"] == "Bearer tk_live_test"
        return httpx.Response(200, json={"text": "hello from trelis", "duration_s": 4.2, "cost_usd": 0.001})

    api_sync = TrelisSpeechApi(api_key="tk_live_test", client=httpx.Client(transport=httpx.MockTransport(sync_handler)))
    res_sync = api_sync.transcribe(file_path=str(clip), model="single-speaker-transcription")
    assert res_sync["mode"] == "sync"
    assert res_sync["text"] == "hello from trelis"

    poll_calls = {"n": 0}

    def async_handler(req: httpx.Request) -> httpx.Response:
        if req.url.path == "/v1/audio/transcriptions":
            return httpx.Response(202, json={"job_id": "job_ms1", "status": "queued"})
        if req.url.path == "/v1/jobs/job_ms1":
            poll_calls["n"] += 1
            if poll_calls["n"] == 1:
                return httpx.Response(200, json={"job_id": "job_ms1", "status": "running"})
            return httpx.Response(
                200,
                json={
                    "job_id": "job_ms1",
                    "service": "multispeaker-transcription",
                    "status": "completed",
                    "input_duration_s": 120.0,
                    "cost_usd": 0.001333,
                    "artifacts": [
                        {"name": "transcript.json", "download_url": "https://r2.example/transcript.json"},
                        {"name": "transcript.srt", "download_url": "https://r2.example/transcript.srt"},
                    ],
                },
            )
        if str(req.url) == "https://r2.example/transcript.json":
            return httpx.Response(
                200,
                json={"language": "en", "turns": [{"speaker": "spk0", "text": "Hi"}, {"speaker": "spk1", "text": "Hey"}]},
            )
        if str(req.url) == "https://r2.example/transcript.srt":
            return httpx.Response(200, text="1\n00:00:00,000 --> 00:00:01,000\n[spk0] Hi\n")
        raise AssertionError(f"Unexpected request: {req.method} {req.url}")

    out_dir = tmp_path / "tx_out"
    api_async = TrelisSpeechApi(
        api_key="tk_live_test",
        client=httpx.Client(transport=httpx.MockTransport(async_handler)),
        poll_interval_s=0.0,
    )
    res_async = api_async.transcribe(
        file_path=str(clip),
        model="multispeaker-transcription",
        response_format="json,srt",
        output_dir=str(out_dir),
    )
    assert res_async["mode"] == "async_batch"
    assert len(res_async["turns"]) == 2
    assert (out_dir / "transcript.json").is_file()
    assert (out_dir / "transcript.srt").is_file()


def test_separate_speakers_downloads_isolated_tracks(tmp_path: Path) -> None:
    mix = tmp_path / "room.flac"
    mix.write_bytes(b"fLaC" + b"\x00" * 64)
    turns = tmp_path / "turns.json"
    turns.write_text(json.dumps({"turns": [{"speaker": "spk0", "start_s": 0.0, "end_s": 2.0}]}), encoding="utf-8")

    def handler(req: httpx.Request) -> httpx.Response:
        if req.url.path == "/v1/audio/separate":
            return httpx.Response(202, json={"job_id": "job_sep1", "status": "queued"})
        if req.url.path == "/v1/jobs/job_sep1":
            return httpx.Response(
                200,
                json={
                    "job_id": "job_sep1",
                    "service": "speaker-separation",
                    "status": "completed",
                    "input_duration_s": 60.0,
                    "cost_usd": 0.001,
                    "artifacts": [
                        {
                            "name": "speaker_0.flac",
                            "speaker": "spk0",
                            "content_type": "audio/flac",
                            "download_url": "https://r2.example/speaker_0.flac",
                        },
                        {
                            "name": "speaker_1.flac",
                            "speaker": "spk1",
                            "content_type": "audio/flac",
                            "download_url": "https://r2.example/speaker_1.flac",
                        },
                    ],
                },
            )
        if str(req.url).startswith("https://r2.example/speaker_"):
            return httpx.Response(200, content=b"fLaCmocktrack")
        raise AssertionError(f"Unexpected request: {req.url}")

    out_dir = tmp_path / "stems"
    api = TrelisSpeechApi(
        api_key="tk_live_test",
        client=httpx.Client(transport=httpx.MockTransport(handler)),
        poll_interval_s=0.0,
    )
    res = api.separate_speakers(file_path=str(mix), output_dir=str(out_dir), turns_json_path=str(turns))
    assert len(res["tracks"]) == 2
    assert (out_dir / "speaker_0.flac").read_bytes() == b"fLaCmocktrack"
    assert (out_dir / "speaker_1.flac").read_bytes() == b"fLaCmocktrack"
    assert res["cost_usd"] == 0.001
