"""Offline unit tests for pipecat-trelis."""

from __future__ import annotations

import httpx

from pipecat_trelis import (
    TrelisSTTService,
    TrelisTTSService,
    create_llm_service,
    map_ws_event_to_frame,
)


def test_stt_ws_url_and_frame_mapping():
    svc = TrelisSTTService(api_key="tk_live_test", language="en")
    url = svc.build_ws_url()
    assert url.startswith("wss://api.trelis.com/v1/audio/transcriptions/stream?")
    assert "language=en" in url

    interim = map_ws_event_to_frame({"type": "turn.eager_end", "text": "hello there"})
    assert interim.is_final is False
    assert interim.eager_end is True

    final = map_ws_event_to_frame({"type": "turn.end", "text": "Hello there.", "language": "en"})
    assert final.is_final is True
    assert final.text == "Hello there."


async def test_tts_stream_and_llm_helper():
    def handler(_req: httpx.Request) -> httpx.Response:
        return httpx.Response(200, content=b"\x05\x06\x07\x08")

    http = httpx.AsyncClient(base_url="https://api.trelis.com", transport=httpx.MockTransport(handler))
    tts = TrelisTTSService(api_key="tk_live_test", model="egyptian-arabic-tts", http_client=http)
    out = b"".join([c async for c in tts.run_tts("أهلاً")])
    assert out == b"\x05\x06\x07\x08"

    llm = create_llm_service(api_key="tk_live_test")
    assert llm.model == "gemma-4-e4b-conversational"
    assert llm.base_url == "https://api.trelis.com/v1"
