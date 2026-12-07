"""Offline unit tests for livekit-plugins-trelis."""

from __future__ import annotations

import httpx

from livekit.plugins.trelis import STT, TTS, SpeechEventType, create_llm
from livekit.plugins.trelis.stt import map_trelis_asr_event


def test_stt_url_and_event_mapping():
    stt = STT(api_key="tk_live_test", language="en", turn_detection="auto")
    url = stt.build_ws_url()
    assert url.startswith("wss://api.trelis.com/v1/audio/transcriptions/stream?")
    assert "language=en" in url

    ev_partial = map_trelis_asr_event({"type": "turn.eager_end", "text": "check my balance"})
    assert ev_partial is not None
    assert ev_partial.type is SpeechEventType.INTERIM_TRANSCRIPT
    assert ev_partial.is_eager_end is True

    ev_final = map_trelis_asr_event({"type": "turn.end", "text": "Check my balance.", "language": "en"})
    assert ev_final is not None
    assert ev_final.type is SpeechEventType.FINAL_TRANSCRIPT
    assert ev_final.text == "Check my balance."


async def test_tts_streaming_and_llm_config():
    def handler(_req: httpx.Request) -> httpx.Response:
        return httpx.Response(200, content=b"\x01\x02\x03\x04")

    http = httpx.AsyncClient(base_url="https://api.trelis.com", transport=httpx.MockTransport(handler))
    tts = TTS(api_key="tk_live_test", model="multilingual-eu-tts", http_client=http)
    chunks = [c async for c in tts.synthesize("Bonjour!")]
    assert b"".join(chunks) == b"\x01\x02\x03\x04"

    cfg = create_llm(api_key="tk_live_test")
    assert cfg.model == "gemma-4-e4b-conversational"
    assert cfg.base_url == "https://api.trelis.com/v1"
