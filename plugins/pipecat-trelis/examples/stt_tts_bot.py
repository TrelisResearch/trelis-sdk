"""Foundational Pipecat bot combining Trelis Streaming STT, Conversational Gemma LLM, and Streaming TTS.

Run locally with:

    export TRELIS_API_KEY="tk_live_..."
    uv run python examples/stt_tts_bot.py
"""

from __future__ import annotations

import asyncio
import os

from pipecat.frames.frames import EndFrame, LLMRunFrame, TTSSpeakFrame
from pipecat.pipeline.pipeline import Pipeline
from pipecat.pipeline.worker import PipelineParams, PipelineWorker
from pipecat.processors.aggregators.llm_context import LLMContext
from pipecat.processors.aggregators.llm_response_universal import (
    LLMContextAggregatorPair,
)
from pipecat.transcriptions.language import Language
from pipecat.workers.runner import WorkerRunner
from pipecat_trelis import (
    TrelisSTTService,
    TrelisSTTSettings,
    TrelisTTSService,
    TrelisTTSSettings,
    create_llm_service,
)


async def run_bot(transport=None) -> None:
    """Build and run a Pipecat voice pipeline using Trelis STT, LLM, and TTS services.

    Pass any Pipecat transport (WebRTC, WebSocket, or telephony) for live audio I/O,
    or omit ``transport`` to run a quick local TTS synthesis smoke check.
    """
    api_key = os.environ["TRELIS_API_KEY"]

    stt = TrelisSTTService(
        api_key=api_key,
        settings=TrelisSTTSettings(
            model="streaming-transcription-1",
            language=Language.EN,
            turn_detection="auto",
            include_fillers=False,
        ),
    )
    llm = create_llm_service(
        api_key=api_key,
        model="gemma-4-e4b-conversational",
    )
    tts = TrelisTTSService(
        api_key=api_key,
        settings=TrelisTTSSettings(
            model="streaming-text-to-speech-en",
            voice="aoife",
        ),
    )

    if transport is None:
        worker = PipelineWorker(
            Pipeline([tts]),
            params=PipelineParams(audio_out_sample_rate=24000, enable_metrics=True),
        )
        runner = WorkerRunner()
        await runner.add_workers(worker)
        await worker.queue_frames(
            [
                TTSSpeakFrame("Hello from Trelis Speech API on Pipecat."),
                EndFrame(),
            ]
        )
        await runner.run()
        return

    context = LLMContext(
        messages=[
            {
                "role": "system",
                "content": "You are a concise, helpful voice assistant. Keep replies brief and natural for speech.",
            }
        ]
    )
    aggregators = LLMContextAggregatorPair(context)
    worker = PipelineWorker(
        Pipeline(
            [
                transport.input(),
                stt,
                aggregators.user(),
                llm,
                tts,
                transport.output(),
                aggregators.assistant(),
            ]
        ),
        params=PipelineParams(
            audio_in_sample_rate=16000,
            audio_out_sample_rate=24000,
            enable_metrics=True,
            enable_usage_metrics=True,
        ),
    )

    @transport.event_handler("on_client_connected")
    async def on_client_connected(_transport, _client) -> None:
        await worker.queue_frame(LLMRunFrame())

    runner = WorkerRunner()
    await runner.add_workers(worker)
    await runner.run()


if __name__ == "__main__":
    asyncio.run(run_bot())
