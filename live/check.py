"""Run a published plugin against the live Trelis API.

    python live/check.py pipecat
    python live/check.py livekit

The offline tests talk to fake servers that we wrote, so they cannot tell when a plugin and the API
disagree. This makes a few real calls instead, at once, and reads what comes back. It needs
``TRELIS_API_KEY`` and costs well under a cent a run.
"""

from __future__ import annotations

import argparse
import asyncio
import importlib.metadata
import json
import os
import re
import time
import urllib.request
import wave
from collections.abc import Awaitable, Callable
from pathlib import Path
from typing import Any

API = "https://api.trelis.com"
RATE = 16000
FRAME = RATE // 50 * 2  # 20 ms of PCM16.
SENTENCE = "Hello from Trelis, and thank you for calling us today."
CASE_TIMEOUT_S = 170.0  # A server that starts on demand can take two minutes.

# Every model in GET /v1/models must be in one of these, so that a new one cannot go untested unnoticed.
CHECKED = {
    "streaming-transcription",
    "streaming-multispeaker-transcription",
    "streaming-text-to-speech-en",
    "tts",
    "cascade",
}
NOT_IN_PLUGINS = {
    "speaker-separation",
    "multispeaker-transcription",
    "single-speaker-transcription",
    "streaming-text",
    "tara",
    "fast-chat",
    "dark-arbor",
    "tts-egyptian",  # Same request as `tts`.
    "gemma-4-e4b-conversational",  # Called through the framework's own OpenAI client.
}

Case = Callable[[dict[str, str]], Awaitable[str]]


def speech() -> bytes:
    """Two people, then three seconds of quiet so that the last turn ends."""
    with wave.open(str(Path(__file__).with_name("two_speakers.wav"))) as wav:
        assert (wav.getframerate(), wav.getnchannels(), wav.getsampwidth()) == (RATE, 1, 2)
        return wav.readframes(wav.getnframes()) + bytes(3 * RATE * 2)


async def in_real_time(send: Callable[[bytes], Any]) -> None:
    pcm, started = speech(), time.monotonic()
    for n, start in enumerate(range(0, len(pcm), FRAME)):
        result = send(pcm[start : start + FRAME])
        if asyncio.iscoroutine(result):
            await result
        await asyncio.sleep(max(0.0, started + (n + 1) * 0.02 - time.monotonic()))


def expect_words(text: str) -> None:
    missing = {"delivery", "thursday"} - set(re.findall(r"[a-z]+", text.lower()))
    assert not missing, f"missing {sorted(missing)} in {text!r}"


def expect_two_speakers(finals: list[tuple[str, str]]) -> None:
    expect_words(" ".join(text for _, text in finals))
    speakers = {speaker for speaker, _ in finals}
    assert len(speakers) == 2, f"expected 2 speakers, got {sorted(speakers)}"


def spoken_directly(model: str) -> tuple[int, float]:
    """Ask the API itself for SENTENCE. Return the sample rate it announces and the seconds of audio."""
    request = urllib.request.Request(
        f"{API}/v1/audio/speech",
        json.dumps({"model": model, "voice": "default", "input": SENTENCE, "response_format": "pcm"}).encode(),
        {"Authorization": f"Bearer {os.environ['TRELIS_API_KEY'].strip()}", "Content-Type": "application/json"},
    )
    with urllib.request.urlopen(request, timeout=120) as response:
        rate = int(response.headers["X-Trelis-Sample-Rate"])
        return rate, len(response.read()) / 2 / rate


async def expect_same_speech(model: str, rates: set[int], size: int) -> str:
    """A wrong sample rate plays too fast or too slowly, so it shows up as the wrong duration."""
    assert len(rates) == 1, f"expected one sample rate, got {sorted(rates) or 'no audio'}"
    rate = rates.pop()
    seconds = size / 2 / rate
    api_rate, api_seconds = await asyncio.to_thread(spoken_directly, model)
    detail = f"{model}: {seconds:.1f} s at {rate} Hz, and {api_seconds:.1f} s at {api_rate} Hz from the API"
    assert 0.65 < seconds / api_seconds < 1.5, detail
    return detail


def pipecat_cases() -> dict[str, Case]:
    from pipecat.frames.frames import (
        EndFrame,
        ErrorFrame,
        InputAudioRawFrame,
        LLMRunFrame,
        TranscriptionFrame,
        TTSAudioRawFrame,
        TTSSpeakFrame,
    )
    from pipecat.observers.base_observer import BaseObserver
    from pipecat.pipeline.pipeline import Pipeline
    from pipecat.pipeline.worker import PipelineParams, PipelineWorker
    from pipecat.processors.aggregators.llm_context import LLMContext
    from pipecat.processors.aggregators.llm_response_universal import LLMContextAggregatorPair
    from pipecat.processors.frame_processor import FrameProcessor
    from pipecat.workers.runner import WorkerRunner
    from pipecat_trelis import TrelisRealtimeLLMService, TrelisSTTService, TrelisTTSService

    class Recorder(FrameProcessor):
        def __init__(self) -> None:
            super().__init__()
            self.finals: list[tuple[str, str]] = []
            self.audio, self.rates = 0, set()

        async def process_frame(self, frame, direction) -> None:
            await super().process_frame(frame, direction)
            if isinstance(frame, TranscriptionFrame):
                self.finals.append((frame.user_id, frame.text))
            elif isinstance(frame, TTSAudioRawFrame):
                self.audio += len(frame.audio)
                self.rates.add(frame.sample_rate)
            await self.push_frame(frame, direction)

    class Errors(BaseObserver):
        def __init__(self) -> None:
            super().__init__()
            self.texts: list[str] = []

        async def on_push_frame(self, data) -> None:
            if isinstance(data.frame, ErrorFrame):
                self.texts.append(data.frame.error)

    async def run(processors: list, first=None, *, listen: bool, settle: float) -> None:
        errors = Errors()
        worker = PipelineWorker(
            Pipeline(processors),
            params=PipelineParams(audio_in_sample_rate=RATE, audio_out_sample_rate=24000),
            observers=[errors],
        )
        started = asyncio.Event()

        @worker.event_handler("on_pipeline_started")
        async def on_started(*_: Any) -> None:
            started.set()

        runner = WorkerRunner(handle_sigint=False)
        await runner.add_workers(worker)
        task = asyncio.create_task(runner.run())
        try:
            await started.wait()
            if first:
                await worker.queue_frame(first)
            if listen:
                await in_real_time(lambda pcm: worker.queue_frame(InputAudioRawFrame(pcm, RATE, 1)))
            await asyncio.sleep(settle)
            await worker.queue_frame(EndFrame())
            await asyncio.wait_for(task, 20)
        finally:
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)
        assert not errors.texts, errors.texts[0]

    async def stt(_: dict[str, str]) -> str:
        seen = Recorder()
        await run([TrelisSTTService(language="en", keywords=["Trelis"]), seen], listen=True, settle=3)
        text = " ".join(text for _, text in seen.finals)
        expect_words(text)
        return text

    async def multispeaker(_: dict[str, str]) -> str:
        seen = Recorder()
        service = TrelisSTTService(
            model="streaming-multispeaker-transcription", language="en", include_fillers=False
        )
        await run([service, seen], listen=True, settle=6)
        expect_two_speakers(seen.finals)
        return f"{len(seen.finals)} pieces from 2 speakers"

    async def tts(model: str) -> str:
        seen = Recorder()
        first = TTSSpeakFrame(SENTENCE)
        await run([TrelisTTSService(model=model), seen], first, listen=False, settle=6)
        return await expect_same_speech(model, seen.rates, seen.audio)

    async def voice_agent(_: dict[str, str]) -> str:
        seen, context = Recorder(), LLMContext()
        pair = LLMContextAggregatorPair(context)
        settings = TrelisRealtimeLLMService.Settings(
            system_instruction="You are an AI assistant. Be brief.", style_preset="concise", keywords=["Trelis"]
        )
        agent = TrelisRealtimeLLMService(greeting="Hi.", settings=settings)
        await run([pair.user(), agent, seen, pair.assistant()], LLMRunFrame(), listen=True, settle=6)
        messages = [m for m in context.get_messages() if m.get("content")]
        expect_words(" ".join(m["content"] for m in messages if m["role"] == "user"))
        assert messages[-1]["role"] == "assistant" and len(messages) >= 3, "the agent did not answer"
        return messages[-1]["content"]

    return {
        "stt": stt,
        "multispeaker": multispeaker,
        "tts-streaming": lambda latest: tts(latest["streaming-text-to-speech-en"]),
        "tts": lambda _: tts("tts"),
        "voice-agent": voice_agent,
    }


def livekit_cases() -> dict[str, Case]:
    from livekit import rtc
    from livekit.agents import APIConnectOptions
    from livekit.agents import stt as lk_stt
    from livekit.plugins import trelis

    def frame(pcm: bytes) -> rtc.AudioFrame:
        return rtc.AudioFrame(pcm, RATE, 1, len(pcm) // 2)

    async def transcribe(service: trelis.STT, timeout: float = 10) -> list[tuple[str, str]]:
        finals: list[tuple[str, str]] = []

        async def listen() -> None:
            async for event in stream:
                if event.type is lk_stt.SpeechEventType.FINAL_TRANSCRIPT:
                    best = event.alternatives[0]
                    finals.append((best.speaker_id or "", best.text))

        async with service.stream(conn_options=APIConnectOptions(timeout=timeout)) as stream:
            listener = asyncio.create_task(listen())
            await in_real_time(lambda pcm: stream.push_frame(frame(pcm)))
            stream.end_input()
            await listener
        await service.aclose()
        return finals

    async def stt(_: dict[str, str]) -> str:
        text = " ".join(text for _, text in await transcribe(trelis.STT(language="en", keywords=["Trelis"])))
        expect_words(text)
        return text

    async def multispeaker(_: dict[str, str]) -> str:
        service = trelis.STT(model="streaming-multispeaker-transcription", language="en", mode="clean")
        finals = await transcribe(service, timeout=120)  # Its server starts on demand.
        expect_two_speakers(finals)
        return f"{len(finals)} pieces from 2 speakers"

    async def tts(model: str) -> str:
        service = trelis.TTS(model=model)
        rates, size = set(), 0
        async with service.synthesize(SENTENCE) as stream:
            async for event in stream:
                rates.add(event.frame.sample_rate)
                size += len(bytes(event.frame.data))
        await service.aclose()
        assert rates == {service.sample_rate}, f"{model}: said {service.sample_rate} Hz but sent {sorted(rates)}"
        return await expect_same_speech(model, rates, size)

    async def voice_agent(_: dict[str, str]) -> str:
        session = trelis.realtime.RealtimeModel(greeting="Hi.").session()
        heard: list[str] = []
        replies: list[str] = []
        errors: list[str] = []
        tasks: set[asyncio.Task] = set()

        async def read(generation: Any) -> None:
            async for message in generation.message_stream:
                text = "".join([part async for part in message.text_stream])
                size = sum([len(bytes(f.data)) async for f in message.audio_stream])
                if text and size:
                    replies.append(text)

        @session.on("generation_created")
        def on_generation(generation: Any) -> None:
            tasks.add(asyncio.create_task(read(generation)))

        @session.on("input_audio_transcription_completed")
        def on_heard(event: Any) -> None:
            if event.is_final:
                heard.append(event.transcript)

        @session.on("error")
        def on_error(event: Any) -> None:
            errors.append(str(event.error))

        try:
            await session.update_instructions("You are an AI assistant. Be brief.")
            await session.update_tools([])
            async with asyncio.timeout(130):
                while not replies and not errors:
                    await asyncio.sleep(0.1)
            await in_real_time(lambda pcm: session.push_audio(frame(pcm)))
            await asyncio.sleep(6)
        finally:
            await session.aclose()
            await asyncio.gather(*tasks, return_exceptions=True)
        assert not errors, errors[0]
        expect_words(" ".join(heard))
        assert len(replies) >= 2, "the agent did not answer"
        return replies[-1]

    return {
        "stt": stt,
        "multispeaker": multispeaker,
        "tts-streaming": lambda latest: tts(latest["streaming-text-to-speech-en"]),
        "tts": lambda _: tts("tts"),
        "voice-agent": voice_agent,
    }


PLUGINS = {
    "pipecat": (pipecat_cases, ("pipecat-trelis", "pipecat-ai")),
    "livekit": (livekit_cases, ("livekit-plugins-trelis", "livekit-agents")),
}


def catalogue() -> dict[str, str]:
    """Return each live model with its latest version."""
    with urllib.request.urlopen(f"{API}/v1/models", timeout=20) as response:
        return {model["id"]: model["latest_version"] for model in json.load(response)["data"]}


async def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("plugin", choices=PLUGINS)
    parser.add_argument("--case", action="append", help="run only this case; may be repeated")
    args = parser.parse_args()
    load, packages = PLUGINS[args.plugin]
    print("  ".join(f"{name} {importlib.metadata.version(name)}" for name in packages), flush=True)

    latest, failed = catalogue(), False
    for model in sorted(latest.keys() - CHECKED - NOT_IN_PLUGINS):
        failed = True
        print(f"FAIL  {model}: new in the API, with no check here", flush=True)

    async def attempt(name: str, case: Case) -> bool:
        started = time.monotonic()
        try:
            async with asyncio.timeout(CASE_TIMEOUT_S):
                verdict, detail = "ok  ", await case(latest)
        except Exception as exc:
            verdict, detail = "FAIL", f"{type(exc).__name__}: {exc}"
        print(f"{verdict}  {name} ({time.monotonic() - started:.0f} s): {detail[:300]}", flush=True)
        return verdict == "FAIL"

    cases = {name: case for name, case in load().items() if not args.case or name in args.case}
    assert cases, f"no such case: {args.case}"
    results = await asyncio.gather(*(attempt(name, case) for name, case in cases.items()))
    return int(failed or any(results))


if __name__ == "__main__":
    raise SystemExit(asyncio.run(main()))
