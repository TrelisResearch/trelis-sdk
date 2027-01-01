# `trelis` Python SDK

Official synchronous and asynchronous Python SDK for **[Trelis Speech API](https://trelis.com/api/)** (`https://api.trelis.com`) with strict Zero Data Retention (AICPA SOC 2 Type I engaged with Sensiba LLP).

> Get an API key with instant no-card sandbox credits (GitHub or Google sign-in) at **[console.trelis.com](https://console.trelis.com)**. Live rate card: [api.trelis.com/v1/pricing](https://api.trelis.com/v1/pricing).

## Install

```bash
pip install trelis
export TRELIS_API_KEY="tk_live_..."
```

## Core Capabilities

- **Voice agent (`model="cascade"`)**: speech-to-speech WebSocket agent in English with interruptions, built-in voices or voice cloning, and tool calling (`client.realtime.voice_agent(...)`).
- **Single-speaker batch transcription** (`model="single-speaker-transcription"`): 46 languages including Irish, sync (`<= 28 s`) or async up to 4 hours, toggleable fillers, JSON/SRT/VTT.
- **Multi-speaker batch transcription** (`model="multispeaker-transcription"`): speaker-labelled, cased, punctuated transcripts with word timestamps for up to 14 speakers across 41 languages.
- **Streaming transcription** (`model="streaming-transcription"`, pinned `streaming-transcription-2.5`, `$0.08/hr` all-in): always-warm WebSocket transcription across 20 warm languages (46 hosted) with built-in turn-end detection (`turn.eager_end`, `turn.resume`, `turn.end`), up to 1,000 keywords, verbatim/clean filler control (`include_fillers`), and EU/US Zero Data Retention.
- **Multi-speaker streaming transcription** (`model="streaming-multispeaker-transcription"`): live speaker-attributed transcription for up to 14 speakers.
- **Speaker separation** (`model="speaker-separation"`): splits mono recordings into isolated 48 kHz 24-bit FLAC speaker tracks for 1 to 14 speakers across 9 languages with zero caller hints.
- **Hindi & Hinglish transcription** (`model="tara"`): Devanagari Hindi and code-switched Latin Hinglish.

## Quickstart

```python
from trelis import TrelisClient

client = TrelisClient()

# 1. Single-speaker or multi-speaker batch transcription
tx = client.audio.transcribe(
    "meeting.mp3",
    model="multispeaker-transcription",
    wait=True,
)
print(tx.artifacts)

# 2. 48 kHz isolated speaker separation (1 to 14 speakers)
sep = client.audio.separate("room_mix.flac", wait=True)
print(list(sep.artifacts.keys()))
```

### OpenAI Python SDK Drop-In Compatibility

`POST /v1/audio/transcriptions` also works directly with the standard `openai` Python SDK:

```python
from openai import OpenAI

client = OpenAI(api_key="tk_live_...", base_url="https://api.trelis.com/v1")
with open("clip.mp3", "rb") as f:
    result = client.audio.transcriptions.create(
        model="single-speaker-transcription",
        file=f,
    )
print(result.text)
```

### Streaming Transcription (Async WebSocket)

Defaults to `model="streaming-transcription"` (pinned `streaming-transcription-2.5`, `$0.08/hr` all-in). Supports `turn_detection` (`"auto"`, `"advisory"`, or `"manual"`), `include_fillers` (verbatim when `True`, clean when `False`), and up to 1,000 `keywords`.

```python
import asyncio
from trelis import AsyncTrelisClient


async def main():
    async with AsyncTrelisClient() as client:
        async with client.realtime.streaming_asr(
            language="en",
            turn_detection="auto",
            include_fillers=False,
            keywords=["Trelis"],
        ) as stream:
            with open("utterance_16k.pcm", "rb") as f:
                while chunk := f.read(3200):
                    await stream.send_audio(chunk)
            await stream.finish()
            async for event in stream:
                print(event["type"], event.get("text", ""))


asyncio.run(main())
```

### Real-Time Voice Agent (Async WebSocket)

Stream two-way speech over `/v1/duplex/speech` (`model="cascade"`, English preview). See the [voice agent guide](https://trelis.com/api/voice-agent/) for voices, pricing and data terms, and [Twilio & Telnyx setup](https://github.com/TrelisResearch/trelis-sdk/blob/main/docs/telephony.md) for phone lines.

```python
import asyncio, wave
from trelis import AsyncTrelisClient, VoiceAgentSession


async def main():
    async with AsyncTrelisClient() as client:
        async with client.realtime.voice_agent(
            system_prompt="You answer calls for a bakery. Keep replies short.",
            voice_preset="maya",
            greeting="Hello, this is the bakery's AI assistant. How can I help?",
        ) as session:
            with wave.open("caller_16k.wav") as f:
                pcm = f.readframes(f.getnframes()) + bytes(32000 * 4)

            async def send_caller():
                for i in range(0, len(pcm), 2560):
                    await session.send_audio(pcm[i : i + 2560])
                    await asyncio.sleep(0.08)

            sender = asyncio.create_task(send_caller())
            reply = bytearray()
            async for event in session:
                if event["type"] == "agent.text.delta":
                    print(event["delta"], end="", flush=True)
                elif event["type"] == "agent.audio.delta":
                    reply += VoiceAgentSession.decode_audio(event)  # 24 kHz mono PCM16
                elif event["type"] == "agent.tool_call":
                    await session.send_tool_result(event["call_id"], {"status": "ready"})
                elif event["type"] == "agent.speech.pause":
                    await session.finish()
            sender.cancel()


asyncio.run(main())
```

## Documentation

- API docs & pricing: https://trelis.com/api/
- Interactive OpenAPI reference: https://api.trelis.com/docs
- Agent-readable full reference (including WebSocket schemas): https://trelis.com/llms.txt
- Source & examples: https://github.com/TrelisResearch/trelis-sdk
