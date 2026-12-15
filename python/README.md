# `trelis` Python SDK

Official synchronous and asynchronous Python SDK for **[Trelis Speech API](https://trelis.com/api/)** (`https://api.trelis.com`) with strict Zero Data Retention (AICPA SOC 2 Type I engaged with Sensiba LLP).

> Get an API key with instant no-card sandbox credits (GitHub or Google sign-in) at **[console.trelis.com](https://console.trelis.com)**. Live rate card: [api.trelis.com/v1/pricing](https://api.trelis.com/v1/pricing).

## Install

```bash
pip install trelis
export TRELIS_API_KEY="tk_live_..."
```

## Core Capabilities

- **Single-speaker batch transcription** (`model="single-speaker-transcription"`): 46 languages including Irish, sync (`<= 28 s`) or async up to 4 hours, toggleable fillers, JSON/SRT/VTT.
- **Multi-speaker batch transcription** (`model="multispeaker-transcription"`): speaker-labelled, cased, punctuated transcripts with word timestamps for up to 14 speakers across 41 languages.
- **Streaming transcription** (`model="streaming-transcription"`): always-warm 480 ms causal WebSocket ASR across 20 core languages (46 hosted) with native turn endpointing (`turn.eager_end`, `turn.resume`, `turn.end`) and mid-stream filler toggles.
- **Multi-speaker streaming transcription** (`model="streaming-multispeaker-transcription"`): always-warm 480 ms causal live diarization for up to 14 speakers.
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

## Documentation

- API docs & pricing: https://trelis.com/api/
- Interactive OpenAPI reference: https://api.trelis.com/docs
- Agent-readable full reference (including WebSocket schemas): https://trelis.com/llms.txt
- Source & examples: https://github.com/TrelisResearch/trelis-sdk
