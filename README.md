# Trelis SDK & Voice Agent Plugins

Official client libraries and real-time voice-agent plugins for **[Trelis Speech API](https://trelis.com/api/)** (`https://api.trelis.com`) with strict Zero Data Retention (AICPA SOC 2 Type I engaged with Sensiba LLP).

> Get an instant no-card sandbox key (GitHub or Google sign-in) at **[console.trelis.com](https://console.trelis.com)**. Live pricing: [api.trelis.com/v1/pricing](https://api.trelis.com/v1/pricing) | Agent reference: [trelis.com/llms.txt](https://trelis.com/llms.txt).

## Hosted API Pricing & Regional Dialects (Zero Data Retention)

| Service | Model | Price | Key Capabilities |
| --- | --- | ---: | --- |
| [Single-Speaker Batch ASR](https://trelis.com/api/batch-transcription/) | `single-speaker-transcription` | `$0.02 / hr` | 46 languages (incl. Arabic dialects, pt-BR, Irish), OpenAI SDK drop-in (`18x` below Whisper API) |
| [Hindi & Hinglish ASR (Tara)](https://trelis.com/tara/) | `tara` | `$0.02 / hr` | Devanagari Hindi + Latin English code-switching, Apache-2.0 weights (`10x` below ElevenLabs Scribe) |
| [Multi-Speaker Batch ASR](https://trelis.com/api/multispeaker-transcription/) | `multispeaker-transcription` | `$0.04 / hr` | Up to 14 speakers, diarized transcripts + word timestamps, up to 4 hours |
| [Streaming Transcription](https://trelis.com/api/streaming-asr/) | `streaming-transcription` | `$0.08 / hr` | All-in (pinned `streaming-transcription-2.5`): 20 warm languages, built-in turn-end detection, up to 1,000 keywords, verbatim/clean filler control, EU/US Zero Data Retention |
| [Speaker Separation](https://trelis.com/api/speaker-separation/) | `speaker-separation` | `$0.06 / hr` | 1 to 14 speakers -> isolated 48 kHz 24-bit FLAC tracks, Apache-2.0 weights (`120x` below Voice Isolator) |
| [Streaming TTS (17 Dialects)](https://trelis.com/api/streaming-tts/) | `streaming-text-to-speech` | `$0.25 / hr` | 6 languages & 17 regional dialects (`en-in`, `en-ie`, `fr-ca`, `de-ch`, `pt-br`, etc.), zero-shot cloning |
| [Egyptian Arabic TTS](https://trelis.com/api/egyptian-arabic-tts/) | `tts-egyptian` | `$0.25 / hr` (`$0.12` batch) | 48 kHz Cairene Arabic (`139 ms` p50 WS TTFA), zero-shot cloning |
| [Voice Agent (Speech-to-Speech)](https://trelis.com/api/voice-agent/) | `cascade` | `$0.90 / hr` (`$0.015/min`) | All-in speech, LLM, tools, barge-in, 6 languages, voice cloning |

Localized references: [العربية](https://trelis.com/ar/) · [العربية (مصر)](https://trelis.com/ar-eg/) · [العربية (السعودية والخليج)](https://trelis.com/ar-sa/) · [Português (Brasil)](https://trelis.com/pt-br/)

## Packages

| Package | Directory | Purpose |
| --- | --- | --- |
| **`trelis`** | [`python/`](./python) | Sync & async Python SDK (voice agent, batch & streaming ASR, live diarization, 48 kHz speaker separation, Tara Hindi/Hinglish, WebSockets, webhooks) |
| **`@trelis/sdk`** | [`typescript/`](./typescript) | Zero-dependency TypeScript / ESM SDK for Node 18+ and browsers |
| **`livekit-plugins-trelis`** | [`plugins/livekit-plugins-trelis/`](./plugins/livekit-plugins-trelis) | LiveKit Agents `STT` (streaming transcription + built-in turn-end detection), `TTS`, `create_llm()`, and the voice agent as a `RealtimeModel` (preview) <a id="voice-agent-plugins"></a> |
| **`pipecat-trelis`** | [`plugins/pipecat-trelis/`](./plugins/pipecat-trelis) | Pipecat `TrelisSTTService`, `TrelisTTSService`, `create_llm_service()`, and the voice agent as `TrelisRealtimeLLMService` (preview) |
| **`trelis-mcp`** | [`mcp/`](./mcp) | Stdio MCP server for batch/multi-speaker transcription, speaker separation, live pricing, models, and account balance |

---

## Quickstart: Python (`trelis`)

```bash
pip install trelis
export TRELIS_API_KEY="tk_live_..."
```

```python
from trelis import TrelisClient, verify_webhook_signature

client = TrelisClient()

# 1. 48 kHz isolated speaker separation (1 to 14 speakers, returns isolated FLAC tracks)
sep = client.audio.separate("dialogue_mono.flac", wait=True)
print(list(sep.artifacts.keys()))

# 2. Multi-speaker batch transcription with speaker labels & word timestamps
tx = client.audio.transcribe(
    "meeting.mp3",
    model="multispeaker-transcription",
    wait=True,
)
print(list(tx.artifacts.keys()))

# 3. Single-speaker batch transcription (46 languages including Irish, sync <= 28 s)
short = client.audio.transcribe(
    "clip.mp3",
    model="single-speaker-transcription",
)
print(short.text)
```

### OpenAI Python SDK Drop-In

```python
from openai import OpenAI

client = OpenAI(api_key="tk_live_...", base_url="https://api.trelis.com/v1")
with open("clip.mp3", "rb") as f:
    tx = client.audio.transcriptions.create(model="single-speaker-transcription", file=f)
print(tx.text)
```

### Real-time Streaming ASR (Async WebSocket)

```python
import asyncio
from trelis import AsyncTrelisClient

async def main():
    client = AsyncTrelisClient()
    # Defaults to model="streaming-transcription" (pinned: streaming-transcription-2.5)
    async with client.realtime.streaming_asr(language="en", keywords=["Trelis"]) as stream:
        with open("utterance_16k.pcm", "rb") as f:
            while chunk := f.read(3200):
                await stream.send_audio(chunk)
        await stream.finish()
        async for ev in stream:
            print(ev["type"], ev.get("text", ""))

asyncio.run(main())
```

### Real-Time Voice Agent (Async WebSocket)

```python
import asyncio
from trelis import AsyncTrelisClient, VoiceAgentSession


async def main():
    async with AsyncTrelisClient() as client:
        async with client.realtime.voice_agent(
            system_prompt="You answer calls for a bakery. Keep replies short.",
            voice_preset="maya",
            greeting="Hello! How can I help?",
        ) as session:
            async for ev in session:
                if ev["type"] == "agent.text.delta":
                    print(ev["delta"], end="", flush=True)
                elif ev["type"] == "agent.audio.delta":
                    pcm_24k = VoiceAgentSession.decode_audio(ev)
                elif ev["type"] == "agent.speech.pause":
                    await session.finish()


asyncio.run(main())
```

For phone calls over **Twilio** and **Telnyx** (via LiveKit SIP or Pipecat Media Streams), see [`docs/telephony.md`](./docs/telephony.md).

---

## Quickstart: TypeScript (`@trelis/sdk`)

```bash
npm install @trelis/sdk
```

```ts
import { TrelisClient, verifyWebhookSignature } from "@trelis/sdk";

const client = new TrelisClient({ apiKey: process.env.TRELIS_API_KEY! });

const result = await client.audio.transcribe(fileBlob, {
  model: "single-speaker-transcription",
  language: "auto",
  wait: true,
});
console.log(result.text);
```

---

## LiveKit Agents (`livekit-plugins-trelis`)

```bash
pip install livekit-plugins-trelis
```

```python
from livekit.plugins import trelis

stt = trelis.STT(model="streaming-transcription", language="en", turn_detection="auto")
```

---

## Pipecat (`pipecat-trelis`)

```bash
pip install pipecat-trelis
```

```python
from pipecat_trelis import TrelisSTTService

stt = TrelisSTTService(language="en")
```

---

## License

MIT. See [`LICENSE`](./LICENSE).
