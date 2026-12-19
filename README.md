# Trelis SDK & Voice Agent Plugins

Official client libraries and real-time voice-agent plugins for **[Trelis Speech API](https://trelis.com/api/)** (`https://api.trelis.com`) with strict Zero Data Retention (AICPA SOC 2 Type I engaged with Sensiba LLP).

> Get an instant no-card sandbox key (GitHub or Google sign-in) at **[console.trelis.com](https://console.trelis.com)**. Live pricing: [api.trelis.com/v1/pricing](https://api.trelis.com/v1/pricing) | Agent reference: [trelis.com/llms.txt](https://trelis.com/llms.txt).

## Packages

| Package | Directory | Purpose |
| --- | --- | --- |
| **`trelis`** | [`python/`](./python) | Sync & async Python SDK (voice agent, batch & streaming ASR, live diarization, 48 kHz speaker separation, Tara Hindi/Hinglish, WebSockets, webhooks) |
| **`@trelis/sdk`** | [`typescript/`](./typescript) | Zero-dependency TypeScript / ESM SDK for Node 18+ and browsers |
| **`livekit-plugins-trelis`** | [`plugins/livekit-plugins-trelis/`](./plugins/livekit-plugins-trelis) | LiveKit Agents `STT` (480 ms causal streaming ASR + turn detection), `TTS`, `create_llm()`, and the voice agent as a `RealtimeModel` (preview) <a id="voice-agent-plugins"></a> |
| **`pipecat-trelis`** | [`plugins/pipecat-trelis/`](./plugins/pipecat-trelis) | Pipecat `TrelisSTTService`, `TrelisTTSService`, `create_llm_service()`, and the voice agent as `TrelisRealtimeLLMService` (preview) |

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
    async with client.realtime.streaming_asr(language="en") as stream:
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
