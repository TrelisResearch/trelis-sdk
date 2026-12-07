# Trelis SDK & Voice Agent Plugins

Official client libraries and real-time voice-agent plugins for **[Trelis](https://trelis.com)** (`https://api.trelis.com`).

> Get an instant sandbox key (no card required via GitHub/Google sign-in) at **[console.trelis.com](https://console.trelis.com)**.

## Packages

| Package | Directory | Purpose |
| --- | --- | --- |
| **`trelis`** | [`python/`](./python) | Sync & async Python SDK (separation, multi-speaker ASR, batch ASR, Tara, TTS, Gemma, WebSockets, webhooks) |
| **`@trelis/sdk`** | [`typescript/`](./typescript) | Zero-dependency TypeScript / ESM SDK for Node 18+ and browsers |
| **`livekit-plugins-trelis`** | [`plugins/livekit-plugins-trelis/`](./plugins/livekit-plugins-trelis) | LiveKit Agents `STT`, `TTS`, and `create_llm()` plugin <a id="voice-agent-plugins"></a> |
| **`pipecat-trelis`** | [`plugins/pipecat-trelis/`](./plugins/pipecat-trelis) | Pipecat `TrelisSTTService`, `TrelisTTSService`, and `TrelisLLMService` |

---

## Quickstart: Python (`trelis`)

```bash
pip install trelis
export TRELIS_API_KEY="tk_live_..."
```

```python
from trelis import TrelisClient, verify_webhook_signature

client = TrelisClient()

# 1. One-call async speaker separation + aligned transcript (polls & downloads artifacts automatically)
sep = client.audio.separate("dialogue_mono.wav", wait=True)
print(sep.artifacts["transcript.json"])

# 2. Streaming TTS (European Languages or Egyptian Arabic)
audio_bytes = client.audio.speech(
    model="multilingual-eu-tts",
    input="Bonjour, votre commande arrive demain matin.",
    response_format="mp3",
)
with open("reply.mp3", "wb") as f:
    f.write(audio_bytes)

# 3. Conversational Gemma
reply = client.chat.complete(
    messages=[{"role": "user", "content": "Is my bike ready? Ticket B42."}],
    system_prompt="Keep replies brief and spoken.",
)
print(reply.text)
```

### Real-time Streaming ASR & Duplex Text (Async)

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

---

## Quickstart: TypeScript (`@trelis/sdk`)

```bash
npm install @trelis/sdk
```

```ts
import { TrelisClient, verifyWebhookSignature } from "@trelis/sdk";

const client = new TrelisClient({ apiKey: process.env.TRELIS_API_KEY! });

const result = await client.audio.transcribe(fileBlob, {
  model: "batch",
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

stt = trelis.STT(language="en", turn_detection="auto")
tts = trelis.TTS(model="multilingual-eu-tts", response_format="pcm")
llm = trelis.create_llm()  # OpenAI-compatible gemma-4-e4b-conversational client config
```

---

## Pipecat (`pipecat-trelis`)

```bash
pip install pipecat-trelis
```

```python
from pipecat_trelis import TrelisSTTService, TrelisTTSService, TrelisLLMConfig

stt = TrelisSTTService(language="en")
tts = TrelisTTSService(model="egyptian-arabic-tts")
llm_cfg = TrelisLLMConfig()
```

---

## License

MIT — see [`LICENSE`](./LICENSE).
