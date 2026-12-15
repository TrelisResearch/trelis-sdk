# `@trelis/sdk`

Zero-dependency TypeScript / ESM SDK for **[Trelis Speech API](https://trelis.com/api/)** (`https://api.trelis.com`) across Node 18+ and browsers, with strict Zero Data Retention (SOC 2 Type I engaged with Sensiba LLP).

> Get an API key with instant no-card sandbox credits at **[console.trelis.com](https://console.trelis.com)**. Live rate card: [api.trelis.com/v1/pricing](https://api.trelis.com/v1/pricing).

## Install

```bash
npm install @trelis/sdk
```

## Core Capabilities

- **Single-speaker batch transcription** (`single-speaker-transcription`): 46 languages, sync or async up to 4 hours, JSON/SRT/VTT.
- **Multi-speaker batch transcription** (`multispeaker-transcription`): speaker-labelled transcripts with word timestamps, up to 14 speakers.
- **Streaming transcription & live diarization** (`streaming-transcription`, `streaming-multispeaker-transcription`): always-warm 480 ms causal WebSocket transcription with turn detection and live speaker attribution.
- **Speaker separation** (`speaker-separation`): 48 kHz 24-bit isolated FLAC speaker stems for 1 to 14 speakers across 9 languages.
- **Hindi & Hinglish transcription** (`tara`) and HMAC-SHA256 webhook verification (`verifyWebhookSignature`).

## Quickstart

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

## Documentation

- API docs & pricing: https://trelis.com/api/
- OpenAPI docs: https://api.trelis.com/docs
- Agent-readable reference (including WebSocket schemas): https://trelis.com/llms.txt
- Source & examples: https://github.com/TrelisResearch/trelis-sdk
