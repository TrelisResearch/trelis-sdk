# `livekit-plugins-trelis`

Official LiveKit Agents plugin for **[Trelis Speech API](https://trelis.com/api/streaming-asr/)** (`https://api.trelis.com`), providing always-warm 480 ms causal streaming transcription with built-in turn detection and Zero Data Retention.

> Get an API key with instant no-card sandbox credits at **[console.trelis.com](https://console.trelis.com)**. Live rate card: [api.trelis.com/v1/pricing](https://api.trelis.com/v1/pricing).

## Install

```bash
pip install livekit-plugins-trelis
export TRELIS_API_KEY="tk_live_..."
```

## Streaming STT Quickstart

```python
from livekit.plugins import trelis

stt = trelis.STT(
    model="streaming-transcription",
    language="en",
    turn_detection="auto",
    include_fillers=False,
)
```

### Features

- Always-warm 480 ms causal streaming across 20 core languages (46 hosted including Irish `ga`).
- Native turn-lifecycle events (`turn.start`, `turn.update`, `turn.eager_end`, `turn.resume`, `turn.end`) and mid-stream filler toggles.
- Strict Zero Data Retention (synchronous and streaming traffic runs in memory with zero training).

## Documentation

- Streaming ASR specs & benchmarks: https://trelis.com/api/streaming-asr/
- Full API & pricing: https://trelis.com/api/
- Source: https://github.com/TrelisResearch/trelis-sdk
