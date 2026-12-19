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

## Voice agent (preview)

> This is a preview, in English only. The [voice agent guide](https://trelis.com/api/voice-agent/) has the price, the voices and the data terms.

`trelis.realtime.RealtimeModel` is a whole voice agent in one model: it listens, decides when the caller has finished, answers, calls your tools and speaks. It stops as soon as the caller interrupts. It replaces the STT, LLM and TTS, and it needs no turn detection. Leave `vad` unset too, because a second detector holds back the agent's voice.

```python
from livekit.agents import Agent, AgentServer, AgentSession, JobContext, RunContext, cli, function_tool
from livekit.plugins import trelis


class Support(Agent):
    def __init__(self) -> None:
        super().__init__(instructions="You answer questions about orders. Be brief.")

    @function_tool
    async def find_order(self, context: RunContext, order_id: str) -> dict:
        """Look up an order."""
        return {"status": "shipped", "arrives": "Thursday"}


server = AgentServer()


@server.rtc_session()
async def entrypoint(ctx: JobContext) -> None:
    session = AgentSession(
        llm=trelis.realtime.RealtimeModel(  # Reads TRELIS_API_KEY.
            voice="maya",
            greeting="Hello, this is the shop's AI assistant. How can I help?",
        ),
    )
    await session.start(agent=Support(), room=ctx.room)


if __name__ == "__main__":
    cli.run_app(server)
```

Without a greeting the agent waits for the caller. `session.generate_reply(instructions=...)` makes it speak at any time. `session.say()` needs a separate TTS. An agent handoff opens a new call that carries the conversation over.

LiveKit ignores the caller for the first 3 seconds of the agent's speech while echo cancellation settles. On phone lines, pass `aec_warmup_duration=None` to `AgentSession` so that callers can interrupt the greeting.

### Limits

- The caller's side must cancel echo, as browsers and phones do. Otherwise the agent can hear itself and stop.
- Interruptions pause server-side audio delivery as soon as clear speech is detected, so only the ~0.24 s already buffered in the room plays out before silence or seamless resumption after a brief acknowledgement. `playback_hold` is intentionally left off because LiveKit interruptions discard queued audio rather than pausing and resuming it.
- Instructions and tools are fixed once a call has started.
- A tool has 30 seconds to answer. If it takes longer, the agent tells the caller it cannot confirm the outcome yet instead of retrying; a result arriving later updates the next reply without the agent speaking up unprompted. Anything past 32,768 characters is cut.
- Capacity is limited. If all places are taken, the plugin tries three times within a few seconds, then reports an error with the code `backend_unavailable`.
- A dropped connection ends the call with an error. It does not reconnect.

## Documentation

- Streaming ASR specs & benchmarks: https://trelis.com/api/streaming-asr/
- Full API & pricing: https://trelis.com/api/
- Source: https://github.com/TrelisResearch/trelis-sdk
