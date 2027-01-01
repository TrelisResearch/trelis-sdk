# `pipecat-trelis`

Official Pipecat integration for **[Trelis Speech API](https://trelis.com/api/)** (`https://api.trelis.com`), providing Streaming STT, Streaming TTS, Conversational Gemma LLM, and the unified Voice Agent with strict Zero Data Retention.

Tested with `pipecat-ai >= 1.17.0, < 2` (verified on `1.19.0`).

> Get an API key with instant no-card sandbox credits at **[console.trelis.com](https://console.trelis.com)**. Live rate card: [api.trelis.com/v1/pricing](https://api.trelis.com/v1/pricing).

## Installation

```bash
uv add pipecat-trelis
```

Or with `pip`:

```bash
pip install pipecat-trelis
export TRELIS_API_KEY="tk_live_..."
```

## Streaming STT, LLM & TTS Pipeline

Use `TrelisSTTService` (`WebsocketSTTService`), `create_llm_service()` (`OpenAILLMService` targeting `gemma-4-e4b-conversational`), and `TrelisTTSService` (`TTSService`) inside any Pipecat `Pipeline`:

```python
from pipecat.pipeline.pipeline import Pipeline
from pipecat.pipeline.worker import PipelineParams, PipelineWorker
from pipecat.processors.aggregators.llm_context import LLMContext
from pipecat.processors.aggregators.llm_response_universal import LLMContextAggregatorPair
from pipecat.transcriptions.language import Language
from pipecat_trelis import (
    TrelisSTTService,
    TrelisSTTSettings,
    TrelisTTSService,
    TrelisTTSSettings,
    create_llm_service,
)

stt = TrelisSTTService(
    settings=TrelisSTTSettings(
        model="streaming-transcription",
        language=Language.EN,
        turn_detection="auto",
        include_fillers=False,
    ),
)
llm = create_llm_service(model="gemma-4-e4b-conversational")
tts = TrelisTTSService(
    settings=TrelisTTSSettings(
        model="streaming-text-to-speech-en",
        voice="aoife",
    ),
)

context = LLMContext(messages=[{"role": "system", "content": "Be concise and helpful."}])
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
    params=PipelineParams(audio_in_sample_rate=16000, audio_out_sample_rate=24000),
)
```

### Supported Models

- **Streaming STT (`TrelisSTTService`, GA):** `streaming-transcription` (pinned `streaming-transcription-2.5`, `$0.08/hr` all-in: 20 warm languages, built-in turn-end detection via `turn_detection` `"auto"` / `"advisory"` / `"manual"`, up to 1,000 `keywords`, verbatim/clean `include_fillers`, EU/US Zero Data Retention) and `streaming-multispeaker-transcription` (live speaker-attributed transcription, with the speaker label in each frame's `user_id`).
- **Streaming TTS (`TrelisTTSService`, GA):**
  - `streaming-text-to-speech-en` (aliases `streaming-tts-en`, `tts-en`, `tts-en-1`): English voices (`aoife`, `conor`, `claire`, `hannah`, `oliver`, `maya`, `ethan`, `arjun`, or `default`).
  - `tts` (aliases `multilingual-eu-tts`, `text-to-speech`, `text-to-speech-1`): European languages (`en`, `fr`, `es`, `de`, `it`, `pt`, `nl`).
  - `tts-egyptian` (aliases `egyptian-arabic-tts`, `text-to-speech-egyptian`): Egyptian Arabic.
- **Conversational LLM (`create_llm_service()`, GA):** `gemma-4-e4b-conversational` via `https://api.trelis.com/v1`.
- **Voice Agent (`TrelisRealtimeLLMService`, preview):** `cascade` (eight languages).

## Running the Example

See [`examples/stt_tts_bot.py`](./examples/stt_tts_bot.py) for a complete single-file example:

```bash
export TRELIS_API_KEY="tk_live_..."
uv run python examples/stt_tts_bot.py
```

## Voice Agent (preview)

> This is a preview (`cascade`). It speaks English, French, German, Spanish, Portuguese, Italian, Egyptian Arabic and Dutch: set `language` in the settings. The [voice agent guide](https://trelis.com/api/voice-agent/) has the price, the voices and the data terms.

`TrelisRealtimeLLMService` targets `model="cascade"` and exposes a whole voice agent in one service: it listens, decides when the caller has finished, answers, calls your tools and speaks. It stops as soon as the caller interrupts. It replaces the STT, LLM and TTS services, and it needs no VAD or turn detection.

```python
from pipecat.adapters.llm.schemas.function_schema import FunctionSchema
from pipecat.adapters.llm.schemas.tools_schema import ToolsSchema
from pipecat.frames.frames import LLMRunFrame
from pipecat.pipeline.pipeline import Pipeline
from pipecat.pipeline.worker import PipelineWorker
from pipecat.processors.aggregators.llm_context import LLMContext
from pipecat.processors.aggregators.llm_response_universal import LLMContextAggregatorPair
from pipecat.services.llm_service import FunctionCallParams
from pipecat.workers.runner import WorkerRunner
from pipecat_trelis import TrelisRealtimeLLMService


async def find_order(params: FunctionCallParams):
    await params.result_callback({"status": "shipped", "arrives": "Thursday"})


async def run_agent(transport):  # Any Pipecat transport: WebRTC, a phone line, a WebSocket.
    agent = TrelisRealtimeLLMService(  # Reads TRELIS_API_KEY.
        greeting="Hello, this is the shop's AI assistant. How can I help?",
        settings=TrelisRealtimeLLMService.Settings(
            system_instruction="You answer questions about orders. Be brief.",
            voice="maya",
        ),
    )
    agent.register_function("find_order", find_order)

    order = FunctionSchema(
        name="find_order",
        description="Look up an order.",
        properties={"order_id": {"type": "string"}},
        required=["order_id"],
    )
    context = LLMContext(tools=ToolsSchema(standard_tools=[order]))
    aggregators = LLMContextAggregatorPair(context)
    worker = PipelineWorker(
        Pipeline([transport.input(), aggregators.user(), agent, transport.output(), aggregators.assistant()])
    )

    @transport.event_handler("on_client_connected")
    async def on_client_connected(transport, client):
        await worker.queue_frame(LLMRunFrame())  # Starts the call.

    runner = WorkerRunner()
    await runner.add_workers(worker)
    await runner.run()
```

Without a greeting the agent waits for the caller, unless the context ends with a user message for it to answer. To make it speak later, queue an `LLMMessagesAppendFrame` with `run_llm=True`. `TTSSpeakFrame` has no effect.

### Options

Set these in `TrelisRealtimeLLMService.Settings`:

- `language`: for example `"fr"`. The default is `"en"`.
- `voice`: a voice from `GET https://api.trelis.com/v1/audio/voices?model=cascade`. The default is the language's first voice.
- `style_preset`: `"conversational"` (default), `"concise"`, `"formal"` or `"warm"`.
- `keywords`: names and jargon to recognize.
- Anything else the API accepts goes in `extra={...}`, which the STT and TTS services take too.
- `turn_patience`: `"eager"`, `"balanced"` or `"patient"`, for how long to wait when the caller pauses. `max_hold_s` caps that wait.

### Limits

- The caller's side must cancel echo, as browsers and phones do. Otherwise the agent can hear itself and stop.
- Interruptions pause server-side audio delivery as soon as clear speech is detected, so only the ~0.24 s already buffered in the transport plays out before silence or seamless resumption after a brief acknowledgement. `playback_hold` is intentionally left off because Pipecat transports discard queued audio on interruption rather than pausing and resuming it.
- Instructions and tools are fixed once a call has started.
- A tool has 30 seconds to answer. If it takes longer, the agent tells the caller it cannot confirm the outcome yet instead of retrying; a result arriving later updates the next reply without the agent speaking up unprompted. Anything past 32,768 characters is cut.
- Capacity is limited. If all places are taken, the plugin tries three times within a few seconds, then reports an error with the code `backend_unavailable`.
- A dropped connection ends the call with an error. It does not reconnect.

## Documentation & Support

- Full API & pricing: https://trelis.com/api/
- Source & issues: https://github.com/TrelisResearch/trelis-sdk
- Maintained by Trelis LTD.
