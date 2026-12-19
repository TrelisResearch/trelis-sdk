# `pipecat-trelis`

Pipecat STT, TTS, Conversational Gemma and voice agent services for **`api.trelis.com`**.

```python
from pipecat.transcriptions.language import Language
from pipecat_trelis import TrelisSTTService, TrelisTTSService, create_llm_service

stt = TrelisSTTService(
    settings=TrelisSTTService.Settings(
        model="streaming-transcription-1",
        language=Language.EN,
        turn_detection="auto",
    ),
)
tts = TrelisTTSService(model="egyptian-arabic-tts")
llm = create_llm_service()
```

## Voice agent (preview)

> This is a preview, in English only. The [voice agent guide](https://trelis.com/api/voice-agent/) has the price, the voices and the data terms.

`TrelisRealtimeLLMService` is a whole voice agent in one service: it listens, decides when the caller has finished, answers, calls your tools and speaks. It stops as soon as the caller interrupts. It replaces the STT, LLM and TTS services, and it needs no VAD or turn detection.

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

### Limits

- The caller's side must cancel echo, as browsers and phones do. Otherwise the agent can hear itself and stop.
- Interruptions pause server-side audio delivery as soon as clear speech is detected, so only the ~0.24 s already buffered in the transport plays out before silence or seamless resumption after a brief acknowledgement. `playback_hold` is intentionally left off because Pipecat transports discard queued audio on interruption rather than pausing and resuming it.
- Instructions and tools are fixed once a call has started.
- A tool has 30 seconds to answer. If it takes longer, the agent tells the caller it cannot confirm the outcome yet instead of retrying; a result arriving later updates the next reply without the agent speaking up unprompted. Anything past 32,768 characters is cut.
- Capacity is limited. If all places are taken, the plugin tries three times within a few seconds, then reports an error with the code `backend_unavailable`.
- A dropped connection ends the call with an error. It does not reconnect.
