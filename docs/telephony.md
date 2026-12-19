# Phone Calls with Twilio and Telnyx

Connect Twilio or Telnyx phone numbers to the Trelis voice agent (`model="cascade"`) through **LiveKit Agents** (SIP) or **Pipecat** (Media Streams WebSockets). Both frameworks already handle telephony framing, DTMF, call control and audio resampling, so you do not need a separate telephony plugin.

> The voice agent is currently an English preview. See the [voice agent guide](https://trelis.com/api/voice-agent/) for voices, pricing and data terms.

---

## Option 1: LiveKit Agents (Twilio or Telnyx over SIP)

Point a Twilio Elastic SIP Trunk or a Telnyx SIP Connection at a LiveKit inbound SIP trunk and dispatch rule. Once the call enters a LiveKit room, both providers use the same agent code.

```bash
pip install livekit-plugins-trelis
export TRELIS_API_KEY="tk_live_..."
```

```python
from livekit.agents import Agent, AgentServer, AgentSession, JobContext, cli
from livekit.plugins import trelis


class PhoneAssistant(Agent):
    def __init__(self) -> None:
        super().__init__(instructions="You answer calls for a bakery. Be brief.")


server = AgentServer()


@server.rtc_session()
async def entrypoint(ctx: JobContext) -> None:
    session = AgentSession(
        llm=trelis.realtime.RealtimeModel(
            voice="maya",
            greeting="Hello, this is the bakery's AI assistant. How can I help?",
        ),
        # On phone lines, disable browser AEC warmup so callers can interrupt the greeting.
        aec_warmup_duration=None,
    )
    await session.start(agent=PhoneAssistant(), room=ctx.room)


if __name__ == "__main__":
    cli.run_app(server)
```

### Provider SIP setup

1. Create a LiveKit inbound SIP trunk and dispatch rule (see the [LiveKit SIP guide](https://docs.livekit.io/sip/)).
2. **Twilio:** In Elastic SIP Trunking, set your trunk's Origination SIP URI to your LiveKit SIP URI and assign your Twilio phone number to that trunk.
3. **Telnyx:** Create an FQDN or SIP Connection pointing to your LiveKit SIP URI (enable G.711 PCMU / Opus) and assign your Telnyx phone number to that connection.

---

## Option 2: Pipecat (Twilio & Telnyx Media Streams)

Pipecat ships built-in `TwilioFrameSerializer` and `TelnyxFrameSerializer` classes that convert 8 kHz G.711 phone audio directly for `TrelisRealtimeLLMService`. One FastAPI WebSocket handler can serve both providers.

```bash
pip install pipecat-trelis "pipecat-ai[websocket]" fastapi uvicorn
export TRELIS_API_KEY="tk_live_..."
```

### 1. Webhook responses

Return XML from your voice webhook telling Twilio or Telnyx to open a bidirectional Media Stream to your server's `/ws` endpoint:

**Twilio (TwiML):**

```xml
<?xml version="1.0" encoding="UTF-8"?>
<Response>
  <Connect>
    <Stream url="wss://your-host.example.com/ws" />
  </Connect>
</Response>
```

**Telnyx (TeXML):**

```xml
<?xml version="1.0" encoding="UTF-8"?>
<Response>
  <Connect>
    <Stream
      url="wss://your-host.example.com/ws"
      bidirectionalMode="rtp"
      bidirectionalCodec="PCMU"
      bidirectionalSamplingRate="8000"
    />
  </Connect>
</Response>
```

### 2. FastAPI WebSocket handler

```python
import os
from fastapi import FastAPI, WebSocket
from pipecat.frames.frames import LLMRunFrame
from pipecat.pipeline.pipeline import Pipeline
from pipecat.pipeline.worker import PipelineWorker
from pipecat.processors.aggregators.llm_context import LLMContext
from pipecat.processors.aggregators.llm_response_universal import LLMContextAggregatorPair
from pipecat.runner.utils import parse_telephony_websocket
from pipecat.serializers.telnyx import TelnyxFrameSerializer
from pipecat.serializers.twilio import TwilioFrameSerializer
from pipecat.transports.websocket.fastapi import FastAPIWebsocketParams, FastAPIWebsocketTransport
from pipecat.workers.runner import WorkerRunner
from pipecat_trelis import TrelisRealtimeLLMService

app = FastAPI()


@app.websocket("/ws")
async def phone_ws(websocket: WebSocket) -> None:
    await websocket.accept()
    provider, call_data = await parse_telephony_websocket(websocket)

    if provider == "twilio":
        serializer = TwilioFrameSerializer(
            stream_sid=call_data["stream_id"],
            call_sid=call_data["call_id"],
            account_sid=os.environ.get("TWILIO_ACCOUNT_SID"),
            auth_token=os.environ.get("TWILIO_AUTH_TOKEN"),
        )
    elif provider == "telnyx":
        serializer = TelnyxFrameSerializer(
            stream_id=call_data["stream_id"],
            outbound_encoding=call_data["outbound_encoding"],
            inbound_encoding="PCMU",
            call_control_id=call_data["call_id"],
            api_key=os.environ.get("TELNYX_API_KEY"),
        )
    else:
        await websocket.close(code=1008)
        return

    transport = FastAPIWebsocketTransport(
        websocket=websocket,
        params=FastAPIWebsocketParams(
            audio_in_enabled=True,
            audio_out_enabled=True,
            serializer=serializer,
        ),
    )

    agent = TrelisRealtimeLLMService(
        greeting="Hello, this is the bakery's AI assistant. How can I help?",
        settings=TrelisRealtimeLLMService.Settings(
            system_instruction="You answer calls for a bakery. Be brief.",
            voice="maya",
        ),
    )
    aggregators = LLMContextAggregatorPair(LLMContext())
    worker = PipelineWorker(
        Pipeline([transport.input(), aggregators.user(), agent, transport.output(), aggregators.assistant()])
    )

    @transport.event_handler("on_client_connected")
    async def on_client_connected(transport, client):
        await worker.queue_frame(LLMRunFrame())

    runner = WorkerRunner(handle_sigint=False)
    await runner.add_workers(worker)
    await runner.run()
```

Leave Pipecat's VAD and turn detection unset: `TrelisRealtimeLLMService` handles turn taking and barge-in on the server.
