"""Minimal LiveKit voice agent combining Trelis Streaming STT, Conversational Gemma LLM, and Streaming TTS.

Run locally with:

    export TRELIS_API_KEY="tk_live_..."
    export LIVEKIT_URL="wss://..."
    export LIVEKIT_API_KEY="..."
    export LIVEKIT_API_SECRET="..."
    python examples/stt_tts_agent.py dev
"""

from __future__ import annotations

from livekit.agents import Agent, AgentServer, AgentSession, JobContext, cli
from livekit.plugins import trelis


class VoiceAssistant(Agent):
    """Concise voice assistant backed by Trelis Speech API services."""

    def __init__(self) -> None:
        super().__init__(
            instructions="You are a concise, helpful voice assistant. Keep replies brief and natural for speech.",
        )


server = AgentServer()


@server.rtc_session()
async def entrypoint(ctx: JobContext) -> None:
    """Attach a Trelis STT + LLM + TTS session to an incoming LiveKit room."""
    session = AgentSession(
        stt=trelis.STT(
            model="streaming-transcription-1",
            language="en",
            turn_detection="auto",
            include_fillers=False,
        ),
        llm=trelis.create_llm(),
        tts=trelis.TTS(
            model="streaming-text-to-speech-en",
            voice="aoife",
        ),
    )
    await session.start(agent=VoiceAssistant(), room=ctx.room)
    await session.generate_reply(instructions="Greet the caller in one short sentence.")


if __name__ == "__main__":
    cli.run_app(server)
