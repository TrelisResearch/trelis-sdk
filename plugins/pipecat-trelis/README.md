# `pipecat-trelis`

Pipecat STT, TTS, and Conversational Gemma helpers for **`api.trelis.com`**.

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
