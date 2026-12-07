# `pipecat-trelis`

Pipecat STT, TTS, and Conversational Gemma helpers for **`api.trelis.com`**.

```python
from pipecat_trelis import TrelisLLMConfig, TrelisSTTService, TrelisTTSService

stt = TrelisSTTService(language="en")
tts = TrelisTTSService(model="egyptian-arabic-tts")
llm_cfg = TrelisLLMConfig()
```
