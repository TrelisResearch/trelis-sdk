# `livekit-plugins-trelis`

LiveKit Agents STT, TTS, and LLM helpers backed by **`api.trelis.com`**.

```python
from livekit.plugins import trelis

stt = trelis.STT(language="en", turn_detection="auto")
tts = trelis.TTS(model="multilingual-eu-tts", response_format="pcm")
llm_cfg = trelis.create_llm()
```
