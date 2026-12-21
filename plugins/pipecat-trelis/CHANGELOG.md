# Changelog

All notable changes to `pipecat-trelis` are documented in this file.

## Unreleased

### Added

- Native `pipecat.services.tts_service.TTSService` implementation for `TrelisTTSService` with `TrelisTTSSettings`, automatic `TTSStartedFrame` / `TTSAudioRawFrame` / `TTSStoppedFrame` lifecycle, `ErrorFrame` reporting on HTTP errors, TTFB and TTS character usage metrics, and model-aware sample rates (`24000` Hz for `streaming-text-to-speech-en`, `48000` Hz for `multilingual-eu-tts` and `egyptian-arabic-tts`).
- Foundational runnable example in `examples/stt_tts_bot.py`.

## 0.1.0

### Added

- Initial release with `TrelisSTTService` (`WebsocketSTTService`), `TrelisTTSService`, `create_llm_service()`, and `TrelisRealtimeLLMService` voice agent preview.
