# Changelog

All notable changes to `pipecat-trelis` are documented in this file.

## 0.2.0 - 2026-12-21

### Added

- Native `pipecat.services.tts_service.TTSService` implementation for `TrelisTTSService` with `TrelisTTSSettings`, automatic `TTSStartedFrame` / `TTSAudioRawFrame` / `TTSStoppedFrame` lifecycle, `ErrorFrame` reporting on HTTP errors, TTFB and TTS character usage metrics, and model-aware sample rates (`24000` Hz for `streaming-text-to-speech-en` and aliases, `48000` Hz for `tts` and `tts-egyptian` and their aliases).
- Foundational runnable example in `examples/stt_tts_bot.py`.

### Changed

- Aligned README and model-rate coverage with the live canonical `api.trelis.com/v1/models` catalog (`streaming-transcription`, `streaming-multispeaker-transcription`, `streaming-text-to-speech-en`, `tts`, `tts-egyptian`, `gemma-4-e4b-conversational`, and `cascade` preview).

## 0.1.0

### Added

- Initial release with `TrelisSTTService` (`WebsocketSTTService`), `TrelisTTSService`, `create_llm_service()`, and `TrelisRealtimeLLMService` voice agent preview.
