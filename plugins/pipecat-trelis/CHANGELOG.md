# Changelog

All notable changes to `pipecat-trelis` are documented in this file.

## 0.4.1 - 2027-01-01

### Changed

- Updated README and `TrelisSTTSettings` docstrings for Streaming Transcription 2.5 (`streaming-transcription` / `streaming-transcription-2.5`, `turn_detection` `"advisory"`, up to 1,000 `keywords`, and `$0.08/hr` all-in pricing), removing legacy internal chunk-size terminology.

## 0.4.0 - 2026-12-31

### Added

- `extra` on all three services passes any other API option through, so that new ones need no plugin release.

### Removed

- `default_sample_rate_for_model` and `TrelisTTSService.native_sample_rate`. They guessed wrongly for `tts`, which now sends 24 kHz. The API announces the rate with each response.

## 0.3.0 - 2026-12-31

### Fixed

- `TrelisSTTService` now reports transcripts from `streaming-multispeaker-transcription`, with the speaker label in `user_id`. Earlier versions dropped them.
- `TrelisSTTService` waits up to 120 seconds to connect, because the multi-speaker server starts on demand.
- Every `streaming-text-to-speech` version, including `streaming-text-to-speech-2`, is recognized as 24 kHz.
- Voice agent: a silent or blocked connection now fails after 90 seconds instead of hanging.

### Added

- Voice agent settings: `style_preset`, `keywords`, `turn_patience` and `max_hold_s`.
- `keywords` for `TrelisSTTService`.

### Changed

- The default STT model is now `streaming-transcription`, which always points to the latest version.

## 0.2.0 - 2026-12-21

### Added

- Native `pipecat.services.tts_service.TTSService` implementation for `TrelisTTSService` with `TrelisTTSSettings`, automatic `TTSStartedFrame` / `TTSAudioRawFrame` / `TTSStoppedFrame` lifecycle, `ErrorFrame` reporting on HTTP errors, TTFB and TTS character usage metrics, and model-aware sample rates (`24000` Hz for `streaming-text-to-speech-en` and aliases, `48000` Hz for `tts` and `tts-egyptian` and their aliases).
- Foundational runnable example in `examples/stt_tts_bot.py`.

### Changed

- Aligned README and model-rate coverage with the live canonical `api.trelis.com/v1/models` catalog (`streaming-transcription`, `streaming-multispeaker-transcription`, `streaming-text-to-speech-en`, `tts`, `tts-egyptian`, `gemma-4-e4b-conversational`, and `cascade` preview).

## 0.1.0

### Added

- Initial release with `TrelisSTTService` (`WebsocketSTTService`), `TrelisTTSService`, `create_llm_service()`, and `TrelisRealtimeLLMService` voice agent preview.
