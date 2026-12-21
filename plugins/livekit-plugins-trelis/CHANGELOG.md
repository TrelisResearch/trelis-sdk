# Changelog

All notable changes to `livekit-plugins-trelis` are documented in this file.

## 0.2.0 - 2026-12-21

### Added

- Native `livekit.agents.stt.STT` and `livekit.agents.stt.RecognizeStream` implementation with streaming turn-lifecycle events (`START_OF_SPEECH`, `INTERIM_TRANSCRIPT`, `PREFLIGHT_TRANSCRIPT`, `FINAL_TRANSCRIPT`, `END_OF_SPEECH`, `RECOGNITION_USAGE`), multi-speaker streaming support (`streaming-multispeaker-transcription` / `streaming-multispeaker-transcription-1`), and synchronous `recognize()` support via `POST /v1/audio/transcriptions`.
- Native `livekit.agents.tts.TTS` and `livekit.agents.tts.ChunkedStream` implementation with model-aware sample rates (`24000` Hz for `streaming-text-to-speech-en` and aliases, `48000` Hz for `tts` and `tts-egyptian` and their aliases).
- LiveKit `Plugin` registration (`TrelisPlugin`).
- Runnable single-file voice agent example in `examples/stt_tts_agent.py`.

### Changed

- Updated default STT model from legacy `trelis-asr-turn-v1` to `streaming-transcription-1`.
- Aligned README and model-rate coverage with the live canonical `api.trelis.com/v1/models` catalog (`streaming-transcription`, `streaming-multispeaker-transcription`, `streaming-text-to-speech-en`, `tts`, `tts-egyptian`, `gemma-4-e4b-conversational`, and `cascade` preview).

## 0.1.0

### Added

- Initial release with Trelis Streaming ASR adapter, Streaming TTS adapter, Conversational Gemma LLM helper, and `trelis.realtime.RealtimeModel` voice agent preview.
