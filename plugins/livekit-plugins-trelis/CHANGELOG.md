# Changelog

All notable changes to `livekit-plugins-trelis` are documented in this file.

## 0.3.2 - 2027-01-01

### Fixed

- Multi-speaker STT uses the `timeout` in `conn_options` again. 0.3.0 raised it to 120 seconds, which stopped a fallback adapter from moving on in time. To wait for its server to start, set a longer `timeout`.

## 0.3.1 - 2027-01-01

### Changed

- Updated package metadata, README, and `STT` docstrings for Streaming Transcription 2.5 (`streaming-transcription` / `streaming-transcription-2.5`, `turn_detection` `"advisory"`, up to 1,000 `keywords`, and `$0.08/hr` all-in pricing), removing legacy internal chunk-size terminology.

## 0.3.0 - 2026-12-31

### Fixed

- Multi-speaker STT with `mode="clean"` was refused, because it contradicted the default `include_fillers`. `mode` now replaces it.
- Multi-speaker STT waits up to 120 seconds to connect, because its server starts on demand.
- `TTS` now sends audio at the rate it announces. It announced 48 kHz for models that send 24 kHz.
- Keywords may contain commas.

### Added

- `extra` on `STT`, `TTS` and `RealtimeModel` passes any other API option through, so that new ones need no plugin release.

### Changed

- The default STT model is now `streaming-transcription`, which always points to the latest version.
- `TTS` outputs 24 kHz unless `sample_rate` is set, and resamples when the API sends another rate.

### Removed

- `default_sample_rate_for_model`. The API announces the rate with each response.

## 0.2.1 - 2026-12-29

### Fixed

- Voice agent: a caller turn that the server sends in pieces, for example after "hold on", is now one user message and one final transcript. Earlier pieces arrive as interim transcripts.
- Voice agent: any server message now counts as a sign of life, so a missing pong no longer ends a working call, and a silent or blocked connection still fails after 90 seconds.

### Added

- Voice agent: `metrics_collected` events for each reply and for the billed session time.

### Changed

- `RealtimeModel.provider` is now `trelis`, matching `STT` and `TTS`.
- Requires `livekit-agents>=1.9.3`. Streaming STT never worked on 1.9.1 or 1.9.2.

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
