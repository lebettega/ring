---
'homebridge-ring': minor
'ring-client-api': minor
---

Add experimental always-on streaming for wired cameras (`alwaysOnStreaming`). The plugin keeps a live call open and serves live view from it, so live view no longer waits for Ring to connect a new call. `StreamingSession.startTranscoding` now returns a handle that stops that ffmpeg process, and accepts `endCallOnExit: false` so several consumers can share one call.
