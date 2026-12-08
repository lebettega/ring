---
'homebridge-ring': patch
---

Give each ffmpeg that reads a Ring call a 4 MB UDP receive buffer. On a busy server, such as a Raspberry Pi, key frame bursts overflowed the default buffer, which left the bottom of HomeKit Secure Video recordings green and snapshots smeared. Logs how to raise Linux's `net.core.rmem_max` when it caps the buffer lower.
