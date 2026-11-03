# ADR-0004: Wire format and versioning

Status: accepted (2026-11-03).

- Protocol Buffers via `prost` derive macros written by hand in
  `crates/relay_core/src/wire.rs` (no `protoc` at build time). Field numbers
  are the contract: never reuse or renumber; add new fields with new numbers.
- Every session message is a `Wire { version, kind }`. Envelopes and inner
  messages carry their own `version`. Unknown versions are rejected with an
  error, never a crash.
- Limits are checked before allocation: frame 128 KiB, Noise message 64 KiB,
  session message 256 KiB (split across Noise messages), envelope 128 KiB,
  text body 64 KiB, 10 000 items per sync turn.
- Compatibility policy: a node supports the current and previous version
  (only v1 exists).
