# ADR-0002: Flutter ↔ Rust bridge

Status: accepted (2026-11-04).

- flutter_rust_bridge 2.13 with the cargokit backend. The bridge crate is
  `crates/relay_ffi` (thin API over `relay_core`, no protocol logic); Dart
  bindings are generated into `apps/relay_app/lib/src/rust/`
  (`flutter_rust_bridge_codegen generate` in `apps/relay_app`).
- One node per process behind a global mutex. All API calls except
  `generate_identity` block, so FRB runs them on its worker pool, off the UI thread.
- Rust → Dart events use an FRB `StreamSink` (sync reports).
- The identity secret (64 bytes) lives in `flutter_secure_storage`
  (Android Keystore-backed, Windows DPAPI). Message bodies are encrypted at
  rest with a key derived from it (`relay_core::atrest`).
- The app's node serves on TCP `0.0.0.0:47001`; the Kotlin RFCOMM adapter
  pipes Bluetooth sockets to it. Verified on Android (Poco F5).
