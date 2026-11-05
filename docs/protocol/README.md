# Protocol (v1)

Stack, bottom up — code in `crates/relay_core/src/`:

| Layer | File | What |
|---|---|---|
| Frames | `frame.rs` | 4-byte big-endian length + payload, max 128 KiB |
| Session | `session.rs` | Noise XX, signed bundles, messages ≤ 256 KiB split into ≤ 64 KiB pieces (1-byte "more" flag) |
| Wire | `wire.rs` | protobuf `Wire` / `Envelope` / `Receipt` / `Refused` / `Message` / `Signed` |
| E2E | `seal.rs` | sign-then-HPKE, receipts (ADR-0005) |
| Objects | `object.rs` | encrypted chunked media, BLAKE3 chunk IDs, encrypted index (ADR-0006) |
| Node | `node.rs` | SQLite store, sync turns, carry rules (ADR-0007), live sessions + BBR link estimate (ADR-0008) |
| Discovery | `discovery.rs` | UDP beacons (Wi-Fi/LAN), BLE beacon payload, dial rule (ADR-0008) |

Contact string = hex of the 128-byte bundle (`relay id`), verified on import.
App IDs: 1 = messaging (content type 1 = UTF-8 text, 2 = media: body = file name, `Message.object` = manifest).

Wire kinds: `Envelope`, `Receipt`, `Refused`, `Done` (end of turn), `Want{ids}` (request chunks), `Chunk{id,data}`.
Schema: v1 (contacts, envelopes, messages, receipts, seen, handoffs, usage), v2 (chunks, objects).
