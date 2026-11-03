# ADR-0001: Network stack — own Noise sessions on every link

Status: accepted (2026-11-03). Replaces the planned libp2p-vs-Iroh spike.

## Context
Relay must run over Bluetooth Classic, BLE, Wi-Fi Direct, hotspot, LAN and the
internet. Iroh runs only over UDP/QUIC. libp2p accepts custom transports, but
none exists for Bluetooth, and adopting it means multiaddrs, swarms and
behaviours for a problem we only need a secure byte pipe for.

## Decision
- Every link is a duplex byte stream. On top of it: length-prefixed frames
  (`frame.rs`), then a `Noise_XX_25519_ChaChaPoly_SHA256` session (`snow`
  crate, `session.rs`). Same pattern as bitchat.
- Each side sends its signed key bundle in the handshake; the bundle's X25519
  key must equal the Noise static key, so the session yields a verified peer ID.
- Internet reachability (NAT traversal, relays) is added later as one more
  link adapter. Iroh is the first candidate: its QUIC stream is just another
  byte stream under our session. Double encryption on that link is accepted.

## Consequences
- One security layer, identical on all links, testable in-process.
- No library-provided discovery or DHT; LAN discovery (mDNS) and BLE adverts
  are adapter work (planned anyway, §6.8).
- Transport security is hop-by-hop only; content is end-to-end sealed
  separately (ADR-0005).
