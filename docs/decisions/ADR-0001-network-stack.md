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


## Revision 2 (2026-11-06): libp2p is the network core

Superseded the "own Noise session" decision. Rule adopted: **don't reinvent the wheel** (plan §1.2).
- libp2p (rust-libp2p 0.57) now provides TCP, Noise, Yamux, mDNS discovery,
  ping (dead-link detection) and protocol streams (`libp2p-stream`).
  `relay_core::net` wraps it; `relay_core::link` frames messages with
  libp2p's unsigned-varint codec and exchanges the signed key bundle.
- Removed: `session.rs`, `frame.rs`, UDP beacons, Phase 0 spike commands.
- Bluetooth (Android BLE L2CAP, Classic RFCOMM on Android and Windows) is
  bridged to loopback TCP, so libp2p's own transport runs over the radio.
- Relay identity key = libp2p PeerId, so libp2p Noise authenticates it.
- Next on the same stack: Kademlia DHT, hole punching (DCUtR), circuit relay,
  gossipsub, and Iroh QUIC (`libp2p-iroh`) for internet links.
- Kept custom (no existing wheel): store-and-forward sync rules, sealed
  envelopes, anonymity, BLE beacon/dial rule.
