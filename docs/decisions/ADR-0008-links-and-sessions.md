# ADR-0008: Nearby links, discovery, live sessions and link estimation

Status: accepted (2026-11-05). Code: `relay_core::discovery`, `node.rs`
(`sync_live`, `LinkEstimate`), `relay_ffi`, Android `BleLink.kt`.

## Split of responsibilities

- **The core decides; platform code only touches the radio.** Rust cannot
  reach Android's Bluetooth APIs, so `BleLink.kt` advertises the bytes the
  core gives it, reports the beacons it hears, and opens L2CAP channels on
  request. Discovery logic, dial decisions and contact handling live in Rust.
  Wi-Fi discovery is pure Rust.

## Links

- **BLE** finds peers and carries data over L2CAP CoC (Android 10+). No pairing.
  The advert must be *connectable*: a non-connectable advert uses an address
  nobody can dial.
- **Bluetooth Classic phone↔phone is not used.** Android hides its own MAC and
  limits discoverability (plan §4.9). Classic stays the phone↔PC link.
- **Wi-Fi / hotspot / LAN:** UDP beacons on port 47002 every 5 s, with a
  unicast reply so both sides learn each other. Android needs a MulticastLock.
- If a peer was heard on Wi-Fi in the last 15 s, BLE leaves it alone, so the
  session runs on the faster link.
- Only the **lower peer ID dials**. Two phones dialing each other at once would deadlock.
- The local loopback bridge must use `127.0.0.1` explicitly; Android's
  `getLoopbackAddress()` may return `::1`.

## Live sessions

- While a peer is in range the session stays open (`Node::sync_live`). It uses
  the same turns as one-shot sync. When idle, each turn waits up to 1 s or
  until a local send wakes it, so messages leave at once.
- A dead link is detected after 15 s of silence; a handshake must finish in 20 s.
  Any drop ends the session cleanly, and unconfirmed items stay queued for the next link.
- Syncs use a **second database connection** (WAL), so a long transfer never
  blocks sending or reading in the UI.
- One live peer at a time for now (ponytail; multiple sessions later).

## Link estimation (no fixed sizes)

- Media round size comes from a **BBR model** (Cardwell et al., ACM Queue
  2016, as in TCP BBR and QUIC):
  - Bottleneck bandwidth = windowed **max** of measured delivery rates (last 10 rounds).
  - Propagation delay = windowed **min** of measured round trips (last 10 rounds).
  - Round bytes = bandwidth × max(2 × RTT, 1 s target).
- It starts at 1 chunk and at most doubles per round until the filters fill.
- The only fixed number is a 64 MiB memory guard per round, which is not a speed limit.
- Phones don't let apps set Bluetooth or Wi-Fi transmit power, so measured
  throughput stands in for range.

## Reliability (unchanged guarantees, now also in live mode)

- Damage: Noise AEAD per message, plus BLAKE3 and AEAD per chunk. Corrupt data is never stored.
- Loss: an item counts as handed over only when the peer's next turn arrives,
  and as delivered only on a signed receipt. Anything else is re-sent.
- Duplicates: a persisted seen-set; a re-sent message shows once.

## Test-only shortcuts (to be replaced, see ADR-0009)

- Beacons carry stable IDs (a 4-byte prefix on BLE, the full bundle on Wi-Fi),
  so devices can be tracked.
- Nearby peers are auto-added as unverified contacts (trust on first use).
