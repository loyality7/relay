# ADR-0008: Nearby links, discovery and live sessions

Status: accepted (2026-11-05), revised 2026-11-06 for libp2p (ADR-0001 rev 2).
Code: `relay_core::net`, `relay_core::discovery`, `node.rs` (`sync_live`),
`relay_ffi::api::node` (`supervise`), Android `BleLink.kt`, `bt_windows.rs`.

## Split of responsibilities

- **The core decides; platform code only touches the radio.** Rust cannot
  reach Android's Bluetooth APIs, so `BleLink.kt` advertises the bytes the
  core gives it, reports the beacons it hears, and opens L2CAP channels on
  request. Discovery logic, dial decisions and contact handling live in Rust.
- Transport, encryption and multiplexing are libp2p (TCP + Noise + Yamux,
  mDNS, ping, libp2p-stream on `/relay/sync/1`). Our own session, frame and
  UDP-beacon code was removed.

## Links

- **Wi-Fi / hotspot / LAN:** libp2p mDNS. Android needs a MulticastLock held
  in a field (a local one is garbage-collected and mDNS silently dies).
- **BLE** finds peers (6-byte beacon: L2CAP PSM + 4-byte ID prefix) and
  carries data over L2CAP CoC (Android 10+). No pairing. The advert must be
  *connectable*: a non-connectable advert uses an address nobody can dial.
- **Bluetooth bridge:** BLE L2CAP / RFCOMM (Android) and RFCOMM (Windows) are
  piped to loopback TCP; libp2p dials `/ip4/127.0.0.1/tcp/<port>`. Use
  `127.0.0.1` explicitly; Android's `getLoopbackAddress()` may return `::1`.
  `net::is_bridge(addr)` = loopback = Bluetooth.
- **Bluetooth Classic phone↔phone is not used** (Android hides its MAC,
  limits discoverability, plan §4.9). Classic stays the phone↔PC link.
- Only the **lower peer ID dials** over BLE; no BLE dial if already connected.

## Link choice and handover

- **Wi-Fi preferred per peer.** A new non-loopback connection closes the
  loopback (Bluetooth) connections to that peer and re-emits Connected.
- **Dead links:** libp2p ping (5 s interval, 10 s timeout) closes a link that
  went away (Wi-Fi off), so Bluetooth takes over.
- mDNS peers are redialed every 10 s with exponential backoff to 5 min, so a
  peer reachable only over Bluetooth is upgraded when Wi-Fi returns.
- Each hop uses its own best link; multi-hop routes mix links freely.
- Verified on two phones 2026-11-06: Wi-Fi → Redmi Wi-Fi off → Bluetooth in
  ~15 s → Wi-Fi back → session returns to Wi-Fi.

## Live sessions

- While a peer is connected the session stays open (`Node::sync_live`), same
  turns as one-shot sync. When idle, each turn waits up to 1 s or until a
  local send wakes it, so messages leave at once.
- Dead after 15 s of silence; I/O errors end the session cleanly, and
  unconfirmed items stay queued for the next link.
- **Supervisor** (`supervise(peer)`): one thread per peer keeps a session
  running while connected on any link; retries 1 s after an open failure,
  3 s after a session ends (covers Bluetooth ↔ Wi-Fi handover).
- One session per peer; many peers at once. Each session opens its own
  database connection (WAL), so transfers never block the UI.

## Media transfer (no fixed sizes)

- Receiver sends one Want for everything missing; sender streams the chunks
  back-to-back from disk (flat memory).
- Speed comes from the links' own flow control (TCP, L2CAP credits, Yamux).
  The earlier BBR estimator was removed. Only safety limits are fixed.
- "Delivered" for media = whole object verified: the receipt is held until
  the object completes.

## Reliability

- Damage: Noise AEAD per stream, plus BLAKE3 and AEAD per chunk. Corrupt data is never stored.
- Loss: an item counts as handed over only when the peer's next turn arrives,
  and as delivered only on a signed receipt. Anything else is re-sent.
- Duplicates: a persisted seen-set; a re-sent message shows once.

## Test-only shortcuts (to be replaced, see ADR-0009)

- BLE beacons carry a stable 4-byte ID prefix; mDNS announces the PeerId.
  Devices can be tracked.
- Nearby peers are auto-added as unverified contacts (trust on first use).
