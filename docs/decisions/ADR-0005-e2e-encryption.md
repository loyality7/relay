# ADR-0005: End-to-end encryption

Status: accepted for V1 (2026-11-03). Needs external review before any
public security claim.

- Identity: Ed25519 key (= peer ID) + X25519 key, bound by an Ed25519
  signature over `"relay-bundle-v1" || id || x25519` (the bundle, 128 bytes).
- Messages: sign-then-encrypt. The sender signs
  `"relay-msg-sig-v1" || encoded Message`; the Message names sender and
  recipient. The `Signed` blob is sealed with HPKE base mode,
  DHKEM(X25519, HKDF-SHA256) / HKDF-SHA256 / ChaCha20-Poly1305
  (`hpke` crate), info `"relay-msg-v1"`, AAD = envelope header
  (version, id, app_id, destination, expires_at). `hop_limit` is excluded
  because carriers decrement it.
- Receipts: the destination signs
  `"relay-receipt-v1" || envelope_id || destination || expires_at`. Anyone can
  verify, so carriers delete their copy; a node stores receipts only for
  envelopes it has seen.
- Carriers see: destination, size, expiry, hop limit, timing. Not the sender,
  content type or body.
- No forward secrecy in V1 (static recipient key). Mitigation: key rotation
  (V1.1), Double Ratchet / MLS for online sessions (V2).
