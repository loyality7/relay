# Threat model (draft, V1)

## Assets
Message and media plaintext; identity private keys; contact lists; who talks to whom.

## Adversaries
- Carriers and relays: honest-but-curious or malicious peers holding our envelopes.
- Nearby radio observers (BLE/Bluetooth/Wi-Fi sniffing).
- Network attackers on any link (tamper, replay, MITM).
- Malicious contacts or strangers flooding data.
- Theft of an unlocked device.

## Protections in V1
- Links: Noise XX session with identity-bound static keys; tampering and MITM fail the handshake.
- Content: HPKE sealed to recipient, signed by sender; carriers cannot read or forge.
- Sender ID hidden inside ciphertext; carriers see only the envelope header.
- Floods: contacts-only carrying, quotas, per-turn item cap, receipts only for known envelopes, expiry.
- No OS pairing; security never depends on the radio layer.
- Media: per-object random key; chunks verified by BLAKE3 + AEAD; manifest (key) only inside the sealed message (ADR-0006).

## Known gaps (accepted for V1, documented)
- **First contact is trust-on-first-use (2026-11-05, test mode):** nearby phones are auto-added; an active attacker in radio range during the first meeting could impersonate a contact. Fix: safety number / QR verification + identity-changed warning (next).
- **Discovery beacons are trackable (test mode):** BLE beacon carries a 4-byte peer ID prefix, Wi-Fi beacon the full bundle. Fix: rotating tokens (ADR-0009).
- Goal now includes untraceability (ADR-0009); until the anonymous envelope lands, carriers see destination ID, size and timing.
- Metadata visible to carriers/observers: destination ID, size, timing, hand-off patterns.
- No forward secrecy: a stolen X25519 key decrypts captured past messages.
- Strangers can send messages directly to us (inbox spam); no rate limit yet.
- (fixed 2026-11-04) Message bodies are encrypted at rest; key derived from the identity in secure storage.
- The CLI keeps its identity key in a plain file (`identity.key`); apps must use Keystore / DPAPI.
- BLE advert privacy (rotating codes, §6.8) not implemented yet.
- No independent security review yet.
