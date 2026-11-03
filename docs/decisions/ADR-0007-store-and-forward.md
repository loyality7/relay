# ADR-0007: Store-and-forward rules and sync

Status: accepted (2026-11-03). Implemented in `crates/relay_core/src/node.rs`.

Sync: after the Noise handshake, the two nodes alternate turns. A turn sends
every item the peer lacks (envelopes addressed to it, carrier copies,
receipts, refusals for the previous turn), then `Done`. An item counts as
handed over when the peer's next turn arrives. Sync ends after two empty
turns in a row (at most 16 turns).

Rules (defaults from plan §6.10):
- Blocked peers: sync refused. Strangers may deliver to us, never use us as a carrier.
- Carry only for contacts, only with "carry for contacts" on; quotas
  200 MiB per peer, 2 GiB total. Over quota → explicit `Refused`, sender retries elsewhere.
- Copies: an envelope goes to at most 2 carriers (plus the destination).
- Hop limit 3, decremented on each carrier hand-off; 0 = deliver only.
- Duplicates: persisted seen-set of envelope IDs until expiry.
- Receipts: signed by the destination; carriers delete on receipt; sender
  marks `delivered`. Receipts spread back the same way envelopes do.
- Expiry 7 days; ±1 day clock skew tolerated; `purge` removes expired data
  everywhere (run before each sync).
- Outgoing message states: queued → sent (handed to destination or carrier) → delivered / expired.
