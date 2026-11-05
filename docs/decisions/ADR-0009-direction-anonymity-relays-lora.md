# ADR-0009: Direction — anonymous, relay-carried, worldwide (incl. LoRa)

Status: accepted (2026-11-05). Amends ADR-0001 (internet adapter) and plan §3
("anonymous routing" was out of V1 scope). Plan: `plan.md` §1.5.

## Goal

Anyone can send a message that hops across the world through many nodes:
phones, LoRa radios, open relays. **No node can read it, and nobody can tell
who talks to whom.** Being near each other is not the use case; reaching
people who are *not* nearby is. Nearby links matter as hops.

## Decisions

1. **Anonymity is a core requirement**, designed into the envelope now (before
   more is built on it), not added in V2.
2. **Long distance = open Nostr-style relays** that anyone can run and no one
   owns. Sealed envelopes ride on them as opaque events (in the spirit of
   NIP-17 gift wrap). This replaces direct internet dialing (Iroh) from ADR-0001.
3. **LoRa mesh is a target link:** many people's radios relay each other's
   envelopes, with no internet. Phone ↔ board over BLE. Text and signalling
   only, never media.

## Envelope requirements (next ADR implements them)

- No recipient ID in clear. The recipient finds its envelopes by rotating tag
  or trial decryption.
- A throwaway sender key per envelope, so relays can't link messages.
- Padding to fixed size buckets, with the smallest bucket small enough for one
  LoRa packet (~200 B).
- Connectionless: self-contained, no handshake per hop (needed for LoRa and relays).
- Strangers may carry, with quotas, so the path doesn't reveal the social graph.
- Onion layers and reaching relays through other nodes or Tor, so no relay sees the sender's IP.
- Rotating discovery beacons (BLE and Wi-Fi), never a stable ID.

## Learned from reference apps (inspire/)

- **Meshtastic:** flood with hop limit, a random rebroadcast delay, and silence
  if a neighbour already relayed; explicit delivered/failed states with bounded
  retries. *Avoid:* clear from/to headers, a shared PSK.
- **bitchat:** padding buckets; neighbours swap compact summaries (GCS) to
  repair losses. *Avoid:* clear sender/recipient IDs, a memory-only 12 h store.
- **Briar:** rotating per-contact tags derived per time period (no identity on
  the wire, forward secrecy offline); one sync protocol on every link.
  *Avoid:* contact-only routing.

## Honest limits

- A global observer can still correlate timing unless messages are delayed or
  mixed. More anonymity costs latency.
- Live delivery with no internet at all is limited by radio range (BLE ~30 m,
  LoRa a few km per hop). Beyond that, messages move when carriers move.
