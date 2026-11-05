# ADR-0006: Encrypted objects and chunk addressing

Status: accepted (2026-11-05). Implemented in `crates/relay_core/src/object.rs`, sync in `node.rs`.

## Decision

- A file (photo, video, anything) becomes an **object**: 128 KiB plaintext
  chunks, each sealed with XChaCha20-Poly1305 under a **random per-object key**.
- Nonce = object ID (16 B) ‖ stream (data/index) ‖ chunk index; AAD marks the
  last chunk. Reordering, swapping chunks between objects and truncation all
  fail decryption.
- **Chunk ID = BLAKE3(ciphertext).** Anyone can verify a chunk without the
  key, so untrusted peers can store and serve chunks (Phase 4) without reading them.
- The list of data chunk IDs (the **index**) is itself encrypted and chunked,
  so the manifest stays under 1 KB for any size up to 2 GiB.
- The **manifest** (object ID, name, MIME type, size, key, index IDs, BLAKE3 of
  the plaintext) rides inside the normal sealed `Message` (field `object`).
  Only the recipient ever sees the key.
- No convergent encryption: the same file sent twice gives unrelated chunks.

## Transfer

- Sync gains `Want{ids}` and `Chunk{id, data}`. The recipient asks for chunks
  it lacks. It accepts only chunks it asked for and drops any whose hash
  doesn't match. Each verified chunk is stored at once.
- **Resume** is automatic: after a cut, the next session asks only for what is missing.
- Export decrypts chunk by chunk, checks every chunk and the whole-file hash,
  writes to a temp file and renames it on success.
- Round size is set by the link estimator (ADR-0008), not a fixed number.

## Why 128 KiB (plan said 1 MiB)

One chunk fits in one session message (256 KiB). A lost chunk costs about 1 s
over BLE instead of about 10 s. AEAD overhead is about 0.01%.

## Consequences

- Received chunks are kept until the user deletes them; sender chunks expire with the message TTL.
- Chunk IDs link the chunks of one object to each other (not to people). Revisit with the anonymous envelope.
- No free-disk pre-check yet. Inserts fail cleanly when the disk is full.
