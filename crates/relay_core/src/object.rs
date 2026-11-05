//! Encrypted chunked objects: photos, videos, any file (plan §4.6, §6.5).
//!
//! A file is split into [`CHUNK`]-byte pieces, each sealed with a random
//! per-object XChaCha20-Poly1305 key. The nonce encodes (stream, index) and
//! the AAD marks the last chunk, so chunks can't be reordered, swapped between
//! objects or truncated. A chunk's ID is BLAKE3 of its ciphertext: anyone can
//! verify a chunk without the key, so untrusted peers can store and serve
//! chunks (Phase 4) without reading them. The list of data chunk IDs (the
//! index) is itself encrypted and chunked, keeping the manifest small.
//! No convergent encryption: equal files give unrelated chunks.

use std::io::{Read, Write};

use chacha20poly1305::aead::{Aead, KeyInit, Payload};
use chacha20poly1305::{XChaCha20Poly1305, XNonce};
use rand_core::{OsRng, RngCore};

use crate::Error;
use crate::wire::Manifest;

/// Plaintext bytes per chunk. Small enough for one session message and for
/// cheap resume over BLE; ~0.01% AEAD overhead.
#[cfg(not(test))]
pub const CHUNK: usize = 128 * 1024;
/// Unit tests use tiny chunks so multi-chunk indexes stay cheap to build.
#[cfg(test)]
pub const CHUNK: usize = 1024;
/// Largest object accepted (plan §6.10).
pub const MAX_SIZE: u64 = 2 << 30;
pub type ChunkId = [u8; 32];

const DATA: u8 = 0;
const INDEX: u8 = 1;

pub fn chunk_id(ciphertext: &[u8]) -> ChunkId {
    *blake3::hash(ciphertext).as_bytes()
}

/// Chunks needed for `len` bytes (an empty file is one empty chunk).
fn count(len: u64) -> u64 {
    len.div_ceil(CHUNK as u64).max(1)
}

struct Cipher {
    aead: XChaCha20Poly1305,
    object_id: [u8; 16],
}

impl Cipher {
    fn new(key: &[u8], object_id: &[u8]) -> Result<Self, Error> {
        let key: [u8; 32] = key
            .try_into()
            .map_err(|_| Error::Invalid("bad object key"))?;
        let object_id = object_id
            .try_into()
            .map_err(|_| Error::Invalid("bad object id"))?;
        Ok(Self {
            aead: XChaCha20Poly1305::new(&key.into()),
            object_id,
        })
    }

    fn nonce(&self, stream: u8, i: u64) -> XNonce {
        let mut n = [0u8; 24];
        n[..16].copy_from_slice(&self.object_id);
        n[16] = stream;
        n[17..25 - 1].copy_from_slice(&i.to_be_bytes()[1..]); // 7 bytes: up to 2^56 chunks
        *XNonce::from_slice(&n)
    }

    fn seal(&self, stream: u8, i: u64, last: bool, plain: &[u8]) -> Vec<u8> {
        self.aead
            .encrypt(
                &self.nonce(stream, i),
                Payload {
                    msg: plain,
                    aad: &[last as u8],
                },
            )
            .expect("XChaCha20-Poly1305 encryption cannot fail for in-memory buffers")
    }

    fn open(&self, stream: u8, i: u64, last: bool, ct: &[u8]) -> Result<Vec<u8>, Error> {
        self.aead
            .decrypt(
                &self.nonce(stream, i),
                Payload {
                    msg: ct,
                    aad: &[last as u8],
                },
            )
            .map_err(|_| Error::Invalid("chunk does not decrypt"))
    }
}

/// Encrypts everything `src` yields (exactly `size` bytes). Every chunk,
/// data and index, is handed to `put(id, ciphertext)`. Returns the manifest.
pub fn encrypt(
    mut src: impl Read,
    size: u64,
    name: &str,
    mime: &str,
    mut put: impl FnMut(&ChunkId, &[u8]) -> Result<(), Error>,
) -> Result<Manifest, Error> {
    if size > MAX_SIZE {
        return Err(Error::Invalid("file too large"));
    }
    let mut key = [0u8; 32];
    let mut object_id = [0u8; 16];
    OsRng.fill_bytes(&mut key);
    OsRng.fill_bytes(&mut object_id);
    let c = Cipher::new(&key, &object_id)?;

    let n = count(size);
    let mut hasher = blake3::Hasher::new();
    let mut ids = Vec::with_capacity(n as usize * 32);
    let mut buf = vec![0u8; CHUNK];
    let mut left = size;
    for i in 0..n {
        let len = left.min(CHUNK as u64) as usize;
        src.read_exact(&mut buf[..len])?;
        left -= len as u64;
        hasher.update(&buf[..len]);
        let ct = c.seal(DATA, i, i + 1 == n, &buf[..len]);
        let id = chunk_id(&ct);
        put(&id, &ct)?;
        ids.extend_from_slice(&id);
    }

    let mut index = Vec::new();
    let pieces: Vec<&[u8]> = ids.chunks(CHUNK).collect();
    for (i, piece) in pieces.iter().enumerate() {
        let ct = c.seal(INDEX, i as u64, i + 1 == pieces.len(), piece);
        let id = chunk_id(&ct);
        put(&id, &ct)?;
        index.push(id.to_vec());
    }
    Ok(Manifest {
        object_id: object_id.to_vec(),
        name: name.into(),
        mime: mime.into(),
        size,
        chunk_size: CHUNK as u32,
        key: key.to_vec(),
        index,
        hash: hasher.finalize().as_bytes().to_vec(),
    })
}

/// Checks a received manifest (from an authenticated sender, still untrusted input).
pub fn validate(m: &Manifest) -> Result<(), Error> {
    let index_len = count(m.size) * 32;
    let ok = m.object_id.len() == 16
        && m.key.len() == 32
        && m.hash.len() == 32
        && m.chunk_size as usize == CHUNK
        && m.size <= MAX_SIZE
        && m.index.len() as u64 == count(index_len)
        && m.index.iter().all(|id| id.len() == 32);
    ok.then_some(()).ok_or(Error::Invalid("bad manifest"))
}

/// Chunk source: returns the ciphertext for an ID if we hold it.
pub trait Chunks {
    fn get(&self, id: &[u8]) -> Result<Option<Vec<u8>>, Error>;
}

/// Data chunk IDs, or `Err(missing index IDs)` if index chunks are missing.
/// A held chunk whose hash doesn't match its ID is treated as missing.
pub fn data_ids(
    m: &Manifest,
    have: &impl Chunks,
) -> Result<Result<Vec<ChunkId>, Vec<ChunkId>>, Error> {
    let c = Cipher::new(&m.key, &m.object_id)?;
    let mut index = Vec::new();
    let mut missing = Vec::new();
    for (i, id) in m.index.iter().enumerate() {
        match have.get(id)?.filter(|ct| chunk_id(ct)[..] == id[..]) {
            Some(ct) if missing.is_empty() => {
                index.extend(c.open(INDEX, i as u64, i + 1 == m.index.len(), &ct)?)
            }
            Some(_) => {}
            None => missing.push(id[..].try_into().unwrap()),
        }
    }
    if !missing.is_empty() {
        return Ok(Err(missing));
    }
    if index.len() as u64 != count(m.size) * 32 {
        return Err(Error::Invalid("index length mismatch"));
    }
    Ok(Ok(index
        .chunks(32)
        .map(|id| id.try_into().unwrap())
        .collect()))
}

/// Decrypts the whole object into `out`, verifying every chunk and the final
/// hash. Fails without partial success guarantees: write to a temp file and
/// rename on Ok.
pub fn export(m: &Manifest, have: &impl Chunks, mut out: impl Write) -> Result<(), Error> {
    let ids = data_ids(m, have)?.map_err(|_| Error::Invalid("object incomplete"))?;
    let c = Cipher::new(&m.key, &m.object_id)?;
    let mut hasher = blake3::Hasher::new();
    let mut left = m.size;
    for (i, id) in ids.iter().enumerate() {
        let ct = have
            .get(id)?
            .filter(|ct| chunk_id(ct) == *id)
            .ok_or(Error::Invalid("object incomplete"))?;
        let plain = c.open(DATA, i as u64, i + 1 == ids.len(), &ct)?;
        if plain.len() as u64 != left.min(CHUNK as u64) {
            return Err(Error::Invalid("chunk has wrong length"));
        }
        left -= plain.len() as u64;
        hasher.update(&plain);
        out.write_all(&plain)?;
    }
    if hasher.finalize().as_bytes()[..] != m.hash[..] {
        return Err(Error::Invalid("object hash mismatch"));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;

    struct Mem(HashMap<Vec<u8>, Vec<u8>>);
    impl Chunks for Mem {
        fn get(&self, id: &[u8]) -> Result<Option<Vec<u8>>, Error> {
            Ok(self.0.get(id).cloned())
        }
    }

    fn make(size: usize) -> (Vec<u8>, Manifest, Mem) {
        let data: Vec<u8> = (0..size).map(|i| (i * 7 + i / 991) as u8).collect();
        let mut mem = Mem(HashMap::new());
        let m = encrypt(&data[..], size as u64, "f", "x/y", |id, ct| {
            mem.0.insert(id.to_vec(), ct.to_vec());
            Ok(())
        })
        .unwrap();
        (data, m, mem)
    }

    #[test]
    fn round_trip_sizes() {
        for size in [0, 1, CHUNK - 1, CHUNK, CHUNK + 1, 3 * CHUNK + 5] {
            let (data, m, mem) = make(size);
            validate(&m).unwrap();
            let mut out = Vec::new();
            export(&m, &mem, &mut out).unwrap();
            assert_eq!(out, data, "size {size}");
        }
    }

    #[test]
    fn index_spans_several_chunks() {
        // > CHUNK/32 data chunks needs a 2-chunk index; use small fake storage.
        let size = (CHUNK / 32 + 3) * CHUNK;
        let (data, m, mem) = make(size);
        assert_eq!(m.index.len(), 2);
        let mut out = Vec::new();
        export(&m, &mem, &mut out).unwrap();
        assert!(out == data);
    }

    #[test]
    fn missing_corrupt_and_swapped_chunks_are_caught() {
        let (_, m, mut mem) = make(3 * CHUNK);
        let ids = data_ids(&m, &mem).unwrap().unwrap();

        // Missing index chunk: reported, not an error.
        let saved = mem.0.remove(&m.index[0]).unwrap();
        assert_eq!(data_ids(&m, &mem).unwrap().unwrap_err().len(), 1);
        mem.0.insert(m.index[0].clone(), saved);

        // Corrupted data chunk: hash mismatch, export refuses.
        let good = mem.0[&ids[1][..]].clone();
        let mut bad = good.clone();
        bad[0] ^= 1;
        mem.0.insert(ids[1].to_vec(), bad);
        assert!(export(&m, &mem, Vec::new()).is_err());

        // Valid chunk from another position (swap): AEAD nonce rejects it.
        mem.0.insert(ids[1].to_vec(), mem.0[&ids[2][..]].clone());
        assert!(export(&m, &mem, Vec::new()).is_err());
        mem.0.insert(ids[1].to_vec(), good);
        export(&m, &mem, Vec::new()).unwrap();
    }

    #[test]
    fn same_file_twice_gives_unrelated_chunks() {
        let (_, a, _) = make(1000);
        let (_, b, _) = make(1000);
        assert_ne!(a.index, b.index);
        assert_ne!(a.key, b.key);
    }
}
