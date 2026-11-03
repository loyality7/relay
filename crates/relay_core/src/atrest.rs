//! Encryption of message bodies at rest (plan §4.5).
//!
//! The storage key is derived from the identity secret with HKDF-SHA256, so
//! platform secure storage (Keystore / DPAPI) holds a single secret. Each body
//! is sealed with XChaCha20-Poly1305 under a random 24-byte nonce; the
//! message ID is associated data, so bodies can't be swapped between rows.

use chacha20poly1305::aead::{Aead, KeyInit, Payload};
use chacha20poly1305::{XChaCha20Poly1305, XNonce};
use hkdf::Hkdf;
use rand_core::{OsRng, RngCore};
use sha2::Sha256;

use crate::Error;
use crate::identity::Identity;

const NONCE: usize = 24;

pub struct StorageKey(XChaCha20Poly1305);

impl StorageKey {
    pub fn derive(me: &Identity) -> Self {
        let mut key = [0u8; 32];
        Hkdf::<Sha256>::new(None, &me.to_secret_bytes())
            .expand(b"relay-storage-v1", &mut key)
            .expect("32 bytes is a valid HKDF output length");
        Self(XChaCha20Poly1305::new(&key.into()))
    }

    pub fn seal(&self, id: &[u8], plain: &[u8]) -> Vec<u8> {
        let mut nonce = [0u8; NONCE];
        OsRng.fill_bytes(&mut nonce);
        let ct = self
            .0
            .encrypt(
                XNonce::from_slice(&nonce),
                Payload {
                    msg: plain,
                    aad: id,
                },
            )
            .expect("XChaCha20-Poly1305 encryption cannot fail for in-memory buffers");
        [&nonce[..], &ct].concat()
    }

    pub fn open(&self, id: &[u8], blob: &[u8]) -> Result<Vec<u8>, Error> {
        if blob.len() < NONCE {
            return Err(Error::Invalid("stored body truncated"));
        }
        let (nonce, ct) = blob.split_at(NONCE);
        self.0
            .decrypt(XNonce::from_slice(nonce), Payload { msg: ct, aad: id })
            .map_err(|_| Error::Invalid("stored body corrupt or wrong key"))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn round_trip_and_binding() {
        let me = Identity::generate();
        let k = StorageKey::derive(&me);
        let blob = k.seal(b"id1", b"hello");
        assert_eq!(k.open(b"id1", &blob).unwrap(), b"hello");
        assert!(k.open(b"id2", &blob).is_err()); // moved to another row
        assert!(
            StorageKey::derive(&Identity::generate())
                .open(b"id1", &blob)
                .is_err()
        );
        // Same identity restored from secure storage derives the same key.
        let again = StorageKey::derive(&Identity::from_secret_bytes(&me.to_secret_bytes()));
        assert_eq!(again.open(b"id1", &blob).unwrap(), b"hello");
    }
}
