//! Device identity (plan §6.1): an Ed25519 identity key (the peer ID) and an
//! X25519 encryption key, bound together by a signed "key bundle".

use ed25519_dalek::{Signature, Signer, SigningKey, VerifyingKey};
use rand_core::OsRng;
use x25519_dalek::{PublicKey, StaticSecret};

/// Peer ID = Ed25519 public key.
pub type PeerId = [u8; 32];

const BUNDLE_CONTEXT: &[u8] = b"relay-bundle-v1";
pub const BUNDLE_LEN: usize = 32 + 32 + 64;

/// Private keys of this installation. Never log or serialize outside secure storage.
pub struct Identity {
    signing: SigningKey,
    enc: StaticSecret,
}

impl Identity {
    pub fn generate() -> Self {
        Self {
            signing: SigningKey::generate(&mut OsRng),
            enc: StaticSecret::random_from_rng(OsRng),
        }
    }

    /// Restore from the 64 bytes produced by [`Identity::to_secret_bytes`].
    pub fn from_secret_bytes(b: &[u8; 64]) -> Self {
        let (s, e) = b.split_at(32);
        Self {
            signing: SigningKey::from_bytes(s.try_into().unwrap()),
            enc: StaticSecret::from(<[u8; 32]>::try_from(e).unwrap()),
        }
    }

    /// For platform secure storage only.
    pub fn to_secret_bytes(&self) -> [u8; 64] {
        let mut b = [0; 64];
        b[..32].copy_from_slice(&self.signing.to_bytes());
        b[32..].copy_from_slice(&self.enc.to_bytes());
        b
    }

    /// The same Ed25519 key as a libp2p keypair: libp2p's PeerId is this
    /// node's Relay peer ID, so libp2p's Noise authenticates it.
    pub fn libp2p_keypair(&self) -> libp2p::identity::Keypair {
        libp2p::identity::Keypair::ed25519_from_bytes(self.signing.to_bytes())
            .expect("32-byte Ed25519 secret is always valid")
    }

    pub fn peer_id(&self) -> PeerId {
        self.signing.verifying_key().to_bytes()
    }

    pub(crate) fn enc_secret(&self) -> [u8; 32] {
        self.enc.to_bytes()
    }

    pub(crate) fn sign(&self, msg: &[u8]) -> [u8; 64] {
        self.signing.sign(msg).to_bytes()
    }

    pub fn bundle(&self) -> Bundle {
        let id = self.peer_id();
        let enc = PublicKey::from(&self.enc).to_bytes();
        let sig = self.signing.sign(&signed_bytes(&id, &enc)).to_bytes();
        Bundle { id, enc, sig }
    }
}

/// Public key bundle: what contacts exchange (QR) and what the handshake proves.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Bundle {
    pub id: PeerId,
    pub enc: [u8; 32],
    sig: [u8; 64],
}

impl Bundle {
    pub fn to_bytes(&self) -> [u8; BUNDLE_LEN] {
        let mut b = [0; BUNDLE_LEN];
        b[..32].copy_from_slice(&self.id);
        b[32..64].copy_from_slice(&self.enc);
        b[64..].copy_from_slice(&self.sig);
        b
    }

    /// Parses and verifies the signature. Input is untrusted.
    pub fn from_bytes(b: &[u8]) -> Option<Self> {
        if b.len() != BUNDLE_LEN {
            return None;
        }
        let id: PeerId = b[..32].try_into().unwrap();
        let enc: [u8; 32] = b[32..64].try_into().unwrap();
        let sig: [u8; 64] = b[64..].try_into().unwrap();
        VerifyingKey::from_bytes(&id)
            .ok()?
            .verify_strict(&signed_bytes(&id, &enc), &Signature::from_bytes(&sig))
            .ok()?;
        Some(Self { id, enc, sig })
    }
}

/// Verifies an Ed25519 signature by `signer` (a peer ID). Inputs are untrusted.
pub(crate) fn verify(signer: &[u8], msg: &[u8], sig: &[u8]) -> bool {
    let (Ok(key), Ok(sig)) = (<[u8; 32]>::try_from(signer), <[u8; 64]>::try_from(sig)) else {
        return false;
    };
    VerifyingKey::from_bytes(&key)
        .and_then(|k| k.verify_strict(msg, &Signature::from_bytes(&sig)))
        .is_ok()
}

/// Lowercase hex, for contact strings and display.
pub fn to_hex(b: &[u8]) -> String {
    b.iter().map(|x| format!("{x:02x}")).collect()
}

pub fn from_hex(s: &str) -> Option<Vec<u8>> {
    let s = s.trim();
    if !s.len().is_multiple_of(2) || !s.is_ascii() {
        return None;
    }
    (0..s.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(&s[i..i + 2], 16).ok())
        .collect()
}

fn signed_bytes(id: &PeerId, enc: &[u8; 32]) -> Vec<u8> {
    [BUNDLE_CONTEXT, id, enc].concat()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn bundle_round_trip_and_restore() {
        let me = Identity::generate();
        let b = me.bundle();
        assert_eq!(Bundle::from_bytes(&b.to_bytes()), Some(b.clone()));
        let restored = Identity::from_secret_bytes(&me.to_secret_bytes());
        assert_eq!(restored.bundle(), b);
    }

    #[test]
    fn tampered_bundle_rejected() {
        let mut bytes = Identity::generate().bundle().to_bytes();
        bytes[40] ^= 1; // swap in a different encryption key
        assert!(Bundle::from_bytes(&bytes).is_none());
        assert!(Bundle::from_bytes(&bytes[..10]).is_none());
    }
}
