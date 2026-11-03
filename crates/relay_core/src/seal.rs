//! End-to-end encryption (plan §6.4): sign-then-encrypt.
//!
//! The sender signs the inner `Message` (which names the recipient) with
//! Ed25519, then seals it to the recipient's X25519 key with HPKE base mode,
//! DHKEM(X25519, HKDF-SHA256) / HKDF-SHA256 / ChaCha20-Poly1305. The envelope
//! header is the HPKE associated data. Carriers see only the envelope header.
//! No forward secrecy in V1 (documented limitation).

use hpke::aead::ChaCha20Poly1305;
use hpke::kdf::HkdfSha256;
use hpke::kem::X25519HkdfSha256;
use hpke::{Deserializable, Kem, OpModeR, OpModeS, Serializable};
use prost::Message as _;
use rand_core::{OsRng, RngCore};

use crate::Error;
use crate::identity::{Bundle, Identity, verify};
use crate::wire::{Envelope, Message, PROTOCOL_VERSION, Receipt, Signed};

type K = X25519HkdfSha256;
const INFO: &[u8] = b"relay-msg-v1";
const MSG_CONTEXT: &[u8] = b"relay-msg-sig-v1";
const RECEIPT_CONTEXT: &[u8] = b"relay-receipt-v1";

pub fn random_id() -> Vec<u8> {
    let mut id = vec![0; 16];
    OsRng.fill_bytes(&mut id);
    id
}

/// Seals `msg` (sender/recipient are filled in here) into a new envelope.
pub fn seal(
    me: &Identity,
    to: &Bundle,
    mut msg: Message,
    expires_at: u64,
    hop_limit: u32,
) -> Result<Envelope, Error> {
    msg.version = PROTOCOL_VERSION;
    msg.sender = me.peer_id().to_vec();
    msg.recipient = to.id.to_vec();
    let message = msg.encode_to_vec();
    let signature = me.sign(&[MSG_CONTEXT, &message].concat()).to_vec();
    let plain = Signed { message, signature }.encode_to_vec();

    let mut env = Envelope {
        version: PROTOCOL_VERSION,
        id: random_id(),
        app_id: msg.app_id,
        destination: to.id.to_vec(),
        expires_at,
        hop_limit,
        ..Default::default()
    };
    let pk = <K as Kem>::PublicKey::from_bytes(&to.enc).map_err(|_| Error::Invalid("bad key"))?;
    let (enc, ct) = hpke::single_shot_seal::<ChaCha20Poly1305, HkdfSha256, K, _>(
        &OpModeS::Base,
        &pk,
        INFO,
        &plain,
        &env.aad(),
        &mut OsRng,
    )
    .map_err(|_| Error::Invalid("seal failed"))?;
    env.enc = enc.to_bytes().to_vec();
    env.ciphertext = ct;
    Ok(env)
}

/// Opens an envelope addressed to `me` and verifies the sender's signature.
/// The returned `Message.sender` is authenticated.
pub fn open(me: &Identity, env: &Envelope) -> Result<Message, Error> {
    if env.destination != me.peer_id() {
        return Err(Error::Invalid("not addressed to us"));
    }
    let sk = <K as Kem>::PrivateKey::from_bytes(&me.enc_secret())
        .map_err(|_| Error::Invalid("bad key"))?;
    let enc =
        <K as Kem>::EncappedKey::from_bytes(&env.enc).map_err(|_| Error::Invalid("bad enc"))?;
    let plain = hpke::single_shot_open::<ChaCha20Poly1305, HkdfSha256, K>(
        &OpModeR::Base,
        &sk,
        &enc,
        INFO,
        &env.ciphertext,
        &env.aad(),
    )
    .map_err(|_| Error::Invalid("decryption failed"))?;
    let signed = Signed::decode(&plain[..])?;
    let msg = Message::decode(&signed.message[..])?;
    if !verify(
        &msg.sender,
        &[MSG_CONTEXT, &signed.message].concat(),
        &signed.signature,
    ) {
        return Err(Error::Invalid("bad signature"));
    }
    if msg.recipient != me.peer_id() || msg.app_id != env.app_id {
        return Err(Error::Invalid("message does not match envelope"));
    }
    if msg.version != PROTOCOL_VERSION {
        return Err(Error::Invalid("unsupported message version"));
    }
    Ok(msg)
}

fn receipt_bytes(r: &Receipt) -> Vec<u8> {
    [
        RECEIPT_CONTEXT,
        &r.envelope_id,
        &r.destination,
        &r.expires_at.to_be_bytes(),
    ]
    .concat()
}

/// Receipt for an envelope we (its destination) received.
pub fn receipt(me: &Identity, env: &Envelope) -> Receipt {
    let mut r = Receipt {
        envelope_id: env.id.clone(),
        destination: me.peer_id().to_vec(),
        expires_at: env.expires_at,
        signature: vec![],
    };
    r.signature = me.sign(&receipt_bytes(&r)).to_vec();
    r
}

pub fn receipt_valid(r: &Receipt) -> bool {
    verify(&r.destination, &receipt_bytes(r), &r.signature)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn text(body: &str) -> Message {
        Message {
            id: random_id(),
            app_id: 1,
            body: body.into(),
            ..Default::default()
        }
    }

    #[test]
    fn round_trip_and_carrier_cannot_open() {
        let (a, b, c) = (
            Identity::generate(),
            Identity::generate(),
            Identity::generate(),
        );
        let env = seal(&a, &c.bundle(), text("hi C"), 100, 3).unwrap();
        let m = open(&c, &env).unwrap();
        assert_eq!(m.body, b"hi C");
        assert_eq!(m.sender, a.peer_id());
        assert!(open(&b, &env).is_err());
        // B pretends to be the destination: still cannot decrypt.
        let mut forged = env.clone();
        forged.destination = b.peer_id().to_vec();
        assert!(open(&b, &forged).is_err());
        // Sender ID does not appear in the carrier-visible envelope bytes.
        let bytes = env.encode_to_vec();
        assert!(!bytes.windows(32).any(|w| w == a.peer_id()));
    }

    #[test]
    fn tampering_is_detected() {
        let (a, c) = (Identity::generate(), Identity::generate());
        let env = seal(&a, &c.bundle(), text("x"), 100, 3).unwrap();
        let mut e = env.clone();
        e.expires_at += 1; // header is AAD
        assert!(open(&c, &e).is_err());
        let mut e = env.clone();
        *e.ciphertext.last_mut().unwrap() ^= 1;
        assert!(open(&c, &e).is_err());
        let mut e = env.clone();
        e.hop_limit = 0; // carriers may change this
        assert!(open(&c, &e).is_ok());
    }

    #[test]
    fn receipts_verify_and_reject_forgery() {
        let (a, c, m) = (
            Identity::generate(),
            Identity::generate(),
            Identity::generate(),
        );
        let env = seal(&a, &c.bundle(), text("x"), 100, 3).unwrap();
        let r = receipt(&c, &env);
        assert!(receipt_valid(&r));
        let mut forged = receipt(&m, &env);
        forged.destination = c.peer_id().to_vec();
        assert!(!receipt_valid(&forged));
    }
}
