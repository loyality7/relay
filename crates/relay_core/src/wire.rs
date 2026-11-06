//! Protobuf wire types (plan §6.2, §6.3, §6.9). Hand-written prost structs, so
//! no `protoc` is needed at build time. Field numbers are the wire contract:
//! never reuse or renumber them.

use prost::Message as _;

pub const PROTOCOL_VERSION: u32 = 1;

/// One per session message: what peers exchange during sync.
#[derive(Clone, PartialEq, prost::Message)]
pub struct Wire {
    #[prost(uint32, tag = "1")]
    pub version: u32,
    #[prost(oneof = "Kind", tags = "2, 3, 4, 5, 6, 7")]
    pub kind: Option<Kind>,
}

#[derive(Clone, PartialEq, prost::Oneof)]
pub enum Kind {
    #[prost(message, tag = "2")]
    Envelope(Envelope),
    #[prost(message, tag = "3")]
    Receipt(Receipt),
    #[prost(message, tag = "4")]
    Refused(Refused),
    /// End of this side's turn.
    #[prost(bool, tag = "5")]
    Done(bool),
    /// Ask the peer for encrypted chunks by ID (resume = ask only for what's missing).
    #[prost(message, tag = "6")]
    Want(Want),
    #[prost(message, tag = "7")]
    Chunk(Chunk),
}

#[derive(Clone, PartialEq, prost::Message)]
pub struct Want {
    #[prost(bytes = "vec", repeated, tag = "1")]
    pub ids: Vec<Vec<u8>>,
}

/// One encrypted object chunk. `id` = BLAKE3(data), checked on receipt.
#[derive(Clone, PartialEq, prost::Message)]
pub struct Chunk {
    #[prost(bytes = "vec", tag = "1")]
    pub id: Vec<u8>,
    #[prost(bytes = "vec", tag = "2")]
    pub data: Vec<u8>,
}

/// Encrypted object (photo, video, any file), sent inside a sealed `Message`,
/// so only the recipient sees the key (plan §6.5). Chunks travel separately,
/// addressed by BLAKE3 of their ciphertext; the list of chunk IDs is itself
/// encrypted and chunked (the "index"), so the manifest stays small.
#[derive(Clone, PartialEq, prost::Message)]
pub struct Manifest {
    #[prost(bytes = "vec", tag = "1")]
    pub object_id: Vec<u8>,
    #[prost(string, tag = "2")]
    pub name: String,
    #[prost(string, tag = "3")]
    pub mime: String,
    #[prost(uint64, tag = "4")]
    pub size: u64,
    #[prost(uint32, tag = "5")]
    pub chunk_size: u32,
    /// Per-object XChaCha20-Poly1305 key. Never leaves the sealed message.
    #[prost(bytes = "vec", tag = "6")]
    pub key: Vec<u8>,
    /// Chunk IDs of the encrypted index (the list of data chunk IDs).
    #[prost(bytes = "vec", repeated, tag = "7")]
    pub index: Vec<Vec<u8>>,
    /// BLAKE3 of the whole plaintext: final integrity check.
    #[prost(bytes = "vec", tag = "8")]
    pub hash: Vec<u8>,
}

/// Network layer: the only thing carriers see (§6.3). Sender is inside `ciphertext`.
#[derive(Clone, PartialEq, prost::Message)]
pub struct Envelope {
    #[prost(uint32, tag = "1")]
    pub version: u32,
    #[prost(bytes = "vec", tag = "2")]
    pub id: Vec<u8>,
    #[prost(uint32, tag = "3")]
    pub app_id: u32,
    #[prost(bytes = "vec", tag = "4")]
    pub destination: Vec<u8>,
    /// Unix seconds, sender's clock.
    #[prost(uint64, tag = "5")]
    pub expires_at: u64,
    /// Hand-offs left; not covered by HPKE AAD because carriers decrement it.
    #[prost(uint32, tag = "6")]
    pub hop_limit: u32,
    /// HPKE encapsulated key.
    #[prost(bytes = "vec", tag = "7")]
    pub enc: Vec<u8>,
    #[prost(bytes = "vec", tag = "8")]
    pub ciphertext: Vec<u8>,
    /// IDs (BLAKE3 of ciphertext) of the attached object's chunks, so a
    /// carrier can fetch and hold them. Reveals only the chunk count (= size
    /// class), never content. Not in the AAD: a tampered list only makes a
    /// carrier fetch chunks the recipient will not ask for.
    #[prost(bytes = "vec", repeated, tag = "9")]
    pub chunks: Vec<Vec<u8>>,
}

impl Envelope {
    /// Header bytes bound into HPKE as associated data.
    pub fn aad(&self) -> Vec<u8> {
        Header {
            version: self.version,
            id: self.id.clone(),
            app_id: self.app_id,
            destination: self.destination.clone(),
            expires_at: self.expires_at,
        }
        .encode_to_vec()
    }
}

#[derive(Clone, PartialEq, prost::Message)]
struct Header {
    #[prost(uint32, tag = "1")]
    version: u32,
    #[prost(bytes = "vec", tag = "2")]
    id: Vec<u8>,
    #[prost(uint32, tag = "3")]
    app_id: u32,
    #[prost(bytes = "vec", tag = "4")]
    destination: Vec<u8>,
    #[prost(uint64, tag = "5")]
    expires_at: u64,
}

/// Delivery receipt, signed by the envelope's destination. Anyone can verify
/// it (destination ID is the Ed25519 key), so carriers delete their copy.
#[derive(Clone, PartialEq, prost::Message)]
pub struct Receipt {
    #[prost(bytes = "vec", tag = "1")]
    pub envelope_id: Vec<u8>,
    #[prost(bytes = "vec", tag = "2")]
    pub destination: Vec<u8>,
    #[prost(uint64, tag = "3")]
    pub expires_at: u64,
    #[prost(bytes = "vec", tag = "4")]
    pub signature: Vec<u8>,
}

/// Explicit refusal of an envelope (quota, not a contact, ...), never silent.
#[derive(Clone, PartialEq, prost::Message)]
pub struct Refused {
    #[prost(bytes = "vec", tag = "1")]
    pub envelope_id: Vec<u8>,
    #[prost(string, tag = "2")]
    pub reason: String,
}

/// Application layer, inside the HPKE ciphertext (§6.2).
#[derive(Clone, PartialEq, prost::Message)]
pub struct Message {
    #[prost(uint32, tag = "1")]
    pub version: u32,
    #[prost(bytes = "vec", tag = "2")]
    pub id: Vec<u8>,
    #[prost(bytes = "vec", tag = "3")]
    pub sender: Vec<u8>,
    /// Bound inside the signature so a message can't be re-sent to someone else.
    #[prost(bytes = "vec", tag = "4")]
    pub recipient: Vec<u8>,
    #[prost(uint64, tag = "5")]
    pub created_at: u64,
    #[prost(uint32, tag = "6")]
    pub app_id: u32,
    #[prost(uint32, tag = "7")]
    pub content_type: u32,
    #[prost(bytes = "vec", tag = "8")]
    pub body: Vec<u8>,
    /// Encoded `Manifest` when the message carries an object; empty otherwise.
    #[prost(bytes = "vec", tag = "9")]
    pub object: Vec<u8>,
}

/// Encoded `Message` plus the sender's Ed25519 signature over it.
#[derive(Clone, PartialEq, prost::Message)]
pub struct Signed {
    #[prost(bytes = "vec", tag = "1")]
    pub message: Vec<u8>,
    #[prost(bytes = "vec", tag = "2")]
    pub signature: Vec<u8>,
}
