//! Relay core: the network SDK shared by the app and the CLI node.
//!
//! Layers, bottom up: [`net`] (libp2p: TCP/Noise/Yamux/mDNS) → [`link`]
//! (framed messages + key bundles) → [`wire`] + [`seal`] (envelopes, end-to-end
//! encryption) → [`node`] (storage, store-and-forward, sync) → apps
//! ([`messaging`]).

pub mod atrest;
pub mod discovery;
pub mod identity;
pub mod link;
pub mod net;
pub mod node;
pub mod object;
pub mod seal;
pub mod store;
pub mod wire;

/// Messaging, app #1. The network layer only sees the app ID.
pub mod messaging {
    pub const APP_ID: u32 = 1;
    pub const TEXT: u32 = 1;
    /// Photo, video or file: body = file name, object attached.
    pub const MEDIA: u32 = 2;
}

#[derive(Debug)]
pub enum Error {
    Io(std::io::Error),
    Db(rusqlite::Error),
    Decode(prost::DecodeError),
    Invalid(&'static str),
}

impl std::fmt::Display for Error {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Error::Io(e) => write!(f, "io: {e}"),
            Error::Db(e) => write!(f, "storage: {e}"),
            Error::Decode(e) => write!(f, "decode: {e}"),
            Error::Invalid(s) => f.write_str(s),
        }
    }
}

impl std::error::Error for Error {}

impl From<std::io::Error> for Error {
    fn from(e: std::io::Error) -> Self {
        Error::Io(e)
    }
}
impl From<rusqlite::Error> for Error {
    fn from(e: rusqlite::Error) -> Self {
        Error::Db(e)
    }
}
impl From<prost::DecodeError> for Error {
    fn from(e: prost::DecodeError) -> Self {
        Error::Decode(e)
    }
}
