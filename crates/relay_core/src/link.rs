//! Message link over a libp2p stream.
//!
//! Existing wheels: libp2p does transport security (Noise) and stream
//! multiplexing (Yamux); messages are framed with unsigned-varint length
//! prefixes (`UviBytes`, the codec libp2p protocols use). The only Relay part
//! is the opening exchange of signed key bundles: libp2p authenticates the
//! peer's Ed25519 key (= PeerId), and the bundle binds that key to the X25519
//! key used for end-to-end sealing.

use std::io;

use asynchronous_codec::Framed;
use bytes::Bytes;
use futures::{AsyncRead, AsyncWrite, SinkExt, StreamExt};
use unsigned_varint::codec::UviBytes;

use crate::identity::{BUNDLE_LEN, Bundle, Identity, PeerId};

/// Largest message on a link (an object chunk is 128 KiB + overhead).
pub const MAX_MESSAGE: usize = 512 * 1024;

pub struct Link<S> {
    io: Framed<S, UviBytes<Bytes>>,
    /// The verified peer: libp2p-authenticated ID + its signed bundle.
    pub peer: Bundle,
    /// Name the peer chose for itself (cleaned; may be empty). Bound to the
    /// authenticated stream, but self-chosen: never proof of who they are.
    pub peer_name: String,
}

/// Longest self-chosen name, in bytes.
pub const MAX_NAME: usize = 32;

/// Untrusted name -> printable, trimmed, at most `MAX_NAME` bytes.
pub fn clean_name(raw: &[u8]) -> String {
    let mut out = String::new();
    for c in String::from_utf8_lossy(raw)
        .chars()
        .filter(|c| !c.is_control())
    {
        if out.len() + c.len_utf8() > MAX_NAME {
            break;
        }
        out.push(c);
    }
    out.trim().to_string()
}

impl<S: AsyncRead + AsyncWrite + Unpin> Link<S> {
    /// Exchanges bundles over an authenticated stream. `remote` is the peer's
    /// Ed25519 key as authenticated by the transport (libp2p PeerId); a bundle
    /// for any other key is rejected.
    pub async fn open(stream: S, me: &Identity, remote: PeerId) -> io::Result<Self> {
        Self::open_named(stream, me, "", remote).await
    }

    /// Like `open`, also telling the peer our self-chosen `name`
    /// (sent after the bundle in the same frame).
    pub async fn open_named(
        stream: S,
        me: &Identity,
        name: &str,
        remote: PeerId,
    ) -> io::Result<Self> {
        let mut codec = UviBytes::default();
        codec.set_max_len(MAX_MESSAGE);
        let mut io = Framed::new(stream, codec);
        let mut hello = me.bundle().to_bytes().to_vec();
        hello.extend_from_slice(clean_name(name.as_bytes()).as_bytes());
        io.send(Bytes::from(hello)).await?;
        let raw = io.next().await.ok_or_else(|| {
            io::Error::new(io::ErrorKind::UnexpectedEof, "closed before bundle")
        })??;
        let (b, name) = raw.split_at(BUNDLE_LEN.min(raw.len()));
        let peer = Bundle::from_bytes(b)
            .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "invalid bundle"))?;
        if peer.id != remote {
            return Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
                "bundle does not match authenticated peer",
            ));
        }
        Ok(Self {
            io,
            peer,
            peer_name: clean_name(name),
        })
    }

    pub async fn send(&mut self, msg: &[u8]) -> io::Result<()> {
        self.io.send(Bytes::copy_from_slice(msg)).await
    }

    /// Next message, or `None` when the peer closed the stream.
    pub async fn recv(&mut self) -> io::Result<Option<Vec<u8>>> {
        self.io
            .next()
            .await
            .transpose()
            .map(|m| m.map(|b| b.to_vec()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn names_are_cleaned() {
        assert_eq!(clean_name(b"  Ann\n\x07 "), "Ann");
        assert_eq!(clean_name(&[0xff, b'a']), "\u{fffd}a");
        assert!(clean_name("é".repeat(40).as_bytes()).len() <= MAX_NAME);
    }
    use tokio_util::compat::TokioAsyncReadCompatExt;

    #[tokio::test]
    async fn exchanges_bundles_and_rejects_impostor() {
        let (a, b, eve) = (
            Identity::generate(),
            Identity::generate(),
            Identity::generate(),
        );
        let (x, y) = tokio::io::duplex(1 << 16);
        let (la, lb) = tokio::join!(
            Link::open(x.compat(), &a, b.peer_id()),
            Link::open(y.compat(), &b, a.peer_id())
        );
        let (mut la, mut lb) = (la.unwrap(), lb.unwrap());
        assert_eq!(la.peer.id, b.peer_id());
        la.send(b"hi").await.unwrap();
        assert_eq!(lb.recv().await.unwrap().unwrap(), b"hi");
        drop(la);
        assert!(lb.recv().await.unwrap().is_none());

        // Transport says the peer is B, but the stream presents Eve's bundle.
        let (x, y) = tokio::io::duplex(1 << 16);
        let (la, _) = tokio::join!(
            Link::open(x.compat(), &a, b.peer_id()),
            Link::open(y.compat(), &eve, a.peer_id())
        );
        assert!(la.is_err());
    }
}
