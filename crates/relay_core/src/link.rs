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

use crate::identity::{Bundle, Identity, PeerId};

/// Largest message on a link (an object chunk is 128 KiB + overhead).
pub const MAX_MESSAGE: usize = 512 * 1024;

pub struct Link<S> {
    io: Framed<S, UviBytes<Bytes>>,
    /// The verified peer: libp2p-authenticated ID + its signed bundle.
    pub peer: Bundle,
}

impl<S: AsyncRead + AsyncWrite + Unpin> Link<S> {
    /// Exchanges bundles over an authenticated stream. `remote` is the peer's
    /// Ed25519 key as authenticated by the transport (libp2p PeerId); a bundle
    /// for any other key is rejected.
    pub async fn open(stream: S, me: &Identity, remote: PeerId) -> io::Result<Self> {
        let mut codec = UviBytes::default();
        codec.set_max_len(MAX_MESSAGE);
        let mut io = Framed::new(stream, codec);
        io.send(Bytes::copy_from_slice(&me.bundle().to_bytes()))
            .await?;
        let raw = io.next().await.ok_or_else(|| {
            io::Error::new(io::ErrorKind::UnexpectedEof, "closed before bundle")
        })??;
        let peer = Bundle::from_bytes(&raw)
            .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "invalid bundle"))?;
        if peer.id != remote {
            return Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
                "bundle does not match authenticated peer",
            ));
        }
        Ok(Self { io, peer })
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
