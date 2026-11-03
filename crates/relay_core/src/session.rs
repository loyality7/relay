//! Authenticated, encrypted session over any byte stream (plan §4.7, §4.9).
//!
//! Noise_XX_25519_ChaChaPoly_SHA256 (same pattern as bitchat). The Noise static
//! key is the X25519 key from our bundle; each side sends its signed bundle as
//! a handshake payload, so the remote static key is bound to a peer ID.
//! This is hop-by-hop transport security, not end-to-end encryption.

use std::io;

use snow::{Builder, HandshakeState, TransportState};
use tokio::io::{AsyncRead, AsyncWrite};

use crate::frame::{read_frame, write_frame};
use crate::identity::{Bundle, Identity};

const PATTERN: &str = "Noise_XX_25519_ChaChaPoly_SHA256";
const NOISE_MAX: usize = 65535;
const TAG: usize = 16;
/// Plaintext per Noise message: limit minus AEAD tag minus the "more" byte.
const PIECE: usize = NOISE_MAX - TAG - 1;
/// Largest message one `send` accepts (fits a 128 KiB envelope plus framing).
pub const MAX_MESSAGE: usize = 256 * 1024;

pub struct Session<S> {
    stream: S,
    noise: TransportState,
    /// Verified identity of the other side.
    pub peer: Bundle,
}

fn bad(msg: impl ToString) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, msg.to_string())
}

fn handshake(me: &Identity, initiator: bool) -> io::Result<HandshakeState> {
    // snow copies the key into the handshake state; this local copy is dropped here.
    let secret = me.enc_secret();
    let b = Builder::new(PATTERN.parse().unwrap()).local_private_key(&secret);
    if initiator {
        b.build_initiator()
    } else {
        b.build_responder()
    }
    .map_err(bad)
}

async fn send_hs<S: AsyncWrite + Unpin>(
    s: &mut S,
    hs: &mut HandshakeState,
    payload: &[u8],
) -> io::Result<()> {
    let mut buf = vec![0; NOISE_MAX];
    let n = hs.write_message(payload, &mut buf).map_err(bad)?;
    write_frame(s, &buf[..n]).await
}

async fn recv_hs<S: AsyncRead + Unpin>(s: &mut S, hs: &mut HandshakeState) -> io::Result<Vec<u8>> {
    let msg = read_frame(s)
        .await?
        .ok_or_else(|| io::Error::from(io::ErrorKind::UnexpectedEof))?;
    if msg.len() > NOISE_MAX {
        return Err(bad("handshake message too large"));
    }
    let mut buf = vec![0; NOISE_MAX];
    let n = hs.read_message(&msg, &mut buf).map_err(bad)?;
    buf.truncate(n);
    Ok(buf)
}

/// The bundle must verify and name the same X25519 key Noise authenticated.
fn check_peer(hs: &HandshakeState, payload: &[u8]) -> io::Result<Bundle> {
    let bundle = Bundle::from_bytes(payload).ok_or_else(|| bad("invalid peer bundle"))?;
    if hs.get_remote_static() != Some(&bundle.enc[..]) {
        return Err(bad("bundle does not match handshake key"));
    }
    Ok(bundle)
}

impl<S: AsyncRead + AsyncWrite + Unpin> Session<S> {
    /// Dialling side. Caller checks `session.peer.id` is who it meant to reach.
    pub async fn initiate(mut stream: S, me: &Identity) -> io::Result<Self> {
        let mut hs = handshake(me, true)?;
        send_hs(&mut stream, &mut hs, &[]).await?; // -> e
        let p = recv_hs(&mut stream, &mut hs).await?; // <- e, ee, s, es
        let peer = check_peer(&hs, &p)?;
        send_hs(&mut stream, &mut hs, &me.bundle().to_bytes()).await?; // -> s, se
        let noise = hs.into_transport_mode().map_err(bad)?;
        Ok(Self {
            stream,
            noise,
            peer,
        })
    }

    /// Accepting side.
    pub async fn respond(mut stream: S, me: &Identity) -> io::Result<Self> {
        let mut hs = handshake(me, false)?;
        recv_hs(&mut stream, &mut hs).await?;
        send_hs(&mut stream, &mut hs, &me.bundle().to_bytes()).await?;
        let p = recv_hs(&mut stream, &mut hs).await?;
        let peer = check_peer(&hs, &p)?;
        let noise = hs.into_transport_mode().map_err(bad)?;
        Ok(Self {
            stream,
            noise,
            peer,
        })
    }

    /// Sends one message of up to [`MAX_MESSAGE`] bytes. Larger messages are
    /// split across Noise messages; each piece starts with a "more follows" byte.
    pub async fn send(&mut self, payload: &[u8]) -> io::Result<()> {
        if payload.len() > MAX_MESSAGE {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "payload too large",
            ));
        }
        let mut pieces = payload.chunks(PIECE).peekable();
        if payload.is_empty() {
            return self.send_piece(&[0]).await;
        }
        while let Some(p) = pieces.next() {
            let more = pieces.peek().is_some() as u8;
            self.send_piece(&[&[more], p].concat()).await?;
        }
        Ok(())
    }

    async fn send_piece(&mut self, plain: &[u8]) -> io::Result<()> {
        let mut buf = vec![0; plain.len() + TAG];
        let n = self.noise.write_message(plain, &mut buf).map_err(bad)?;
        write_frame(&mut self.stream, &buf[..n]).await
    }

    /// `Ok(None)` = peer closed cleanly between messages.
    pub async fn recv(&mut self) -> io::Result<Option<Vec<u8>>> {
        let mut out = Vec::new();
        loop {
            let Some(msg) = read_frame(&mut self.stream).await? else {
                return if out.is_empty() {
                    Ok(None)
                } else {
                    Err(io::ErrorKind::UnexpectedEof.into())
                };
            };
            if msg.len() > NOISE_MAX {
                return Err(bad("message too large"));
            }
            let mut buf = vec![0; msg.len()];
            let n = self.noise.read_message(&msg, &mut buf).map_err(bad)?;
            let (&more, body) = buf[..n].split_first().ok_or_else(|| bad("empty piece"))?;
            if out.len() + body.len() > MAX_MESSAGE {
                return Err(bad("message too large"));
            }
            out.extend_from_slice(body);
            match more {
                0 => return Ok(Some(out)),
                1 => {}
                _ => return Err(bad("bad piece flag")),
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::duplex;

    #[tokio::test]
    async fn handshake_authenticates_both_sides_and_carries_data() {
        let (alice, bob) = (Identity::generate(), Identity::generate());
        let (a, b) = duplex(1 << 20);
        let (sa, sb) = tokio::join!(Session::initiate(a, &alice), Session::respond(b, &bob));
        let (mut sa, mut sb) = (sa.unwrap(), sb.unwrap());
        assert_eq!(sa.peer, bob.bundle());
        assert_eq!(sb.peer, alice.bundle());

        sa.send(b"hello bob").await.unwrap();
        assert_eq!(sb.recv().await.unwrap().unwrap(), b"hello bob");
        sa.send(b"").await.unwrap();
        assert_eq!(sb.recv().await.unwrap().unwrap(), b"");
        for len in [PIECE, PIECE + 1, MAX_MESSAGE] {
            let big: Vec<u8> = (0..len).map(|i| i as u8).collect();
            sb.send(&big).await.unwrap();
            assert_eq!(sa.recv().await.unwrap().unwrap(), big);
        }
        assert!(sa.send(&vec![0; MAX_MESSAGE + 1]).await.is_err());
    }

    #[tokio::test]
    async fn bundle_for_another_key_is_rejected() {
        // Mallory runs Noise with her own key but presents Bob's bundle.
        let (alice, bob, mallory) = (
            Identity::generate(),
            Identity::generate(),
            Identity::generate(),
        );
        let (a, mut m) = duplex(1 << 20);
        let liar = async {
            let mut hs = handshake(&mallory, false).unwrap();
            recv_hs(&mut m, &mut hs).await.unwrap();
            send_hs(&mut m, &mut hs, &bob.bundle().to_bytes())
                .await
                .unwrap();
            m
        };
        let (res, _m) = tokio::join!(Session::initiate(a, &alice), liar);
        assert!(res.is_err());
    }

    #[tokio::test]
    async fn tampered_ciphertext_is_rejected() {
        let (alice, bob) = (Identity::generate(), Identity::generate());
        let (a, b) = duplex(1 << 20);
        let (sa, sb) = tokio::join!(Session::initiate(a, &alice), Session::respond(b, &bob));
        let (mut sa, mut sb) = (sa.unwrap(), sb.unwrap());
        // Encrypt a real message, flip one bit, put it on the wire by hand.
        let mut buf = vec![0; 64];
        let n = sa.noise.write_message(b"secret", &mut buf).unwrap();
        buf[0] ^= 1;
        write_frame(&mut sa.stream, &buf[..n]).await.unwrap();
        assert!(sb.recv().await.is_err());
    }
}
