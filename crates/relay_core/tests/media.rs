//! Phase 2: encrypted photo/video transfer over the real Noise session,
//! including a link cut mid-transfer and resume.

use std::pin::Pin;
use std::task::{Context, Poll};

use relay_core::identity::Identity;
use relay_core::link::Link;
use relay_core::messaging::APP_ID;
use relay_core::node::Node;
use relay_core::object::CHUNK;
use tokio::io::{AsyncRead, AsyncWrite, DuplexStream, ReadBuf};
use tokio_util::compat::TokioAsyncReadCompatExt;

const T0: u64 = 1_800_000_000;
const MEDIA: u32 = 2;

fn node() -> Node {
    Node::open(":memory:", Identity::generate()).unwrap()
}

fn pair() -> (Node, Node) {
    let (a, c) = (node(), node());
    a.add_contact(&c.identity().bundle(), "c").unwrap();
    c.add_contact(&a.identity().bundle(), "a").unwrap();
    (a, c)
}

fn file(size: usize) -> Vec<u8> {
    (0..size).map(|i| (i * 31 + i / 4099) as u8).collect()
}

/// Stream that breaks after `left` bytes are written: a link dropping mid-transfer.
struct Cut {
    inner: DuplexStream,
    left: usize,
}

impl AsyncRead for Cut {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<std::io::Result<()>> {
        Pin::new(&mut self.inner).poll_read(cx, buf)
    }
}

impl AsyncWrite for Cut {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<std::io::Result<usize>> {
        if self.left == 0 {
            return Poll::Ready(Err(std::io::ErrorKind::BrokenPipe.into()));
        }
        let n = buf.len().min(self.left);
        let r = Pin::new(&mut self.inner).poll_write(cx, &buf[..n]);
        if let Poll::Ready(Ok(w)) = r {
            self.left -= w;
        }
        r
    }
    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        Pin::new(&mut self.inner).poll_flush(cx)
    }
    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        Pin::new(&mut self.inner).poll_shutdown(cx)
    }
}

/// Full sync; `cut` = bytes A may send before its link breaks.
async fn sync(a: &Node, c: &Node, cut: usize) -> (usize, bool) {
    let (x, y) = tokio::io::duplex(1 << 20);
    let x = Cut {
        inner: x,
        left: cut,
    };
    let (sa, sc) = tokio::join!(
        Link::open(x.compat(), a.identity(), c.peer_id()),
        Link::open(y.compat(), c.identity(), a.peer_id())
    );
    let (mut sa, mut sc) = (sa.unwrap(), sc.unwrap());
    // A drops its end when its sync ends (as a real link does), so C sees EOF.
    let fa = async move {
        let _ = a.sync(&mut sa, true, T0).await;
        drop(sa);
    };
    let (_, rc) = tokio::join!(fa, c.sync(&mut sc, false, T0));
    match rc {
        Ok(s) => (s.chunks, true),
        Err(_) => (0, false),
    }
}

fn export(n: &Node, id: &[u8]) -> Vec<u8> {
    let mut out = Vec::new();
    n.export_object(id, &mut out).unwrap();
    out
}

#[tokio::test]
async fn photo_arrives_intact() {
    let (a, c) = pair();
    let photo = file(CHUNK * 3 + 777);
    let id = a
        .send_object(
            &c.peer_id(),
            APP_ID,
            MEDIA,
            b"cat.jpg",
            &photo[..],
            photo.len() as u64,
            "image/jpeg",
            T0,
        )
        .unwrap();
    let (chunks, ok) = sync(&a, &c, usize::MAX).await;
    assert!(ok);
    assert_eq!(chunks, 4 + 1); // 4 data + 1 index

    // C's copy of the message carries the object; nothing sent in clear.
    let msg = c.messages(&a.peer_id()).unwrap().pop().unwrap();
    assert_eq!(msg.body, b"cat.jpg");
    let info = c.object(&msg.id).unwrap().unwrap();
    assert_eq!(
        (info.name.as_str(), info.mime.as_str(), info.size),
        ("cat.jpg", "image/jpeg", photo.len() as u64)
    );
    assert_eq!((info.have, info.total), (4, 4));
    assert!(export(&c, &msg.id) == photo);
    assert!(
        export(&a, &id) == photo,
        "sender can re-export its own object"
    );
}

#[tokio::test]
async fn video_resumes_after_link_cut() {
    let (a, c) = pair();
    let video = file(CHUNK * 40 + 5); // 41 data chunks, ~5 MiB
    a.send_object(
        &c.peer_id(),
        APP_ID,
        MEDIA,
        b"clip.mp4",
        &video[..],
        video.len() as u64,
        "video/mp4",
        T0,
    )
    .unwrap();

    // Link drops after ~2.5 MiB from A.
    let (_, ok) = sync(&a, &c, 20 * CHUNK).await;
    assert!(!ok, "first sync must fail mid-transfer");
    let msg = c.messages(&a.peer_id()).unwrap().pop().unwrap();
    let part = c.object(&msg.id).unwrap().unwrap();
    assert!(part.have > 0 && part.have < 41, "partial: {}", part.have);
    assert!(!part.complete);

    // Reconnect: only the missing chunks move.
    let (moved, ok) = sync(&a, &c, usize::MAX).await;
    assert!(ok);
    assert_eq!(moved, 41 - part.have, "resume, not restart");
    assert!(export(&c, &msg.id) == video);

    // Another sync: object marked complete, nothing re-sent, no duplicates.
    let (moved, _) = sync(&a, &c, usize::MAX).await;
    assert_eq!(moved, 0);
    assert!(c.object(&msg.id).unwrap().unwrap().complete);
    assert_eq!(c.messages(&a.peer_id()).unwrap().len(), 1);
}

#[tokio::test]
async fn oversized_object_is_refused_before_sending() {
    let (a, c) = pair();
    let r = a.send_object(
        &c.peer_id(),
        APP_ID,
        MEDIA,
        b"x",
        std::io::empty(),
        3 << 30,
        "x/x",
        T0,
    );
    assert!(r.is_err());
    assert!(a.messages(&c.peer_id()).unwrap().is_empty());
}

/// Live session: messages and media sent while connected arrive without
/// reconnecting; when one side leaves, the other ends cleanly.
#[tokio::test]
async fn live_session_delivers_while_connected() {
    use std::sync::Arc;
    use tokio::sync::Notify;
    let (a, c) = pair();
    let (x, y) = tokio::io::duplex(1 << 20);
    let (sa, sc) = tokio::join!(
        Link::open(x.compat(), a.identity(), c.peer_id()),
        Link::open(y.compat(), c.identity(), a.peer_id())
    );
    let (mut sa, mut sc) = (sa.unwrap(), sc.unwrap());
    let (wa, wc) = (Arc::new(Notify::new()), Arc::new(Notify::new()));
    let clock = || T0;
    let photo = file(CHUNK * 2 + 9);
    let c_id = c.peer_id();

    let a_side = async {
        // Let the session go idle first, then send mid-session.
        let run = a.sync_live(&mut sa, true, &clock, &wa);
        let send = async {
            tokio::time::sleep(std::time::Duration::from_millis(1500)).await;
            a.send(&c_id, APP_ID, 1, b"live hi", T0).unwrap();
            a.send_object(
                &c_id,
                APP_ID,
                MEDIA,
                b"p.jpg",
                &photo[..],
                photo.len() as u64,
                "image/jpeg",
                T0,
            )
            .unwrap();
            wa.notify_one();
        };
        tokio::select! {
            r = run => panic!("live session ended early: {r:?}"),
            _ = async { send.await; tokio::time::sleep(std::time::Duration::from_secs(6)).await } => {}
        }
        drop(sa); // A walks out of range
    };
    let (_, rc) = tokio::join!(a_side, c.sync_live(&mut sc, false, &clock, &wc));
    rc.expect("peer leaving ends a live session cleanly");

    let msgs = c.messages(&a.peer_id()).unwrap();
    assert_eq!(msgs.len(), 2, "text + photo, once each");
    assert_eq!(msgs[0].body, b"live hi");
    assert!(
        export(&c, &msgs[1].id) == photo,
        "photo intact, every chunk verified"
    );
    let a_msgs = a.messages(&c.peer_id()).unwrap();
    assert!(
        a_msgs.iter().all(|m| m.status == "delivered"),
        "receipts came back: {a_msgs:?}"
    );
}

/// Phase 3 exit: A -> B -> C with a photo, A and C never meet. B holds only
/// ciphertext chunks and cannot read the photo.
#[tokio::test]
async fn photo_travels_through_carrier() {
    let (a, b, c) = (node(), node(), node());
    for (x, y) in [(&a, &b), (&b, &c), (&a, &c)] {
        x.add_contact(&y.identity().bundle(), "p").unwrap();
        y.add_contact(&x.identity().bundle(), "p").unwrap();
    }
    let photo = file(CHUNK * 3 + 777);
    let id = a
        .send_object(
            &c.peer_id(),
            APP_ID,
            MEDIA,
            b"cat.jpg",
            &photo[..],
            photo.len() as u64,
            "image/jpeg",
            T0,
        )
        .unwrap();

    // A meets B only: B takes the envelope and fetches every chunk.
    let (chunks, ok) = sync(&a, &b, usize::MAX).await;
    assert!(ok);
    assert_eq!(chunks, 5, "carrier holds 4 data + 1 index chunks");
    assert_eq!(b.carrying().unwrap().0, 1);
    assert!(
        b.messages(&a.peer_id()).unwrap().is_empty(),
        "carrier sees no message"
    );

    // Later B meets C: C gets the message and the whole file from B.
    let (chunks, ok) = sync(&b, &c, usize::MAX).await;
    assert!(ok);
    assert_eq!(chunks, 5);
    let msg = c.messages(&a.peer_id()).unwrap().pop().unwrap();
    assert!(export(&c, &msg.id) == photo);

    // C's receipt goes back via B; B then drops the envelope and its chunks.
    sync(&b, &c, usize::MAX).await;
    sync(&a, &b, usize::MAX).await;
    assert_eq!(b.carrying().unwrap().0, 0);
    let st = a.messages(&c.peer_id()).unwrap();
    assert_eq!(st.iter().find(|m| m.id == id).unwrap().status, "delivered");
}
