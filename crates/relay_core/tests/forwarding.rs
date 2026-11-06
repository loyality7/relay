//! In-process multi-node harness (v1 Phase 0/1/3): nodes connect over in-memory
//! duplex streams with the real Noise session, so these tests run the same code
//! as devices, minus the radio.

use relay_core::identity::{Identity, PeerId};
use relay_core::link::Link;
use relay_core::messaging::{APP_ID, TEXT};
use relay_core::node::{Node, Status, SyncStats};
use tokio_util::compat::TokioAsyncReadCompatExt;

const T0: u64 = 1_800_000_000;

fn node() -> Node {
    Node::open(":memory:", Identity::generate()).unwrap()
}

fn befriend(a: &Node, b: &Node) {
    a.add_contact(&b.identity().bundle(), "b").unwrap();
    b.add_contact(&a.identity().bundle(), "a").unwrap();
}

/// Connects two nodes, runs a full sync, returns (initiator stats, responder stats).
async fn sync(a: &Node, b: &Node, now: u64) -> (SyncStats, SyncStats) {
    let (x, y) = tokio::io::duplex(1 << 20);
    let (sa, sb) = tokio::join!(
        Link::open(x.compat(), a.identity(), b.peer_id()),
        Link::open(y.compat(), b.identity(), a.peer_id())
    );
    let (mut sa, mut sb) = (sa.unwrap(), sb.unwrap());
    let (ra, rb) = tokio::join!(a.sync(&mut sa, true, now), b.sync(&mut sb, false, now));
    (ra.unwrap(), rb.unwrap())
}

fn texts(n: &Node, peer: &PeerId) -> Vec<(String, String)> {
    n.messages(peer)
        .unwrap()
        .into_iter()
        .map(|m| (String::from_utf8(m.body).unwrap(), m.status))
        .collect()
}

#[tokio::test]
async fn direct_message_and_receipt() {
    let (a, c) = (node(), node());
    befriend(&a, &c);
    a.send(&c.peer_id(), APP_ID, TEXT, b"hi c", T0).unwrap();
    let (sa, sc) = sync(&a, &c, T0).await;
    assert_eq!(sc.delivered, 1);
    assert_eq!(sa.receipts, 1);
    assert_eq!(
        texts(&c, &a.peer_id()),
        [("hi c".into(), "received".into())]
    );
    assert_eq!(
        texts(&a, &c.peer_id()),
        [("hi c".into(), "delivered".into())]
    );
    // Nothing left to exchange; a second sync moves nothing new.
    let (sa, sc) = sync(&a, &c, T0 + 1).await;
    assert_eq!((sa.sent, sc.sent), (0, 0));
}

/// V1 success scenario: A and C are never connected at the same time.
#[tokio::test]
async fn a_to_c_via_carrier_b() {
    let (a, b, c) = (node(), node(), node());
    befriend(&a, &b);
    befriend(&b, &c);
    a.add_contact(&c.identity().bundle(), "c").unwrap(); // A knows C's key (QR)
    c.add_contact(&a.identity().bundle(), "a").unwrap();

    a.send(&c.peer_id(), APP_ID, TEXT, b"secret for c", T0)
        .unwrap();
    assert_eq!(texts(&a, &c.peer_id())[0].1, "queued");

    let (_, sb) = sync(&a, &b, T0).await;
    assert_eq!(sb.carried, 1);
    assert_eq!(texts(&a, &c.peer_id())[0].1, "sent");
    assert_eq!(b.carrying().unwrap().0, 1);
    assert!(b.messages(&a.peer_id()).unwrap().is_empty()); // B stored no plaintext
    assert!(b.bytes_carried_for(&a.peer_id()).unwrap() > 0);

    // A is gone. Hours later B meets C.
    let later = T0 + 3600;
    let (sb, sc) = sync(&b, &c, later).await;
    assert_eq!(sc.delivered, 1);
    assert_eq!(sb.receipts, 1);
    assert_eq!(texts(&c, &a.peer_id())[0].0, "secret for c");
    assert_eq!(b.carrying().unwrap().0, 0); // receipt made B delete its copy

    // B meets A again and passes the receipt back.
    let (sa, _) = sync(&b, &a, later + 60).await;
    let _ = sa;
    assert_eq!(texts(&a, &c.peer_id())[0].1, "delivered");
}

#[tokio::test]
async fn two_carriers_deliver_once() {
    let (a, b1, b2, c) = (node(), node(), node(), node());
    for b in [&b1, &b2] {
        befriend(&a, b);
        befriend(b, &c);
    }
    a.add_contact(&c.identity().bundle(), "c").unwrap();
    a.send(&c.peer_id(), APP_ID, TEXT, b"once", T0).unwrap();
    sync(&a, &b1, T0).await;
    sync(&a, &b2, T0).await;
    let (_, s1) = sync(&b1, &c, T0 + 10).await;
    let (_, s2) = sync(&b2, &c, T0 + 20).await;
    assert_eq!((s1.delivered, s2.delivered), (1, 0));
    assert_eq!(texts(&c, &a.peer_id()).len(), 1);
    assert_eq!(b2.carrying().unwrap().0, 0); // C's receipt cleared B2 too
}

#[tokio::test]
async fn carrier_copies_and_hop_limit_are_bounded() {
    let a = node();
    let c = node();
    let carriers: Vec<Node> = (0..4).map(|_| node()).collect();
    a.add_contact(&c.identity().bundle(), "c").unwrap();
    for b in &carriers {
        befriend(&a, b);
    }
    a.send(&c.peer_id(), APP_ID, TEXT, b"x", T0).unwrap();
    let mut carried = 0;
    for b in &carriers {
        carried += sync(&a, b, T0).await.1.carried;
    }
    assert_eq!(carried, 2); // default carrier_copies

    // Hop limit 0: deliver-only, never handed to another carrier.
    let mut a0 = node();
    a0.limits.hop_limit = 0;
    let b = node();
    befriend(&a0, &b);
    a0.add_contact(&c.identity().bundle(), "c").unwrap();
    a0.send(&c.peer_id(), APP_ID, TEXT, b"x", T0).unwrap();
    assert_eq!(sync(&a0, &b, T0).await.1.carried, 0);
}

#[tokio::test]
async fn quota_refusal_is_explicit_and_retried_later() {
    let (a, mut b, c) = (node(), node(), node());
    befriend(&a, &b);
    a.add_contact(&c.identity().bundle(), "c").unwrap();
    b.limits.carry_per_peer = 100; // smaller than any envelope
    a.send(&c.peer_id(), APP_ID, TEXT, b"big enough", T0)
        .unwrap();
    let (sa, sb) = sync(&a, &b, T0).await;
    assert_eq!((sa.refused_by_peer, sb.refused), (1, 1));
    assert_eq!(texts(&a, &c.peer_id())[0].1, "queued");
    b.limits.carry_per_peer = 1 << 20;
    assert_eq!(sync(&a, &b, T0 + 1).await.1.carried, 1);
}

#[tokio::test]
async fn strangers_and_blocked_peers_are_refused() {
    let (a, b, c) = (node(), node(), node());
    a.add_contact(&b.identity().bundle(), "b").unwrap(); // B does not know A
    a.add_contact(&c.identity().bundle(), "c").unwrap();
    a.send(&c.peer_id(), APP_ID, TEXT, b"x", T0).unwrap();
    assert_eq!(sync(&a, &b, T0).await.1.refused, 1);

    b.add_contact(&a.identity().bundle(), "a").unwrap();
    b.set_status(&a.peer_id(), Status::Blocked).unwrap();
    let (x, y) = tokio::io::duplex(1 << 16);
    let (sa, sb) = tokio::join!(
        Link::open(x.compat(), a.identity(), b.peer_id()),
        Link::open(y.compat(), b.identity(), a.peer_id())
    );
    let mut sb = sb.unwrap();
    let res = b.sync(&mut sb, false, T0).await;
    assert!(res.is_err());
    drop(sa);

    // Carry switched off: refused even for contacts.
    let d = node();
    befriend(&a, &d);
    d.set_carry(false).unwrap();
    assert_eq!(sync(&a, &d, T0).await.1.refused, 1);
}

#[tokio::test]
async fn expired_envelopes_are_removed_everywhere() {
    let (a, b, c) = (node(), node(), node());
    befriend(&a, &b);
    befriend(&b, &c);
    a.add_contact(&c.identity().bundle(), "c").unwrap();
    a.send(&c.peer_id(), APP_ID, TEXT, b"x", T0).unwrap();
    sync(&a, &b, T0).await;
    let late = T0 + a.limits.ttl + a.limits.skew + 1;
    b.purge(late).unwrap();
    a.purge(late).unwrap();
    assert_eq!(b.carrying().unwrap().0, 0);
    assert_eq!(texts(&a, &c.peer_id())[0].1, "expired");
    assert_eq!(sync(&b, &c, late).await.1.delivered, 0);
}

#[tokio::test]
async fn clock_skew_within_a_day_is_tolerated() {
    let (a, c) = (node(), node());
    befriend(&a, &c);
    // Sender's clock is 20 hours ahead of the recipient's.
    a.send(&c.peer_id(), APP_ID, TEXT, b"x", T0 + 20 * 3600)
        .unwrap();
    assert_eq!(sync(&a, &c, T0).await.1.delivered, 1);
}

#[tokio::test]
async fn queue_survives_restart() {
    let dir = std::env::temp_dir().join(format!("relay-restart-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let db = dir.join("a.db");
    let db = db.to_str().unwrap();
    let c = node();
    let secret = {
        let id = Identity::generate();
        let s = id.to_secret_bytes();
        let a = Node::open(db, id).unwrap();
        befriend(&a, &c);
        a.send(&c.peer_id(), APP_ID, TEXT, b"after restart", T0)
            .unwrap();
        s
    };
    // Bodies are encrypted at rest: plaintext never hits the DB files.
    for f in std::fs::read_dir(&dir).unwrap() {
        let bytes = std::fs::read(f.unwrap().path()).unwrap();
        assert!(!bytes.windows(13).any(|w| w == b"after restart"));
    }
    let a = Node::open(db, Identity::from_secret_bytes(&secret)).unwrap();
    assert_eq!(sync(&a, &c, T0 + 5).await.1.delivered, 1);
    assert_eq!(texts(&a, &c.peer_id())[0].1, "delivered");
    drop(a);
    std::fs::remove_dir_all(dir).unwrap();
}

#[tokio::test]
async fn oversized_body_rejected() {
    let (a, c) = (node(), node());
    befriend(&a, &c);
    assert!(
        a.send(&c.peer_id(), APP_ID, TEXT, &vec![0; 64 * 1024 + 1], T0)
            .is_err()
    );
    assert!(
        a.send(&c.peer_id(), APP_ID, TEXT, &vec![0; 64 * 1024], T0)
            .is_ok()
    );
    assert_eq!(sync(&a, &c, T0).await.1.delivered, 1);
}

#[tokio::test]
async fn carrier_restart_keeps_carried_envelope() {
    let dir = std::env::temp_dir().join(format!("relay-carrier-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let db = dir.join("b.db");
    let db = db.to_str().unwrap();
    let (a, c) = (node(), node());
    let secret = {
        let id = Identity::generate();
        let s = id.to_secret_bytes();
        let b = Node::open(db, id).unwrap();
        befriend(&a, &b);
        befriend(&b, &c);
        a.add_contact(&c.identity().bundle(), "c").unwrap();
        a.send(&c.peer_id(), APP_ID, TEXT, b"held", T0).unwrap();
        assert_eq!(sync(&a, &b, T0).await.1.carried, 1);
        s
    };
    let b = Node::open(db, Identity::from_secret_bytes(&secret)).unwrap();
    assert_eq!(sync(&b, &c, T0 + 60).await.1.delivered, 1);
    drop(b);
    std::fs::remove_dir_all(dir).unwrap();
}

#[test]
fn remembers_contact_addresses_but_not_blocked() {
    let (a, b, c) = (node(), node(), node());
    befriend(&a, &b);
    befriend(&a, &c);
    a.set_addr(&b.peer_id(), "/ip4/192.168.1.44/tcp/47001")
        .unwrap();
    a.set_addr(&b.peer_id(), "/ip4/192.168.1.45/tcp/47001")
        .unwrap(); // moved
    a.set_addr(&c.peer_id(), "/ip4/192.168.1.46/tcp/47001")
        .unwrap();
    a.set_status(&c.peer_id(), Status::Blocked).unwrap();
    assert_eq!(
        a.contact_addrs().unwrap(),
        [(b.peer_id(), "/ip4/192.168.1.45/tcp/47001".to_string())]
    );
}
