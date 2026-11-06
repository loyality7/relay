//! Phase 4: storage controls — limits, retention, delete/cancel, full disk.

use relay_core::identity::Identity;
use relay_core::link::Link;
use relay_core::messaging::{APP_ID, TEXT};
use relay_core::node::{Node, SyncStats};
use relay_core::object::CHUNK;
use tokio_util::compat::TokioAsyncReadCompatExt;

const T0: u64 = 1_800_000_000;
const DAY: u64 = 86400;
const MEDIA: u32 = 2;

fn node() -> Node {
    Node::open(":memory:", Identity::generate()).unwrap()
}

fn friends(nodes: &[&Node]) {
    for x in nodes {
        for y in nodes {
            if x.peer_id() != y.peer_id() {
                x.add_contact(&y.identity().bundle(), "p").unwrap();
            }
        }
    }
}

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

fn photo(a: &Node, to: &Node, size: usize) -> Vec<u8> {
    let data: Vec<u8> = (0..size).map(|i| (i * 7) as u8).collect();
    a.send_object(
        &to.peer_id(),
        APP_ID,
        MEDIA,
        b"p.jpg",
        &data[..],
        size as u64,
        "image/jpeg",
        T0,
    )
    .unwrap()
}

#[tokio::test]
async fn deleting_received_photo_frees_its_chunks() {
    let (a, c) = (node(), node());
    friends(&[&a, &c]);
    photo(&a, &c, CHUNK * 2);
    sync(&a, &c, T0).await;
    let msg = c.messages(&a.peer_id()).unwrap().pop().unwrap();
    assert!(c.storage().unwrap().own_bytes > (CHUNK * 2) as u64);
    c.delete_message(&msg.id).unwrap();
    assert_eq!(c.storage().unwrap().own_bytes, 0);
    assert!(c.messages(&a.peer_id()).unwrap().is_empty());
}

#[tokio::test]
async fn cancel_before_anyone_took_it_sends_nothing() {
    let (a, c) = (node(), node());
    friends(&[&a, &c]);
    let id = photo(&a, &c, CHUNK);
    a.delete_message(&id).unwrap();
    assert_eq!(a.storage().unwrap().own_bytes, 0);
    let (sa, sc) = sync(&a, &c, T0).await;
    assert_eq!((sa.sent, sc.delivered), (0, 0));
}

#[tokio::test]
async fn lowering_carry_limit_drops_oldest_carried() {
    let (a, b, c) = (node(), node(), node());
    friends(&[&a, &b, &c]);
    photo(&a, &c, CHUNK * 2);
    a.send(&c.peer_id(), APP_ID, TEXT, b"hi", T0).unwrap();
    sync(&a, &b, T0).await;
    let s = b.storage().unwrap();
    assert_eq!(s.carried_count, 2);
    let mut b = b;
    b.set_carry_limit(s.carried_bytes - 1).unwrap(); // one must go: the older photo
    let s = b.storage().unwrap();
    assert_eq!(s.carried_count, 1);
    assert_eq!(s.own_bytes, 0, "carried chunks are not counted as ours");
    assert!(s.carried_bytes < (CHUNK as u64));
}

#[test]
fn storage_settings_persist_across_opens() {
    // Sessions open their own Node on the same DB file, so settings must persist.
    let dir = std::env::temp_dir().join(format!("relay-storage-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let path = dir.join("t.db");
    let path = path.to_str().unwrap();
    let id = Identity::generate();
    let secret = id.to_secret_bytes();
    let mut n = Node::open(path, id).unwrap();
    // Keep days first, then the limit: the second change must not undo the
    // first (bug seen on device with one combined setter).
    n.set_keep_days(3, T0).unwrap();
    n.set_carry_limit(123 << 20).unwrap();
    drop(n);
    let s = Node::open(path, Identity::from_secret_bytes(&secret))
        .unwrap()
        .storage()
        .unwrap();
    assert_eq!((s.carry_limit, s.keep_days), (123 << 20, 3));
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn carrier_keeps_items_only_for_keep_days() {
    let (a, b, c) = (node(), node(), node());
    friends(&[&a, &b, &c]);
    let mut b = b;
    b.set_keep_days(2, T0).unwrap();
    a.send(&c.peer_id(), APP_ID, TEXT, b"hi", T0).unwrap(); // sender allows 7 days
    sync(&a, &b, T0).await;
    assert_eq!(b.storage().unwrap().carried_count, 1);
    b.purge(T0 + 4 * DAY).unwrap(); // past 2 days + 1 day skew
    assert_eq!(b.storage().unwrap().carried_count, 0);
}

#[tokio::test]
async fn full_disk_refuses_new_media_and_carrying() {
    let (a, b, c) = (node(), node(), node());
    friends(&[&a, &b, &c]);
    photo(&a, &c, CHUNK);
    let mut b = b;
    b.limits.disk_reserve = u64::MAX / 2; // pretend the disk is full
    let (_, sb) = sync(&a, &b, T0).await;
    assert_eq!((sb.carried, sb.refused), (0, 1));
    let data = [0u8; 10];
    let err = b
        .send_object(
            &c.peer_id(),
            APP_ID,
            MEDIA,
            b"x",
            &data[..],
            10,
            "image/jpeg",
            T0,
        )
        .unwrap_err();
    assert!(err.to_string().contains("storage full"), "{err}");
}

#[test]
fn keep_days_must_be_sane() {
    let mut n = node();
    assert!(n.set_keep_days(0, T0).is_err());
    assert!(n.set_keep_days(31, T0).is_err());
}
