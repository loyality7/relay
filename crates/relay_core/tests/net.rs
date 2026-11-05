//! Real libp2p stack end to end: two nodes over localhost TCP with Noise +
//! Yamux, a Relay sync stream, and a message delivered with its receipt.

use std::time::Duration;

use futures::StreamExt;
use relay_core::identity::Identity;
use relay_core::link::Link;
use relay_core::messaging::{APP_ID, TEXT};
use relay_core::net::{Event, Multiaddr, Net, relay_peer};
use relay_core::node::Node;
use tokio::sync::mpsc;

const T0: u64 = 1_800_000_000;

fn secret(id: &Identity) -> Identity {
    Identity::from_secret_bytes(&id.to_secret_bytes())
}

#[tokio::test(flavor = "multi_thread")]
async fn message_over_real_libp2p() {
    let (ia, ic) = (Identity::generate(), Identity::generate());
    let a = Node::open(":memory:", secret(&ia)).unwrap();
    let c = Node::open(":memory:", secret(&ic)).unwrap();
    a.add_contact(&ic.bundle(), "c").unwrap();
    c.add_contact(&ia.bundle(), "a").unwrap();
    a.send(&ic.peer_id(), APP_ID, TEXT, b"over libp2p", T0)
        .unwrap();

    // C listens; reports its address.
    let (addr_tx, mut addr_rx) = mpsc::unbounded_channel();
    let net_c = Net::spawn(&ic, &["/ip4/127.0.0.1/tcp/0".parse().unwrap()], move |e| {
        if let Event::Listening(a) = e {
            let _ = addr_tx.send(a);
        }
    })
    .unwrap();
    let mut incoming = net_c.incoming();
    let c_addr: Multiaddr = addr_rx.recv().await.unwrap();

    // A dials C and waits for the connection event.
    let (conn_tx, mut conn_rx) = mpsc::unbounded_channel();
    let net_a = Net::spawn(&ia, &[], move |e| {
        if let Event::Connected { peer, .. } = e {
            let _ = conn_tx.send(peer);
        }
    })
    .unwrap();
    net_a.dial(c_addr);
    let peer = tokio::time::timeout(Duration::from_secs(10), conn_rx.recv())
        .await
        .expect("connected")
        .unwrap();
    assert_eq!(
        peer,
        ic.peer_id(),
        "libp2p Noise authenticated C's Relay key"
    );

    let a_side = async {
        let stream = net_a.open(&peer).await.unwrap();
        let mut link = Link::open(stream, a.identity(), peer).await.unwrap();
        a.sync(&mut link, true, T0).await.unwrap()
    };
    let c_side = async {
        let (from, stream) = incoming.next().await.unwrap();
        let from = relay_peer(&from).unwrap();
        let mut link = Link::open(stream, c.identity(), from).await.unwrap();
        c.sync(&mut link, false, T0).await.unwrap()
    };
    let (sa, sc) = tokio::time::timeout(Duration::from_secs(20), async {
        tokio::join!(a_side, c_side)
    })
    .await
    .expect("sync finished");
    assert_eq!(sc.delivered, 1);
    assert_eq!(sa.receipts, 1);
    let got = c.messages(&ia.peer_id()).unwrap();
    assert_eq!(got[0].body, b"over libp2p");
}
