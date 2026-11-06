//! Node commands: a real Relay node backed by `relay_core::node`.

use std::path::PathBuf;
use std::time::{SystemTime, UNIX_EPOCH};

use futures::StreamExt;
use relay_core::identity::{Bundle, Identity, PeerId, from_hex, to_hex};
use relay_core::link::Link;
use relay_core::messaging::{APP_ID, MEDIA, TEXT};
use relay_core::net::{Event, Multiaddr, Net, relay_peer};
use relay_core::node::{Node, Status, SyncStats};
use tokio::sync::mpsc;

type R = Result<(), String>;

/// `None` = not a node command (caller prints usage).
pub async fn run(args: &[&str]) -> Option<R> {
    Some(match args {
        ["id"] => id(),
        ["add", contact, label] => add(contact, label),
        ["contacts"] => contacts(),
        ["block", label] => block(label),
        ["msg", label, text] => msg(label, text),
        ["file", label, path] => file(label, path),
        ["inbox", label] => inbox(label),
        ["serve", addr] => serve(addr).await,
        ["sync", target] => sync(target).await,
        _ => return None,
    })
}

fn home() -> PathBuf {
    std::env::var_os("RELAY_HOME")
        .map(PathBuf::from)
        .unwrap_or_else(|| PathBuf::from("relay-data"))
}

fn now() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_secs())
}

/// Loads or creates this installation's identity and opens its database.
fn open() -> Result<Node, String> {
    let dir = home();
    std::fs::create_dir_all(&dir).map_err(|e| format!("{}: {e}", dir.display()))?;
    // ponytail: key in a plain file is for the dev CLI only; the app keeps it
    // in Android Keystore / DPAPI (plan §4.5). Upgrade path: same 64 bytes there.
    let key = dir.join("identity.key");
    let me = match std::fs::read(&key) {
        Ok(b) => {
            let b: [u8; 64] = b.try_into().map_err(|_| "identity.key is corrupt")?;
            Identity::from_secret_bytes(&b)
        }
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
            let me = Identity::generate();
            // Write-then-rename so a crash never leaves a half-written key.
            let tmp = dir.join("identity.key.tmp");
            std::fs::write(&tmp, me.to_secret_bytes()).map_err(|e| e.to_string())?;
            std::fs::rename(&tmp, &key).map_err(|e| e.to_string())?;
            me
        }
        Err(e) => return Err(e.to_string()),
    };
    let db = dir.join("relay.db");
    Node::open(db.to_str().ok_or("data dir path is not UTF-8")?, me).map_err(|e| e.to_string())
}

/// Finds a contact by label, or by peer ID hex prefix.
fn find(node: &Node, who: &str) -> Result<PeerId, String> {
    let hits: Vec<PeerId> = node
        .contacts()
        .map_err(|e| e.to_string())?
        .into_iter()
        .filter(|c| c.label == who || to_hex(&c.bundle.id).starts_with(&who.to_lowercase()))
        .map(|c| c.bundle.id)
        .collect();
    match hits.as_slice() {
        [one] => Ok(*one),
        [] => Err(format!("no contact '{who}'")),
        _ => Err(format!("'{who}' matches several contacts")),
    }
}

fn id() -> R {
    let node = open()?;
    println!("peer id: {}", to_hex(&node.peer_id()));
    println!("contact: {}", to_hex(&node.identity().bundle().to_bytes()));
    Ok(())
}

fn add(contact: &str, label: &str) -> R {
    let bundle = from_hex(contact)
        .and_then(|b| Bundle::from_bytes(&b))
        .ok_or("invalid contact string (bad hex or signature)")?;
    open()?
        .add_contact(&bundle, label)
        .map_err(|e| e.to_string())?;
    println!("added {label}: {}", to_hex(&bundle.id));
    Ok(())
}

fn contacts() -> R {
    for c in open()?.contacts().map_err(|e| e.to_string())? {
        println!("{:<16} {:?}  {}", c.label, c.status, to_hex(&c.bundle.id));
    }
    Ok(())
}

fn block(who: &str) -> R {
    let node = open()?;
    let peer = find(&node, who)?;
    node.set_status(&peer, Status::Blocked)
        .map_err(|e| e.to_string())
}

fn msg(who: &str, text: &str) -> R {
    let node = open()?;
    let peer = find(&node, who)?;
    node.send(&peer, APP_ID, TEXT, text.as_bytes(), now())
        .map_err(|e| e.to_string())?;
    println!("queued for {who}; delivered on next sync (direct or via a carrier)");
    Ok(())
}

fn inbox(who: &str) -> R {
    let node = open()?;
    let peer = find(&node, who)?;
    for m in node.messages(&peer).map_err(|e| e.to_string())? {
        let dir = if m.outgoing { "->" } else { "<-" };
        let body = match m.content_type {
            TEXT => String::from_utf8_lossy(&m.body).into_owned(),
            t => format!("<content type {t}, {} bytes>", m.body.len()),
        };
        println!("{} {dir} [{}] {body}", m.created_at, m.status);
        // Attached file: export it (verifies every chunk + whole-file hash).
        if let Ok(Some(o)) = node.object(&m.id) {
            if o.complete && !m.outgoing {
                let out = home().join(format!("received-{}", o.name.replace(['/', '\\'], "_")));
                let f = std::fs::File::create(&out).map_err(|e| e.to_string())?;
                node.export_object(&m.id, f).map_err(|e| e.to_string())?;
                println!(
                    "   file {} ({} bytes) verified -> {}",
                    o.name,
                    o.size,
                    out.display()
                );
            } else {
                println!("   file {} {}/{} chunks", o.name, o.have, o.total);
            }
        }
    }
    Ok(())
}

fn file(label: &str, path: &str) -> R {
    let node = open()?;
    let to = find(&node, label)?;
    let f = std::fs::File::open(path).map_err(|e| format!("{path}: {e}"))?;
    let size = f.metadata().map_err(|e| e.to_string())?.len();
    let name = std::path::Path::new(path)
        .file_name()
        .map_or("file".into(), |n| n.to_string_lossy().into_owned());
    node.send_object(
        &to,
        APP_ID,
        MEDIA,
        name.as_bytes(),
        std::io::BufReader::new(f),
        size,
        "application/octet-stream",
        now(),
    )
    .map_err(|e| e.to_string())?;
    println!("queued {name} ({size} bytes) for {label}");
    Ok(())
}

fn report(node: &Node, peer: &PeerId, s: &SyncStats) {
    let name = node
        .contact(peer)
        .ok()
        .flatten()
        .map_or_else(|| format!("stranger {}", &to_hex(peer)[..12]), |c| c.label);
    println!(
        "synced with {name}: sent {}, new messages {}, carrying {} new, receipts {}, refused {} / by peer {}",
        s.sent, s.delivered, s.carried, s.receipts, s.refused, s.refused_by_peer
    );
}

/// libp2p address for `ip:port`, or for a Bluetooth peer bridged to loopback.
async fn target_addr(target: &str) -> Result<Multiaddr, String> {
    if let Some(bt) = target.strip_prefix("bt:") {
        #[cfg(windows)]
        {
            let addr = crate::bt_windows::parse_addr(bt).ok_or("bad Bluetooth address")?;
            let port = crate::bt_windows::bridge(addr)
                .await
                .map_err(|e| e.to_string())?;
            return format!("/ip4/127.0.0.1/tcp/{port}")
                .parse()
                .map_err(|e| format!("{e}"));
        }
        #[cfg(not(windows))]
        {
            let _ = bt;
            return Err("Bluetooth dialing is Windows-only for now".into());
        }
    }
    let a: std::net::SocketAddr = target
        .parse()
        .map_err(|_| "expected ip:port or bt:<addr>")?;
    let proto = if a.is_ipv4() { "ip4" } else { "ip6" };
    format!("/{proto}/{}/tcp/{}", a.ip(), a.port())
        .parse()
        .map_err(|e| format!("{e}"))
}

async fn sync(target: &str) -> R {
    let node = open()?;
    let me = Identity::from_secret_bytes(&node.identity().to_secret_bytes());
    let target = target_addr(target).await?;
    let want = target.clone();
    let (tx, mut rx) = mpsc::unbounded_channel();
    let net = Net::spawn(&me, &[], move |e| match e {
        // Only the peer we dialed (mDNS may connect others on the LAN first).
        Event::Connected { peer, addr } if addr.to_string().starts_with(&want.to_string()) => {
            let _ = tx.send(Ok(peer));
        }
        Event::Error(e) => {
            let _ = tx.send(Err(e));
        }
        Event::Discovered { peer, addr } => {
            if let Ok(n) = open() {
                let _ = n.set_addr(&peer, &addr.to_string());
            }
        }
        _ => {}
    })
    .map_err(|e| e.to_string())?;
    net.dial(target);
    let peer = tokio::time::timeout(std::time::Duration::from_secs(20), rx.recv())
        .await
        .map_err(|_| "connect timed out")?
        .ok_or("network stopped")??;
    let stream = net.open(&peer).await.map_err(|e| e.to_string())?;
    let mut link = Link::open(stream, node.identity(), peer)
        .await
        .map_err(|e| format!("bundle exchange: {e}"))?;
    let stats = node
        .sync(&mut link, true, now())
        .await
        .map_err(|e| e.to_string())?;
    report(&node, &link.peer.id, &stats);
    Ok(())
}

async fn serve(addr: &str) -> R {
    let node = open()?;
    let me = Identity::from_secret_bytes(&node.identity().to_secret_bytes());
    let my_id = node.peer_id();
    let listen = target_addr(addr).await?;
    let (tx, mut connected) = mpsc::unbounded_channel();
    let net = Net::spawn(&me, &[listen], move |e| match e {
        Event::Listening(a) => println!("listening on {a}"),
        Event::Connected { peer, addr } => {
            println!("connected {} via {addr}", &to_hex(&peer)[..12]);
            let _ = tx.send(peer);
        }
        Event::Error(e) => eprintln!("{e}"),
        Event::Discovered { peer, addr } => {
            println!("mdns found {} at {addr}", &to_hex(&peer)[..12]);
            if let Ok(n) = open() {
                let _ = n.set_addr(&peer, &addr.to_string());
            }
        }
        Event::Disconnected { .. } => {}
    })
    .map_err(|e| e.to_string())?;
    for (peer, a) in node.contact_addrs().map_err(|e| e.to_string())? {
        if let Ok(a) = a.parse() {
            net.remember(&peer, a);
        }
    }
    println!("{} serving (mDNS discovery on)", &to_hex(&my_id)[..12]);
    let mut incoming = net.incoming();
    // ponytail: one sync at a time (Node is single-owner). Fine for a CLI node.
    loop {
        let (stream, peer, initiator) = tokio::select! {
            Some((from, stream)) = incoming.next() => match relay_peer(&from) {
                Some(p) => (stream, p, false),
                None => continue,
            },
            Some(peer) = connected.recv() => {
                // Same rule as the app: the lower ID opens the sync stream.
                if my_id > peer {
                    continue;
                }
                match net.open(&peer).await {
                    Ok(s) => (s, peer, true),
                    Err(e) => { eprintln!("open: {e}"); continue; }
                }
            }
        };
        let res = async {
            let mut link = Link::open(stream, node.identity(), peer)
                .await
                .map_err(|e| format!("bundle exchange: {e}"))?;
            let stats = node
                .sync(&mut link, initiator, now())
                .await
                .map_err(|e| e.to_string())?;
            report(&node, &link.peer.id, &stats);
            Ok::<_, String>(())
        };
        if let Err(e) = tokio::time::timeout(std::time::Duration::from_secs(300), res)
            .await
            .unwrap_or_else(|_| Err("timed out".into()))
        {
            eprintln!("{}: {e}", &to_hex(&peer)[..12]);
        }
    }
}
