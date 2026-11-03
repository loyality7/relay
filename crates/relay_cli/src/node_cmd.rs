//! Node commands: a real Relay node backed by `relay_core::node`.

use std::path::PathBuf;
use std::time::{SystemTime, UNIX_EPOCH};

use relay_core::identity::{Bundle, Identity, PeerId, from_hex, to_hex};
use relay_core::messaging::{APP_ID, TEXT};
use relay_core::node::{Node, Status, SyncStats};
use relay_core::session::Session;
use tokio::net::TcpListener;

type R = Result<(), String>;

/// `None` = not a node command (caller prints usage).
pub async fn run(args: &[&str]) -> Option<R> {
    Some(match args {
        ["id"] => id(),
        ["add", contact, label] => add(contact, label),
        ["contacts"] => contacts(),
        ["block", label] => block(label),
        ["msg", label, text] => msg(label, text),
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
    }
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

async fn sync(target: &str) -> R {
    let node = open()?;
    let stream = crate::dial(target).await.map_err(|e| e.to_string())?;
    let mut s = Session::initiate(stream, node.identity())
        .await
        .map_err(|e| format!("handshake: {e}"))?;
    let stats = node
        .sync(&mut s, true, now())
        .await
        .map_err(|e| e.to_string())?;
    report(&node, &s.peer.id, &stats);
    Ok(())
}

async fn serve(addr: &str) -> R {
    let node = open()?;
    let listener = TcpListener::bind(addr).await.map_err(|e| e.to_string())?;
    println!(
        "{} serving on {}",
        &to_hex(&node.peer_id())[..12],
        listener.local_addr().map_err(|e| e.to_string())?
    );
    loop {
        let (stream, from) = listener.accept().await.map_err(|e| e.to_string())?;
        // ponytail: one peer at a time (Node is single-owner). Fine for a CLI
        // carrier; the app runs the node in an actor with a connection queue.
        let res = async {
            let mut s = Session::respond(stream, node.identity())
                .await
                .map_err(|e| format!("handshake: {e}"))?;
            let stats = node
                .sync(&mut s, false, now())
                .await
                .map_err(|e| e.to_string())?;
            report(&node, &s.peer.id, &stats);
            Ok::<_, String>(())
        };
        if let Err(e) = tokio::time::timeout(std::time::Duration::from_secs(60), res)
            .await
            .unwrap_or_else(|_| Err("timed out".into()))
        {
            eprintln!("{from}: {e}");
        }
    }
}
