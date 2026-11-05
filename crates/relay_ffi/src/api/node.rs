//! App-facing API. One node per process, owned by a global mutex.
//!
//! Every function except `generate_identity` blocks, so flutter_rust_bridge
//! runs it on its worker pool, never on the UI thread.
//! ponytail: one global lock; a long sync makes UI reads wait for it.
//! Upgrade path: node actor with a command queue if that becomes visible.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Mutex, MutexGuard, OnceLock};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use anyhow::{Context, Result, anyhow, bail};
use relay_core::identity::{Bundle, Identity, PeerId, from_hex, to_hex};
use relay_core::messaging::{APP_ID, TEXT};
use relay_core::node::{Node, SyncStats};
use relay_core::session::Session;
use tokio::net::{TcpListener, TcpStream};
use tokio::runtime::Runtime;

use crate::frb_generated::StreamSink;

static NODE: Mutex<Option<Node>> = Mutex::new(None);
static EVENTS: Mutex<Option<StreamSink<String>>> = Mutex::new(None);
static RT: OnceLock<Runtime> = OnceLock::new();
/// Nearby mode: peers met by discovery are added as unverified contacts.
static AUTO_ADD: AtomicBool = AtomicBool::new(false);
const SYNC_TIMEOUT: Duration = Duration::from_secs(60);

pub struct NodeInfo {
    pub peer_id: String,
    /// Shareable contact string (hex of the signed key bundle).
    pub contact: String,
}

pub struct ContactView {
    pub peer_id: String,
    pub label: String,
    pub status: String,
}

pub struct MessageView {
    pub outgoing: bool,
    pub text: String,
    pub status: String,
    pub created_at: u64,
}

#[flutter_rust_bridge::frb(init)]
pub fn init_app() {
    flutter_rust_bridge::setup_default_user_utils();
}

/// New identity secret (hex). The app stores it in platform secure storage.
#[flutter_rust_bridge::frb(sync)]
pub fn generate_identity() -> String {
    to_hex(&Identity::generate().to_secret_bytes())
}

/// Opens (or reopens) the node with the identity from secure storage.
pub fn open_node(data_dir: String, secret_hex: String) -> Result<NodeInfo> {
    let secret: [u8; 64] = from_hex(&secret_hex)
        .and_then(|b| b.try_into().ok())
        .context("identity secret is corrupt")?;
    std::fs::create_dir_all(&data_dir)?;
    let db = std::path::Path::new(&data_dir).join("relay.db");
    let node = Node::open(
        db.to_str().context("data dir is not UTF-8")?,
        Identity::from_secret_bytes(&secret),
    )?;
    let info = NodeInfo {
        peer_id: to_hex(&node.peer_id()),
        contact: to_hex(&node.identity().bundle().to_bytes()),
    };
    *NODE.lock().unwrap() = Some(node);
    Ok(info)
}

fn node() -> Result<MutexGuard<'static, Option<Node>>> {
    let g = NODE.lock().map_err(|_| anyhow!("node lock poisoned"))?;
    if g.is_none() {
        bail!("node not opened");
    }
    Ok(g)
}

fn peer(hex: &str) -> Result<PeerId> {
    from_hex(hex)
        .and_then(|b| b.try_into().ok())
        .context("bad peer id")
}

fn now() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_secs())
}

fn rt() -> &'static Runtime {
    RT.get_or_init(|| Runtime::new().expect("tokio runtime"))
}

pub fn add_contact(contact: String, label: String) -> Result<()> {
    let bundle = from_hex(&contact)
        .and_then(|b| Bundle::from_bytes(&b))
        .context("invalid contact string")?;
    node()?.as_ref().unwrap().add_contact(&bundle, &label)?;
    Ok(())
}

pub fn contacts() -> Result<Vec<ContactView>> {
    Ok(node()?
        .as_ref()
        .unwrap()
        .contacts()?
        .into_iter()
        .map(|c| ContactView {
            peer_id: to_hex(&c.bundle.id),
            label: c.label,
            status: format!("{:?}", c.status),
        })
        .collect())
}

pub fn send_text(peer_id: String, text: String) -> Result<()> {
    node()?
        .as_ref()
        .unwrap()
        .send(&peer(&peer_id)?, APP_ID, TEXT, text.as_bytes(), now())?;
    Ok(())
}

pub fn messages(peer_id: String) -> Result<Vec<MessageView>> {
    Ok(node()?
        .as_ref()
        .unwrap()
        .messages(&peer(&peer_id)?)?
        .into_iter()
        .filter(|m| m.app_id == APP_ID && m.content_type == TEXT)
        .map(|m| MessageView {
            outgoing: m.outgoing,
            text: String::from_utf8_lossy(&m.body).into_owned(),
            status: m.status,
            created_at: m.created_at,
        })
        .collect())
}

/// Sync reports from both directions, for the UI.
pub fn events(sink: StreamSink<String>) -> Result<()> {
    *EVENTS.lock().unwrap() = Some(sink);
    Ok(())
}

fn emit(line: String) {
    if let Some(sink) = EVENTS.lock().unwrap().as_ref() {
        let _ = sink.add(line);
    }
}

fn report(node: &Node, peer: &PeerId, s: &SyncStats) -> String {
    let name = node
        .contact(peer)
        .ok()
        .flatten()
        .map_or_else(|| format!("stranger {}", &to_hex(peer)[..12]), |c| c.label);
    format!(
        "synced with {name}: sent {}, new {}, carrying {}, receipts {}, refused {}/{}",
        s.sent, s.delivered, s.carried, s.receipts, s.refused, s.refused_by_peer
    )
}

/// Runs one sync over an already-connected stream.
fn sync_stream(stream: TcpStream, initiator: bool) -> Result<String> {
    let g = node()?;
    let node = g.as_ref().unwrap();
    rt().block_on(async {
        let work = async {
            let mut s = if initiator {
                Session::initiate(stream, node.identity()).await
            } else {
                Session::respond(stream, node.identity()).await
            }
            .context("handshake")?;
            if AUTO_ADD.load(Ordering::Relaxed) && node.contact(&s.peer.id)?.is_none() {
                let label = format!("nearby {}", &to_hex(&s.peer.id)[..6]);
                node.add_contact(&s.peer, &label)?;
                emit(format!("found {label}"));
            }
            let stats = node.sync(&mut s, initiator, now()).await?;
            Ok(report(node, &s.peer.id, &stats))
        };
        tokio::time::timeout(SYNC_TIMEOUT, work)
            .await
            .map_err(|_| anyhow!("sync timed out"))?
    })
}

/// Dials `ip:port` and syncs.
pub fn sync_with(target: String) -> Result<String> {
    let stream = rt().block_on(TcpStream::connect(&target))?;
    let line = sync_stream(stream, true)?;
    emit(line.clone());
    Ok(line)
}

/// Accepts peers on `0.0.0.0:port` in the background: hotspot/LAN peers and
/// the Bluetooth RFCOMM adapter (which pipes to 127.0.0.1:port).
pub fn start_server(port: u16) -> Result<()> {
    let listener = rt().block_on(TcpListener::bind(("0.0.0.0", port)))?;
    std::thread::Builder::new()
        .name("relay-server".into())
        .spawn(move || {
            loop {
                match rt().block_on(listener.accept()) {
                    Ok((stream, from)) => match sync_stream(stream, false) {
                        Ok(line) => emit(line),
                        Err(e) => emit(format!("{from}: {e:#}")),
                    },
                    Err(e) => {
                        emit(format!("server stopped: {e}"));
                        return;
                    }
                }
            }
        })?;
    Ok(())
}

/// Starts nearby discovery (UDP beacons on hotspot/LAN, see
/// `relay_core::discovery`). Each new nearby node is added as an unverified
/// contact and synced with; known ones are re-synced at most every 30 s.
pub fn start_discovery(sync_port: u16) -> Result<()> {
    AUTO_ADD.store(true, Ordering::Relaxed);
    let me = node()?.as_ref().unwrap().identity().bundle();
    std::thread::Builder::new()
        .name("relay-discovery".into())
        .spawn(move || {
            let mut last: std::collections::HashMap<PeerId, std::time::Instant> =
                Default::default();
            let res = relay_core::discovery::run(&me, sync_port, |peer, addr| {
                if last
                    .get(&peer.id)
                    .is_some_and(|t| t.elapsed() < Duration::from_secs(30))
                {
                    return;
                }
                last.insert(peer.id, std::time::Instant::now());
                let added = (|| -> Result<bool> {
                    let g = node()?;
                    let n = g.as_ref().unwrap();
                    if n.contact(&peer.id)?.is_some() {
                        return Ok(false);
                    }
                    n.add_contact(&peer, &format!("nearby {}", &to_hex(&peer.id)[..6]))?;
                    Ok(true)
                })();
                match added {
                    Ok(true) => emit(format!("found nearby {} at {addr}", &to_hex(&peer.id)[..6])),
                    Ok(false) => {}
                    Err(e) => return emit(format!("discovery: {e:#}")),
                }
                // Only the lower peer ID dials: each sync holds the node lock, so
                // two phones dialling each other at once would stall until timeout.
                if me.id > peer.id {
                    return;
                }
                if let Err(e) = sync_with(addr.to_string()) {
                    emit(format!("{addr}: {e:#}"));
                }
            });
            if let Err(e) = res {
                emit(format!("discovery stopped: {e}"));
            }
        })?;
    Ok(())
}

/// BLE advert payload for the Kotlin adapter to broadcast.
pub fn ble_beacon(psm: u16) -> Result<Vec<u8>> {
    let me = node()?.as_ref().unwrap().identity().bundle();
    Ok(relay_core::discovery::ble_beacon(&me, psm).to_vec())
}

/// Kotlin heard a BLE beacon: returns the PSM to dial, or None (not ours to
/// dial, malformed, or same advert seen in the last 30 s).
pub fn ble_should_dial(beacon: Vec<u8>) -> Result<Option<u16>> {
    static SEEN: Mutex<Option<std::collections::HashMap<Vec<u8>, std::time::Instant>>> =
        Mutex::new(None);
    let me = node()?.as_ref().unwrap().identity().bundle();
    let Some(psm) = relay_core::discovery::ble_should_dial(&me, &beacon) else {
        return Ok(None);
    };
    let mut g = SEEN.lock().unwrap();
    let seen = g.get_or_insert_with(Default::default);
    if seen
        .get(&beacon)
        .is_some_and(|t| t.elapsed() < Duration::from_secs(30))
    {
        return Ok(None);
    }
    seen.insert(beacon, std::time::Instant::now());
    Ok(Some(psm))
}
