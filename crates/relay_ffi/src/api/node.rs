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
use relay_core::link::Link;
use relay_core::messaging::{APP_ID, MEDIA, TEXT};
use relay_core::net::{Event, Multiaddr, Net, Stream, relay_peer};
use relay_core::node::{Node, SyncStats};
use tokio::runtime::Runtime;

use crate::frb_generated::StreamSink;

static NODE: Mutex<Option<Node>> = Mutex::new(None);
/// Database path + identity secret: each sync session opens its own
/// connection (SQLite WAL), so sessions with several peers run at once and
/// never block the UI.
static OPEN_ARGS: Mutex<Option<(String, [u8; 64])>> = Mutex::new(None);
/// Peers with a running session: at most one per peer.
static SESSIONS: Mutex<Option<std::collections::HashSet<PeerId>>> = Mutex::new(None);
/// Wakes the live session when a local message is queued, so it leaves now.
static WAKE: tokio::sync::Notify = tokio::sync::Notify::const_new();
/// Peers (first 4 ID bytes) with a live libp2p connection on any link.
static CONNECTED: Mutex<Option<std::collections::HashSet<[u8; 4]>>> = Mutex::new(None);
static NET: Mutex<Option<Net>> = Mutex::new(None);
/// Peers with a session supervisor running (this side opens their streams).
static SUPERVISED: Mutex<Option<std::collections::HashSet<PeerId>>> = Mutex::new(None);
/// Current best link per peer, for logs ("Wi-Fi" / "Bluetooth").
static VIA: Mutex<Option<std::collections::HashMap<PeerId, String>>> = Mutex::new(None);
static EVENTS: Mutex<Option<StreamSink<String>>> = Mutex::new(None);
/// Events emitted before the app attached its listener.
static EARLY: Mutex<Vec<String>> = Mutex::new(Vec::new());
static RT: OnceLock<Runtime> = OnceLock::new();
/// Nearby mode: peers met by discovery are added as unverified contacts.
static AUTO_ADD: AtomicBool = AtomicBool::new(false);
/// App data directory; received media is exported under `media/`.
static DATA_DIR: Mutex<String> = Mutex::new(String::new());
/// A handshake that hasn't finished by now is a dead link.
const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(20);
/// How often a nearby peer is re-synced. A BLE sync costs ~1 s of radio time.
/// ponytail: fixed poll; sync-on-send and battery-tiered intervals later.
const RESYNC: Duration = Duration::from_secs(5);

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
    pub id: String,
    pub outgoing: bool,
    pub text: String,
    pub status: String,
    pub created_at: u64,
}

#[flutter_rust_bridge::frb(init)]
pub fn init_app() {
    flutter_rust_bridge::setup_default_user_utils();
    // Library trace logs (yamux, libp2p) flood logcat and push our own lines out.
    log::set_max_level(log::LevelFilter::Info);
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
    *DATA_DIR.lock().unwrap() = data_dir.clone();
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
    *OPEN_ARGS.lock().unwrap() = Some((db.to_str().unwrap().to_string(), secret));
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

pub fn rename_contact(peer_id: String, label: String) -> Result<()> {
    let label = relay_core::link::clean_name(label.as_bytes());
    if label.is_empty() {
        return Err(anyhow!("name is empty"));
    }
    node()?
        .as_ref()
        .unwrap()
        .rename_contact(&peer(&peer_id)?, &label)?;
    Ok(())
}

pub fn remove_contact(peer_id: String) -> Result<()> {
    node()?.as_ref().unwrap().remove_contact(&peer(&peer_id)?)?;
    Ok(())
}

/// Our self-chosen name (any name, never a real ID); "" = none.
pub fn set_name(name: String) -> Result<()> {
    node()?.as_ref().unwrap().set_name(&name)?;
    Ok(())
}

pub fn my_name() -> Result<String> {
    Ok(node()?.as_ref().unwrap().name()?)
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
    WAKE.notify_one();
    Ok(())
}

pub fn messages(peer_id: String) -> Result<Vec<MessageView>> {
    Ok(node()?
        .as_ref()
        .unwrap()
        .messages(&peer(&peer_id)?)?
        .into_iter()
        .filter(|m| m.app_id == APP_ID && (m.content_type == TEXT || m.content_type == MEDIA))
        .map(|m| MessageView {
            id: to_hex(&m.id),
            outgoing: m.outgoing,
            text: String::from_utf8_lossy(&m.body).into_owned(),
            status: m.status,
            created_at: m.created_at,
        })
        .collect())
}

pub struct MediaView {
    pub name: String,
    pub mime: String,
    pub size: u64,
    /// Data chunks held / needed (total 0 until the index arrives).
    pub have: u32,
    pub total: u32,
    /// Decrypted file on disk once complete and verified; None before.
    pub path: Option<String>,
}

/// Encrypts a file and queues it to a contact; chunks move on later syncs.
pub fn send_file(peer_id: String, path: String, mime: String) -> Result<()> {
    let f = std::fs::File::open(&path).context("cannot open file")?;
    let size = f.metadata()?.len();
    let name = std::path::Path::new(&path)
        .file_name()
        .map_or("file".into(), |n| n.to_string_lossy().into_owned());
    node()?.as_ref().unwrap().send_object(
        &peer(&peer_id)?,
        APP_ID,
        MEDIA,
        name.as_bytes(),
        std::io::BufReader::new(f),
        size,
        &mime,
        now(),
    )?;
    WAKE.notify_one();
    Ok(())
}

pub struct StorageView {
    pub own_bytes: u64,
    pub carried_bytes: u64,
    pub carried_count: u64,
    pub carry_limit: u64,
    pub keep_days: u32,
    pub carrying: bool,
}

pub fn storage() -> Result<StorageView> {
    let s = node()?.as_ref().unwrap().storage()?;
    Ok(StorageView {
        own_bytes: s.own_bytes,
        carried_bytes: s.carried_bytes,
        carried_count: s.carried_count,
        carry_limit: s.carry_limit,
        keep_days: s.keep_days,
        carrying: s.carrying,
    })
}

/// Space for others' data (bytes); lowering it drops the oldest carried items.
pub fn set_carry_limit(bytes: u64) -> Result<()> {
    node()?.as_mut().unwrap().set_carry_limit(bytes)?;
    Ok(())
}

/// How long carried items and our unsent messages are kept (1..30 days).
pub fn set_keep_days(days: u32) -> Result<()> {
    node()?.as_mut().unwrap().set_keep_days(days, now())?;
    Ok(())
}

/// "Carry for others" switch; off also deletes everything carried.
pub fn set_carrying(on: bool) -> Result<()> {
    node()?.as_ref().unwrap().set_carry(on)?;
    Ok(())
}

/// Deletes a message and its file (also cancels an unsent or unfinished transfer).
pub fn delete_message(message_id: String) -> Result<()> {
    let id = from_hex(&message_id).context("bad message id")?;
    node()?.as_ref().unwrap().delete_message(&id)?;
    // Decrypted copy exported for viewing, if any.
    let dir = std::path::Path::new(&*DATA_DIR.lock().unwrap()).join("media");
    if let Ok(files) = std::fs::read_dir(&dir) {
        for f in files.flatten() {
            if f.file_name()
                .to_string_lossy()
                .starts_with(&format!("{message_id}."))
            {
                let _ = std::fs::remove_file(f.path());
            }
        }
    }
    Ok(())
}

/// Transfer state of a message's attachment. When complete, decrypts it
/// once into `<data_dir>/media/` (verified; temp file + rename) and returns the path.
pub fn media(message_id: String) -> Result<Option<MediaView>> {
    let id = from_hex(&message_id).context("bad message id")?;
    let g = node()?;
    let n = g.as_ref().unwrap();
    let Some(o) = n.object(&id)? else {
        return Ok(None);
    };
    let mut path = None;
    if o.complete || (o.total > 0 && o.have == o.total) {
        let dir = std::path::Path::new(&*DATA_DIR.lock().unwrap()).join("media");
        std::fs::create_dir_all(&dir)?;
        // Peer-chosen name: keep only the extension, never a path.
        let ext = std::path::Path::new(&o.name)
            .extension()
            .map(|e| {
                e.to_string_lossy()
                    .chars()
                    .filter(|c| c.is_ascii_alphanumeric())
                    .collect::<String>()
            })
            .unwrap_or_default();
        let out = dir.join(format!("{message_id}.{ext}"));
        if !out.exists() {
            let tmp = dir.join(format!("{message_id}.part"));
            n.export_object(&id, std::io::BufWriter::new(std::fs::File::create(&tmp)?))?;
            std::fs::rename(&tmp, &out)?;
        }
        path = Some(out.to_string_lossy().into_owned());
    }
    Ok(Some(MediaView {
        name: o.name,
        mime: o.mime,
        size: o.size,
        have: o.have as u32,
        total: o.total as u32,
        path,
    }))
}

/// Sync reports from both directions, for the UI.
pub fn events(sink: StreamSink<String>) -> Result<()> {
    // Flush what happened before the app attached (startup, listen addresses).
    for line in EARLY.lock().unwrap().drain(..) {
        let _ = sink.add(line);
    }
    *EVENTS.lock().unwrap() = Some(sink);
    Ok(())
}

fn emit(line: String) {
    match EVENTS.lock().unwrap().as_ref() {
        Some(sink) => {
            let _ = sink.add(line);
        }
        None => {
            let mut early = EARLY.lock().unwrap();
            if early.len() < 100 {
                early.push(line);
            }
        }
    }
}

fn report(node: &Node, peer: &PeerId, s: &SyncStats) -> String {
    let name = node
        .contact(peer)
        .ok()
        .flatten()
        .map_or_else(|| format!("stranger {}", &to_hex(peer)[..12]), |c| c.label);
    format!(
        "synced with {name}: sent {}, new {}, carrying {}, receipts {}, refused {}/{}, chunks {}{}{}",
        s.sent,
        s.delivered,
        s.carried,
        s.receipts,
        s.refused,
        s.refused_by_peer,
        s.chunks,
        if s.storage_full {
            ", storage full: media paused"
        } else {
            ""
        },
        if s.ended.is_empty() {
            String::new()
        } else {
            format!(", ended: {}", s.ended)
        }
    )
}

/// Removes the peer from SESSIONS when the session ends, however it ends.
struct SessionGuard(PeerId);
impl Drop for SessionGuard {
    fn drop(&mut self) {
        if let Some(s) = SESSIONS.lock().unwrap().as_mut() {
            s.remove(&self.0);
        }
    }
}

/// Runs a live sync session on a libp2p stream until the peer leaves, on its
/// own database connection. Returns "" if this peer already has a session.
fn run_session(stream: Stream, peer: PeerId, initiator: bool, via: String) -> Result<String> {
    // A session on an older link (Bluetooth being replaced by Wi-Fi) may still
    // be closing: wait briefly for it instead of dropping this one.
    let mut tries = 0;
    while !SESSIONS
        .lock()
        .unwrap()
        .get_or_insert_with(Default::default)
        .insert(peer)
    {
        tries += 1;
        if tries > 40 {
            return Ok(String::new());
        }
        std::thread::sleep(Duration::from_millis(250));
    }
    let _guard = SessionGuard(peer);
    let (path, secret) = OPEN_ARGS
        .lock()
        .unwrap()
        .clone()
        .context("node not opened")?;
    let node = &Node::open(&path, Identity::from_secret_bytes(&secret))?;
    rt().block_on(async {
        let mut link = tokio::time::timeout(
            HANDSHAKE_TIMEOUT,
            Link::open_named(stream, node.identity(), &node.name()?, peer),
        )
        .await
        .map_err(|_| anyhow!("bundle exchange timed out"))?
        .context("bundle exchange")?;
        let default = format!("nearby {}", &to_hex(&link.peer.id)[..6]);
        let named = if link.peer_name.is_empty() {
            default.clone()
        } else {
            link.peer_name.clone()
        };
        match node.contact(&link.peer.id)? {
            None if AUTO_ADD.load(Ordering::Relaxed) => {
                node.add_contact(&link.peer, &named)?;
                emit(format!("found {named}"));
            }
            // Auto label still in place: show the name they chose. A label
            // the user typed is never overwritten.
            Some(c) if c.label == default && named != default => {
                node.rename_contact(&link.peer.id, &named)?
            }
            _ => {}
        }
        emit(format!(
            "live with {} over {via}",
            node.contact(&link.peer.id)?
                .map_or("stranger".into(), |c| c.label),
        ));
        let stats = node.sync_live(&mut link, initiator, &now, &WAKE).await?;
        Ok(report(node, &link.peer.id, &stats))
    })
}

fn spawn_session(stream: Stream, peer: PeerId, initiator: bool, via: String) {
    let _ = std::thread::Builder::new()
        .name("relay-sync".into())
        .spawn(move || match run_session(stream, peer, initiator, via) {
            Ok(line) if line.is_empty() => {}
            Ok(line) => emit(line),
            Err(e) => emit(format!("sync: {e:#}")),
        });
}

fn connected(peer: &PeerId) -> bool {
    CONNECTED
        .lock()
        .unwrap()
        .as_ref()
        .is_some_and(|c| c.contains(&<[u8; 4]>::try_from(&peer[..4]).unwrap()))
}

/// Keeps a session running with `peer` while it is connected on any link:
/// if opening fails (e.g. during a Bluetooth -> Wi-Fi handover) or the
/// session ends, it starts again on the current best link.
fn supervise(peer: PeerId) {
    if !SUPERVISED
        .lock()
        .unwrap()
        .get_or_insert_with(Default::default)
        .insert(peer)
    {
        return; // already supervised
    }
    let _ = std::thread::Builder::new()
        .name("relay-supervise".into())
        .spawn(move || {
            while connected(&peer) {
                let Ok(n) = net() else { break };
                let pause = match rt().block_on(n.open(&peer)) {
                    Ok(stream) => {
                        let via = VIA
                            .lock()
                            .unwrap()
                            .as_ref()
                            .and_then(|m| m.get(&peer).cloned());
                        match run_session(stream, peer, true, via.unwrap_or_else(|| "link".into()))
                        {
                            Ok(line) if line.is_empty() => {}
                            Ok(line) => emit(line),
                            Err(e) => emit(format!("sync: {e:#}")),
                        }
                        // Live sessions end only when a link drops; one-shot peers
                        // (CLI) end each sync, so don't hammer them.
                        Duration::from_secs(3)
                    }
                    Err(_) => Duration::from_secs(1), // link switching: retry soon
                };
                std::thread::sleep(pause);
            }
            if let Some(s) = SUPERVISED.lock().unwrap().as_mut() {
                s.remove(&peer);
            }
        });
}

fn net() -> Result<Net> {
    NET.lock().unwrap().clone().context("network not started")
}

/// Dials `host:port` (Wi-Fi/LAN peer, or a Bluetooth loopback bridge). The
/// session starts when libp2p reports the connection.
pub fn sync_with(target: String) -> Result<String> {
    let addr: std::net::SocketAddr = target.parse().context("expected ip:port")?;
    let ma: Multiaddr = format!(
        "/{}/{}/tcp/{}",
        if addr.is_ipv4() { "ip4" } else { "ip6" },
        addr.ip(),
        addr.port()
    )
    .parse()?;
    net()?.dial(ma);
    Ok(format!("dialing {target}"))
}

/// Starts the libp2p network: listens on `port` (all interfaces; the
/// Bluetooth adapters bridge to 127.0.0.1:port), discovers LAN/hotspot peers
/// with mDNS, and runs a live sync session with every connected peer.
pub fn start_server(port: u16) -> Result<()> {
    let (me, my_id) = {
        let g = node()?;
        let n = g.as_ref().unwrap();
        (
            Identity::from_secret_bytes(&n.identity().to_secret_bytes()),
            n.peer_id(),
        )
    };
    let listen: Multiaddr = format!("/ip4/0.0.0.0/tcp/{port}").parse()?;
    let net = rt().block_on(async {
        Net::spawn(&me, &[listen], move |ev| match ev {
            Event::Connected { peer, addr } => {
                let via = if relay_core::net::is_bridge(&addr) {
                    "Bluetooth"
                } else {
                    "Wi-Fi"
                };
                CONNECTED
                    .lock()
                    .unwrap()
                    .get_or_insert_with(Default::default)
                    .insert(peer[..4].try_into().unwrap());
                VIA.lock()
                    .unwrap()
                    .get_or_insert_with(Default::default)
                    .insert(peer, via.to_string());
                // Only the lower ID opens the sync stream; the other accepts it.
                if my_id < peer {
                    supervise(peer);
                }
            }
            Event::Disconnected { peer } => {
                if let Some(c) = CONNECTED.lock().unwrap().as_mut() {
                    c.remove(&<[u8; 4]>::try_from(&peer[..4]).unwrap());
                }
            }
            Event::Listening(a) => emit(format!("listening on {a}")),
            Event::Discovered { peer, addr } => {
                if let Ok(g) = node() {
                    let _ = g.as_ref().map(|n| n.set_addr(&peer, &addr.to_string()));
                }
                emit(format!("mdns found {} at {addr}", &to_hex(&peer)[..6]))
            }
            Event::Error(e) => emit(e),
        })
        .map_err(|e| anyhow!("{e}"))
    })?;
    let mut incoming = net.incoming();
    for (peer, addr) in node()?.as_ref().unwrap().contact_addrs()? {
        if let Ok(a) = addr.parse() {
            net.remember(&peer, a);
        }
    }
    *NET.lock().unwrap() = Some(net);
    rt().spawn(async move {
        use futures::StreamExt;
        while let Some((peer_id, stream)) = incoming.next().await {
            if let Some(peer) = relay_peer(&peer_id) {
                let via = VIA
                    .lock()
                    .unwrap()
                    .as_ref()
                    .and_then(|m| m.get(&peer).cloned());
                spawn_session(stream, peer, false, via.unwrap_or_else(|| "link".into()));
            }
        }
    });
    Ok(())
}

/// Nearby mode: peers met on any link are added as unverified contacts.
/// (Discovery itself runs inside the network: mDNS on Wi-Fi, BLE via the app.)
pub fn start_discovery(sync_port: u16) -> Result<()> {
    let _ = sync_port;
    AUTO_ADD.store(true, Ordering::Relaxed);
    Ok(())
}

/// BLE advert payload for the Kotlin adapter to broadcast.
pub fn ble_beacon(psm: u16) -> Result<Vec<u8>> {
    let me = node()?.as_ref().unwrap().identity().bundle();
    Ok(relay_core::discovery::ble_beacon(&me, psm).to_vec())
}

/// Kotlin heard a BLE beacon: returns the PSM to dial, or None (not ours to
/// dial, malformed, or same advert seen in the last 5 s).
pub fn ble_should_dial(beacon: Vec<u8>) -> Result<Option<u16>> {
    static SEEN: Mutex<Option<std::collections::HashMap<Vec<u8>, std::time::Instant>>> =
        Mutex::new(None);
    let me = node()?.as_ref().unwrap().identity().bundle();
    let Some(psm) = relay_core::discovery::ble_should_dial(&me, &beacon) else {
        return Ok(None);
    };
    // Already connected on some link (Wi-Fi or Bluetooth): nothing to dial.
    let connected = CONNECTED
        .lock()
        .unwrap()
        .as_ref()
        .is_some_and(|c| c.contains(&<[u8; 4]>::try_from(&beacon[2..6]).unwrap()));
    if connected {
        return Ok(None);
    }
    let mut g = SEEN.lock().unwrap();
    let seen = g.get_or_insert_with(Default::default);
    if seen.get(&beacon).is_some_and(|t| t.elapsed() < RESYNC) {
        return Ok(None);
    }
    seen.insert(beacon, std::time::Instant::now());
    Ok(Some(psm))
}
