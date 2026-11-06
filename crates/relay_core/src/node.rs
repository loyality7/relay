//! A Relay node: contacts, outbox, store-and-forward and sync (plan §6.7).
//!
//! The node is application-agnostic: it moves envelopes tagged with an app ID
//! and stores opened messages; apps (e.g. [`crate::messaging`]) give meaning to
//! the body. Time is passed in (`now`, Unix seconds) because clocks are
//! untrusted and tests need to move them; every expiry tolerates `skew`.
//!
//! Sync runs over an authenticated [`Link`] in alternating turns. Each turn
//! sends every item the peer lacks, then `Done`. Items we sent are recorded as
//! handed over once the peer's next turn arrives (proof it read ours). Sync
//! ends after two empty turns in a row.

use std::collections::HashSet;

use futures::{AsyncRead, AsyncWrite};
use prost::Message as _;
use rusqlite::{Connection, OptionalExtension, params};
use tokio::sync::Notify;

use crate::Error;
use crate::atrest::StorageKey;
use crate::identity::{Bundle, Identity, PeerId};
use crate::link::Link;
use crate::object::{self, ChunkId, Chunks};
use crate::seal::{open, random_id, receipt, receipt_valid, seal};
use crate::store;
use crate::wire::{
    Chunk, Envelope, Kind, Manifest, Message, PROTOCOL_VERSION, Receipt, Refused, Want, Wire,
};

/// Default limits (plan §6.10). Tune after measurement.
#[derive(Clone, Debug)]
pub struct Limits {
    pub body: usize,
    pub envelope: usize,
    pub ttl: u64,
    pub hop_limit: u32,
    pub carrier_copies: u32,
    pub carry_per_peer: u64,
    pub carry_total: u64,
    /// Clock skew tolerated between peers.
    pub skew: u64,
    /// Free disk space Relay always leaves for the device itself.
    pub disk_reserve: u64,
}

/// Longest lifetime we accept on an envelope (senders choose up to this).
pub const MAX_TTL: u64 = 30 * 24 * 3600;

/// Storage settings and use, for the settings screen.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StorageInfo {
    /// Our own media (sent and received), bytes.
    pub own_bytes: u64,
    /// Held for others: envelopes + their media, bytes (counted against the limit).
    pub carried_bytes: u64,
    pub carried_count: u64,
    pub carry_limit: u64,
    pub keep_days: u32,
    pub carrying: bool,
}

impl Default for Limits {
    fn default() -> Self {
        Self {
            body: 64 * 1024,
            envelope: 128 * 1024,
            ttl: 7 * 24 * 3600,
            hop_limit: 3,
            carrier_copies: 2,
            carry_per_peer: 200 << 20,
            carry_total: 2 << 30,
            skew: 24 * 3600,
            disk_reserve: 500 << 20,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Status {
    Unverified = 0,
    Verified = 1,
    Blocked = 2,
}

impl Status {
    fn from_i64(v: i64) -> Self {
        match v {
            1 => Status::Verified,
            2 => Status::Blocked,
            _ => Status::Unverified,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Contact {
    pub bundle: Bundle,
    pub label: String,
    pub status: Status,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StoredMessage {
    pub id: Vec<u8>,
    pub peer: PeerId,
    pub outgoing: bool,
    pub app_id: u32,
    pub content_type: u32,
    pub body: Vec<u8>,
    pub created_at: u64,
    /// queued, sent, delivered, expired (outgoing) or received (incoming).
    pub status: String,
}

#[derive(Debug, Default, Clone, PartialEq, Eq)]
pub struct SyncStats {
    pub sent: usize,
    /// Messages addressed to us that we opened.
    pub delivered: usize,
    /// Envelopes we accepted to carry for others.
    pub carried: usize,
    pub receipts: usize,
    /// Our envelopes the peer refused.
    pub refused_by_peer: usize,
    /// Peer envelopes we refused.
    pub refused: usize,
    /// Object chunks received and verified.
    pub chunks: usize,
    /// Chunks rejected: hash didn't match their ID.
    pub bad_chunks: usize,
    /// Live sessions: why the link ended ("" = peer closed cleanly).
    pub ended: String,
    /// Media fetching paused: device storage is nearly full.
    pub storage_full: bool,
}

/// Transfer state of an object (photo, video, file) attached to a message.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ObjectInfo {
    pub name: String,
    pub mime: String,
    pub size: u64,
    /// Data chunks held / needed. `total` is 0 until the index arrives.
    pub have: usize,
    pub total: usize,
    pub complete: bool,
}

const ENVELOPE: i64 = 0;
const RECEIPT: i64 = 1;
const MAX_TURNS: usize = 16;
/// Most chunks a carrier will fetch for one envelope (512 MiB of media).
pub const MAX_CARRY_CHUNKS: usize = 4096;

/// Chunk IDs per Want (fits one session message: ~34 B each, 256 KiB max).
/// One Want covers ~900 MiB of media; the rest is asked after it arrives.
const MAX_WANT: usize = 7000;
/// Live sessions: longest wait between turns when both sides are idle.
pub const IDLE_TICK: std::time::Duration = std::time::Duration::from_secs(1);
/// Live sessions: silence this long means the link is dead.
const LIVE_DEAD: std::time::Duration = std::time::Duration::from_secs(15);
/// Items accepted from a peer in one turn; bounds memory and work per sync.
const MAX_ITEMS_PER_TURN: usize = 10_000;

/// Not `Sync`: one owner (task or thread) drives a node; the app wraps it in
/// a mutex or actor when several callers need it.
pub struct Node {
    me: Identity,
    db: Connection,
    /// Database file (":memory:" in tests); its folder is checked for free space.
    path: String,
    key: StorageKey,
    pub limits: Limits,
}

/// Per-sync bookkeeping.
#[derive(Default)]
struct Turn {
    replies: Vec<Kind>,
    pending: Vec<(i64, Vec<u8>)>,
    refused: HashSet<Vec<u8>>,
    /// Chunks we asked this peer for; only these are accepted.
    asked: HashSet<ChunkId>,
    /// Chunk IDs the peer asked for; streamed from disk on our next turn.
    serve: Vec<Vec<u8>>,
    stats: SyncStats,
}

impl Node {
    /// `path` is a SQLite file, or ":memory:" for tests.
    pub fn open(path: &str, me: Identity) -> Result<Self, Error> {
        let mut n = Self {
            key: StorageKey::derive(&me),
            me,
            db: store::open(path)?,
            path: path.to_string(),
            limits: Limits::default(),
        };
        if let Some(v) = n.setting("carry_limit")?.and_then(|v| v.parse().ok()) {
            n.limits.carry_total = v;
        }
        if let Some(d) = n.setting("keep_days")?.and_then(|v| v.parse::<u64>().ok()) {
            n.limits.ttl = d * 86400;
        }
        Ok(n)
    }

    fn setting(&self, key: &str) -> Result<Option<String>, Error> {
        Ok(self
            .db
            .query_row("SELECT value FROM settings WHERE key = ?1", [key], |r| {
                r.get(0)
            })
            .optional()?)
    }

    /// True if `need` bytes fit while leaving `disk_reserve` free. Unknown
    /// free space (odd filesystem) does not block; inserts still fail cleanly.
    fn disk_ok(&self, need: u64) -> bool {
        let dir = std::path::Path::new(&self.path)
            .parent()
            .filter(|d| !d.as_os_str().is_empty())
            .unwrap_or(std::path::Path::new("."));
        fs4::available_space(dir).map_or(true, |free| {
            free >= need.saturating_add(self.limits.disk_reserve)
        })
    }

    /// How much we hold for others (bytes). Lowering it drops the oldest
    /// carried items until under it. Separate from `set_keep_days` so two
    /// quick changes in the UI never overwrite each other.
    pub fn set_carry_limit(&mut self, carry_limit: u64) -> Result<(), Error> {
        self.db.execute(
            "INSERT OR REPLACE INTO settings (key, value) VALUES ('carry_limit', ?1)",
            [carry_limit.to_string()],
        )?;
        self.limits.carry_total = carry_limit;
        loop {
            let (_, used) = self.carrying()?;
            if used <= carry_limit {
                return Ok(());
            }
            // Trigger envelopes_drop_carried removes its chunks too.
            self.db.execute(
                "DELETE FROM envelopes WHERE id = (SELECT id FROM envelopes WHERE mine = 0 ORDER BY rowid LIMIT 1)",
                [],
            )?;
        }
    }

    /// How long we keep what we carry, and the lifetime of our own new
    /// messages (1..30 days). Lowering it also shortens what we already carry.
    pub fn set_keep_days(&mut self, keep_days: u32, now: u64) -> Result<(), Error> {
        if !(1..=30).contains(&keep_days) {
            return Err(Error::Invalid("keep days must be 1..30"));
        }
        self.db.execute(
            "INSERT OR REPLACE INTO settings (key, value) VALUES ('keep_days', ?1)",
            [keep_days.to_string()],
        )?;
        self.limits.ttl = keep_days as u64 * 86400;
        self.db.execute(
            "UPDATE envelopes SET expires_at = MIN(expires_at, ?1) WHERE mine = 0",
            [(now + self.limits.ttl) as i64],
        )?;
        Ok(())
    }

    pub fn storage(&self) -> Result<StorageInfo, Error> {
        let own_bytes: u64 = self.db.query_row(
            "SELECT COALESCE(SUM(LENGTH(data)), 0) FROM chunks WHERE id NOT IN (SELECT chunk_id FROM carried_chunks)",
            [],
            |r| r.get(0),
        )?;
        let (carried_count, carried_bytes) = self.carrying()?;
        Ok(StorageInfo {
            own_bytes,
            carried_bytes,
            carried_count,
            carry_limit: self.limits.carry_total,
            keep_days: (self.limits.ttl / 86400) as u32,
            carrying: self.carry_enabled()?,
        })
    }

    /// Deletes a message and its file. Incoming: frees the media (and stops
    /// an unfinished download). Outgoing: also cancels sending if no one has
    /// taken it yet; copies already handed to carriers or the recipient
    /// cannot be recalled.
    pub fn delete_message(&self, message_id: &[u8]) -> Result<(), Error> {
        let mut ids: Vec<Vec<u8>> = Vec::new();
        if let Some((m, _)) = self.manifest(message_id)? {
            ids.extend(m.index.iter().cloned());
            if let Ok(data) = object::data_ids(&m, self)? {
                ids.extend(data.iter().map(|id| id.to_vec()));
            }
        }
        let tx = self.db.unchecked_transaction()?;
        for id in &ids {
            tx.execute(
                "DELETE FROM chunks WHERE id = ?1 AND id NOT IN (SELECT chunk_id FROM carried_chunks)",
                [id],
            )?;
        }
        tx.execute("DELETE FROM objects WHERE message_id = ?1", [message_id])?;
        tx.execute(
            "DELETE FROM envelopes WHERE mine = 1 AND id = (SELECT envelope_id FROM messages WHERE id = ?1)",
            [message_id],
        )?;
        tx.execute("DELETE FROM messages WHERE id = ?1", [message_id])?;
        tx.commit()?;
        Ok(())
    }

    pub fn identity(&self) -> &Identity {
        &self.me
    }

    pub fn peer_id(&self) -> PeerId {
        self.me.peer_id()
    }

    // ---- contacts and settings ----

    /// Adds or updates a contact. A new encryption key for the same peer ID
    /// (key rotation) replaces the old bundle; blocked stays blocked.
    pub fn add_contact(&self, bundle: &Bundle, label: &str) -> Result<(), Error> {
        if bundle.id == self.peer_id() {
            return Err(Error::Invalid("cannot add yourself"));
        }
        self.db.execute(
            "INSERT INTO contacts (peer_id, bundle, label, status) VALUES (?1, ?2, ?3, 0)
             ON CONFLICT(peer_id) DO UPDATE SET bundle = ?2, label = ?3",
            params![&bundle.id[..], &bundle.to_bytes()[..], label],
        )?;
        Ok(())
    }

    pub fn set_status(&self, peer: &PeerId, status: Status) -> Result<(), Error> {
        let n = self.db.execute(
            "UPDATE contacts SET status = ?2 WHERE peer_id = ?1",
            params![&peer[..], status as i64],
        )?;
        if n == 0 {
            return Err(Error::Invalid("unknown contact"));
        }
        if status == Status::Blocked {
            // Stop carrying for them; drop anything they handed us.
            self.db.execute(
                "DELETE FROM envelopes WHERE mine = 0 AND from_peer = ?1",
                [&peer[..]],
            )?;
        }
        Ok(())
    }

    pub fn contact(&self, peer: &PeerId) -> Result<Option<Contact>, Error> {
        Ok(self
            .db
            .query_row(
                "SELECT bundle, label, status FROM contacts WHERE peer_id = ?1",
                [&peer[..]],
                |r| {
                    Ok((
                        r.get::<_, Vec<u8>>(0)?,
                        r.get::<_, String>(1)?,
                        r.get::<_, i64>(2)?,
                    ))
                },
            )
            .optional()?
            .and_then(|(b, label, s)| {
                Some(Contact {
                    bundle: Bundle::from_bytes(&b)?,
                    label,
                    status: Status::from_i64(s),
                })
            }))
    }

    pub fn contacts(&self) -> Result<Vec<Contact>, Error> {
        let mut st = self
            .db
            .prepare("SELECT bundle, label, status FROM contacts ORDER BY label")?;
        let rows = st.query_map([], |r| {
            Ok((
                r.get::<_, Vec<u8>>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, i64>(2)?,
            ))
        })?;
        let mut out = Vec::new();
        for row in rows {
            let (b, label, s) = row?;
            // Bundles were verified on insert; skip a row only if the DB was tampered with.
            if let Some(bundle) = Bundle::from_bytes(&b) {
                out.push(Contact {
                    bundle,
                    label,
                    status: Status::from_i64(s),
                });
            }
        }
        Ok(out)
    }

    /// Renames a contact (local label only).
    pub fn rename_contact(&self, peer: &PeerId, label: &str) -> Result<(), Error> {
        let n = self.db.execute(
            "UPDATE contacts SET label = ?2 WHERE peer_id = ?1",
            params![&peer[..], label],
        )?;
        if n == 0 {
            return Err(Error::Invalid("unknown contact"));
        }
        Ok(())
    }

    /// Forgets a contact and our chat with them. Envelopes we carry for
    /// others are untouched.
    pub fn remove_contact(&self, peer: &PeerId) -> Result<(), Error> {
        self.db
            .execute("DELETE FROM messages WHERE peer = ?1", [&peer[..]])?;
        self.db
            .execute("DELETE FROM contacts WHERE peer_id = ?1", [&peer[..]])?;
        Ok(())
    }

    /// Remembers where `peer` was last seen on the LAN (a multiaddr).
    pub fn set_addr(&self, peer: &PeerId, addr: &str) -> Result<(), Error> {
        self.db.execute(
            "INSERT OR REPLACE INTO peer_addrs (peer, addr) VALUES (?1, ?2)",
            params![&peer[..], addr],
        )?;
        Ok(())
    }

    /// Last known addresses of our contacts (blocked ones left out).
    pub fn contact_addrs(&self) -> Result<Vec<(PeerId, String)>, Error> {
        let mut st = self.db.prepare(
            "SELECT a.peer, a.addr FROM peer_addrs a JOIN contacts c ON c.peer_id = a.peer
             WHERE c.status != 2",
        )?;
        let rows = st.query_map([], |r| {
            Ok((r.get::<_, Vec<u8>>(0)?, r.get::<_, String>(1)?))
        })?;
        let mut out = Vec::new();
        for row in rows {
            let (p, a) = row?;
            if let Ok(p) = PeerId::try_from(&p[..]) {
                out.push((p, a));
            }
        }
        Ok(out)
    }

    /// Our self-chosen name, shown to peers we link with ("" = none).
    pub fn set_name(&self, name: &str) -> Result<(), Error> {
        self.db.execute(
            "INSERT OR REPLACE INTO settings (key, value) VALUES ('name', ?1)",
            [crate::link::clean_name(name.as_bytes())],
        )?;
        Ok(())
    }

    pub fn name(&self) -> Result<String, Error> {
        Ok(self
            .db
            .query_row("SELECT value FROM settings WHERE key = 'name'", [], |r| {
                r.get(0)
            })
            .optional()?
            .unwrap_or_default())
    }

    /// "Carry for contacts" (default on).
    pub fn set_carry(&self, on: bool) -> Result<(), Error> {
        self.db.execute(
            "INSERT OR REPLACE INTO settings (key, value) VALUES ('carry', ?1)",
            [if on { "1" } else { "0" }],
        )?;
        if !on {
            self.db
                .execute("DELETE FROM envelopes WHERE mine = 0", [])?;
        }
        Ok(())
    }

    fn carry_enabled(&self) -> Result<bool, Error> {
        let v: Option<String> = self
            .db
            .query_row("SELECT value FROM settings WHERE key = 'carry'", [], |r| {
                r.get(0)
            })
            .optional()?;
        Ok(v.as_deref() != Some("0"))
    }

    // ---- messages ----

    /// Queues a message to a contact. Returns the message ID.
    pub fn send(
        &self,
        to: &PeerId,
        app_id: u32,
        content_type: u32,
        body: &[u8],
        now: u64,
    ) -> Result<Vec<u8>, Error> {
        self.send_inner(to, app_id, content_type, body, None, now)
    }

    /// Encrypts `size` bytes from `src` into chunks and queues a message
    /// carrying the sealed manifest; `body` is the caption (file name). The
    /// recipient pulls chunks during sync and resumes where it stopped.
    /// Returns the message ID.
    #[allow(clippy::too_many_arguments)]
    pub fn send_object(
        &self,
        to: &PeerId,
        app_id: u32,
        content_type: u32,
        body: &[u8],
        src: impl std::io::Read,
        size: u64,
        mime: &str,
        now: u64,
    ) -> Result<Vec<u8>, Error> {
        if !self.disk_ok(size) {
            return Err(Error::Invalid("storage full"));
        }
        let expires = (now + self.limits.ttl) as i64;
        let name = String::from_utf8_lossy(body);
        let tx = self.db.unchecked_transaction()?;
        let m = object::encrypt(src, size, &name, mime, |id, ct| {
            tx.execute(
                "INSERT OR IGNORE INTO chunks (id, data, expires_at) VALUES (?1, ?2, ?3)",
                params![&id[..], ct, expires],
            )?;
            Ok(())
        })?;
        tx.commit()?;
        self.send_inner(to, app_id, content_type, body, Some(m), now)
    }

    fn send_inner(
        &self,
        to: &PeerId,
        app_id: u32,
        content_type: u32,
        body: &[u8],
        object: Option<Manifest>,
        now: u64,
    ) -> Result<Vec<u8>, Error> {
        if body.len() > self.limits.body {
            return Err(Error::Invalid("message body too large"));
        }
        let c = self.contact(to)?.ok_or(Error::Invalid("unknown contact"))?;
        if c.status == Status::Blocked {
            return Err(Error::Invalid("contact is blocked"));
        }
        let id = random_id();
        let msg = Message {
            id: id.clone(),
            created_at: now,
            app_id,
            content_type,
            body: body.to_vec(),
            object: object
                .as_ref()
                .map(|m| m.encode_to_vec())
                .unwrap_or_default(),
            ..Default::default()
        };
        let mut env = seal(
            &self.me,
            &c.bundle,
            msg,
            now + self.limits.ttl,
            self.limits.hop_limit,
        )?;
        if env.encoded_len() > self.limits.envelope {
            return Err(Error::Invalid("envelope too large"));
        }
        if let Some(m) = &object {
            // Let carriers fetch the chunks too (objects too big to carry go direct only).
            if let Ok(data) = object::data_ids(m, self)?
                && m.index.len() + data.len() <= MAX_CARRY_CHUNKS
            {
                env.chunks = m
                    .index
                    .iter()
                    .cloned()
                    .chain(data.iter().map(|id| id.to_vec()))
                    .collect();
            }
        }
        let data = env.encode_to_vec();
        let tx = self.db.unchecked_transaction()?;
        tx.execute(
            "INSERT INTO envelopes (id, destination, data, hop_limit, expires_at, mine, from_peer, size)
             VALUES (?1, ?2, ?3, ?4, ?5, 1, NULL, ?6)",
            params![env.id, env.destination, data, env.hop_limit, env.expires_at, data.len()],
        )?;
        tx.execute(
            "INSERT INTO seen (id, expires_at) VALUES (?1, ?2)",
            params![env.id, env.expires_at],
        )?;
        tx.execute(
            "INSERT INTO messages (id, peer, outgoing, app_id, content_type, body, created_at, received_at, envelope_id, status)
             VALUES (?1, ?2, 1, ?3, ?4, ?5, ?6, NULL, ?7, 'queued')",
            params![id, &to[..], app_id, content_type, self.key.seal(&id, body), now, env.id],
        )?;
        if let Some(m) = object {
            tx.execute(
                "INSERT INTO objects (message_id, manifest, outgoing, complete) VALUES (?1, ?2, 1, 1)",
                params![id, self.key.seal(&id, &m.encode_to_vec())],
            )?;
        }
        tx.commit()?;
        Ok(id)
    }

    // ---- objects ----

    fn manifest(&self, message_id: &[u8]) -> Result<Option<(Manifest, bool)>, Error> {
        let row: Option<(Vec<u8>, bool)> = self
            .db
            .query_row(
                "SELECT manifest, complete FROM objects WHERE message_id = ?1",
                [message_id],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .optional()?;
        let Some((sealed, complete)) = row else {
            return Ok(None);
        };
        let m = Manifest::decode(&self.key.open(message_id, &sealed)?[..])?;
        Ok(Some((m, complete)))
    }

    fn has_chunk(&self, id: &[u8]) -> Result<bool, Error> {
        Ok(self.db.query_row(
            "SELECT EXISTS(SELECT 1 FROM chunks WHERE id = ?1)",
            [id],
            |r| r.get(0),
        )?)
    }

    /// Transfer state of the object attached to `message_id`, if any.
    pub fn object(&self, message_id: &[u8]) -> Result<Option<ObjectInfo>, Error> {
        let Some((m, complete)) = self.manifest(message_id)? else {
            return Ok(None);
        };
        let (have, total) = match object::data_ids(&m, self)? {
            Ok(ids) => {
                let mut have = 0;
                for id in &ids {
                    have += self.has_chunk(id)? as usize;
                }
                (have, ids.len())
            }
            Err(_) => (0, 0),
        };
        Ok(Some(ObjectInfo {
            name: m.name,
            mime: m.mime,
            size: m.size,
            have,
            total,
            complete,
        }))
    }

    /// Writes the decrypted object to `out`, verifying every chunk and the
    /// whole-file hash. Write to a temp file and rename on success.
    pub fn export_object(&self, message_id: &[u8], out: impl std::io::Write) -> Result<(), Error> {
        let (m, _) = self
            .manifest(message_id)?
            .ok_or(Error::Invalid("no object on this message"))?;
        object::export(&m, self, out)
    }

    /// Chunk IDs still needed for incoming objects, at most `limit`, skipping
    /// ones already asked this sync. Marks finished objects complete.
    fn wants(&self, asked: &HashSet<ChunkId>, limit: usize) -> Result<Vec<ChunkId>, Error> {
        let pending: Vec<Vec<u8>> = self
            .db
            .prepare("SELECT message_id FROM objects WHERE outgoing = 0 AND complete = 0")?
            .query_map([], |r| r.get(0))?
            .collect::<Result<_, _>>()?;
        let mut out = Vec::new();
        for mid in pending {
            let Some((m, _)) = self.manifest(&mid)? else {
                continue;
            };
            let missing = match object::data_ids(&m, self)? {
                Err(index) => index,
                Ok(ids) => {
                    let mut missing = Vec::new();
                    for id in ids {
                        if !self.has_chunk(&id)? {
                            missing.push(id);
                        }
                    }
                    if missing.is_empty() {
                        // Whole file here: release the held receipt now.
                        let tx = self.db.unchecked_transaction()?;
                        let held: Option<Vec<u8>> = tx.query_row(
                            "SELECT receipt FROM objects WHERE message_id = ?1",
                            [&mid],
                            |r| r.get(0),
                        )?;
                        if let Some(data) = held {
                            let r = Receipt::decode(&data[..])?;
                            tx.execute(
                                "INSERT OR IGNORE INTO receipts (envelope_id, data, expires_at) VALUES (?1, ?2, ?3)",
                                params![r.envelope_id, data, r.expires_at],
                            )?;
                        }
                        tx.execute(
                            "UPDATE objects SET complete = 1, receipt = NULL WHERE message_id = ?1",
                            [&mid],
                        )?;
                        tx.commit()?;
                    }
                    missing
                }
            };
            for id in missing {
                if out.len() == limit {
                    return Ok(out);
                }
                if !asked.contains(&id) {
                    out.push(id);
                }
            }
        }
        // Chunks of envelopes we carry for others.
        let carried: Vec<Vec<u8>> = self
            .db
            .prepare(
                "SELECT DISTINCT chunk_id FROM carried_chunks
                 WHERE chunk_id NOT IN (SELECT id FROM chunks)",
            )?
            .query_map([], |r| r.get(0))?
            .collect::<Result<_, _>>()?;
        for id in carried {
            if out.len() == limit {
                break;
            }
            if let Ok(id) = ChunkId::try_from(&id[..])
                && !asked.contains(&id)
            {
                out.push(id);
            }
        }
        Ok(out)
    }

    /// Conversation with `peer`, oldest first.
    pub fn messages(&self, peer: &PeerId) -> Result<Vec<StoredMessage>, Error> {
        let mut st = self.db.prepare(
            "SELECT id, peer, outgoing, app_id, content_type, body, created_at, status
             FROM messages WHERE peer = ?1 ORDER BY created_at, rowid",
        )?;
        let rows = st.query_map([&peer[..]], |r| {
            Ok(StoredMessage {
                id: r.get(0)?,
                peer: r.get::<_, Vec<u8>>(1)?.try_into().unwrap_or([0; 32]),
                outgoing: r.get(2)?,
                app_id: r.get(3)?,
                content_type: r.get(4)?,
                body: r.get(5)?,
                created_at: r.get(6)?,
                status: r.get(7)?,
            })
        })?;
        let mut out: Vec<StoredMessage> = rows.collect::<Result<_, _>>()?;
        for m in &mut out {
            m.body = self.key.open(&m.id, &m.body)?;
        }
        Ok(out)
    }

    /// Bytes we have carried for `peer` in total (resource counter, plan §1.4).
    pub fn bytes_carried_for(&self, peer: &PeerId) -> Result<u64, Error> {
        Ok(self
            .db
            .query_row(
                "SELECT bytes_carried FROM usage WHERE peer = ?1",
                [&peer[..]],
                |r| r.get(0),
            )
            .optional()?
            .unwrap_or(0))
    }

    /// Envelopes held for others (count, bytes). Never includes plaintext.
    pub fn carrying(&self) -> Result<(u64, u64), Error> {
        Ok(self.db.query_row(
            "SELECT COUNT(*), COALESCE(SUM(size), 0) FROM envelopes WHERE mine = 0",
            [],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )?)
    }

    /// Deletes everything past expiry (+ skew). Run periodically.
    pub fn purge(&self, now: u64) -> Result<(), Error> {
        let cutoff = now.saturating_sub(self.limits.skew) as i64;
        let tx = self.db.unchecked_transaction()?;
        tx.execute(
            "UPDATE messages SET status = 'expired' WHERE outgoing = 1 AND status IN ('queued', 'sent')
             AND envelope_id IN (SELECT id FROM envelopes WHERE expires_at < ?1)",
            [cutoff],
        )?;
        tx.execute("DELETE FROM envelopes WHERE expires_at < ?1", [cutoff])?;
        tx.execute("DELETE FROM receipts WHERE expires_at < ?1", [cutoff])?;
        tx.execute("DELETE FROM seen WHERE expires_at < ?1", [cutoff])?;
        tx.execute("DELETE FROM chunks WHERE expires_at < ?1", [cutoff])?;
        tx.execute(
            "DELETE FROM handoffs WHERE id NOT IN (SELECT id FROM seen)",
            [],
        )?;
        tx.commit()?;
        Ok(())
    }

    // ---- sync ----

    /// Exchanges envelopes and receipts with the authenticated peer.
    /// `initiator` must be true on exactly one side.
    pub async fn sync<S: AsyncRead + AsyncWrite + Unpin>(
        &self,
        s: &mut Link<S>,
        initiator: bool,
        now: u64,
    ) -> Result<SyncStats, Error> {
        self.run(s, initiator, &|| now, None).await
    }

    /// Live session for a peer in range: the same turns as [`Node::sync`],
    /// but it never ends on its own. When both sides are idle, each turn waits
    /// up to [`IDLE_TICK`] or until `wake` fires (new local message), so new
    /// messages leave within about a second and media streams without
    /// reconnecting. Ends when the peer closes the link (Ok) or on error.
    /// Both sides must run live. `now` is read per turn.
    pub async fn sync_live<S: AsyncRead + AsyncWrite + Unpin>(
        &self,
        s: &mut Link<S>,
        initiator: bool,
        now: &dyn Fn() -> u64,
        wake: &Notify,
    ) -> Result<SyncStats, Error> {
        match self.run(s, initiator, now, Some(wake)).await {
            // Link dropped (peer left range) mid-read or mid-write: normal end.
            // Anything unconfirmed is still queued and goes on the next link.
            Err(Error::Io(e)) => Ok(SyncStats {
                ended: e.to_string(),
                ..Default::default()
            }),
            r => r,
        }
    }

    async fn run<S: AsyncRead + AsyncWrite + Unpin>(
        &self,
        s: &mut Link<S>,
        initiator: bool,
        clock: &dyn Fn() -> u64,
        live: Option<&Notify>,
    ) -> Result<SyncStats, Error> {
        let peer = s.peer.id;
        if self.contact(&peer)?.map(|c| c.status) == Some(Status::Blocked) {
            return Err(Error::Invalid("peer is blocked"));
        }
        self.purge(clock())?;
        let mut t = Turn::default();
        let mut my_turn = initiator;
        let mut empty_turns = 0;
        let mut turns = 0;
        let mut idle_ticks = 0;
        loop {
            if live.is_none() && turns == MAX_TURNS {
                break;
            }
            turns += 1;
            let now = clock();
            if my_turn && empty_turns >= 2 {
                let Some(wake) = live else { break };
                let woke = tokio::select! {
                    _ = wake.notified() => true,
                    _ = tokio::time::sleep(IDLE_TICK) => false,
                };
                idle_ticks += 1;
                // Retry chunks a peer lacked: on new data, else every ~30 s.
                if woke || idle_ticks % 30 == 0 {
                    t.asked.clear();
                }
            }
            let n = if my_turn {
                let mut items = std::mem::take(&mut t.replies);
                // wants() first: it also marks finished objects complete and
                // releases their held receipts, which outgoing() then sends.
                let want = if self.disk_ok(64 * object::CHUNK as u64) {
                    self.wants(&t.asked, MAX_WANT)?
                } else {
                    t.stats.storage_full = true;
                    Vec::new()
                };
                for (kind, id, item) in self.outgoing(&peer, &t.refused)? {
                    t.pending.push((kind, id));
                    items.push(item);
                }
                if !want.is_empty() {
                    t.asked.extend(want.iter().copied());
                    let ids = want.iter().map(|id| id.to_vec()).collect();
                    items.push(Kind::Want(Want { ids }));
                }
                for item in &items {
                    send(s, item.clone()).await?;
                }
                // Stream every chunk the peer asked for, back to back, read
                // one at a time from disk (flat memory). Speed is set by the
                // link's own flow control (TCP congestion control, L2CAP credits).
                let mut streamed = 0;
                for id in std::mem::take(&mut t.serve) {
                    if let Some(data) = self.get(&id)? {
                        send(s, Kind::Chunk(Chunk { id, data })).await?;
                        streamed += 1;
                    }
                }
                send(s, Kind::Done(true)).await?;
                t.stats.sent += items.len();
                items.len() + streamed
            } else {
                let mut n = 0;
                loop {
                    let raw = match live {
                        // Live: the peer speaks at least every IDLE_TICK, so
                        // silence means the link died without closing.
                        Some(_) => tokio::time::timeout(LIVE_DEAD, s.recv())
                            .await
                            .map_err(|_| Error::Io(std::io::ErrorKind::TimedOut.into()))??,
                        None => s.recv().await?,
                    };
                    let Some(raw) = raw else {
                        if live.is_some() {
                            return Ok(t.stats); // peer left range: normal end
                        }
                        return Err(Error::Invalid("peer closed during sync"));
                    };
                    let w = Wire::decode(&raw[..])?;
                    if w.version != PROTOCOL_VERSION {
                        return Err(Error::Invalid("unsupported protocol version"));
                    }
                    match w.kind.ok_or(Error::Invalid("empty wire message"))? {
                        Kind::Done(_) => break,
                        k => {
                            n += 1;
                            if n > MAX_ITEMS_PER_TURN {
                                return Err(Error::Invalid("peer sent too many items"));
                            }
                            self.handle(&peer, k, now, &mut t)?;
                        }
                    }
                }
                // The peer finished reading our last turn before writing this one.
                self.commit(&peer, &mut t.pending)?;
                n
            };
            empty_turns = if n == 0 { empty_turns + 1 } else { 0 };
            // One-shot sync: both sides stop after the same two empty turns.
            if live.is_none() && empty_turns >= 2 {
                break;
            }
            my_turn = !my_turn;
        }
        Ok(t.stats)
    }

    /// Items `peer` lacks: envelopes for it, carrier copies, and receipts.
    fn outgoing(
        &self,
        peer: &PeerId,
        refused: &HashSet<Vec<u8>>,
    ) -> Result<Vec<(i64, Vec<u8>, Kind)>, Error> {
        let carrier = matches!(
            self.contact(peer)?.map(|c| c.status),
            Some(Status::Unverified | Status::Verified)
        );
        let mut out = Vec::new();
        let mut st = self.db.prepare(
            "SELECT e.id, e.destination, e.data, e.hop_limit,
                    (SELECT COUNT(*) FROM handoffs h WHERE h.kind = 0 AND h.id = e.id
                       AND h.given = 1 AND h.peer != e.destination)
             FROM envelopes e
             WHERE NOT EXISTS (SELECT 1 FROM handoffs h WHERE h.kind = 0 AND h.id = e.id AND h.peer = ?1)",
        )?;
        let rows = st.query_map([&peer[..]], |r| {
            Ok((
                r.get::<_, Vec<u8>>(0)?,
                r.get::<_, Vec<u8>>(1)?,
                r.get::<_, Vec<u8>>(2)?,
                r.get::<_, u32>(3)?,
                r.get::<_, u32>(4)?,
            ))
        })?;
        for row in rows {
            let (id, dest, data, hops, copies) = row?;
            if refused.contains(&id) {
                continue;
            }
            let mut env = Envelope::decode(&data[..])?;
            if dest != peer[..] {
                if !carrier || hops == 0 || copies >= self.limits.carrier_copies {
                    continue;
                }
                env.hop_limit = hops - 1;
            }
            out.push((ENVELOPE, id, Kind::Envelope(env)));
        }
        let mut st = self.db.prepare(
            "SELECT r.envelope_id, r.data FROM receipts r
             WHERE NOT EXISTS (SELECT 1 FROM handoffs h WHERE h.kind = 1 AND h.id = r.envelope_id AND h.peer = ?1)",
        )?;
        let rows = st.query_map([&peer[..]], |r| {
            Ok((r.get::<_, Vec<u8>>(0)?, r.get::<_, Vec<u8>>(1)?))
        })?;
        for row in rows {
            let (id, data) = row?;
            out.push((RECEIPT, id, Kind::Receipt(Receipt::decode(&data[..])?)));
        }
        Ok(out)
    }

    fn commit(&self, peer: &PeerId, pending: &mut Vec<(i64, Vec<u8>)>) -> Result<(), Error> {
        let tx = self.db.unchecked_transaction()?;
        for (kind, id) in pending.drain(..) {
            tx.execute(
                "INSERT OR IGNORE INTO handoffs (kind, id, peer, given) VALUES (?1, ?2, ?3, 1)",
                params![kind, id, &peer[..]],
            )?;
            if kind == ENVELOPE {
                tx.execute(
                    "UPDATE messages SET status = 'sent' WHERE envelope_id = ?1 AND status = 'queued'",
                    [&id],
                )?;
            }
        }
        tx.commit()?;
        Ok(())
    }

    fn handle(&self, peer: &PeerId, kind: Kind, now: u64, t: &mut Turn) -> Result<(), Error> {
        match kind {
            Kind::Envelope(env) => {
                if let Err(reason) = self.accept_envelope(peer, &env, now, &mut t.stats)? {
                    t.stats.refused += 1;
                    t.replies.push(Kind::Refused(Refused {
                        envelope_id: env.id,
                        reason: reason.to_string(),
                    }));
                }
            }
            Kind::Receipt(r) => self.accept_receipt(peer, &r, &mut t.stats)?,
            Kind::Refused(r) => {
                t.pending
                    .retain(|(k, id)| !(*k == ENVELOPE && *id == r.envelope_id));
                t.refused.insert(r.envelope_id);
                t.stats.refused_by_peer += 1;
            }
            Kind::Want(w) => {
                // IDs only (32 B each); data is read from disk when streamed.
                let room = MAX_WANT.saturating_sub(t.serve.len());
                t.serve
                    .extend(w.ids.into_iter().filter(|id| id.len() == 32).take(room));
            }
            Kind::Chunk(c) => {
                let Ok(id) = ChunkId::try_from(&c.id[..]) else {
                    return Ok(());
                };
                if !t.asked.contains(&id) {
                    return Ok(()); // unsolicited: never store what we didn't ask for
                }
                if object::chunk_id(&c.data) != id {
                    t.stats.bad_chunks += 1; // stays in `asked`: re-requested next sync
                    return Ok(());
                }
                // Carried for others: expires with the envelope. Our own
                // incoming objects: kept until the user deletes them.
                let expires: i64 = self
                    .db
                    .query_row(
                        "SELECT MAX(e.expires_at) FROM carried_chunks cc
                         JOIN envelopes e ON e.id = cc.envelope_id WHERE cc.chunk_id = ?1",
                        [&c.id],
                        |r| r.get::<_, Option<i64>>(0),
                    )?
                    .unwrap_or(i64::MAX);
                self.db.execute(
                    "INSERT OR IGNORE INTO chunks (id, data, expires_at) VALUES (?1, ?2, ?3)",
                    params![c.id, c.data, expires],
                )?;
                t.stats.chunks += 1;
            }
            Kind::Done(_) => unreachable!(),
        }
        Ok(())
    }

    /// Outer `Err` = local storage failure (aborts sync). Inner `Err(reason)` is
    /// sent back to the peer as an explicit refusal.
    fn accept_envelope(
        &self,
        from: &PeerId,
        env: &Envelope,
        now: u64,
        stats: &mut SyncStats,
    ) -> Result<Result<(), &'static str>, Error> {
        macro_rules! refuse {
            ($r:expr) => {
                return Ok(Err($r))
            };
        }
        let size = env.encoded_len();
        if env.version != PROTOCOL_VERSION {
            refuse!("unsupported envelope version");
        }
        if env.id.len() != 16
            || env.destination.len() != 32
            || env.chunks.len() > MAX_CARRY_CHUNKS
            || env.chunks.iter().any(|c| c.len() != 32)
            || size - env.chunks.len() * 34 > self.limits.envelope
        // 34 B per listed ID
        {
            refuse!("malformed envelope");
        }
        let skew = self.limits.skew;
        if env.expires_at.saturating_add(skew) < now || env.expires_at > now + MAX_TTL + skew {
            refuse!("expired or bad expiry");
        }
        self.db.execute(
            "INSERT OR IGNORE INTO handoffs (kind, id, peer, given) VALUES (0, ?1, ?2, 0)",
            params![env.id, &from[..]],
        )?;
        let seen: bool = self.db.query_row(
            "SELECT EXISTS(SELECT 1 FROM seen WHERE id = ?1)",
            [&env.id],
            |r| r.get(0),
        )?;
        if seen {
            return Ok(Ok(())); // duplicate: already have it, delivered it, or saw its receipt
        }

        if env.destination == self.peer_id() {
            let Ok(msg) = open(&self.me, env) else {
                refuse!("cannot open");
            };
            let Ok(sender) = PeerId::try_from(&msg.sender[..]) else {
                refuse!("bad sender");
            };
            let manifest = if msg.object.is_empty() {
                None
            } else {
                match Manifest::decode(&msg.object[..]) {
                    Ok(m) if object::validate(&m).is_ok() => Some(m),
                    _ => refuse!("bad object manifest"),
                }
            };
            let blocked = self.contact(&sender)?.map(|c| c.status) == Some(Status::Blocked);
            let r = receipt(&self.me, env);
            let tx = self.db.unchecked_transaction()?;
            tx.execute(
                "INSERT INTO seen (id, expires_at) VALUES (?1, ?2)",
                params![env.id, env.expires_at],
            )?;
            if !blocked {
                tx.execute(
                    "INSERT OR IGNORE INTO messages (id, peer, outgoing, app_id, content_type, body, created_at, received_at, envelope_id, status)
                     VALUES (?1, ?2, 0, ?3, ?4, ?5, ?6, ?7, ?8, 'received')",
                    params![msg.id, &sender[..], msg.app_id, msg.content_type, self.key.seal(&msg.id, &msg.body), msg.created_at, now, env.id],
                )
                ?;
                if let Some(m) = &manifest {
                    // "Delivered" must mean the whole file arrived and verified:
                    // the receipt is held until the object completes (wants()).
                    tx.execute(
                        "INSERT OR IGNORE INTO objects (message_id, manifest, outgoing, complete, receipt) VALUES (?1, ?2, 0, 0, ?3)",
                        params![msg.id, self.key.seal(&msg.id, &m.encode_to_vec()), r.encode_to_vec()],
                    )?;
                }
                stats.delivered += 1;
            }
            if blocked || manifest.is_none() {
                tx.execute(
                    "INSERT OR IGNORE INTO receipts (envelope_id, data, expires_at) VALUES (?1, ?2, ?3)",
                    params![r.envelope_id, r.encode_to_vec(), r.expires_at],
                )?;
            }
            tx.commit()?;
            return Ok(Ok(()));
        }

        // Carry for someone else.
        if !self.carry_enabled()? {
            refuse!("not carrying");
        }
        if !matches!(
            self.contact(from)?.map(|c| c.status),
            Some(Status::Unverified | Status::Verified)
        ) {
            refuse!("carry only for contacts");
        }
        let (per_peer, total): (u64, u64) = self
            .db
            .query_row(
                "SELECT COALESCE(SUM(CASE WHEN from_peer = ?1 THEN size END), 0), COALESCE(SUM(size), 0)
                 FROM envelopes WHERE mine = 0",
                [&from[..]],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            ?;
        // Quota counts the media we will fetch, not just the envelope.
        let size = size as u64 + (env.chunks.len() * object::CHUNK) as u64;
        if per_peer + size > self.limits.carry_per_peer || total + size > self.limits.carry_total {
            refuse!("carry quota exceeded");
        }
        if !self.disk_ok(size) {
            refuse!("storage full");
        }
        // We keep it at most `keep days`, even if the sender allowed longer.
        let local_expiry = env.expires_at.min(now + self.limits.ttl);
        let hops = env.hop_limit.min(self.limits.hop_limit);
        let mut stored = env.clone();
        stored.hop_limit = hops;
        let tx = self.db.unchecked_transaction()?;
        tx.execute(
            "INSERT INTO envelopes (id, destination, data, hop_limit, expires_at, mine, from_peer, size)
             VALUES (?1, ?2, ?3, ?4, ?5, 0, ?6, ?7)",
            params![env.id, env.destination, stored.encode_to_vec(), hops, local_expiry, &from[..], size],
        )
        ?;
        tx.execute(
            "INSERT INTO seen (id, expires_at) VALUES (?1, ?2)",
            params![env.id, env.expires_at],
        )?;
        for c in &env.chunks {
            tx.execute(
                "INSERT OR IGNORE INTO carried_chunks (envelope_id, chunk_id) VALUES (?1, ?2)",
                params![env.id, c],
            )?;
        }
        tx.execute(
            "INSERT INTO usage (peer, bytes_carried) VALUES (?1, ?2)
             ON CONFLICT(peer) DO UPDATE SET bytes_carried = bytes_carried + ?2",
            params![&from[..], size],
        )?;
        tx.commit()?;
        stats.carried += 1;
        Ok(Ok(()))
    }

    fn accept_receipt(
        &self,
        from: &PeerId,
        r: &Receipt,
        stats: &mut SyncStats,
    ) -> Result<(), Error> {
        if r.envelope_id.len() != 16 || !receipt_valid(r) {
            return Ok(()); // ignore junk; receipts are advisory
        }
        // Only for envelopes we know: otherwise anyone could fill our table
        // with self-signed receipts for made-up IDs.
        let known: bool = self.db.query_row(
            "SELECT EXISTS(SELECT 1 FROM seen WHERE id = ?1)",
            [&r.envelope_id],
            |row| row.get(0),
        )?;
        if !known {
            return Ok(());
        }
        let tx = self.db.unchecked_transaction()?;
        tx.execute(
            "INSERT OR IGNORE INTO handoffs (kind, id, peer, given) VALUES (1, ?1, ?2, 0)",
            params![r.envelope_id, &from[..]],
        )?;
        let new = tx.execute(
            "INSERT OR IGNORE INTO receipts (envelope_id, data, expires_at) VALUES (?1, ?2, ?3)",
            params![r.envelope_id, r.encode_to_vec(), r.expires_at],
        )? == 1;
        if new {
            // Only the real destination can sign, so match it to be safe.
            tx.execute(
                "UPDATE messages SET status = 'delivered'
                 WHERE outgoing = 1 AND envelope_id = ?1 AND peer = ?2",
                params![r.envelope_id, r.destination],
            )?;
            tx.execute(
                "DELETE FROM envelopes WHERE id = ?1 AND destination = ?2",
                params![r.envelope_id, r.destination],
            )?;
            tx.execute(
                "INSERT OR REPLACE INTO seen (id, expires_at) VALUES (?1, ?2)",
                params![r.envelope_id, r.expires_at],
            )?;
            stats.receipts += 1;
        }
        tx.commit()?;
        Ok(())
    }
}

impl Chunks for Node {
    fn get(&self, id: &[u8]) -> Result<Option<Vec<u8>>, Error> {
        Ok(self
            .db
            .query_row("SELECT data FROM chunks WHERE id = ?1", [id], |r| r.get(0))
            .optional()?)
    }
}

async fn send<S: AsyncRead + AsyncWrite + Unpin>(s: &mut Link<S>, kind: Kind) -> Result<(), Error> {
    let w = Wire {
        version: PROTOCOL_VERSION,
        kind: Some(kind),
    };
    s.send(&w.encode_to_vec()).await?;
    Ok(())
}
