//! A Relay node: contacts, outbox, store-and-forward and sync (plan §6.7).
//!
//! The node is application-agnostic: it moves envelopes tagged with an app ID
//! and stores opened messages; apps (e.g. [`crate::messaging`]) give meaning to
//! the body. Time is passed in (`now`, Unix seconds) because clocks are
//! untrusted and tests need to move them; every expiry tolerates `skew`.
//!
//! Sync runs over an authenticated [`Session`] in alternating turns. Each turn
//! sends every item the peer lacks, then `Done`. Items we sent are recorded as
//! handed over once the peer's next turn arrives (proof it read ours). Sync
//! ends after two empty turns in a row.

use std::collections::HashSet;

use prost::Message as _;
use rusqlite::{Connection, OptionalExtension, params};
use tokio::io::{AsyncRead, AsyncWrite};

use crate::Error;
use crate::atrest::StorageKey;
use crate::identity::{Bundle, Identity, PeerId};
use crate::object::{self, ChunkId, Chunks};
use crate::seal::{open, random_id, receipt, receipt_valid, seal};
use crate::session::Session;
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
    /// Object chunks requested (and served) per sync turn. 16 x 128 KiB = 2 MiB.
    pub chunks_per_turn: usize,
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
            chunks_per_turn: 16,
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
/// Items accepted from a peer in one turn; bounds memory and work per sync.
const MAX_ITEMS_PER_TURN: usize = 10_000;

/// Not `Sync`: one owner (task or thread) drives a node; the app wraps it in
/// a mutex or actor when several callers need it.
pub struct Node {
    me: Identity,
    db: Connection,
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
    stats: SyncStats,
}

impl Node {
    /// `path` is a SQLite file, or ":memory:" for tests.
    pub fn open(path: &str, me: Identity) -> Result<Self, Error> {
        Ok(Self {
            key: StorageKey::derive(&me),
            me,
            db: store::open(path)?,
            limits: Limits::default(),
        })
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
        // ponytail: no free-disk pre-check; inserts fail cleanly (rolled back) if the disk fills.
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
        let env = seal(
            &self.me,
            &c.bundle,
            msg,
            now + self.limits.ttl,
            self.limits.hop_limit,
        )?;
        let data = env.encode_to_vec();
        if data.len() > self.limits.envelope {
            return Err(Error::Invalid("envelope too large"));
        }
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

    /// Chunk IDs still needed for incoming objects, at most `chunks_per_turn`,
    /// skipping ones already asked this sync. Marks finished objects complete.
    fn wants(&self, asked: &HashSet<ChunkId>) -> Result<Vec<ChunkId>, Error> {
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
                        self.db.execute(
                            "UPDATE objects SET complete = 1 WHERE message_id = ?1",
                            [&mid],
                        )?;
                    }
                    missing
                }
            };
            for id in missing {
                if out.len() == self.limits.chunks_per_turn {
                    return Ok(out);
                }
                if !asked.contains(&id) {
                    out.push(id);
                }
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
        s: &mut Session<S>,
        initiator: bool,
        now: u64,
    ) -> Result<SyncStats, Error> {
        let peer = s.peer.id;
        if self.contact(&peer)?.map(|c| c.status) == Some(Status::Blocked) {
            return Err(Error::Invalid("peer is blocked"));
        }
        self.purge(now)?;
        let mut t = Turn::default();
        let mut my_turn = initiator;
        let mut empty_turns = 0;
        for _ in 0..MAX_TURNS {
            let n = if my_turn {
                let mut items = std::mem::take(&mut t.replies);
                for (kind, id, item) in self.outgoing(&peer, &t.refused)? {
                    t.pending.push((kind, id));
                    items.push(item);
                }
                let want = self.wants(&t.asked)?;
                if !want.is_empty() {
                    t.asked.extend(want.iter().copied());
                    let ids = want.iter().map(|id| id.to_vec()).collect();
                    items.push(Kind::Want(Want { ids }));
                }
                for item in &items {
                    send(s, item.clone()).await?;
                }
                send(s, Kind::Done(true)).await?;
                t.stats.sent += items.len();
                items.len()
            } else {
                let mut n = 0;
                loop {
                    let raw = s
                        .recv()
                        .await?
                        .ok_or(Error::Invalid("peer closed during sync"))?;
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
            if empty_turns >= 2 {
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
                for id in w.ids.iter().take(self.limits.chunks_per_turn) {
                    if let Some(data) = self.get(id)? {
                        t.replies.push(Kind::Chunk(Chunk {
                            id: id.clone(),
                            data,
                        }));
                    }
                }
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
                // Our own incoming objects: kept until the user deletes them.
                self.db.execute(
                    "INSERT OR IGNORE INTO chunks (id, data, expires_at) VALUES (?1, ?2, ?3)",
                    params![c.id, c.data, i64::MAX],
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
        if env.id.len() != 16 || env.destination.len() != 32 || size > self.limits.envelope {
            refuse!("malformed envelope");
        }
        let skew = self.limits.skew;
        if env.expires_at.saturating_add(skew) < now
            || env.expires_at > now + self.limits.ttl + skew
        {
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
                if let Some(m) = manifest {
                    tx.execute(
                        "INSERT OR IGNORE INTO objects (message_id, manifest, outgoing, complete) VALUES (?1, ?2, 0, 0)",
                        params![msg.id, self.key.seal(&msg.id, &m.encode_to_vec())],
                    )?;
                }
                stats.delivered += 1;
            }
            tx.execute(
                "INSERT OR IGNORE INTO receipts (envelope_id, data, expires_at) VALUES (?1, ?2, ?3)",
                params![r.envelope_id, r.encode_to_vec(), r.expires_at],
            )
            ?;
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
        let size = size as u64;
        if per_peer + size > self.limits.carry_per_peer || total + size > self.limits.carry_total {
            refuse!("carry quota exceeded");
        }
        let hops = env.hop_limit.min(self.limits.hop_limit);
        let mut stored = env.clone();
        stored.hop_limit = hops;
        let tx = self.db.unchecked_transaction()?;
        tx.execute(
            "INSERT INTO envelopes (id, destination, data, hop_limit, expires_at, mine, from_peer, size)
             VALUES (?1, ?2, ?3, ?4, ?5, 0, ?6, ?7)",
            params![env.id, env.destination, stored.encode_to_vec(), hops, env.expires_at, &from[..], size],
        )
        ?;
        tx.execute(
            "INSERT INTO seen (id, expires_at) VALUES (?1, ?2)",
            params![env.id, env.expires_at],
        )?;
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

async fn send<S: AsyncRead + AsyncWrite + Unpin>(
    s: &mut Session<S>,
    kind: Kind,
) -> Result<(), Error> {
    let w = Wire {
        version: PROTOCOL_VERSION,
        kind: Some(kind),
    };
    s.send(&w.encode_to_vec()).await?;
    Ok(())
}
