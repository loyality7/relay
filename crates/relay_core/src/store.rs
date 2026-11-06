//! SQLite storage (plan §4.5) with versioned migrations (`PRAGMA user_version`).
//! Never edit a shipped migration; append a new one.

use rusqlite::Connection;

const MIGRATIONS: &[&str] = &[
    // v1
    "CREATE TABLE contacts (
        peer_id BLOB PRIMARY KEY,
        bundle  BLOB NOT NULL,
        label   TEXT NOT NULL,
        status  INTEGER NOT NULL            -- 0 unverified, 1 verified, 2 blocked
    );
    CREATE TABLE settings (key TEXT PRIMARY KEY, value TEXT NOT NULL);
    -- Envelopes we hold: our own outbox (mine = 1) and ones we carry.
    CREATE TABLE envelopes (
        id          BLOB PRIMARY KEY,
        destination BLOB NOT NULL,
        data        BLOB NOT NULL,          -- encoded Envelope
        hop_limit   INTEGER NOT NULL,
        expires_at  INTEGER NOT NULL,
        mine        INTEGER NOT NULL,
        from_peer   BLOB,
        size        INTEGER NOT NULL
    );
    CREATE INDEX envelopes_dest ON envelopes(destination);
    -- Who already has an item: kind 0 envelope, 1 receipt. given = 1 if we handed it over.
    CREATE TABLE handoffs (
        kind  INTEGER NOT NULL,
        id    BLOB NOT NULL,
        peer  BLOB NOT NULL,
        given INTEGER NOT NULL,
        PRIMARY KEY (kind, id, peer)
    );
    CREATE TABLE seen (id BLOB PRIMARY KEY, expires_at INTEGER NOT NULL);
    CREATE TABLE receipts (envelope_id BLOB PRIMARY KEY, data BLOB NOT NULL, expires_at INTEGER NOT NULL);
    -- Application messages, both directions.
    CREATE TABLE messages (
        id           BLOB PRIMARY KEY,
        peer         BLOB NOT NULL,
        outgoing     INTEGER NOT NULL,
        app_id       INTEGER NOT NULL,
        content_type INTEGER NOT NULL,
        body         BLOB NOT NULL,
        created_at   INTEGER NOT NULL,
        received_at  INTEGER,
        envelope_id  BLOB NOT NULL,
        status       TEXT NOT NULL          -- queued, sent, delivered, expired, received
    );
    CREATE INDEX messages_peer ON messages(peer, created_at);
    CREATE TABLE usage (peer BLOB PRIMARY KEY, bytes_carried INTEGER NOT NULL);",
    // v2: encrypted objects (Phase 2). Chunks are ciphertext addressed by BLAKE3.
    "CREATE TABLE chunks (id BLOB PRIMARY KEY, data BLOB NOT NULL, expires_at INTEGER NOT NULL);
    CREATE TABLE objects (
        message_id BLOB PRIMARY KEY,
        manifest   BLOB NOT NULL,          -- encoded Manifest, sealed at rest
        outgoing   INTEGER NOT NULL,
        complete   INTEGER NOT NULL
    );",
    // v3: receipt for an incoming object, held until every chunk arrived.
    "ALTER TABLE objects ADD COLUMN receipt BLOB;",
    // v4: chunks a carrier fetches and holds for a carried envelope. Deleting
    // the envelope (delivered, expired, blocked, stop carrying) drops them.
    "CREATE TABLE carried_chunks (envelope_id BLOB NOT NULL, chunk_id BLOB NOT NULL,
        PRIMARY KEY (envelope_id, chunk_id));
    CREATE INDEX carried_chunks_chunk ON carried_chunks(chunk_id);
    CREATE TRIGGER envelopes_drop_carried AFTER DELETE ON envelopes WHEN old.mine = 0
    BEGIN
        DELETE FROM chunks WHERE id IN (SELECT chunk_id FROM carried_chunks WHERE envelope_id = old.id);
        DELETE FROM carried_chunks WHERE envelope_id = old.id;
    END;",
    // v5: last LAN address each peer was seen at, redialed on start.
    "CREATE TABLE peer_addrs (peer BLOB PRIMARY KEY, addr TEXT NOT NULL);",
];

/// Opens (or creates) the database and runs pending migrations in one transaction.
pub fn open(path: &str) -> rusqlite::Result<Connection> {
    let mut db = Connection::open(path)?;
    db.pragma_update(None, "journal_mode", "WAL")?;
    db.pragma_update(None, "foreign_keys", true)?;
    let have: usize = db.pragma_query_value(None, "user_version", |r| r.get(0))?;
    if have > MIGRATIONS.len() {
        return Err(rusqlite::Error::InvalidParameterName(format!(
            "database schema v{have} is newer than this build"
        )));
    }
    let tx = db.transaction()?;
    for (i, m) in MIGRATIONS.iter().enumerate().skip(have) {
        tx.execute_batch(m)?;
        tx.pragma_update(None, "user_version", i + 1)?;
    }
    tx.commit()?;
    Ok(db)
}

#[cfg(test)]
mod tests {
    #[test]
    fn migrates_once_and_reopens() {
        let dir = std::env::temp_dir().join(format!("relay-store-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("t.db");
        let p = path.to_str().unwrap();
        drop(super::open(p).unwrap());
        let db = super::open(p).unwrap();
        let v: usize = db
            .pragma_query_value(None, "user_version", |r| r.get(0))
            .unwrap();
        assert_eq!(v, super::MIGRATIONS.len());
        drop(db);
        std::fs::remove_dir_all(dir).unwrap();
    }
}
