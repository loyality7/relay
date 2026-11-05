//! Nearby discovery on any IP link (phone hotspot, LAN), no internet.
//!
//! Every node broadcasts a small beacon (its contact bundle + sync port) on
//! UDP. A node that hears a beacon replies with its own beacon by unicast, so
//! both sides learn each other even when broadcast only works one way (e.g. a
//! hotspot host whose broadcast leaves on the wrong interface).
//!
//! ponytail: trust-on-first-use; the beacon carries the stable contact bundle
//! in clear, so anyone on the network can link it to this device. Fine for
//! testing; replace with rotating tokens + per-contact tags (plan §6.8).

use std::net::{Ipv4Addr, SocketAddr, UdpSocket};
use std::time::{Duration, Instant};

use crate::identity::{BUNDLE_LEN, Bundle};

pub const DISCOVERY_PORT: u16 = 47002;
const MAGIC: &[u8; 4] = b"RLY1";
const LEN: usize = 4 + 1 + BUNDLE_LEN + 2;
const EVERY: Duration = Duration::from_secs(5);

const BROADCAST: u8 = 0;
const REPLY: u8 = 1;

fn encode(kind: u8, bundle: &Bundle, port: u16) -> [u8; LEN] {
    let mut b = [0u8; LEN];
    b[..4].copy_from_slice(MAGIC);
    b[4] = kind;
    b[5..5 + BUNDLE_LEN].copy_from_slice(&bundle.to_bytes());
    b[LEN - 2..].copy_from_slice(&port.to_be_bytes());
    b
}

/// Parses a beacon from an untrusted sender: exact length, magic, valid bundle.
fn decode(b: &[u8]) -> Option<(u8, Bundle, u16)> {
    if b.len() != LEN || &b[..4] != MAGIC || b[4] > REPLY {
        return None;
    }
    let bundle = Bundle::from_bytes(&b[5..5 + BUNDLE_LEN])?;
    let port = u16::from_be_bytes([b[LEN - 2], b[LEN - 1]]);
    Some((b[4], bundle, port))
}

/// Runs forever: beacons every 5 s and calls `found(bundle, sync_addr)` for
/// each beacon heard from another node (repeats included; caller rate-limits).
pub fn run(
    me: &Bundle,
    sync_port: u16,
    mut found: impl FnMut(Bundle, SocketAddr),
) -> std::io::Result<()> {
    let sock = UdpSocket::bind((Ipv4Addr::UNSPECIFIED, DISCOVERY_PORT))?;
    sock.set_broadcast(true)?;
    sock.set_read_timeout(Some(Duration::from_millis(500)))?;
    let beacon = encode(BROADCAST, me, sync_port);
    let reply = encode(REPLY, me, sync_port);
    let mut last = Instant::now() - EVERY;
    let mut buf = [0u8; LEN + 1];
    loop {
        if last.elapsed() >= EVERY {
            // No network yet is normal (Wi-Fi off); keep trying.
            let _ = sock.send_to(&beacon, (Ipv4Addr::BROADCAST, DISCOVERY_PORT));
            last = Instant::now();
        }
        let Ok((n, from)) = sock.recv_from(&mut buf) else {
            continue;
        };
        let Some((kind, peer, port)) = decode(&buf[..n]) else {
            continue;
        };
        if peer.id == me.id {
            continue;
        }
        if kind == BROADCAST {
            let _ = sock.send_to(&reply, from); // never reply to a reply: no ping-pong
        }
        found(peer, SocketAddr::new(from.ip(), port));
    }
}

/// Bluetooth LE beacon: L2CAP PSM to dial + 4-byte peer ID prefix. Fits in a
/// legacy advert. The full identity is exchanged in the Noise handshake.
/// ponytail: stable ID prefix is linkable; rotate per §6.8 later.
pub const BLE_BEACON_LEN: usize = 6;

pub fn ble_beacon(me: &Bundle, psm: u16) -> [u8; BLE_BEACON_LEN] {
    let mut b = [0u8; BLE_BEACON_LEN];
    b[..2].copy_from_slice(&psm.to_be_bytes());
    b[2..].copy_from_slice(&me.id[..4]);
    b
}

/// Parses a heard BLE beacon. Returns the PSM to dial, or None if the beacon
/// is malformed, is our own, or the peer should dial us instead (only the
/// lower ID dials, so two phones never dial each other at once).
pub fn ble_should_dial(me: &Bundle, beacon: &[u8]) -> Option<u16> {
    if beacon.len() != BLE_BEACON_LEN {
        return None;
    }
    let (psm, prefix) = (u16::from_be_bytes([beacon[0], beacon[1]]), &beacon[2..]);
    (me.id[..4] < *prefix).then_some(psm)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::identity::Identity;

    #[test]
    fn beacon_round_trip_and_rejects_garbage() {
        let b = Identity::generate().bundle();
        let (kind, got, port) = decode(&encode(REPLY, &b, 47001)).unwrap();
        assert_eq!((kind, got.id, port), (REPLY, b.id, 47001));

        let mut bad = encode(BROADCAST, &b, 1);
        bad[0] = b'X';
        assert!(decode(&bad).is_none());
        assert!(decode(&encode(BROADCAST, &b, 1)[..LEN - 1]).is_none());
        let mut forged = encode(BROADCAST, &b, 1);
        forged[40] ^= 1; // breaks the bundle signature
        assert!(decode(&forged).is_none());
    }

    #[test]
    fn only_lower_id_dials_over_ble() {
        let (a, b) = (Identity::generate().bundle(), Identity::generate().bundle());
        let (lo, hi) = if a.id[..4] < b.id[..4] {
            (a, b)
        } else {
            (b, a)
        };
        assert_eq!(ble_should_dial(&lo, &ble_beacon(&hi, 193)), Some(193));
        assert_eq!(ble_should_dial(&hi, &ble_beacon(&lo, 193)), None);
        assert_eq!(ble_should_dial(&lo, &ble_beacon(&lo, 193)), None); // self
        assert_eq!(ble_should_dial(&lo, &[1, 2, 3]), None);
    }
}
