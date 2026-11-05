//! Nearby discovery over Bluetooth LE (the only link libp2p has no
//! discovery for; Wi-Fi/LAN discovery is libp2p mDNS, see [`crate::net`]).
//!
//! The BLE beacon is tiny (6 bytes) and the platform adapter only
//! broadcasts / reports it; the dial decision lives here.

use crate::identity::Bundle;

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
