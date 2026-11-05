# Transport test results

Phase 0 measurements. Payload: `relay bench` (pipelined 128 KiB frames, one
ack per frame, plain TCP, no encryption). MB/s = 10^6 bytes per second.

## Devices

| Name | Hardware | OS |
|---|---|---|
| PC | MediaTek RZ616 (Wi-Fi 6E, Bluetooth 5.3) | Windows 11 25H2 |
| Poco F5 | Xiaomi 23049PCD8I, arm64 | Android 15 (API 35), HyperOS |

## Results

| Date | Transport | From → To | Text | Throughput (100 MiB, 3 runs) | Latency | Notes |
|---|---|---|---|---|---|---|
| 2026-11-03 | USB (adb forward/reverse) | PC ↔ Poco F5 | ✓ both ways | — | — | adb drops data on TCP half-close; fixed by per-message ack |
| 2026-11-03 | Router Wi-Fi (LAN) | PC ↔ Poco F5 | ✗ | — | — | Home router blocks client-to-client traffic (client isolation); ping fails both ways |
| 2026-11-03 | Phone hotspot (Poco F5 hosts) | PC → Poco F5 | ✓ | 13.07 / 13.00 / 10.35 MB/s | 6 ms ping | No router. Phone kept its own Wi-Fi client link at the same time (STA + AP) |
| 2026-11-03 | Phone hotspot (Poco F5 hosts) | Poco F5 → PC | ✓ | 9.53 / 9.45 / 8.72 MB/s | — | Windows Firewall must allow `relay.exe` inbound |
| 2026-11-03 | Bluetooth Classic RFCOMM, **unpaired** (insecure) | PC → Poco F5 | ✓ | 1 MiB: 0.01 MB/s (~10.6 KB/s); 5 MiB run dropped mid-transfer | ~3.5 s connect incl. SDP | No pairing, no prompt on either side. Measured while phone ran hotspot + Wi-Fi client and PC was on that hotspot (2.4 GHz coexistence suspected). Stale connection after a killed client gave `WSAEADDRINUSE` until the app restarted |
| 2026-11-03 | Bluetooth Classic RFCOMM, **unpaired** (insecure) | PC → Poco F5 | ✓ | 1 MiB: 0.10 MB/s (~98 KB/s); 5 MiB: 61.1 s / 59.7 s (~86–88 KB/s), no drops | — | Phone hotspot off, PC on home Wi-Fi. **~9× faster than with hotspot on: Wi-Fi/Bluetooth coexistence confirmed** as the cause of the slow run |
| 2026-11-03 | Bluetooth Classic RFCOMM, **paired** | PC → Poco F5 | ✓ | 1 MiB: 0.08 MB/s (~83 KB/s); 5 MiB: 59.6 s / 56.6 s (~88–93 KB/s), no drops | — | Same setup as unpaired run. **Pairing gives no meaningful speed or stability gain.** Side effect: Windows also attached phone audio profiles (A2DP sink, Hands-Free, AVRCP) |

## Relay node on device

| Date | Test | Link | Result |
|---|---|---|---|
| 2026-11-03 | Store-and-forward A → Poco F5 (carrier) → C; A and C (PC nodes) never online together | USB (`adb forward`) | ✓ C received and decrypted; phone stored ciphertext only; receipt returned to A (`delivered`). `relay` arm64 binary 3.9 MB |
| 2026-11-04 | Same scenario, no router, no internet | Phone hotspot Wi-Fi (PC joined; phone 10.132.62.44) | ✓ Delivered + receipt. Full sync incl. Noise handshake ~0.5 s |
| 2026-11-04 | Same scenario, no router, no internet, **no pairing** | Bluetooth Classic RFCOMM (insecure), PC dials phone; Kotlin adapter pipes socket to the phone node | ✓ Delivered + receipt. Sync incl. RFCOMM connect + Noise ~1.2 s, then ~0.4 s per sync. Script: `scripts/device-carrier-bt.sh` |
| 2026-11-04 | **Relay app as full node** (Rust core inside the app via flutter_rust_bridge, no CLI on phone): alice → app (carrier) → carol; then app user → carol from the chat UI | Bluetooth Classic RFCOMM, unpaired | ✓ Both delivered; receipt returned to alice. Contacts added by hand in the app (HyperOS blocks adb input injection) |

| 2026-11-05 | **Phone ↔ phone**, auto-discovery, no pairing, Wi-Fi off | BLE advert + L2CAP CoC (Poco F5 ↔ Redmi 22041219PI, Android 15/14) | ✓ Found each other, contacts auto-added, text both ways + receipts. Needed connectable advert and IPv4 loopback bridge |
| 2026-11-05 | Phone ↔ phone, same home Wi-Fi | UDP beacons + TCP | ✓ Found and synced |
| 2026-11-05 | Photo phone → phone | BLE L2CAP | ✓ Photo arrived complete and verified |
| 2026-11-05 | Video phone → phone | BLE L2CAP | Partial: manifest arrived, chunks stalled (fixed-size rounds timed out); since changed to live sessions + BBR sizing, retest pending. Open bug: live sessions dropping on device |

| 2026-11-06 | **libp2p stack** (TCP + Noise + Yamux + mDNS + ping) laptop ↔ Poco ↔ Redmi, same home Wi-Fi | Wi-Fi | ✓ All three discover each other by mDNS (after multicast-lock fix); laptop → Redmi text + 20 MB in ~3 s (~7 MB/s incl. handshake); laptop → Redmi via Poco carrier delivered with receipt |
| 2026-11-06 | libp2p over **BLE L2CAP**, Redmi Wi-Fi off | Poco → Redmi (carrier hop) | ✓ Carried text delivered, receipt back to laptop. Earlier stall/corruption gone (libp2p Noise/Yamux + ping closing dead Wi-Fi link) |
| 2026-11-06 | libp2p over **Bluetooth Classic RFCOMM**, unpaired | Laptop → Redmi, 2 MB file | ✓ Delivered in ~30 s (~70 KB/s, Classic speed) |

### Bluetooth Classic conclusions

- Unpaired and paired perform the same (~85–95 KB/s). Pairing stays optional and is never required.
- Pairing pulls in unrelated OS profiles (audio, calls), another reason not to depend on it.
- Running Wi-Fi hotspot / heavy 2.4 GHz traffic at the same time cuts Bluetooth throughput ~9× and causes drops. Link selection must treat Bluetooth as light-traffic-only while a Wi-Fi bulk transfer is active.
- Practical capacity: text instant, 1 MB photo ~11 s, video impractical. Bluetooth Classic = phone↔PC control/text link; bulk goes over Wi-Fi.

## Platform notes

- Android user builds do not expose `cmd wifi start-softap`; the hotspot was
  turned on manually. The app will use `WifiManager.startLocalOnlyHotspot`.
- Windows `netsh wlan` commands need Location services on, and some need admin.
- Router client isolation is common on home and public Wi-Fi: LAN discovery
  cannot be assumed to work even when devices share a network.

## Not yet tested

Bluetooth Classic phone↔phone (not used, ADR-0008), Wi-Fi Direct (V1.0.1), local-only hotspot (app API), Wi-Fi
Aware (neither phone has it), non-Xiaomi phone, internet / relays.
