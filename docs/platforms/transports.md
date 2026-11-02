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

## Platform notes

- Android user builds do not expose `cmd wifi start-softap`; the hotspot was
  turned on manually. The app will use `WifiManager.startLocalOnlyHotspot`.
- Windows `netsh wlan` commands need Location services on, and some need admin.
- Router client isolation is common on home and public Wi-Fi: LAN discovery
  cannot be assumed to work even when devices share a network.

## Not yet tested

BLE, Bluetooth Classic, Wi-Fi Direct, local-only hotspot (app API), Wi-Fi
Aware (Poco F5 lacks it), LAN with isolation off, internet.
