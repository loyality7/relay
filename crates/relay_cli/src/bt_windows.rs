//! Bluetooth Classic RFCOMM client on Windows via Winsock AF_BTH.
//!
//! The blocking socket is bridged into an in-memory duplex stream so the same
//! async framing code runs over it unchanged — the same shape native adapters
//! (Kotlin, WinRT) will use to feed bytes into the core.

use std::io;
use std::mem::size_of;
use std::sync::Arc;
use tokio::io::{AsyncReadExt, AsyncWriteExt, DuplexStream};
use tokio::runtime::Handle;
use windows_sys::Win32::Devices::Bluetooth::{AF_BTH, BTHPROTO_RFCOMM, SOCKADDR_BTH};
use windows_sys::Win32::Networking::WinSock::{
    INVALID_SOCKET, SD_SEND, SOCK_STREAM, SOCKADDR, SOCKET, WSADATA, WSAStartup, closesocket,
    connect, recv, send, shutdown, socket,
};
use windows_sys::core::GUID;

/// Must match `RfcommSpike.SERVICE_UUID` in the Android app.
const SERVICE_UUID: u128 = 0x8f1d5a52_6c3e_4b7a_9d2f_1e4c7b9a0d63;

/// Closes the socket once both bridge threads are done with it.
struct Socket(SOCKET);

impl Drop for Socket {
    fn drop(&mut self) {
        unsafe { closesocket(self.0) };
    }
}

/// Parses "AA:BB:CC:DD:EE:FF" into the 48-bit address Winsock expects.
pub fn parse_addr(s: &str) -> Option<u64> {
    let hex = s.replace(':', "");
    (hex.len() == 12).then(|| u64::from_str_radix(&hex, 16).ok())?
}

/// Connects to the Relay RFCOMM service on a paired device (SDP lookup by UUID).
pub fn connect_rfcomm(addr: u64) -> io::Result<DuplexStream> {
    let sock = unsafe {
        let mut wsa: WSADATA = std::mem::zeroed();
        WSAStartup(0x0202, &mut wsa);
        let s = socket(AF_BTH as i32, SOCK_STREAM, BTHPROTO_RFCOMM as i32);
        if s == INVALID_SOCKET {
            return Err(io::Error::last_os_error());
        }
        let s = Socket(s);
        let sa = SOCKADDR_BTH {
            addressFamily: AF_BTH,
            btAddr: addr,
            serviceClassId: GUID::from_u128(SERVICE_UUID),
            port: 0,
        };
        let sa_ptr = &sa as *const SOCKADDR_BTH as *const SOCKADDR;
        if connect(s.0, sa_ptr, size_of::<SOCKADDR_BTH>() as i32) != 0 {
            return Err(io::Error::last_os_error());
        }
        Arc::new(s)
    };

    let (ours, theirs) = tokio::io::duplex(256 * 1024);
    let (mut from_core, mut to_core) = tokio::io::split(theirs);
    let rt = Handle::current();

    // Bluetooth -> core
    let (s, h) = (sock.clone(), rt.clone());
    std::thread::spawn(move || {
        let mut buf = vec![0u8; 64 * 1024];
        loop {
            let n = unsafe { recv(s.0, buf.as_mut_ptr(), buf.len() as i32, 0) };
            if n <= 0 || h.block_on(to_core.write_all(&buf[..n as usize])).is_err() {
                break;
            }
        }
    });

    // core -> Bluetooth
    std::thread::spawn(move || {
        let mut buf = vec![0u8; 64 * 1024];
        'outer: loop {
            let n = match rt.block_on(from_core.read(&mut buf)) {
                Ok(0) | Err(_) => break,
                Ok(n) => n,
            };
            let mut sent = 0;
            while sent < n {
                let rest = &buf[sent..n];
                let k = unsafe { send(sock.0, rest.as_ptr(), rest.len() as i32, 0) };
                if k <= 0 {
                    break 'outer;
                }
                sent += k as usize;
            }
        }
        unsafe { shutdown(sock.0, SD_SEND) };
    });

    Ok(ours)
}

/// Connects RFCOMM and exposes it on a one-shot loopback TCP port, so libp2p
/// dials `/ip4/127.0.0.1/tcp/<port>` and runs Noise + Yamux over Bluetooth
/// (same bridge shape as the Android adapter).
pub async fn bridge(addr: u64) -> io::Result<u16> {
    let mut bt = tokio::task::spawn_blocking(move || connect_rfcomm(addr))
        .await
        .map_err(io::Error::other)??;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
    let port = listener.local_addr()?.port();
    tokio::spawn(async move {
        if let Ok((mut tcp, _)) = listener.accept().await {
            let _ = tokio::io::copy_bidirectional(&mut tcp, &mut bt).await;
        }
    });
    Ok(port)
}

#[cfg(test)]
mod tests {
    use super::parse_addr;

    #[test]
    fn parses_bluetooth_addresses() {
        assert_eq!(parse_addr("F8:71:0C:69:05:A1"), Some(0xF8710C6905A1));
        assert_eq!(parse_addr("F8:71:0C:69:05"), None);
        assert_eq!(parse_addr("ZZ:71:0C:69:05:A1"), None);
    }
}
