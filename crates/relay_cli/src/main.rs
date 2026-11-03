//! Headless Relay node: identity, contacts, encrypted messages and
//! store-and-forward sync over TCP or Bluetooth. Also keeps the raw Phase 0
//! spike commands (listen/send/bench) for link measurements.

#[cfg(windows)]
mod bt_windows;
mod node_cmd;

use relay_core::frame::{MAX_FRAME, read_frame, write_frame};
use std::io;
use std::time::Instant;
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::net::{TcpListener, TcpStream};

/// Any duplex byte stream the framing can run over.
pub(crate) trait Stream: AsyncRead + AsyncWrite + Send + Unpin + 'static {}
impl<T: AsyncRead + AsyncWrite + Send + Unpin + 'static> Stream for T {}

#[tokio::main]
async fn main() -> io::Result<()> {
    let args: Vec<String> = std::env::args().skip(1).collect();
    match args
        .iter()
        .map(String::as_str)
        .collect::<Vec<_>>()
        .as_slice()
    {
        ["listen", addr] => listen(addr).await,
        ["send", addr, msg] => send(dial(addr).await?, msg).await,
        ["bench", addr, mib] => match mib.parse() {
            Ok(mib) => bench(dial(addr).await?, mib).await,
            Err(_) => usage(),
        },
        rest => match node_cmd::run(rest).await {
            Some(r) => r.map_err(io::Error::other),
            None => usage(),
        },
    }
}

fn usage() -> ! {
    eprintln!(
        "usage: relay id                       show peer ID and contact string\n       \
         relay add <contact> <label>      add a contact (string from `relay id`)\n       \
         relay contacts\n       \
         relay block <label>\n       \
         relay msg <label> <text>         queue an end-to-end encrypted message\n       \
         relay inbox <label>              show the conversation\n       \
         relay serve <ip:port>            accept peers and sync (carrier/receiver)\n       \
         relay sync <target>              dial a peer and sync\n\
         data dir: $RELAY_HOME (default ./relay-data)\n\
         \n\
         spike: relay listen <ip:port>\n       \
         relay send <target> <message>\n       \
         relay bench <target> <MiB>\n\
         target: <ip:port> or bt:<AA:BB:CC:DD:EE:FF> (Windows, paired device)"
    );
    std::process::exit(2);
}

pub(crate) async fn dial(target: &str) -> io::Result<Box<dyn Stream>> {
    if let Some(bt) = target.strip_prefix("bt:") {
        #[cfg(windows)]
        {
            let addr = bt_windows::parse_addr(bt).unwrap_or_else(|| usage());
            return Ok(Box::new(bt_windows::connect_rfcomm(addr)?));
        }
        #[cfg(not(windows))]
        {
            let _ = bt;
            return Err(io::Error::new(
                io::ErrorKind::Unsupported,
                "Bluetooth dialing is Windows-only for now",
            ));
        }
    }
    Ok(Box::new(TcpStream::connect(target).await?))
}

async fn listen(addr: &str) -> io::Result<()> {
    let listener = TcpListener::bind(addr).await?;
    println!("listening on {}", listener.local_addr()?);
    loop {
        let (mut stream, peer) = listener.accept().await?;
        tokio::spawn(async move {
            loop {
                match read_frame(&mut stream).await {
                    Ok(Some(frame)) => {
                        // Bench frames are large binary; only print text messages.
                        if frame.len() <= 1024 {
                            println!("{peer}: {}", String::from_utf8_lossy(&frame));
                        }
                        if let Err(e) = write_frame(&mut stream, b"ok").await {
                            eprintln!("{peer}: ack failed: {e}");
                            break;
                        }
                    }
                    Ok(None) => break,
                    Err(e) => {
                        eprintln!("{peer}: {e}");
                        break;
                    }
                }
            }
        });
    }
}

async fn send(mut stream: Box<dyn Stream>, msg: &str) -> io::Result<()> {
    write_frame(&mut stream, msg.as_bytes()).await?;
    // Wait for the receiver's ack before closing. Tunnels like adb forward
    // drop in-flight data on half-close, so EOF alone is not proof of delivery.
    match read_frame(&mut stream).await? {
        Some(_) => Ok(()),
        None => Err(no_ack()),
    }
}

/// Sends `mib` MiB as max-size frames, pipelined, and times until the last ack.
async fn bench(stream: Box<dyn Stream>, mib: usize) -> io::Result<()> {
    let (mut rx, mut tx) = tokio::io::split(stream);
    let frames = mib * 1024 * 1024 / MAX_FRAME;
    let start = Instant::now();
    let writer = tokio::spawn(async move {
        let chunk = vec![0u8; MAX_FRAME];
        for _ in 0..frames {
            write_frame(&mut tx, &chunk).await?;
        }
        // Hand the write half back so it isn't shut down before the acks arrive.
        io::Result::Ok(tx)
    });
    for _ in 0..frames {
        if read_frame(&mut rx).await?.is_none() {
            return Err(no_ack());
        }
    }
    let _tx = writer.await.expect("bench writer panicked")?;
    let secs = start.elapsed().as_secs_f64();
    let mb = (frames * MAX_FRAME) as f64 / 1e6;
    println!("{mib} MiB in {secs:.2}s = {:.2} MB/s", mb / secs);
    Ok(())
}

fn no_ack() -> io::Error {
    io::Error::new(io::ErrorKind::UnexpectedEof, "peer closed without ack")
}
