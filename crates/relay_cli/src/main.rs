//! Headless Relay node for testing. Phase 0: plain TCP, no encryption yet.

use relay_core::frame::{MAX_FRAME, read_frame, write_frame};
use std::io;
use std::time::Instant;
use tokio::net::{TcpListener, TcpStream};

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
        ["send", addr, msg] => send(addr, msg).await,
        ["bench", addr, mib] => match mib.parse() {
            Ok(mib) => bench(addr, mib).await,
            Err(_) => usage(),
        },
        _ => usage(),
    }
}

fn usage() -> ! {
    eprintln!(
        "usage: relay listen <ip:port> | relay send <ip:port> <message> | relay bench <ip:port> <MiB>"
    );
    std::process::exit(2);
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

async fn send(addr: &str, msg: &str) -> io::Result<()> {
    let mut stream = TcpStream::connect(addr).await?;
    write_frame(&mut stream, msg.as_bytes()).await?;
    // Wait for the receiver's ack before closing. Tunnels like adb forward
    // drop in-flight data on half-close, so EOF alone is not proof of delivery.
    match read_frame(&mut stream).await? {
        Some(_) => Ok(()),
        None => Err(no_ack()),
    }
}

/// Sends `mib` MiB as max-size frames, pipelined, and times until the last ack.
async fn bench(addr: &str, mib: usize) -> io::Result<()> {
    let (mut rx, mut tx) = TcpStream::connect(addr).await?.into_split();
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
