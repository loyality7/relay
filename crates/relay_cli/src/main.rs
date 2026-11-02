//! Headless Relay node for testing. Phase 0: plain TCP, no encryption yet.

use relay_core::frame::{read_frame, write_frame};
use std::io;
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
        _ => {
            eprintln!("usage: relay listen <ip:port> | relay send <ip:port> <message>");
            std::process::exit(2);
        }
    }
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
                        println!("{peer}: {}", String::from_utf8_lossy(&frame));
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
        None => Err(io::Error::new(
            io::ErrorKind::UnexpectedEof,
            "peer closed without ack",
        )),
    }
}
