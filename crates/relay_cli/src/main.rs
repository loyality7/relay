//! Headless Relay node: identity, contacts, encrypted messages and
//! store-and-forward sync over libp2p (TCP/Noise/Yamux/mDNS), plus Bluetooth
//! RFCOMM on Windows bridged into libp2p.

#[cfg(windows)]
mod bt_windows;
mod node_cmd;

#[tokio::main]
async fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let args: Vec<&str> = args.iter().map(String::as_str).collect();
    match node_cmd::run(&args).await {
        Some(Ok(())) => {}
        Some(Err(e)) => {
            eprintln!("error: {e}");
            std::process::exit(1);
        }
        None => usage(),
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
         relay serve <ip:port>            run a node: accept peers, discover on LAN (mDNS), sync\n       \
         relay sync <target>              dial a peer, sync once, exit\n\
         data dir: $RELAY_HOME (default ./relay-data)\n\
         target: <ip:port> or bt:<AA:BB:CC:DD:EE:FF> (Windows)"
    );
    std::process::exit(2);
}
