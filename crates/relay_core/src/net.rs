//! Relay networking on libp2p (the existing wheel; plan §1.2, ADR-0001 rev 2).
//!
//! libp2p supplies: TCP transport, Noise (authenticated, encrypted), Yamux
//! (stream multiplexing), mDNS (LAN / hotspot discovery), connection
//! management, and raw protocol streams (`libp2p-stream`). Relay adds only the
//! sync protocol that runs on those streams ([`crate::node`]).
//!
//! Bluetooth plugs in as plain TCP: the platform adapter bridges a radio link
//! to a loopback port, so libp2p dials `/ip4/127.0.0.1/tcp/<port>` and its
//! Noise session runs end to end over the radio.

use std::time::Duration;

use futures::StreamExt;
use libp2p::swarm::dial_opts::{DialOpts, PeerCondition};
use libp2p::swarm::{NetworkBehaviour, SwarmEvent};
use libp2p::{StreamProtocol, identify, identity, mdns, noise, ping, tcp, yamux};
use tokio::sync::mpsc;

use crate::identity::{Identity, PeerId};

/// Relay's sync protocol on a libp2p stream.
pub const SYNC_PROTOCOL: StreamProtocol = StreamProtocol::new("/relay/sync/1");
/// How often disconnected nearby peers are redialed.
const REDIAL: Duration = Duration::from_secs(10);
/// Longest wait between redials of a peer that keeps failing.
const MAX_BACKOFF: Duration = Duration::from_secs(300);

pub use libp2p::Multiaddr;
pub use libp2p::PeerId as NetPeerId;
pub use libp2p::Stream;
pub use libp2p_stream::{Control, IncomingStreams};

#[derive(NetworkBehaviour)]
struct Behaviour {
    mdns: mdns::tokio::Behaviour,
    /// Detects links that died silently (Wi-Fi off, out of range) so the
    /// peer can be reached again over another link at once.
    ping: ping::Behaviour,
    /// Peers tell each other their current listen addresses on every
    /// connection, so a changed IP is learned at once.
    identify: identify::Behaviour,
    stream: libp2p_stream::Behaviour,
}

/// Dial `addr` only if `peer` is there: libp2p drops the connection after the
/// Noise handshake if a different key answers (e.g. someone else got the IP).
fn dial_peer(peer: libp2p::PeerId, addr: Multiaddr) -> DialOpts {
    DialOpts::peer_id(peer)
        .addresses(vec![addr])
        .condition(PeerCondition::Always)
        .build()
}

#[derive(Debug, Clone)]
pub enum Event {
    Listening(Multiaddr),
    /// A peer was seen at a LAN address (mDNS, or a successful dial).
    Discovered {
        peer: PeerId,
        addr: Multiaddr,
    },
    /// A connection to `peer` is up (`addr` = remote address).
    Connected {
        peer: PeerId,
        addr: Multiaddr,
    },
    Disconnected {
        peer: PeerId,
    },
    /// Dial or listen failure, for logs.
    Error(String),
}

/// Handle to the running network.
#[derive(Clone)]
pub struct Net {
    control: Control,
    /// (peer to keep redialing, address). `None` = dial once.
    dial: mpsc::UnboundedSender<(Option<libp2p::PeerId>, Multiaddr)>,
}

impl Net {
    /// Starts the swarm on the current tokio runtime. Events go to `on_event`.
    pub fn spawn(
        me: &Identity,
        listen: &[Multiaddr],
        on_event: impl Fn(Event) + Send + 'static,
    ) -> Result<Self, Box<dyn std::error::Error + Send + Sync>> {
        let mut swarm = libp2p::SwarmBuilder::with_existing_identity(me.libp2p_keypair())
            .with_tokio()
            .with_tcp(
                tcp::Config::default().nodelay(true),
                noise::Config::new,
                yamux::Config::default,
            )?
            .with_behaviour(|key| {
                Ok(Behaviour {
                    mdns: mdns::tokio::Behaviour::new(
                        mdns::Config::default(),
                        key.public().to_peer_id(),
                    )?,
                    stream: libp2p_stream::Behaviour::new(),
                    identify: identify::Behaviour::new(identify::Config::new(
                        "/relay/id/1".into(),
                        key.public(),
                    )),
                    ping: ping::Behaviour::new(
                        ping::Config::new()
                            .with_interval(Duration::from_secs(5))
                            .with_timeout(Duration::from_secs(10)),
                    ),
                })
            })?
            // Keep links up while peers are in range; live sync streams keep them busy.
            .with_swarm_config(|c| c.with_idle_connection_timeout(Duration::from_secs(120)))
            .build();
        for addr in listen {
            swarm.listen_on(addr.clone())?;
        }
        let control = swarm.behaviour().stream.new_control();
        let (dial, mut dials) = mpsc::unbounded_channel::<(Option<libp2p::PeerId>, Multiaddr)>();
        tokio::spawn(async move {
            // Peers mDNS has seen (or the app remembered); redialed while not connected (mDNS repeats
            // announcements only every few minutes, so one failed handshake
            // must not leave a nearby peer unreachable).
            // peer -> (address, failures, next attempt). Failed redials back
            // off exponentially (10 s .. 5 min) and stay out of the event log.
            let mut nearby: std::collections::HashMap<
                libp2p::PeerId,
                (Multiaddr, u32, tokio::time::Instant),
            > = Default::default();
            // Open connections per peer: (id, over Bluetooth bridge?). Wi-Fi is
            // preferred: when one appears, Bluetooth connections to that peer close.
            let mut conns: std::collections::HashMap<
                libp2p::PeerId,
                Vec<(libp2p::swarm::ConnectionId, bool)>,
            > = Default::default();
            // Reachable only over Bluetooth (or not at all): worth dialing Wi-Fi.
            let wants_wifi = |conns: &std::collections::HashMap<
                libp2p::PeerId,
                Vec<(libp2p::swarm::ConnectionId, bool)>,
            >,
                              p: &libp2p::PeerId| {
                conns.get(p).is_none_or(|c| c.iter().all(|(_, bt)| *bt))
            };
            // Remote IP per connection, to pick the right Identify address.
            let mut remote_ip: std::collections::HashMap<
                libp2p::swarm::ConnectionId,
                std::net::Ipv4Addr,
            > = Default::default();
            let mut redial = tokio::time::interval(REDIAL);
            loop {
                tokio::select! {
                    _ = redial.tick() => {
                        let now = tokio::time::Instant::now();
                        for (peer, (addr, _, next)) in &nearby {
                            if *next <= now && wants_wifi(&conns, peer) {
                                let _ = swarm.dial(dial_peer(*peer, addr.clone()));
                            }
                        }
                    }
                    Some((peer, addr)) = dials.recv() => match peer {
                        // Remembered address: background redial, failures stay quiet.
                        Some(p) => {
                            nearby.entry(p).or_insert((addr, 0, tokio::time::Instant::now()));
                        }
                        None => {
                            if let Err(e) = swarm.dial(addr.clone()) {
                                on_event(Event::Error(format!("dial {addr}: {e}")));
                            }
                        }
                    },
                    ev = swarm.select_next_some() => match ev {
                        SwarmEvent::NewListenAddr { address, .. } => on_event(Event::Listening(address)),
                        SwarmEvent::Behaviour(BehaviourEvent::Ping(ping::Event { connection, result: Err(_), .. })) => {
                            // Dead link: close it so Disconnected fires and other links take over.
                            swarm.close_connection(connection);
                        }
                        // mDNS "expired" is ignored: power-saving phones miss
                        // announcements while still reachable. Unreachable
                        // peers just back off to 5 min.
                        SwarmEvent::Behaviour(BehaviourEvent::Mdns(mdns::Event::Discovered(found))) => {
                            for (peer, addr) in found {
                                if let Some(p) = relay_peer(&peer) {
                                    on_event(Event::Discovered { peer: p, addr: addr.clone() });
                                }
                                if wants_wifi(&conns, &peer) {
                                    let _ = swarm.dial(dial_peer(peer, addr.clone()));
                                }
                                nearby.insert(peer, (addr, 0, tokio::time::Instant::now()));
                            }
                        }
                        SwarmEvent::Behaviour(BehaviourEvent::Identify(identify::Event::Received { peer_id, connection_id, info })) => {
                            // Their listen address on the IP we reached them at
                            // (skips loopback/Bluetooth and other interfaces).
                            let ip = remote_ip.get(&connection_id).copied();
                            let found = info.listen_addrs.into_iter().find(|a| ip.is_some() && ip_of(a) == ip);
                            if let (Some(addr), Some(p)) = (found, relay_peer(&peer_id)) {
                                nearby.insert(peer_id, (addr.clone(), 0, tokio::time::Instant::now()));
                                on_event(Event::Discovered { peer: p, addr });
                            }
                        }
                        SwarmEvent::ConnectionEstablished { peer_id, connection_id, endpoint, num_established, .. } => {
                            if let Some(ip) = ip_of(endpoint.get_remote_address()) {
                                remote_ip.insert(connection_id, ip);
                            }
                            if let Some((_, fails, _)) = nearby.get_mut(&peer_id) {
                                *fails = 0;
                            }
                            let addr = endpoint.get_remote_address().clone();
                            let bt = is_bridge(&addr);
                            if endpoint.is_dialer() && !bt {
                                // A dialed LAN address is where the peer listens:
                                // keep redialing it and let the app remember it.
                                nearby.insert(peer_id, (addr.clone(), 0, tokio::time::Instant::now()));
                                if let Some(p) = relay_peer(&peer_id) {
                                    on_event(Event::Discovered { peer: p, addr: addr.clone() });
                                }
                            }
                            let list = conns.entry(peer_id).or_default();
                            let upgrade = !bt && !list.is_empty() && list.iter().all(|(_, b)| *b);
                            if upgrade {
                                // Wi-Fi took over: drop the slow Bluetooth links; the
                                // session restarts on Wi-Fi (Connected below).
                                for (id, _) in list.drain(..) {
                                    swarm.close_connection(id);
                                }
                            }
                            list.push((connection_id, bt));
                            if let (true, Some(peer)) = (num_established.get() == 1 || upgrade, relay_peer(&peer_id)) {
                                on_event(Event::Connected { peer, addr });
                            }
                        }
                        SwarmEvent::ConnectionClosed { peer_id, connection_id, num_established, .. } => {
                            remote_ip.remove(&connection_id);
                            if let Some(list) = conns.get_mut(&peer_id) {
                                list.retain(|(id, _)| *id != connection_id);
                            }
                            if num_established == 0 {
                                conns.remove(&peer_id);
                                if let Some(peer) = relay_peer(&peer_id) {
                                    on_event(Event::Disconnected { peer });
                                }
                            }
                        }
                        SwarmEvent::OutgoingConnectionError { peer_id, error, .. } => {
                            match peer_id.and_then(|p| nearby.get_mut(&p)) {
                                Some((_, fails, next)) => {
                                    *fails += 1;
                                    let wait = REDIAL * 2u32.pow((*fails - 1).min(5));
                                    *next = tokio::time::Instant::now() + wait.min(MAX_BACKOFF);
                                }
                                None => on_event(Event::Error(format!("dial failed: {error}"))),
                            }
                        }
                        _ => {}
                    },
                }
            }
        });
        Ok(Self { control, dial })
    }

    /// Dials an address (e.g. a Bluetooth loopback bridge).
    pub fn dial(&self, addr: Multiaddr) {
        let _ = self.dial.send((None, addr));
    }

    /// Keeps redialing `peer` at `addr` (last address it was seen at) while
    /// not connected, with backoff. mDNS alone misses power-saving phones.
    pub fn remember(&self, peer: &PeerId, addr: Multiaddr) {
        if let Some(p) = net_peer(peer) {
            let _ = self.dial.send((Some(p), addr));
        }
    }

    /// Opens a sync stream to a connected peer.
    pub async fn open(&self, peer: &PeerId) -> std::io::Result<Stream> {
        let id = net_peer(peer).ok_or_else(|| std::io::Error::other("bad peer id"))?;
        self.control
            .clone()
            .open_stream(id, SYNC_PROTOCOL)
            .await
            .map_err(std::io::Error::other)
    }

    /// Incoming sync streams (call once).
    pub fn incoming(&self) -> IncomingStreams {
        self.control
            .clone()
            .accept(SYNC_PROTOCOL)
            .expect("sync protocol accepted twice")
    }
}

/// Non-loopback IPv4 of an address (LAN peers; Bluetooth bridges are loopback).
fn ip_of(addr: &Multiaddr) -> Option<std::net::Ipv4Addr> {
    addr.iter().find_map(|p| match p {
        libp2p::multiaddr::Protocol::Ip4(ip) if !ip.is_loopback() => Some(ip),
        _ => None,
    })
}

/// Bluetooth links reach libp2p through a loopback bridge.
pub fn is_bridge(addr: &Multiaddr) -> bool {
    addr.iter()
        .any(|p| matches!(p, libp2p::multiaddr::Protocol::Ip4(ip) if ip.is_loopback()))
}

/// Relay peer ID (raw Ed25519 key) of a libp2p peer, if it uses Ed25519.
pub fn relay_peer(id: &NetPeerId) -> Option<PeerId> {
    let key = identity::PublicKey::try_decode_protobuf(id.as_ref().digest()).ok()?;
    Some(key.try_into_ed25519().ok()?.to_bytes())
}

/// libp2p peer ID for a Relay peer ID.
pub fn net_peer(id: &PeerId) -> Option<NetPeerId> {
    let key = identity::ed25519::PublicKey::try_from_bytes(id).ok()?;
    Some(identity::PublicKey::from(key).to_peer_id())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn peer_ids_round_trip() {
        let me = Identity::generate();
        let net = me.libp2p_keypair().public().to_peer_id();
        assert_eq!(relay_peer(&net), Some(me.peer_id()));
        assert_eq!(net_peer(&me.peer_id()), Some(net));
    }
}
