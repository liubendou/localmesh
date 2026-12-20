use crate::identity::{now_ms, DeviceIdentity};
use anyhow::Result;
use if_addrs::{get_if_addrs, IfAddr};
use mesh_proto::{is_allowed_local_ip, DiscoveryBeacon, BEACON_MAGIC};
use serde::Serialize;
use socket2::{Domain, Protocol, Socket, Type};
use std::collections::HashMap;
use std::net::{IpAddr, Ipv4Addr, SocketAddr, SocketAddrV4};
use std::sync::{Arc, RwLock};
use std::time::Duration;
use tokio::net::UdpSocket;
use tokio::sync::watch;
use tracing::debug;

const PEER_TTL_MS: u64 = 12_000;
const BEACON_INTERVAL: Duration = Duration::from_secs(2);
const MULTICAST_GROUP: Ipv4Addr = Ipv4Addr::new(239, 255, 77, 78);

#[derive(Debug, Clone, Serialize)]
pub struct DiscoveredPeer {
    pub device_id: String,
    pub device_name: String,
    pub platform: String,
    pub quic_port: u16,
    pub web_port: u16,
    pub addresses: Vec<String>,
    pub source_ip: String,
    pub last_seen_ms: u64,
}

impl DiscoveredPeer {
    pub fn preferred_quic_addr(&self) -> Option<SocketAddr> {
        // Prefer the source IP that actually reached us over LAN if valid, else first advertised IP.
        if let Ok(ip) = self.source_ip.parse::<IpAddr>() {
            if is_allowed_local_ip(ip) {
                return Some(SocketAddr::new(ip, self.quic_port));
            }
        }
        for addr_str in &self.addresses {
            if let Ok(ip) = addr_str.parse::<IpAddr>() {
                if is_allowed_local_ip(ip) {
                    return Some(SocketAddr::new(ip, self.quic_port));
                }
            }
        }
        None
    }
}

/// Returns local LAN IPv4 addresses ranked by expected speed:
/// USB virtual NIC / wired Ethernet first, then Wi-Fi, then other private interfaces.
pub fn list_local_lan_ips() -> Vec<Ipv4Addr> {
    let mut ranked: Vec<(u8, Ipv4Addr)> = Vec::new();
    if let Ok(ifaces) = get_if_addrs() {
        for iface in ifaces {
            if iface.is_loopback() {
                continue;
            }
            if let IfAddr::V4(v4) = iface.addr {
                let ip = v4.ip;
                if is_allowed_local_ip(IpAddr::V4(ip)) {
                    let priority = interface_priority(&iface.name);
                    ranked.push((priority, ip));
                }
            }
        }
    }
    ranked.sort_by_key(|(prio, ip)| (*prio, *ip));
    ranked.dedup_by_key(|(_, ip)| *ip);
    ranked.into_iter().map(|(_, ip)| ip).collect()
}

fn interface_priority(name: &str) -> u8 {
    let lower = name.to_ascii_lowercase();
    // Priority 0: USB RNDIS/NCM direct tether or wired Ethernet
    if lower.contains("usb")
        || lower.contains("rndis")
        || lower.starts_with("enx")
        || lower.starts_with("eth")
        || lower.starts_with("enp")
        || lower.starts_with("eno")
        || lower.contains("ethernet")
    {
        return 0;
    }
    // Priority 1: Wi-Fi / Local-Only Hotspot
    if lower.starts_with("wl") || lower.contains("wifi") || lower.contains("wi-fi") {
        return 1;
    }
    // Priority 2: Other private links (avoid virtual docker/vpn bridges when real links exist)
    if lower.starts_with("docker") || lower.starts_with("br-") || lower.starts_with("virbr") {
        return 3;
    }
    2
}

fn list_subnet_broadcasts() -> Vec<Ipv4Addr> {
    let mut targets = vec![Ipv4Addr::BROADCAST];
    if let Ok(ifaces) = get_if_addrs() {
        for iface in ifaces {
            if iface.is_loopback() {
                continue;
            }
            if let IfAddr::V4(v4) = iface.addr {
                if is_allowed_local_ip(IpAddr::V4(v4.ip)) {
                    if let Some(bcast) = v4.broadcast {
                        if !targets.contains(&bcast) {
                            targets.push(bcast);
                        }
                    } else {
                        let ip_u32 = u32::from(v4.ip);
                        let mask_u32 = u32::from(v4.netmask);
                        let bcast = Ipv4Addr::from(ip_u32 | !mask_u32);
                        if !targets.contains(&bcast) {
                            targets.push(bcast);
                        }
                    }
                }
            }
        }
    }
    targets
}

pub struct DiscoveryService {
    peers: Arc<RwLock<HashMap<String, DiscoveredPeer>>>,
    shutdown_tx: watch::Sender<bool>,
}

impl DiscoveryService {
    pub fn disabled() -> Self {
        let (shutdown_tx, _) = watch::channel(true);
        Self {
            peers: Arc::new(RwLock::new(HashMap::new())),
            shutdown_tx,
        }
    }

    pub fn start(
        identity: DeviceIdentity,
        quic_port: u16,
        web_port: u16,
        discovery_port: u16,
    ) -> Result<Self> {
        let socket = build_discovery_socket(discovery_port)?;
        let udp = Arc::new(UdpSocket::from_std(socket.into())?);
        let peers = Arc::new(RwLock::new(HashMap::<String, DiscoveredPeer>::new()));
        let (shutdown_tx, shutdown_rx) = watch::channel(false);

        // Listener task
        {
            let udp_recv = Arc::clone(&udp);
            let peers_recv = Arc::clone(&peers);
            let own_id = identity.device_id.clone();
            let mut rx = shutdown_rx.clone();
            tokio::spawn(async move {
                let mut buf = [0u8; 2048];
                loop {
                    tokio::select! {
                        _ = rx.changed() => {
                            if *rx.borrow() {
                                break;
                            }
                        }
                        res = udp_recv.recv_from(&mut buf) => {
                            match res {
                                Ok((n, src)) => {
                                    if !is_allowed_local_ip(src.ip()) {
                                        continue;
                                    }
                                    if let Ok(beacon) = serde_json::from_slice::<DiscoveryBeacon>(&buf[..n]) {
                                        if beacon.magic != BEACON_MAGIC || beacon.device_id == own_id {
                                            continue;
                                        }
                                        let safe_addrs: Vec<String> = beacon
                                            .addresses
                                            .into_iter()
                                            .filter(|a| {
                                                a.parse::<IpAddr>()
                                                    .map(is_allowed_local_ip)
                                                    .unwrap_or(false)
                                            })
                                            .collect();
                                        let peer = DiscoveredPeer {
                                            device_id: beacon.device_id.clone(),
                                            device_name: beacon.device_name,
                                            platform: beacon.platform,
                                            quic_port: beacon.quic_port,
                                            web_port: beacon.web_port,
                                            addresses: safe_addrs,
                                            source_ip: src.ip().to_string(),
                                            last_seen_ms: now_ms(),
                                        };
                                        if let Ok(mut map) = peers_recv.write() {
                                            map.insert(peer.device_id.clone(), peer);
                                        }
                                    }
                                }
                                Err(e) => {
                                    debug!("discovery recv error: {e}");
                                }
                            }
                        }
                    }
                }
            });
        }

        // Broadcaster task
        {
            let udp_send = Arc::clone(&udp);
            let mut rx = shutdown_rx;
            tokio::spawn(async move {
                let mut ticker = tokio::time::interval(BEACON_INTERVAL);
                loop {
                    tokio::select! {
                        _ = rx.changed() => {
                            if *rx.borrow() {
                                break;
                            }
                        }
                        _ = ticker.tick() => {
                            let lan_ips = list_local_lan_ips();
                            let addresses: Vec<String> = lan_ips
                                .iter()
                                .map(|ip| ip.to_string())
                                .collect();
                            let beacon = DiscoveryBeacon {
                                magic: BEACON_MAGIC.to_string(),
                                device_id: identity.device_id.clone(),
                                device_name: identity.device_name.clone(),
                                platform: identity.platform.clone(),
                                quic_port,
                                web_port,
                                addresses,
                                timestamp_ms: now_ms(),
                            };
                            if let Ok(bytes) = serde_json::to_vec(&beacon) {
                                let mcast_target = SocketAddr::V4(SocketAddrV4::new(MULTICAST_GROUP, discovery_port));
                                // Send multicast out EVERY local NIC (Ethernet/USB/Wi-Fi + loopback)
                                let mut mcast_ifs = lan_ips;
                                mcast_ifs.push(Ipv4Addr::LOCALHOST);
                                for iface_ip in mcast_ifs {
                                    if let Ok(s) = build_multicast_sender(iface_ip) {
                                        let _ = s.send_to(&bytes, &mcast_target.into());
                                    }
                                }
                                // Also send via directed subnet & global broadcasts (fallback for hotspots filtering multicast)
                                for bcast_ip in list_subnet_broadcasts() {
                                    let target = SocketAddr::V4(SocketAddrV4::new(bcast_ip, discovery_port));
                                    if let Err(e) = udp_send.send_to(&bytes, target).await {
                                        debug!("discovery send to {target} skipped: {e}");
                                    }
                                }
                            }
                        }
                    }
                }
            });
        }

        Ok(Self { peers, shutdown_tx })
    }

    pub fn online_peers(&self) -> Vec<DiscoveredPeer> {
        let now = now_ms();
        let mut list = Vec::new();
        if let Ok(mut map) = self.peers.write() {
            map.retain(|_, peer| now.saturating_sub(peer.last_seen_ms) <= PEER_TTL_MS);
            list.extend(map.values().cloned());
        }
        list.sort_by(|a, b| a.device_name.cmp(&b.device_name));
        list
    }

    pub fn shutdown(&self) {
        let _ = self.shutdown_tx.send(true);
    }
}

fn build_discovery_socket(port: u16) -> Result<Socket> {
    let socket = Socket::new(Domain::IPV4, Type::DGRAM, Some(Protocol::UDP))?;
    // Use SO_REUSEADDR (without SO_REUSEPORT) so multicast/broadcast packets fan out to all listeners
    // rather than being load-balanced across sockets on Linux.
    socket.set_reuse_address(true)?;
    socket.set_broadcast(true)?;
    let _ = socket.set_multicast_loop_v4(true);
    let _ = socket.set_multicast_ttl_v4(1);
    socket.set_nonblocking(true)?;
    let addr = SocketAddrV4::new(Ipv4Addr::UNSPECIFIED, port);
    socket.bind(&addr.into())?;

    // Join LocalMesh LAN multicast group on loopback + every local LAN interface
    let _ = socket.join_multicast_v4(&MULTICAST_GROUP, &Ipv4Addr::LOCALHOST);
    let _ = socket.join_multicast_v4(&MULTICAST_GROUP, &Ipv4Addr::UNSPECIFIED);
    for ip in list_local_lan_ips() {
        let _ = socket.join_multicast_v4(&MULTICAST_GROUP, &ip);
    }
    Ok(socket)
}

fn build_multicast_sender(iface_ip: Ipv4Addr) -> Result<Socket> {
    let socket = Socket::new(Domain::IPV4, Type::DGRAM, Some(Protocol::UDP))?;
    socket.set_multicast_if_v4(&iface_ip)?;
    let _ = socket.set_multicast_loop_v4(true);
    let _ = socket.set_multicast_ttl_v4(1);
    Ok(socket)
}
