use crate::discovery::{DiscoveredPeer, DiscoveryService};
use crate::identity::{now_ms, DeviceIdentity, PairingState, TrustStore, TrustedPeer};
use crate::tls::{build_client_config, build_server_config, peer_device_id};
use crate::transfer::{
    collect_send_targets, compute_transfer_id, handle_parallel_chunk_stream, hash_file_blake3,
    list_shared_dir, receive_file_offer, receive_small_batch, send_file_on_connection,
    send_file_stream, send_selected_chunks_on_stream, send_small_batch, total_chunks_for,
    ActiveTransferRegistry, ActiveTransferSession, BroadcastPeerResult, BroadcastReport,
    TransferSummary, DEFAULT_CHUNK_SIZE, DEFAULT_PARALLEL_STREAMS, SMALL_FILE_THRESHOLD,
};
use anyhow::{anyhow, bail, Context, Result};
use mesh_proto::{
    ensure_local_addr, is_allowed_local_ip, read_frame, sanitize_relative_path, write_frame,
    SharedEntry, SwarmPeerSource, WireMessage, DEFAULT_DISCOVERY_PORT, DEFAULT_QUIC_PORT,
    DEFAULT_WEB_PORT,
};
use serde::Serialize;
use std::collections::{BTreeSet, HashMap};
use std::net::{Ipv4Addr, SocketAddr, SocketAddrV4};
use std::path::{Path, PathBuf};
use std::sync::{Arc, RwLock};
use std::time::Duration;
use tokio::sync::Semaphore;
use tokio::task::JoinSet;
use tracing::{debug, info, warn};

#[derive(Debug, Clone)]
pub struct NodeConfig {
    pub device_name: String,
    pub data_dir: PathBuf,
    pub receive_dir: PathBuf,
    pub share_dir: Option<PathBuf>,
    pub quic_port: u16,
    pub discovery_port: u16,
    pub web_port: u16,
    pub chunk_size: u32,
    pub parallel_streams: usize,
    pub accept_unpaired: bool,
    pub enable_discovery: bool,
}

impl NodeConfig {
    pub fn new(device_name: String, data_dir: PathBuf, receive_dir: PathBuf) -> Self {
        Self {
            device_name,
            data_dir,
            receive_dir,
            share_dir: None,
            quic_port: DEFAULT_QUIC_PORT,
            discovery_port: DEFAULT_DISCOVERY_PORT,
            web_port: DEFAULT_WEB_PORT,
            chunk_size: DEFAULT_CHUNK_SIZE,
            parallel_streams: DEFAULT_PARALLEL_STREAMS,
            accept_unpaired: false,
            enable_discovery: true,
        }
    }
}

#[derive(Debug, Clone, Serialize)]
pub struct TransferEvent {
    pub direction: String,
    pub peer_id: String,
    pub relative_path: String,
    pub total_size: u64,
    pub bytes_transferred: u64,
    pub skipped_existing: bool,
    pub resumed: bool,
    pub batched: bool,
    pub p2p_relayed_chunks: u64,
    pub timestamp_ms: u64,
}

pub struct MeshNode {
    pub identity: DeviceIdentity,
    pub trust_store: Arc<TrustStore>,
    pub pairing: Arc<PairingState>,
    pub config: NodeConfig,
    endpoint: quinn::Endpoint,
    discovery: DiscoveryService,
    active_transfers: Arc<ActiveTransferRegistry>,
    recent_events: Arc<RwLock<Vec<TransferEvent>>>,
}

impl MeshNode {
    pub async fn start(config: NodeConfig) -> Result<Arc<Self>> {
        tokio::fs::create_dir_all(&config.receive_dir).await?;
        if let Some(share) = &config.share_dir {
            tokio::fs::create_dir_all(share).await?;
        }

        let identity = DeviceIdentity::load_or_create(&config.data_dir, config.device_name.clone())?;
        let trust_store = Arc::new(TrustStore::load(&config.data_dir)?);
        let pairing = Arc::new(PairingState::new_active(Duration::from_secs(300)));

        let server_cfg = build_server_config(&identity)?;
        let client_cfg = build_client_config(&identity)?;

        let bind_addr = SocketAddr::V4(SocketAddrV4::new(Ipv4Addr::UNSPECIFIED, config.quic_port));
        let mut endpoint = quinn::Endpoint::server(server_cfg, bind_addr)
            .with_context(|| format!("failed to bind QUIC endpoint on {bind_addr}"))?;
        endpoint.set_default_client_config(client_cfg);

        let actual_quic_port = endpoint.local_addr()?.port();
        let discovery = if config.enable_discovery {
            DiscoveryService::start(
                identity.clone(),
                actual_quic_port,
                config.web_port,
                config.discovery_port,
            )?
        } else {
            DiscoveryService::disabled()
        };

        let node = Arc::new(Self {
            identity,
            trust_store,
            pairing,
            config,
            endpoint,
            discovery,
            active_transfers: Arc::new(ActiveTransferRegistry::default()),
            recent_events: Arc::new(RwLock::new(Vec::new())),
        });

        // Background QUIC accept loop
        {
            let node_ref = Arc::clone(&node);
            tokio::spawn(async move {
                node_ref.accept_loop().await;
            });
        }

        Ok(node)
    }

    pub fn local_addr(&self) -> Result<SocketAddr> {
        Ok(self.endpoint.local_addr()?)
    }

    pub fn discovered_peers(&self) -> Vec<DiscoveredPeer> {
        self.discovery.online_peers()
    }

    pub fn trusted_peers(&self) -> Vec<TrustedPeer> {
        self.trust_store.list()
    }

    pub fn recent_events(&self) -> Vec<TransferEvent> {
        self.recent_events
            .read()
            .map(|g| g.clone())
            .unwrap_or_default()
    }

    pub fn record_event(&self, event: TransferEvent) {
        if let Ok(mut guard) = self.recent_events.write() {
            guard.insert(0, event);
            guard.truncate(100);
        }
    }

    async fn accept_loop(self: Arc<Self>) {
        while let Some(incoming) = self.endpoint.accept().await {
            let remote = incoming.remote_address();
            if !is_allowed_local_ip(remote.ip()) {
                warn!("rejected non-local inbound QUIC connection from {remote}");
                incoming.refuse();
                continue;
            }
            let node = Arc::clone(&self);
            tokio::spawn(async move {
                match incoming.await {
                    Ok(conn) => {
                        if let Err(e) = node.handle_connection(conn).await {
                            debug!("connection from {remote} ended: {e}");
                        }
                    }
                    Err(e) => {
                        debug!("handshake failed from {remote}: {e}");
                    }
                }
            });
        }
    }

    async fn handle_connection(self: Arc<Self>, conn: quinn::Connection) -> Result<()> {
        let remote_addr = conn.remote_address();
        let peer_id = peer_device_id(&conn)
            .ok_or_else(|| anyhow!("peer {remote_addr} did not present a TLS certificate"))?;

        loop {
            let (mut send, mut recv) = match conn.accept_bi().await {
                Ok(pair) => pair,
                Err(quinn::ConnectionError::ApplicationClosed(_)) => return Ok(()),
                Err(e) => return Err(e.into()),
            };

            let node = Arc::clone(&self);
            let peer_id_clone = peer_id.clone();
            tokio::spawn(async move {
                if let Err(e) = node
                    .handle_stream(&peer_id_clone, remote_addr, &mut send, &mut recv)
                    .await
                {
                    warn!(
                        "stream error from peer {}: {e}",
                        &peer_id_clone[..12.min(peer_id_clone.len())]
                    );
                }
                let _ = send.finish();
            });
        }
    }

    async fn handle_stream(
        self: &Arc<Self>,
        peer_id: &str,
        remote_addr: SocketAddr,
        send: &mut quinn::SendStream,
        recv: &mut quinn::RecvStream,
    ) -> Result<()> {
        let first = read_frame(recv).await?;
        match first {
            WireMessage::PairRequest {
                device_id,
                device_name,
                platform,
                code,
            } => {
                if device_id != peer_id {
                    write_frame(
                        send,
                        &WireMessage::PairResponse {
                            accepted: false,
                            device_id: self.identity.device_id.clone(),
                            device_name: self.identity.device_name.clone(),
                            platform: self.identity.platform.clone(),
                            reason: Some("device_id does not match TLS certificate".into()),
                        },
                    )
                    .await?;
                    return Ok(());
                }

                if !self.pairing.verify(&code) {
                    write_frame(
                        send,
                        &WireMessage::PairResponse {
                            accepted: false,
                            device_id: self.identity.device_id.clone(),
                            device_name: self.identity.device_name.clone(),
                            platform: self.identity.platform.clone(),
                            reason: Some("invalid or expired pairing code".into()),
                        },
                    )
                    .await?;
                    return Ok(());
                }

                self.trust_store.add_or_update(TrustedPeer {
                    device_id: peer_id.to_string(),
                    device_name: device_name.clone(),
                    platform,
                    paired_at_ms: now_ms(),
                    last_addr: Some(remote_addr.to_string()),
                })?;

                info!(
                    "paired new trusted peer '{}' ({})",
                    device_name,
                    &peer_id[..12.min(peer_id.len())]
                );
                write_frame(
                    send,
                    &WireMessage::PairResponse {
                        accepted: true,
                        device_id: self.identity.device_id.clone(),
                        device_name: self.identity.device_name.clone(),
                        platform: self.identity.platform.clone(),
                        reason: None,
                    },
                )
                .await?;
            }

            WireMessage::FileOffer {
                transfer_id,
                relative_path,
                total_size,
                chunk_size,
                total_chunks,
                file_blake3,
            } => {
                if !self.is_authorized(peer_id) {
                    write_frame(
                        send,
                        &WireMessage::FileAccept {
                            accepted: false,
                            already_complete: false,
                            missing_chunks: vec![],
                            reason: Some("peer is not paired in trust circle".into()),
                        },
                    )
                    .await?;
                    return Ok(());
                }

                let node_for_swarm = Arc::clone(self);
                let summary = receive_file_offer(
                    send,
                    recv,
                    &self.config.receive_dir,
                    &self.active_transfers,
                    transfer_id,
                    relative_path,
                    total_size,
                    chunk_size,
                    total_chunks,
                    file_blake3,
                    move |tid, sources, session| {
                        let node_ref = Arc::clone(&node_for_swarm);
                        async move {
                            node_ref
                                .fetch_missing_chunks_from_swarm(&tid, sources, session)
                                .await
                        }
                    },
                )
                .await?;

                self.record_event(TransferEvent {
                    direction: "receive".into(),
                    peer_id: peer_id.to_string(),
                    relative_path: summary.relative_path.clone(),
                    total_size: summary.total_size,
                    bytes_transferred: summary.bytes_transferred,
                    skipped_existing: summary.skipped_existing,
                    resumed: summary.resumed,
                    batched: false,
                    p2p_relayed_chunks: summary.p2p_relayed_chunks,
                    timestamp_ms: now_ms(),
                });
            }

            WireMessage::ParallelChunkPush {
                transfer_id,
                index,
                offset,
                length,
                blake3,
            } => {
                if !self.is_authorized(peer_id) {
                    write_frame(
                        send,
                        &WireMessage::ParallelChunkAck {
                            index,
                            verified: false,
                            reason: Some("peer is not paired in trust circle".into()),
                        },
                    )
                    .await?;
                    return Ok(());
                }
                handle_parallel_chunk_stream(
                    send,
                    recv,
                    &self.active_transfers,
                    transfer_id,
                    index,
                    offset,
                    length,
                    blake3,
                )
                .await?;
            }

            WireMessage::SmallBatchStart { .. } => {
                if !self.is_authorized(peer_id) {
                    write_frame(
                        send,
                        &WireMessage::SmallBatchAccept {
                            accepted: false,
                            reason: Some("peer is not paired in trust circle".into()),
                        },
                    )
                    .await?;
                    return Ok(());
                }
                let (_, _, _, summaries) =
                    receive_small_batch(send, recv, &self.config.receive_dir).await?;
                for summary in summaries {
                    self.record_event(TransferEvent {
                        direction: "receive-batch".into(),
                        peer_id: peer_id.to_string(),
                        relative_path: summary.relative_path,
                        total_size: summary.total_size,
                        bytes_transferred: summary.bytes_transferred,
                        skipped_existing: summary.skipped_existing,
                        resumed: false,
                        batched: true,
                        p2p_relayed_chunks: 0,
                        timestamp_ms: now_ms(),
                    });
                }
            }

            WireMessage::SwarmFetchChunk { transfer_id, index } => {
                if !self.is_authorized(peer_id) {
                    write_frame(
                        send,
                        &WireMessage::Error {
                            message: "peer is not paired for LAN swarm relay".into(),
                        },
                    )
                    .await?;
                    return Ok(());
                }
                match self
                    .active_transfers
                    .read_chunk_for_relay(&transfer_id, index)
                    .await
                {
                    Ok((offset, data, chunk_hash)) => {
                        write_frame(
                            send,
                            &WireMessage::ChunkHeader {
                                index,
                                offset,
                                length: data.len() as u32,
                                blake3: chunk_hash,
                            },
                        )
                        .await?;
                        send.write_all(&data).await?;
                    }
                    Err(e) => {
                        write_frame(
                            send,
                            &WireMessage::Error {
                                message: e.to_string(),
                            },
                        )
                        .await?;
                    }
                }
            }

            WireMessage::ListSharedRequest => {
                if !self.is_authorized(peer_id) {
                    write_frame(
                        send,
                        &WireMessage::ListSharedResponse {
                            entries: vec![],
                            reason: Some("peer is not paired in trust circle".into()),
                        },
                    )
                    .await?;
                    return Ok(());
                }
                let entries = match &self.config.share_dir {
                    Some(dir) => list_shared_dir(dir)?,
                    None => vec![],
                };
                write_frame(
                    send,
                    &WireMessage::ListSharedResponse {
                        entries,
                        reason: None,
                    },
                )
                .await?;
            }

            WireMessage::PullFileRequest { relative_path } => {
                if !self.is_authorized(peer_id) {
                    write_frame(
                        send,
                        &WireMessage::Error {
                            message: "peer is not paired in trust circle".into(),
                        },
                    )
                    .await?;
                    return Ok(());
                }
                let share_dir = match &self.config.share_dir {
                    Some(dir) => dir,
                    None => {
                        write_frame(
                            send,
                            &WireMessage::Error {
                                message: "remote node has no shared directory configured".into(),
                            },
                        )
                        .await?;
                        return Ok(());
                    }
                };
                let clean_rel = sanitize_relative_path(&relative_path)?;
                let target = share_dir.join(&clean_rel);
                if !target.is_file() {
                    write_frame(
                        send,
                        &WireMessage::Error {
                            message: format!("shared file not found: {relative_path}"),
                        },
                    )
                    .await?;
                    return Ok(());
                }
                let rel_str = clean_rel.to_string_lossy().replace('\\', "/");
                let summary =
                    send_file_stream(send, recv, &target, &rel_str, self.config.chunk_size).await?;
                self.record_event(TransferEvent {
                    direction: "pull-served".into(),
                    peer_id: peer_id.to_string(),
                    relative_path: summary.relative_path,
                    total_size: summary.total_size,
                    bytes_transferred: summary.bytes_transferred,
                    skipped_existing: summary.skipped_existing,
                    resumed: summary.resumed,
                    batched: false,
                    p2p_relayed_chunks: 0,
                    timestamp_ms: now_ms(),
                });
            }

            other => {
                write_frame(
                    send,
                    &WireMessage::Error {
                        message: format!("unexpected initial stream message: {other:?}"),
                    },
                )
                .await?;
            }
        }
        Ok(())
    }

    /// Receiver-side LAN P2P Swarm Relay: fetches missing chunks directly from sibling peers.
    async fn fetch_missing_chunks_from_swarm(
        &self,
        transfer_id: &str,
        sources: Vec<SwarmPeerSource>,
        session: Arc<ActiveTransferSession>,
    ) -> (u64, Vec<u64>) {
        let mut fetched_total = 0u64;

        for source in sources {
            let Ok(sibling_addr) = source.addr.parse::<SocketAddr>() else {
                continue;
            };
            let needed_from_sibling: Vec<u64> = {
                let mut list = Vec::new();
                for idx in source.chunk_indices {
                    if !session.has_chunk(idx).await {
                        list.push(idx);
                    }
                }
                list
            };
            if needed_from_sibling.is_empty() {
                continue;
            }

            let Ok((conn, _)) = self.connect_local(sibling_addr).await else {
                debug!("swarm sibling {sibling_addr} unreachable; will fallback to coordinator");
                continue;
            };

            for chunk_index in needed_from_sibling {
                if session.has_chunk(chunk_index).await {
                    continue;
                }
                let Ok((mut s, mut r)) = conn.open_bi().await else {
                    break;
                };
                if write_frame(
                    &mut s,
                    &WireMessage::SwarmFetchChunk {
                        transfer_id: transfer_id.to_string(),
                        index: chunk_index,
                    },
                )
                .await
                .is_err()
                {
                    break;
                }
                let _ = s.finish();

                match read_frame(&mut r).await {
                    Ok(WireMessage::ChunkHeader {
                        index,
                        offset,
                        length,
                        blake3,
                    }) => {
                        let mut buf = vec![0u8; length as usize];
                        if r.read_exact(&mut buf).await.is_ok()
                            && session
                                .write_verified_chunk(index, offset, &buf, &blake3, true)
                                .await
                                .is_ok()
                        {
                            fetched_total += 1;
                        }
                    }
                    _ => {
                        debug!("sibling {sibling_addr} could not serve chunk {chunk_index}");
                    }
                }
            }
            conn.close(0u32.into(), b"swarm-done");
        }

        let still_missing = session.missing_chunks().await;
        (fetched_total, still_missing)
    }

    fn is_authorized(&self, peer_id: &str) -> bool {
        self.config.accept_unpaired || self.trust_store.is_trusted(peer_id)
    }

    async fn connect_local(&self, addr: SocketAddr) -> Result<(quinn::Connection, String)> {
        let local_addr = ensure_local_addr(addr)?;
        let connecting = self
            .endpoint
            .connect(local_addr, "localmesh.local")
            .with_context(|| format!("failed to initiate QUIC connect to {local_addr}"))?;
        let conn = connecting
            .await
            .with_context(|| format!("QUIC handshake failed with {local_addr}"))?;
        let peer_id = peer_device_id(&conn)
            .ok_or_else(|| anyhow!("server at {local_addr} did not present a TLS certificate"))?;
        Ok((conn, peer_id))
    }

    /// Pairs with a local peer using its 6-digit code and saves it to the trust circle.
    pub async fn pair_with(&self, addr: SocketAddr, code: &str) -> Result<TrustedPeer> {
        let (conn, peer_id) = self.connect_local(addr).await?;
        let (mut send, mut recv) = conn.open_bi().await?;

        write_frame(
            &mut send,
            &WireMessage::PairRequest {
                device_id: self.identity.device_id.clone(),
                device_name: self.identity.device_name.clone(),
                platform: self.identity.platform.clone(),
                code: code.trim().to_string(),
            },
        )
        .await?;
        let _ = send.finish();

        let resp = read_frame(&mut recv).await?;
        conn.close(0u32.into(), b"paired");

        match resp {
            WireMessage::PairResponse {
                accepted: true,
                device_id,
                device_name,
                platform,
                ..
            } => {
                if device_id != peer_id {
                    bail!("server device_id mismatch against TLS certificate");
                }
                let trusted = TrustedPeer {
                    device_id,
                    device_name,
                    platform,
                    paired_at_ms: now_ms(),
                    last_addr: Some(addr.to_string()),
                };
                self.trust_store.add_or_update(trusted.clone())?;
                Ok(trusted)
            }
            WireMessage::PairResponse {
                accepted: false,
                reason,
                ..
            } => bail!("pairing rejected: {}", reason.unwrap_or_default()),
            other => bail!("unexpected PairResponse: {other:?}"),
        }
    }

    /// Sends a file or directory using:
    /// - Automatic pipelined small-file batching for >= 2 files <= 1 MiB
    /// - Concurrent multi-stream QUIC transfers for large files
    pub async fn send_path(&self, addr: SocketAddr, path: &Path) -> Result<Vec<TransferSummary>> {
        let targets = collect_send_targets(path)?;
        if targets.is_empty() {
            bail!("no files found to send in {}", path.display());
        }

        let mut small_files = Vec::new();
        let mut large_files = Vec::new();
        for (abs, rel) in targets {
            let size = tokio::fs::metadata(&abs).await?.len();
            if size <= SMALL_FILE_THRESHOLD {
                small_files.push((abs, rel));
            } else {
                large_files.push((abs, rel));
            }
        }
        // Only engage batch stream when >= 2 small files benefit from eliminating per-file RTT.
        if small_files.len() == 1 {
            large_files.push(small_files.pop().unwrap());
        }

        let (conn, peer_id) = self.connect_local(addr).await?;
        let mut summaries = Vec::new();

        if !small_files.is_empty() {
            let batch_summaries = send_small_batch(&conn, &small_files).await?;
            for s in &batch_summaries {
                self.record_event(TransferEvent {
                    direction: "send-batch".into(),
                    peer_id: peer_id.clone(),
                    relative_path: s.relative_path.clone(),
                    total_size: s.total_size,
                    bytes_transferred: s.bytes_transferred,
                    skipped_existing: s.skipped_existing,
                    resumed: false,
                    batched: true,
                    p2p_relayed_chunks: 0,
                    timestamp_ms: now_ms(),
                });
            }
            summaries.extend(batch_summaries);
        }

        let parallel = self.config.parallel_streams.max(1);
        let chunk_size = self.config.chunk_size;

        if large_files.len() == 1 {
            let (abs, rel) = large_files.pop().unwrap();
            let (mut send, mut recv) = conn.open_bi().await?;
            let summary = send_file_on_connection(
                Some(&conn),
                &mut send,
                &mut recv,
                &abs,
                &rel,
                chunk_size,
                parallel,
            )
            .await?;
            let _ = send.finish();
            self.record_event(TransferEvent {
                direction: "send".into(),
                peer_id: peer_id.clone(),
                relative_path: summary.relative_path.clone(),
                total_size: summary.total_size,
                bytes_transferred: summary.bytes_transferred,
                skipped_existing: summary.skipped_existing,
                resumed: summary.resumed,
                batched: false,
                p2p_relayed_chunks: 0,
                timestamp_ms: now_ms(),
            });
            summaries.push(summary);
        } else if !large_files.is_empty() {
            // Multiple large files: run up to `parallel` files concurrently over the QUIC connection.
            let sem = Arc::new(Semaphore::new(parallel));
            let mut join_set: JoinSet<Result<TransferSummary>> = JoinSet::new();
            for (abs, rel) in large_files {
                let permit = sem.clone().acquire_owned().await?;
                let c = conn.clone();
                join_set.spawn(async move {
                    let _guard = permit;
                    let (mut send, mut recv) = c.open_bi().await?;
                    let res = send_file_on_connection(
                        Some(&c),
                        &mut send,
                        &mut recv,
                        &abs,
                        &rel,
                        chunk_size,
                        2,
                    )
                    .await;
                    let _ = send.finish();
                    res
                });
            }
            while let Some(res) = join_set.join_next().await {
                let summary = res??;
                self.record_event(TransferEvent {
                    direction: "send".into(),
                    peer_id: peer_id.clone(),
                    relative_path: summary.relative_path.clone(),
                    total_size: summary.total_size,
                    bytes_transferred: summary.bytes_transferred,
                    skipped_existing: summary.skipped_existing,
                    resumed: summary.resumed,
                    batched: false,
                    p2p_relayed_chunks: 0,
                    timestamp_ms: now_ms(),
                });
                summaries.push(summary);
            }
        }

        conn.close(0u32.into(), b"done");
        Ok(summaries)
    }

    /// 1-to-N LAN P2P Swarm Relay Broadcast:
    /// Uploads each chunk ONCE across the group (round-robin disjoint seeding), then instructs
    /// sibling peers to exchange remaining chunks directly over LAN, with automatic source fallback.
    pub async fn broadcast_path(
        &self,
        addrs: &[SocketAddr],
        path: &Path,
    ) -> Result<BroadcastReport> {
        if addrs.is_empty() {
            bail!("broadcast requires at least one target peer address");
        }
        for &a in addrs {
            ensure_local_addr(a)?;
        }

        // Single target: use normal fast path
        if addrs.len() == 1 {
            let summaries = self.send_path(addrs[0], path).await?;
            let total_logical_bytes = summaries.iter().map(|s| s.total_size).sum();
            let source_bytes_uploaded = summaries.iter().map(|s| s.bytes_transferred).sum();
            return Ok(BroadcastReport {
                peer_count: 1,
                total_logical_bytes,
                source_bytes_uploaded,
                p2p_relayed_chunks: 0,
                peers: vec![BroadcastPeerResult {
                    addr: addrs[0].to_string(),
                    summaries,
                }],
            });
        }

        let targets = collect_send_targets(path)?;
        if targets.is_empty() {
            bail!("no files found to broadcast in {}", path.display());
        }

        let chunk_size = self.config.chunk_size.max(64 * 1024);
        let mut peer_summaries: Vec<Vec<TransferSummary>> = vec![Vec::new(); addrs.len()];
        let mut total_logical_bytes = 0u64;
        let mut source_bytes_uploaded = 0u64;
        let mut total_p2p_relayed = 0u64;

        // Open one QUIC connection to each target peer
        let mut conns = Vec::with_capacity(addrs.len());
        for &addr in addrs {
            let (conn, peer_id) = self.connect_local(addr).await?;
            conns.push((addr, conn, peer_id));
        }

        for (abs_path, rel_path) in targets {
            let clean_rel = sanitize_relative_path(&rel_path)?;
            let rel_str = clean_rel.to_string_lossy().replace('\\', "/");
            let (total_size, file_blake3) = hash_file_blake3(&abs_path).await?;
            let total_chunks = total_chunks_for(total_size, chunk_size);
            let transfer_id = compute_transfer_id(&rel_str, total_size, &file_blake3);
            total_logical_bytes += total_size * (addrs.len() as u64);

            // For tiny single-chunk files, push directly to each peer in parallel.
            if total_chunks < 2 {
                for (i, (_, conn, peer_id)) in conns.iter().enumerate() {
                    let (mut s, mut r) = conn.open_bi().await?;
                    let sum = send_file_stream(&mut s, &mut r, &abs_path, &rel_str, chunk_size).await?;
                    let _ = s.finish();
                    source_bytes_uploaded += sum.bytes_transferred;
                    self.record_event(TransferEvent {
                        direction: "broadcast".into(),
                        peer_id: peer_id.clone(),
                        relative_path: sum.relative_path.clone(),
                        total_size: sum.total_size,
                        bytes_transferred: sum.bytes_transferred,
                        skipped_existing: sum.skipped_existing,
                        resumed: sum.resumed,
                        batched: false,
                        p2p_relayed_chunks: 0,
                        timestamp_ms: now_ms(),
                    });
                    peer_summaries[i].push(sum);
                }
                continue;
            }

            // Step 1: Send FileOffer to all N peers
            struct PeerStreamState {
                peer_idx: usize,
                addr: SocketAddr,
                peer_id: String,
                send: quinn::SendStream,
                recv: quinn::RecvStream,
                missing: Vec<u64>,
                seeded_chunks: Vec<u64>,
                source_bytes_for_peer: u64,
                relayed_chunks: u64,
            }

            let mut active_peers = Vec::new();
            for (i, (addr, conn, peer_id)) in conns.iter().enumerate() {
                let (mut send, mut recv) = conn.open_bi().await?;
                write_frame(
                    &mut send,
                    &WireMessage::FileOffer {
                        transfer_id: transfer_id.clone(),
                        relative_path: rel_str.clone(),
                        total_size,
                        chunk_size,
                        total_chunks,
                        file_blake3: file_blake3.clone(),
                    },
                )
                .await?;

                match read_frame(&mut recv).await? {
                    WireMessage::FileAccept {
                        accepted: true,
                        already_complete: true,
                        ..
                    } => {
                        let _ = send.finish();
                        peer_summaries[i].push(TransferSummary {
                            relative_path: rel_str.clone(),
                            total_size,
                            bytes_transferred: 0,
                            chunks_sent_or_received: 0,
                            total_chunks,
                            skipped_existing: true,
                            resumed: false,
                            batched: false,
                            parallel_streams_used: 1,
                            p2p_relayed_chunks: 0,
                            file_blake3: file_blake3.clone(),
                        });
                    }
                    WireMessage::FileAccept {
                        accepted: true,
                        already_complete: false,
                        missing_chunks,
                        ..
                    } => {
                        active_peers.push(PeerStreamState {
                            peer_idx: i,
                            addr: *addr,
                            peer_id: peer_id.clone(),
                            send,
                            recv,
                            missing: missing_chunks,
                            seeded_chunks: Vec::new(),
                            source_bytes_for_peer: 0,
                            relayed_chunks: 0,
                        });
                    }
                    WireMessage::FileAccept {
                        accepted: false,
                        reason,
                        ..
                    } => bail!(
                        "broadcast peer {} rejected {}: {}",
                        addr,
                        rel_str,
                        reason.unwrap_or_default()
                    ),
                    other => bail!("unexpected FileOffer response from {addr}: {other:?}"),
                }
            }

            if active_peers.is_empty() {
                continue;
            }

            // Step 2: Disjoint round-robin chunk seeding (upload each chunk ONCE across the swarm)
            let mut union_missing = BTreeSet::new();
            for p in &active_peers {
                for &idx in &p.missing {
                    union_missing.insert(idx);
                }
            }

            let mut seed_plan: HashMap<usize, Vec<u64>> = HashMap::new();
            let mut rr = 0usize;
            for chunk_idx in union_missing {
                // Pick the next peer in round-robin order that actually needs this chunk
                let n = active_peers.len();
                for step in 0..n {
                    let candidate = (rr + step) % n;
                    if active_peers[candidate].missing.contains(&chunk_idx) {
                        seed_plan.entry(candidate).or_default().push(chunk_idx);
                        rr = (candidate + 1) % n;
                        break;
                    }
                }
            }

            // Send disjoint seed chunks to each peer
            for (slot, peer) in active_peers.iter_mut().enumerate() {
                if let Some(chunks) = seed_plan.get(&slot) {
                    let sent = send_selected_chunks_on_stream(
                        &mut peer.send,
                        &abs_path,
                        total_size,
                        chunk_size,
                        chunks,
                    )
                    .await?;
                    peer.seeded_chunks = chunks.clone();
                    peer.source_bytes_for_peer += sent;
                    source_bytes_uploaded += sent;
                }
            }

            // Step 3: Instruct peers to pull remaining chunks directly from siblings over LAN
            if active_peers.len() >= 2 {
                let all_sources: Vec<(SocketAddr, Vec<u64>)> = active_peers
                    .iter()
                    .map(|p| (p.addr, p.seeded_chunks.clone()))
                    .collect();

                // Send SwarmSync to all peers first so they can relay concurrently!
                for peer in &mut active_peers {
                    let sibling_sources: Vec<SwarmPeerSource> = all_sources
                        .iter()
                        .filter(|(addr, chunks)| *addr != peer.addr && !chunks.is_empty())
                        .map(|(addr, chunks)| SwarmPeerSource {
                            addr: addr.to_string(),
                            chunk_indices: chunks.clone(),
                        })
                        .collect();
                    write_frame(
                        &mut peer.send,
                        &WireMessage::SwarmSync {
                            transfer_id: transfer_id.clone(),
                            sources: sibling_sources,
                        },
                    )
                    .await?;
                }

                // Collect SwarmSyncResult and top-up any fallback chunks if needed
                for peer in &mut active_peers {
                    match read_frame(&mut peer.recv).await? {
                        WireMessage::SwarmSyncResult {
                            fetched_chunks,
                            still_missing,
                        } => {
                            peer.relayed_chunks = fetched_chunks;
                            total_p2p_relayed += fetched_chunks;
                            if !still_missing.is_empty() {
                                let fallback_bytes = send_selected_chunks_on_stream(
                                    &mut peer.send,
                                    &abs_path,
                                    total_size,
                                    chunk_size,
                                    &still_missing,
                                )
                                .await?;
                                peer.source_bytes_for_peer += fallback_bytes;
                                source_bytes_uploaded += fallback_bytes;
                            }
                        }
                        other => bail!(
                            "unexpected response to SwarmSync from {}: {other:?}",
                            peer.addr
                        ),
                    }
                }
            }

            // Step 4: Finalize all peers and verify BLAKE3
            for mut peer in active_peers {
                write_frame(&mut peer.send, &WireMessage::FileFinish).await?;
                match read_frame(&mut peer.recv).await? {
                    WireMessage::FileComplete { verified: true, .. } => {
                        let _ = peer.send.finish();
                        let summary = TransferSummary {
                            relative_path: rel_str.clone(),
                            total_size,
                            bytes_transferred: peer.source_bytes_for_peer,
                            chunks_sent_or_received: total_chunks,
                            total_chunks,
                            skipped_existing: false,
                            resumed: false,
                            batched: false,
                            parallel_streams_used: 1,
                            p2p_relayed_chunks: peer.relayed_chunks,
                            file_blake3: file_blake3.clone(),
                        };
                        self.record_event(TransferEvent {
                            direction: "broadcast-p2p".into(),
                            peer_id: peer.peer_id.clone(),
                            relative_path: summary.relative_path.clone(),
                            total_size: summary.total_size,
                            bytes_transferred: summary.bytes_transferred,
                            skipped_existing: false,
                            resumed: false,
                            batched: false,
                            p2p_relayed_chunks: peer.relayed_chunks,
                            timestamp_ms: now_ms(),
                        });
                        peer_summaries[peer.peer_idx].push(summary);
                    }
                    WireMessage::FileComplete {
                        verified: false,
                        reason,
                        ..
                    } => bail!(
                        "broadcast peer {} failed BLAKE3 verification: {}",
                        peer.addr,
                        reason.unwrap_or_default()
                    ),
                    other => bail!("unexpected FileComplete from {}: {other:?}", peer.addr),
                }
            }
        }

        for (_, conn, _) in conns {
            conn.close(0u32.into(), b"broadcast-done");
        }

        let peers = addrs
            .iter()
            .zip(peer_summaries)
            .map(|(addr, summaries)| BroadcastPeerResult {
                addr: addr.to_string(),
                summaries,
            })
            .collect();

        Ok(BroadcastReport {
            peer_count: addrs.len(),
            total_logical_bytes,
            source_bytes_uploaded,
            p2p_relayed_chunks: total_p2p_relayed,
            peers,
        })
    }

    /// Lists files in a trusted peer's shared directory.
    pub async fn list_remote_shared(&self, addr: SocketAddr) -> Result<Vec<SharedEntry>> {
        let (conn, _) = self.connect_local(addr).await?;
        let (mut send, mut recv) = conn.open_bi().await?;
        write_frame(&mut send, &WireMessage::ListSharedRequest).await?;
        let _ = send.finish();

        let resp = read_frame(&mut recv).await?;
        conn.close(0u32.into(), b"done");

        match resp {
            WireMessage::ListSharedResponse {
                entries,
                reason: None,
            } => Ok(entries),
            WireMessage::ListSharedResponse {
                reason: Some(r), ..
            } => bail!("remote shared list rejected: {r}"),
            other => bail!("unexpected ListSharedResponse: {other:?}"),
        }
    }

    /// Pulls a file from a trusted peer's shared directory into `dest_dir` with full resume + BLAKE3.
    pub async fn pull_remote_file(
        &self,
        addr: SocketAddr,
        relative_path: &str,
        dest_dir: &Path,
    ) -> Result<TransferSummary> {
        let (conn, peer_id) = self.connect_local(addr).await?;
        let (mut send, mut recv) = conn.open_bi().await?;
        write_frame(
            &mut send,
            &WireMessage::PullFileRequest {
                relative_path: relative_path.to_string(),
            },
        )
        .await?;

        let offer = read_frame(&mut recv).await?;
        let summary = match offer {
            WireMessage::FileOffer {
                transfer_id,
                relative_path,
                total_size,
                chunk_size,
                total_chunks,
                file_blake3,
            } => {
                receive_file_offer(
                    &mut send,
                    &mut recv,
                    dest_dir,
                    &self.active_transfers,
                    transfer_id,
                    relative_path,
                    total_size,
                    chunk_size,
                    total_chunks,
                    file_blake3,
                    |_tid, _sources, session| async move {
                        let missing = session.missing_chunks().await;
                        (0, missing)
                    },
                )
                .await?
            }
            WireMessage::Error { message } => bail!("pull failed: {message}"),
            other => bail!("unexpected response to PullFileRequest: {other:?}"),
        };

        let _ = send.finish();
        conn.close(0u32.into(), b"done");

        self.record_event(TransferEvent {
            direction: "pull".into(),
            peer_id,
            relative_path: summary.relative_path.clone(),
            total_size: summary.total_size,
            bytes_transferred: summary.bytes_transferred,
            skipped_existing: summary.skipped_existing,
            resumed: summary.resumed,
            batched: false,
            p2p_relayed_chunks: 0,
            timestamp_ms: now_ms(),
        });
        Ok(summary)
    }

    pub fn shutdown(&self) {
        self.discovery.shutdown();
        self.endpoint.close(0u32.into(), b"shutdown");
    }
}
