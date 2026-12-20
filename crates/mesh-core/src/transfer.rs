use anyhow::{anyhow, bail, Context, Result};
use mesh_proto::{
    read_frame, sanitize_relative_path, write_frame, SharedEntry, SwarmPeerSource, WireMessage,
};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::future::Future;
use std::path::{Path, PathBuf};
use std::sync::{Arc, RwLock};
use tokio::fs::{self, File, OpenOptions};
use tokio::io::{AsyncReadExt, AsyncSeekExt, AsyncWriteExt, SeekFrom};
use tokio::sync::Mutex;
use tokio::task::JoinSet;
use walkdir::WalkDir;

pub use mesh_proto::{DEFAULT_CHUNK_SIZE, DEFAULT_PARALLEL_STREAMS, SMALL_FILE_THRESHOLD};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TransferSummary {
    pub relative_path: String,
    pub total_size: u64,
    pub bytes_transferred: u64,
    pub chunks_sent_or_received: u64,
    pub total_chunks: u64,
    pub skipped_existing: bool,
    pub resumed: bool,
    pub batched: bool,
    pub parallel_streams_used: usize,
    pub p2p_relayed_chunks: u64,
    pub file_blake3: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BroadcastPeerResult {
    pub addr: String,
    pub summaries: Vec<TransferSummary>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BroadcastReport {
    pub peer_count: usize,
    pub total_logical_bytes: u64,
    pub source_bytes_uploaded: u64,
    pub p2p_relayed_chunks: u64,
    pub peers: Vec<BroadcastPeerResult>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct ResumeMeta {
    transfer_id: String,
    relative_path: String,
    total_size: u64,
    chunk_size: u32,
    total_chunks: u64,
    file_blake3: String,
    received: Vec<bool>,
}

struct ActiveSessionState {
    part_file: File,
    resume_meta: ResumeMeta,
    bytes_received: u64,
    chunks_received: u64,
    p2p_relayed_chunks: u64,
}

/// Active staging session shared across the FileOffer control stream,
/// concurrent ParallelChunkPush streams, and inbound SwarmFetchChunk peer requests.
pub struct ActiveTransferSession {
    pub transfer_id: String,
    pub total_size: u64,
    pub chunk_size: u32,
    pub total_chunks: u64,
    pub part_path: PathBuf,
    pub meta_path: PathBuf,
    state: Mutex<ActiveSessionState>,
}

impl ActiveTransferSession {
    /// Verifies BLAKE3 and writes one chunk at its exact offset, persisting `.lmeshmeta`.
    pub async fn write_verified_chunk(
        &self,
        index: u64,
        offset: u64,
        data: &[u8],
        expected_hash: &str,
        from_swarm_relay: bool,
    ) -> Result<()> {
        if index >= self.total_chunks {
            bail!("chunk index {index} out of bounds (total_chunks={})", self.total_chunks);
        }
        let expected_offset = index * u64::from(self.chunk_size);
        let max_len = (self.total_size - expected_offset).min(u64::from(self.chunk_size)) as usize;
        if offset != expected_offset || data.is_empty() || data.len() > max_len {
            bail!("invalid chunk geometry for chunk {index}: offset={offset}, len={}", data.len());
        }

        let actual_hash = blake3::hash(data).to_hex().to_string();
        if actual_hash != expected_hash {
            bail!("chunk {index} BLAKE3 mismatch");
        }

        let mut guard = self.state.lock().await;
        guard.part_file.seek(SeekFrom::Start(offset)).await?;
        guard.part_file.write_all(data).await?;
        guard.resume_meta.received[index as usize] = true;
        guard.bytes_received += data.len() as u64;
        guard.chunks_received += 1;
        if from_swarm_relay {
            guard.p2p_relayed_chunks += 1;
        }
        save_resume_meta(&self.meta_path, &guard.resume_meta).await?;
        Ok(())
    }

    pub async fn has_chunk(&self, index: u64) -> bool {
        if index >= self.total_chunks {
            return false;
        }
        let guard = self.state.lock().await;
        guard.resume_meta.received.get(index as usize).copied().unwrap_or(false)
    }

    pub async fn missing_chunks(&self) -> Vec<u64> {
        let guard = self.state.lock().await;
        guard
            .resume_meta
            .received
            .iter()
            .enumerate()
            .filter_map(|(i, done)| (!done).then_some(i as u64))
            .collect()
    }

    /// Reads an already-verified chunk from `.part` to serve a sibling peer via LAN P2P relay.
    pub async fn read_chunk_for_relay(&self, index: u64) -> Result<(u64, Vec<u8>, String)> {
        if index >= self.total_chunks {
            bail!("requested chunk {index} out of range");
        }
        let mut guard = self.state.lock().await;
        if !guard.resume_meta.received.get(index as usize).copied().unwrap_or(false) {
            bail!("chunk {index} is not present yet on this node");
        }
        let offset = index * u64::from(self.chunk_size);
        let len = (self.total_size - offset).min(u64::from(self.chunk_size)) as usize;
        let mut buf = vec![0u8; len];
        guard.part_file.seek(SeekFrom::Start(offset)).await?;
        guard.part_file.read_exact(&mut buf).await?;
        let hash = blake3::hash(&buf).to_hex().to_string();
        Ok((offset, buf, hash))
    }
}

#[derive(Clone)]
struct CompletedTransferRef {
    final_path: PathBuf,
    total_size: u64,
    chunk_size: u32,
    total_chunks: u64,
}

/// Tracks active and recently completed transfers on a node so concurrent QUIC streams
/// and sibling swarm peers can push/fetch chunks by `transfer_id`.
#[derive(Default)]
pub struct ActiveTransferRegistry {
    active: RwLock<HashMap<String, Arc<ActiveTransferSession>>>,
    completed: RwLock<HashMap<String, CompletedTransferRef>>,
}

impl ActiveTransferRegistry {
    pub fn insert_active(&self, session: Arc<ActiveTransferSession>) {
        if let Ok(mut guard) = self.active.write() {
            guard.insert(session.transfer_id.clone(), session);
        }
    }

    pub fn get_active(&self, transfer_id: &str) -> Option<Arc<ActiveTransferSession>> {
        self.active.read().ok()?.get(transfer_id).cloned()
    }

    pub fn mark_completed(&self, session: &ActiveTransferSession, final_path: PathBuf) {
        if let Ok(mut guard) = self.active.write() {
            guard.remove(&session.transfer_id);
        }
        if let Ok(mut guard) = self.completed.write() {
            if guard.len() >= 64 {
                guard.clear();
            }
            guard.insert(
                session.transfer_id.clone(),
                CompletedTransferRef {
                    final_path,
                    total_size: session.total_size,
                    chunk_size: session.chunk_size,
                    total_chunks: session.total_chunks,
                },
            );
        }
    }

    pub fn remove_active(&self, transfer_id: &str) {
        if let Ok(mut guard) = self.active.write() {
            guard.remove(transfer_id);
        }
    }

    /// Serves a chunk either from an active staging `.part` file or from a recently completed file.
    pub async fn read_chunk_for_relay(
        &self,
        transfer_id: &str,
        index: u64,
    ) -> Result<(u64, Vec<u8>, String)> {
        if let Some(session) = self.get_active(transfer_id) {
            return session.read_chunk_for_relay(index).await;
        }
        let completed_ref = self
            .completed
            .read()
            .ok()
            .and_then(|g| g.get(transfer_id).cloned())
            .ok_or_else(|| anyhow!("unknown transfer_id {transfer_id} for swarm relay"))?;

        if index >= completed_ref.total_chunks {
            bail!("requested chunk {index} out of range");
        }
        let offset = index * u64::from(completed_ref.chunk_size);
        let len = (completed_ref.total_size - offset).min(u64::from(completed_ref.chunk_size)) as usize;
        let mut file = File::open(&completed_ref.final_path).await?;
        let mut buf = vec![0u8; len];
        file.seek(SeekFrom::Start(offset)).await?;
        file.read_exact(&mut buf).await?;
        let hash = blake3::hash(&buf).to_hex().to_string();
        Ok((offset, buf, hash))
    }
}

pub async fn hash_file_blake3(path: &Path) -> Result<(u64, String)> {
    let mut file = File::open(path)
        .await
        .with_context(|| format!("failed to open file for hashing: {}", path.display()))?;
    let mut hasher = blake3::Hasher::new();
    let mut buf = vec![0u8; 1024 * 1024]; // 1 MiB streaming buffer
    let mut total = 0u64;
    loop {
        let n = file.read(&mut buf).await?;
        if n == 0 {
            break;
        }
        hasher.update(&buf[..n]);
        total += n as u64;
    }
    Ok((total, hasher.finalize().to_hex().to_string()))
}

pub fn compute_transfer_id(relative_path: &str, total_size: u64, file_blake3: &str) -> String {
    let mut hasher = blake3::Hasher::new();
    hasher.update(relative_path.as_bytes());
    hasher.update(b"|");
    hasher.update(&total_size.to_le_bytes());
    hasher.update(b"|");
    hasher.update(file_blake3.as_bytes());
    hasher.finalize().to_hex().to_string()
}

pub fn total_chunks_for(total_size: u64, chunk_size: u32) -> u64 {
    if total_size == 0 {
        return 0;
    }
    let cs = u64::from(chunk_size.max(1));
    total_size.div_ceil(cs)
}

/// Sender side (single-stream compatible, used by Pull mode and small chunk counts).
pub async fn send_file_stream(
    send: &mut quinn::SendStream,
    recv: &mut quinn::RecvStream,
    file_path: &Path,
    relative_path: &str,
    chunk_size: u32,
) -> Result<TransferSummary> {
    send_file_on_connection(None, send, recv, file_path, relative_path, chunk_size, 1).await
}

/// Sender side with optional multi-stream QUIC parallelism over `conn`.
pub async fn send_file_on_connection(
    conn: Option<&quinn::Connection>,
    send: &mut quinn::SendStream,
    recv: &mut quinn::RecvStream,
    file_path: &Path,
    relative_path: &str,
    chunk_size: u32,
    parallel_streams: usize,
) -> Result<TransferSummary> {
    let chunk_size = chunk_size.max(64 * 1024);
    let clean_rel = sanitize_relative_path(relative_path)?;
    let rel_str = clean_rel.to_string_lossy().replace('\\', "/");

    let (total_size, file_blake3) = hash_file_blake3(file_path).await?;
    let total_chunks = total_chunks_for(total_size, chunk_size);
    let transfer_id = compute_transfer_id(&rel_str, total_size, &file_blake3);

    write_frame(
        send,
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

    let accept = read_frame(recv).await?;
    let (already_complete, missing_chunks) = match accept {
        WireMessage::FileAccept {
            accepted: true,
            already_complete,
            missing_chunks,
            ..
        } => (already_complete, missing_chunks),
        WireMessage::FileAccept {
            accepted: false,
            reason,
            ..
        } => bail!("peer rejected file {}: {}", rel_str, reason.unwrap_or_default()),
        WireMessage::Error { message } => bail!("peer error: {message}"),
        other => bail!("unexpected response to FileOffer: {other:?}"),
    };

    if already_complete {
        return Ok(TransferSummary {
            relative_path: rel_str,
            total_size,
            bytes_transferred: 0,
            chunks_sent_or_received: 0,
            total_chunks,
            skipped_existing: true,
            resumed: false,
            batched: false,
            parallel_streams_used: 1,
            p2p_relayed_chunks: 0,
            file_blake3,
        });
    }

    let resumed = total_chunks > 0 && (missing_chunks.len() as u64) < total_chunks;
    let chunks_to_send = missing_chunks.len() as u64;
    let use_parallel = conn.is_some() && parallel_streams > 1 && missing_chunks.len() >= 2;

    let (bytes_sent, streams_used) = if use_parallel {
        let qconn = conn.unwrap().clone();
        let worker_count = parallel_streams.min(missing_chunks.len());
        let mut buckets: Vec<Vec<u64>> = vec![Vec::new(); worker_count];
        for (idx, chunk_idx) in missing_chunks.into_iter().enumerate() {
            buckets[idx % worker_count].push(chunk_idx);
        }

        let mut join_set: JoinSet<Result<u64>> = JoinSet::new();
        for bucket in buckets {
            if bucket.is_empty() {
                continue;
            }
            let c = qconn.clone();
            let tid = transfer_id.clone();
            let path_owned = file_path.to_path_buf();
            join_set.spawn(async move {
                let (mut w_send, mut w_recv) = c.open_bi().await?;
                let mut file = File::open(&path_owned).await?;
                let mut buf = vec![0u8; chunk_size as usize];
                let mut sent_bytes = 0u64;

                for chunk_index in bucket {
                    let offset = chunk_index * u64::from(chunk_size);
                    let expected_len = (total_size - offset).min(u64::from(chunk_size)) as usize;
                    file.seek(SeekFrom::Start(offset)).await?;
                    file.read_exact(&mut buf[..expected_len]).await?;
                    let chunk_hash = blake3::hash(&buf[..expected_len]).to_hex().to_string();

                    write_frame(
                        &mut w_send,
                        &WireMessage::ParallelChunkPush {
                            transfer_id: tid.clone(),
                            index: chunk_index,
                            offset,
                            length: expected_len as u32,
                            blake3: chunk_hash,
                        },
                    )
                    .await?;
                    w_send.write_all(&buf[..expected_len]).await?;

                    match read_frame(&mut w_recv).await? {
                        WireMessage::ParallelChunkAck { verified: true, .. } => {
                            sent_bytes += expected_len as u64;
                        }
                        WireMessage::ParallelChunkAck {
                            verified: false,
                            reason,
                            ..
                        } => bail!(
                            "parallel chunk {chunk_index} rejected: {}",
                            reason.unwrap_or_default()
                        ),
                        other => bail!("unexpected parallel ack: {other:?}"),
                    }
                }
                let _ = w_send.finish();
                Ok(sent_bytes)
            });
        }

        let mut total_sent = 0u64;
        while let Some(res) = join_set.join_next().await {
            total_sent += res??;
        }
        (total_sent, worker_count)
    } else {
        let bytes = send_selected_chunks_on_stream(
            send,
            file_path,
            total_size,
            chunk_size,
            &missing_chunks,
        )
        .await?;
        (bytes, 1)
    };

    write_frame(send, &WireMessage::FileFinish).await?;

    match read_frame(recv).await? {
        WireMessage::FileComplete {
            verified: true, ..
        } => Ok(TransferSummary {
            relative_path: rel_str,
            total_size,
            bytes_transferred: bytes_sent,
            chunks_sent_or_received: chunks_to_send,
            total_chunks,
            skipped_existing: false,
            resumed,
            batched: false,
            parallel_streams_used: streams_used,
            p2p_relayed_chunks: 0,
            file_blake3,
        }),
        WireMessage::FileComplete {
            verified: false,
            reason,
            ..
        } => bail!(
            "receiver verification failed for {}: {}",
            rel_str,
            reason.unwrap_or_default()
        ),
        WireMessage::Error { message } => bail!("peer error finalizing {}: {message}", rel_str),
        other => bail!("unexpected response to FileFinish: {other:?}"),
    }
}

/// Sends an explicit list of chunk indices sequentially over an open offer stream.
pub async fn send_selected_chunks_on_stream(
    send: &mut quinn::SendStream,
    file_path: &Path,
    total_size: u64,
    chunk_size: u32,
    chunks: &[u64],
) -> Result<u64> {
    if chunks.is_empty() {
        return Ok(0);
    }
    let mut file = File::open(file_path).await?;
    let mut buf = vec![0u8; chunk_size as usize];
    let mut bytes_sent = 0u64;

    for &chunk_index in chunks {
        let offset = chunk_index * u64::from(chunk_size);
        if offset >= total_size {
            bail!("requested out-of-range chunk {chunk_index}");
        }
        let expected_len = (total_size - offset).min(u64::from(chunk_size)) as usize;
        file.seek(SeekFrom::Start(offset)).await?;
        file.read_exact(&mut buf[..expected_len]).await?;
        let chunk_hash = blake3::hash(&buf[..expected_len]).to_hex().to_string();

        write_frame(
            send,
            &WireMessage::ChunkHeader {
                index: chunk_index,
                offset,
                length: expected_len as u32,
                blake3: chunk_hash,
            },
        )
        .await?;
        send.write_all(&buf[..expected_len]).await?;
        bytes_sent += expected_len as u64;
    }
    Ok(bytes_sent)
}

/// Pipelined small-file batch sender: sends many files <= 1 MiB over ONE QUIC stream with zero per-file RTT.
pub async fn send_small_batch(
    conn: &quinn::Connection,
    files: &[(PathBuf, String)],
) -> Result<Vec<TransferSummary>> {
    let mut prepared = Vec::with_capacity(files.len());
    let mut total_bytes = 0u64;
    for (abs_path, rel_path) in files {
        let clean_rel = sanitize_relative_path(rel_path)?;
        let rel_str = clean_rel.to_string_lossy().replace('\\', "/");
        let data = fs::read(abs_path)
            .await
            .with_context(|| format!("failed reading small file {}", abs_path.display()))?;
        let hash = blake3::hash(&data).to_hex().to_string();
        total_bytes += data.len() as u64;
        prepared.push((rel_str, data, hash));
    }

    let (mut send, mut recv) = conn.open_bi().await?;
    write_frame(
        &mut send,
        &WireMessage::SmallBatchStart {
            file_count: prepared.len() as u64,
            total_bytes,
        },
    )
    .await?;

    match read_frame(&mut recv).await? {
        WireMessage::SmallBatchAccept { accepted: true, .. } => {}
        WireMessage::SmallBatchAccept {
            accepted: false,
            reason,
        } => bail!("peer rejected small-file batch: {}", reason.unwrap_or_default()),
        other => bail!("unexpected response to SmallBatchStart: {other:?}"),
    }

    let mut summaries = Vec::with_capacity(prepared.len());
    for (rel_str, data, hash) in prepared {
        let size = data.len() as u64;
        write_frame(
            &mut send,
            &WireMessage::SmallBatchEntry {
                relative_path: rel_str.clone(),
                size,
                blake3: hash.clone(),
            },
        )
        .await?;
        if !data.is_empty() {
            send.write_all(&data).await?;
        }
        summaries.push(TransferSummary {
            relative_path: rel_str,
            total_size: size,
            bytes_transferred: size,
            chunks_sent_or_received: 1,
            total_chunks: 1,
            skipped_existing: false,
            resumed: false,
            batched: true,
            parallel_streams_used: 1,
            p2p_relayed_chunks: 0,
            file_blake3: hash,
        });
    }

    write_frame(&mut send, &WireMessage::SmallBatchFinish).await?;
    let _ = send.finish();

    match read_frame(&mut recv).await? {
        WireMessage::SmallBatchComplete {
            files_verified,
            reason: None,
            ..
        } if files_verified == summaries.len() as u64 => Ok(summaries),
        WireMessage::SmallBatchComplete { reason, .. } => {
            bail!(
                "small-file batch failed verification: {}",
                reason.unwrap_or_else(|| "file count mismatch".into())
            )
        }
        other => bail!("unexpected response to SmallBatchFinish: {other:?}"),
    }
}

/// Pipelined small-file batch receiver.
pub async fn receive_small_batch(
    send: &mut quinn::SendStream,
    recv: &mut quinn::RecvStream,
    receive_dir: &Path,
) -> Result<(u64, u64, u64, Vec<TransferSummary>)> {
    fs::create_dir_all(receive_dir).await?;
    write_frame(
        send,
        &WireMessage::SmallBatchAccept {
            accepted: true,
            reason: None,
        },
    )
    .await?;

    let mut files_verified = 0u64;
    let mut bytes_received = 0u64;
    let mut skipped_existing = 0u64;
    let mut summaries = Vec::new();

    loop {
        match read_frame(recv).await? {
            WireMessage::SmallBatchEntry {
                relative_path,
                size,
                blake3: expected_hash,
            } => {
                if size > SMALL_FILE_THRESHOLD * 2 {
                    let reason = format!("small batch entry too large: {size} bytes");
                    let _ = write_frame(
                        send,
                        &WireMessage::SmallBatchComplete {
                            files_verified,
                            bytes_received,
                            skipped_existing,
                            reason: Some(reason.clone()),
                        },
                    )
                    .await;
                    bail!("{reason}");
                }

                let clean_rel = sanitize_relative_path(&relative_path)?;
                let rel_str = clean_rel.to_string_lossy().replace('\\', "/");

                let mut data = vec![0u8; size as usize];
                if size > 0 {
                    recv.read_exact(&mut data).await?;
                }
                let actual_hash = blake3::hash(&data).to_hex().to_string();
                if actual_hash != expected_hash {
                    let reason = format!("small batch file {rel_str} BLAKE3 mismatch");
                    let _ = write_frame(
                        send,
                        &WireMessage::SmallBatchComplete {
                            files_verified,
                            bytes_received,
                            skipped_existing,
                            reason: Some(reason.clone()),
                        },
                    )
                    .await;
                    bail!("{reason}");
                }

                let final_path = receive_dir.join(&clean_rel);
                let mut skipped = false;
                if final_path.is_file() {
                    if let Ok(meta) = fs::metadata(&final_path).await {
                        if meta.len() == size {
                            if let Ok((_, existing_hash)) = hash_file_blake3(&final_path).await {
                                if existing_hash == expected_hash {
                                    skipped = true;
                                    skipped_existing += 1;
                                }
                            }
                        }
                    }
                }

                if !skipped {
                    if let Some(parent) = final_path.parent() {
                        fs::create_dir_all(parent).await?;
                    }
                    let tmp = final_path.with_extension("lmeshbatch.tmp");
                    fs::write(&tmp, &data).await?;
                    fs::rename(&tmp, &final_path).await?;
                }

                files_verified += 1;
                bytes_received += size;
                summaries.push(TransferSummary {
                    relative_path: rel_str,
                    total_size: size,
                    bytes_transferred: if skipped { 0 } else { size },
                    chunks_sent_or_received: 1,
                    total_chunks: 1,
                    skipped_existing: skipped,
                    resumed: false,
                    batched: true,
                    parallel_streams_used: 1,
                    p2p_relayed_chunks: 0,
                    file_blake3: expected_hash,
                });
            }
            WireMessage::SmallBatchFinish => break,
            other => bail!("unexpected frame inside small-file batch: {other:?}"),
        }
    }

    write_frame(
        send,
        &WireMessage::SmallBatchComplete {
            files_verified,
            bytes_received,
            skipped_existing,
            reason: None,
        },
    )
    .await?;

    Ok((files_verified, bytes_received, skipped_existing, summaries))
}

/// Receiver side: handles an incoming `FileOffer` supporting:
/// - Instant LAN deduplication
/// - `.part` / `.lmeshmeta` chunk bitmap resume
/// - Sequential `ChunkHeader` frames OR concurrent `ParallelChunkPush` streams via `registry`
/// - `SwarmSync` direct peer-to-peer chunk fetching via `swarm_fetcher`
#[allow(clippy::too_many_arguments)]
pub async fn receive_file_offer<F, Fut>(
    send: &mut quinn::SendStream,
    recv: &mut quinn::RecvStream,
    receive_dir: &Path,
    registry: &ActiveTransferRegistry,
    transfer_id: String,
    relative_path: String,
    total_size: u64,
    chunk_size: u32,
    total_chunks: u64,
    file_blake3: String,
    swarm_fetcher: F,
) -> Result<TransferSummary>
where
    F: Fn(String, Vec<SwarmPeerSource>, Arc<ActiveTransferSession>) -> Fut,
    Fut: Future<Output = (u64, Vec<u64>)>,
{
    let clean_rel = match sanitize_relative_path(&relative_path) {
        Ok(p) => p,
        Err(e) => {
            let _ = write_frame(
                send,
                &WireMessage::FileAccept {
                    accepted: false,
                    already_complete: false,
                    missing_chunks: vec![],
                    reason: Some(e.to_string()),
                },
            )
            .await;
            return Err(anyhow!(e));
        }
    };
    let rel_str = clean_rel.to_string_lossy().replace('\\', "/");

    let expected_chunks = total_chunks_for(total_size, chunk_size);
    if expected_chunks != total_chunks || chunk_size == 0 {
        let reason = format!(
            "invalid chunk geometry: total_size={total_size}, chunk_size={chunk_size}, total_chunks={total_chunks}"
        );
        let _ = write_frame(
            send,
            &WireMessage::FileAccept {
                accepted: false,
                already_complete: false,
                missing_chunks: vec![],
                reason: Some(reason.clone()),
            },
        )
        .await;
        bail!("{reason}");
    }

    fs::create_dir_all(receive_dir).await?;
    let final_path = receive_dir.join(&clean_rel);

    // Instant LAN deduplication
    if final_path.exists() {
        if let Ok(meta) = fs::metadata(&final_path).await {
            if meta.is_file() && meta.len() == total_size {
                if let Ok((_, existing_hash)) = hash_file_blake3(&final_path).await {
                    if existing_hash == file_blake3 {
                        write_frame(
                            send,
                            &WireMessage::FileAccept {
                                accepted: true,
                                already_complete: true,
                                missing_chunks: vec![],
                                reason: None,
                            },
                        )
                        .await?;
                        return Ok(TransferSummary {
                            relative_path: rel_str,
                            total_size,
                            bytes_transferred: 0,
                            chunks_sent_or_received: 0,
                            total_chunks,
                            skipped_existing: true,
                            resumed: false,
                            batched: false,
                            parallel_streams_used: 1,
                            p2p_relayed_chunks: 0,
                            file_blake3,
                        });
                    }
                }
            }
        }
    }

    let tmp_dir = receive_dir.join(".lmesh-tmp");
    fs::create_dir_all(&tmp_dir).await?;

    let safe_tid: String = transfer_id
        .chars()
        .filter(|c| c.is_ascii_hexdigit())
        .take(32)
        .collect();
    let tid_key = if safe_tid.is_empty() {
        compute_transfer_id(&rel_str, total_size, &file_blake3)
            .chars()
            .take(32)
            .collect()
    } else {
        safe_tid
    };

    let part_path = tmp_dir.join(format!("{tid_key}.part"));
    let meta_path = tmp_dir.join(format!("{tid_key}.lmeshmeta"));

    let resume_meta = load_compatible_resume_meta(
        &meta_path,
        &part_path,
        &transfer_id,
        &rel_str,
        total_size,
        chunk_size,
        total_chunks,
        &file_blake3,
    )
    .await;

    let missing_chunks: Vec<u64> = resume_meta
        .received
        .iter()
        .enumerate()
        .filter_map(|(i, done)| (!done).then_some(i as u64))
        .collect();
    let resumed = total_chunks > 0 && (missing_chunks.len() as u64) < total_chunks;

    let part_file = OpenOptions::new()
        .create(true)
        .read(true)
        .write(true)
        .truncate(false)
        .open(&part_path)
        .await?;
    part_file.set_len(total_size).await?;

    save_resume_meta(&meta_path, &resume_meta).await?;

    let session = Arc::new(ActiveTransferSession {
        transfer_id: transfer_id.clone(),
        total_size,
        chunk_size,
        total_chunks,
        part_path: part_path.clone(),
        meta_path: meta_path.clone(),
        state: Mutex::new(ActiveSessionState {
            part_file,
            resume_meta,
            bytes_received: 0,
            chunks_received: 0,
            p2p_relayed_chunks: 0,
        }),
    });

    registry.insert_active(Arc::clone(&session));

    write_frame(
        send,
        &WireMessage::FileAccept {
            accepted: true,
            already_complete: false,
            missing_chunks,
            reason: None,
        },
    )
    .await?;

    let mut buf = vec![0u8; chunk_size as usize];

    let loop_result: Result<()> = async {
        loop {
            match read_frame(recv).await? {
                WireMessage::ChunkHeader {
                    index,
                    offset,
                    length,
                    blake3: expected_hash,
                } => {
                    let len = length as usize;
                    if len > buf.len() {
                        bail!("chunk length {len} exceeds chunk_size {}", buf.len());
                    }
                    recv.read_exact(&mut buf[..len]).await?;
                    if let Err(e) = session
                        .write_verified_chunk(index, offset, &buf[..len], &expected_hash, false)
                        .await
                    {
                        let bytes = session.state.lock().await.bytes_received;
                        let _ = write_frame(
                            send,
                            &WireMessage::FileComplete {
                                verified: false,
                                bytes_received: bytes,
                                reason: Some(e.to_string()),
                            },
                        )
                        .await;
                        return Err(e);
                    }
                }
                WireMessage::SwarmSync {
                    transfer_id: sync_tid,
                    sources,
                } => {
                    let (fetched_chunks, still_missing) =
                        swarm_fetcher(sync_tid, sources, Arc::clone(&session)).await;
                    write_frame(
                        send,
                        &WireMessage::SwarmSyncResult {
                            fetched_chunks,
                            still_missing,
                        },
                    )
                    .await?;
                }
                WireMessage::FileFinish => break,
                other => bail!("unexpected frame during file transfer: {other:?}"),
            }
        }
        Ok(())
    }
    .await;

    if let Err(e) = loop_result {
        registry.remove_active(&transfer_id);
        return Err(e);
    }

    let (bytes_received, chunks_received, p2p_relayed_chunks, all_done) = {
        let mut guard = session.state.lock().await;
        guard.part_file.flush().await?;
        let done = guard.resume_meta.received.iter().all(|d| *d);
        (
            guard.bytes_received,
            guard.chunks_received,
            guard.p2p_relayed_chunks,
            done,
        )
    };

    if !all_done {
        registry.remove_active(&transfer_id);
        let reason = "sender sent FileFinish before all chunks were received".to_string();
        write_frame(
            send,
            &WireMessage::FileComplete {
                verified: false,
                bytes_received,
                reason: Some(reason.clone()),
            },
        )
        .await?;
        bail!("{reason}");
    }

    let (actual_size, actual_hash) = hash_file_blake3(&part_path).await?;
    if actual_size != total_size || actual_hash != file_blake3 {
        registry.remove_active(&transfer_id);
        let reason = format!(
            "full-file BLAKE3 mismatch (expected {file_blake3}, got {actual_hash})"
        );
        write_frame(
            send,
            &WireMessage::FileComplete {
                verified: false,
                bytes_received,
                reason: Some(reason.clone()),
            },
        )
        .await?;
        bail!("{reason}");
    }

    if let Some(parent) = final_path.parent() {
        fs::create_dir_all(parent).await?;
    }
    fs::rename(&part_path, &final_path).await?;
    let _ = fs::remove_file(&meta_path).await;
    registry.mark_completed(&session, final_path);

    write_frame(
        send,
        &WireMessage::FileComplete {
            verified: true,
            bytes_received,
            reason: None,
        },
    )
    .await?;

    Ok(TransferSummary {
        relative_path: rel_str,
        total_size,
        bytes_transferred: bytes_received,
        chunks_sent_or_received: chunks_received,
        total_chunks,
        skipped_existing: false,
        resumed,
        batched: false,
        parallel_streams_used: 1,
        p2p_relayed_chunks,
        file_blake3,
    })
}

/// Handles a single concurrent `ParallelChunkPush` worker stream for an active transfer session.
pub async fn handle_parallel_chunk_stream(
    send: &mut quinn::SendStream,
    recv: &mut quinn::RecvStream,
    registry: &ActiveTransferRegistry,
    first_transfer_id: String,
    first_index: u64,
    first_offset: u64,
    first_length: u32,
    first_blake3: String,
) -> Result<()> {
    let mut current = Some((
        first_transfer_id,
        first_index,
        first_offset,
        first_length,
        first_blake3,
    ));

    while let Some((tid, index, offset, length, expected_hash)) = current.take() {
        let Some(session) = registry.get_active(&tid) else {
            let _ = write_frame(
                send,
                &WireMessage::ParallelChunkAck {
                    index,
                    verified: false,
                    reason: Some(format!("no active transfer found for {tid}")),
                },
            )
            .await;
            bail!("no active transfer found for {tid}");
        };

        let len = length as usize;
        if len > session.chunk_size as usize {
            let _ = write_frame(
                send,
                &WireMessage::ParallelChunkAck {
                    index,
                    verified: false,
                    reason: Some("chunk length exceeds chunk_size".into()),
                },
            )
            .await;
            bail!("parallel chunk length exceeds chunk_size");
        }

        let mut buf = vec![0u8; len];
        recv.read_exact(&mut buf).await?;

        match session
            .write_verified_chunk(index, offset, &buf, &expected_hash, false)
            .await
        {
            Ok(()) => {
                write_frame(
                    send,
                    &WireMessage::ParallelChunkAck {
                        index,
                        verified: true,
                        reason: None,
                    },
                )
                .await?;
            }
            Err(e) => {
                let _ = write_frame(
                    send,
                    &WireMessage::ParallelChunkAck {
                        index,
                        verified: false,
                        reason: Some(e.to_string()),
                    },
                )
                .await;
                return Err(e);
            }
        }

        // Worker streams may pipeline multiple chunks back-to-back until EOF.
        match read_frame(recv).await {
            Ok(WireMessage::ParallelChunkPush {
                transfer_id,
                index,
                offset,
                length,
                blake3,
            }) => {
                current = Some((transfer_id, index, offset, length, blake3));
            }
            Ok(other) => bail!("unexpected frame on parallel chunk stream: {other:?}"),
            Err(mesh_proto::WireError::Io(e))
                if e.kind() == std::io::ErrorKind::UnexpectedEof =>
            {
                break;
            }
            Err(e) => return Err(e.into()),
        }
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
async fn load_compatible_resume_meta(
    meta_path: &Path,
    part_path: &Path,
    transfer_id: &str,
    relative_path: &str,
    total_size: u64,
    chunk_size: u32,
    total_chunks: u64,
    file_blake3: &str,
) -> ResumeMeta {
    if meta_path.exists() && part_path.exists() {
        if let Ok(raw) = fs::read_to_string(meta_path).await {
            if let Ok(meta) = serde_json::from_str::<ResumeMeta>(&raw) {
                if meta.transfer_id == transfer_id
                    && meta.total_size == total_size
                    && meta.chunk_size == chunk_size
                    && meta.total_chunks == total_chunks
                    && meta.file_blake3 == file_blake3
                    && meta.received.len() == total_chunks as usize
                {
                    if let Ok(part_meta) = fs::metadata(part_path).await {
                        if part_meta.len() == total_size {
                            return meta;
                        }
                    }
                }
            }
        }
    }

    ResumeMeta {
        transfer_id: transfer_id.to_string(),
        relative_path: relative_path.to_string(),
        total_size,
        chunk_size,
        total_chunks,
        file_blake3: file_blake3.to_string(),
        received: vec![false; total_chunks as usize],
    }
}

async fn save_resume_meta(meta_path: &Path, meta: &ResumeMeta) -> Result<()> {
    let json = serde_json::to_vec(meta)?;
    let tmp = meta_path.with_extension("lmeshmeta.tmp");
    fs::write(&tmp, json).await?;
    fs::rename(&tmp, meta_path).await?;
    Ok(())
}

/// Collects `(absolute_path, relative_path)` pairs for either a single file or a whole directory.
pub fn collect_send_targets(path: &Path) -> Result<Vec<(PathBuf, String)>> {
    if !path.exists() {
        bail!("path does not exist: {}", path.display());
    }
    if path.is_file() {
        let name = path
            .file_name()
            .ok_or_else(|| anyhow!("invalid file name: {}", path.display()))?
            .to_string_lossy()
            .to_string();
        return Ok(vec![(path.to_path_buf(), name)]);
    }
    if path.is_dir() {
        let root_name = path
            .file_name()
            .map(|n| n.to_string_lossy().to_string())
            .unwrap_or_else(|| "shared".to_string());
        let mut results = Vec::new();
        for entry in WalkDir::new(path).follow_links(false) {
            let entry = entry?;
            if entry.file_type().is_file() {
                let rel = entry.path().strip_prefix(path)?;
                let rel_str = format!(
                    "{}/{}",
                    root_name,
                    rel.to_string_lossy().replace('\\', "/")
                );
                results.push((entry.path().to_path_buf(), rel_str));
            }
        }
        results.sort_by(|a, b| a.1.cmp(&b.1));
        return Ok(results);
    }
    bail!("unsupported path type: {}", path.display());
}

/// Lists all files inside a node's shared directory for Pull mode.
pub fn list_shared_dir(share_dir: &Path) -> Result<Vec<SharedEntry>> {
    if !share_dir.exists() {
        return Ok(vec![]);
    }
    let mut entries = Vec::new();
    for entry in WalkDir::new(share_dir).follow_links(false) {
        let entry = entry?;
        if entry.path() == share_dir {
            continue;
        }
        if entry
            .path()
            .components()
            .any(|c| c.as_os_str() == ".lmesh-tmp")
        {
            continue;
        }
        if entry.file_type().is_file() {
            let rel = entry.path().strip_prefix(share_dir)?;
            let size = entry.metadata().map(|m| m.len()).unwrap_or(0);
            entries.push(SharedEntry {
                relative_path: rel.to_string_lossy().replace('\\', "/"),
                size,
                is_dir: false,
            });
        }
    }
    entries.sort_by(|a, b| a.relative_path.cmp(&b.relative_path));
    Ok(entries)
}
