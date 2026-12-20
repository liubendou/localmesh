use serde::{Deserialize, Serialize};
use thiserror::Error;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};

pub const ALPN: &[u8] = b"localmesh/1";
pub const BEACON_MAGIC: &str = "LMESH1";
pub const DEFAULT_QUIC_PORT: u16 = 7777;
pub const DEFAULT_DISCOVERY_PORT: u16 = 7778;
pub const DEFAULT_WEB_PORT: u16 = 7788;
pub const DEFAULT_CHUNK_SIZE: u32 = 4 * 1024 * 1024; // 4 MiB
pub const SMALL_FILE_THRESHOLD: u64 = 1024 * 1024; // 1 MiB
pub const DEFAULT_PARALLEL_STREAMS: usize = 4;
pub const MAX_CONTROL_FRAME_BYTES: usize = 4 * 1024 * 1024;

#[derive(Debug, Error)]
pub enum WireError {
    #[error("I/O error: {0}")]
    Io(#[from] std::io::Error),
    #[error("JSON codec error: {0}")]
    Json(#[from] serde_json::Error),
    #[error("control frame too large: {0} bytes (max {MAX_CONTROL_FRAME_BYTES})")]
    FrameTooLarge(usize),
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct DiscoveryBeacon {
    pub magic: String,
    pub device_id: String,
    pub device_name: String,
    pub platform: String,
    pub quic_port: u16,
    pub web_port: u16,
    pub addresses: Vec<String>,
    pub timestamp_ms: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct SharedEntry {
    pub relative_path: String,
    pub size: u64,
    pub is_dir: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct SwarmPeerSource {
    pub addr: String,
    pub chunk_indices: Vec<u64>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(tag = "type")]
pub enum WireMessage {
    /// Pair a new device into the trust circle using a one-time 6-digit code.
    PairRequest {
        device_id: String,
        device_name: String,
        platform: String,
        code: String,
    },
    PairResponse {
        accepted: bool,
        device_id: String,
        device_name: String,
        platform: String,
        reason: Option<String>,
    },

    /// Initiate a resumable file transfer (Push or Pull response).
    FileOffer {
        transfer_id: String,
        relative_path: String,
        total_size: u64,
        chunk_size: u32,
        total_chunks: u64,
        file_blake3: String,
    },
    FileAccept {
        accepted: bool,
        already_complete: bool,
        missing_chunks: Vec<u64>,
        reason: Option<String>,
    },
    /// Followed immediately on the stream by `length` raw bytes.
    ChunkHeader {
        index: u64,
        offset: u64,
        length: u32,
        blake3: String,
    },
    FileFinish,
    FileComplete {
        verified: bool,
        bytes_received: u64,
        reason: Option<String>,
    },

    /// Pull mode: browse & fetch files from a trusted peer's shared directory.
    ListSharedRequest,
    ListSharedResponse {
        entries: Vec<SharedEntry>,
        reason: Option<String>,
    },
    PullFileRequest {
        relative_path: String,
    },

    /// Pipelined small-file batch stream (eliminates per-file RTT overhead for thousands of small files).
    SmallBatchStart {
        file_count: u64,
        total_bytes: u64,
    },
    SmallBatchAccept {
        accepted: bool,
        reason: Option<String>,
    },
    /// Followed immediately on the stream by `size` raw bytes.
    SmallBatchEntry {
        relative_path: String,
        size: u64,
        blake3: String,
    },
    SmallBatchFinish,
    SmallBatchComplete {
        files_verified: u64,
        bytes_received: u64,
        skipped_existing: u64,
        reason: Option<String>,
    },

    /// Concurrent multi-stream chunk upload belonging to an active FileOffer transfer_id.
    /// Followed immediately on the stream by `length` raw bytes.
    ParallelChunkPush {
        transfer_id: String,
        index: u64,
        offset: u64,
        length: u32,
        blake3: String,
    },
    ParallelChunkAck {
        index: u64,
        verified: bool,
        reason: Option<String>,
    },

    /// 1-to-N LAN P2P Swarm Relay: tells a receiver which sibling peers hold missing chunks.
    SwarmSync {
        transfer_id: String,
        sources: Vec<SwarmPeerSource>,
    },
    SwarmSyncResult {
        fetched_chunks: u64,
        still_missing: Vec<u64>,
    },
    /// Peer-to-peer chunk request sent directly to a sibling node holding staged chunks.
    SwarmFetchChunk {
        transfer_id: String,
        index: u64,
    },

    /// Generic rejection / protocol error.
    Error {
        message: String,
    },
}

pub async fn write_frame<W: AsyncWrite + Unpin>(
    writer: &mut W,
    msg: &WireMessage,
) -> Result<(), WireError> {
    let encoded = serde_json::to_vec(msg)?;
    if encoded.len() > MAX_CONTROL_FRAME_BYTES {
        return Err(WireError::FrameTooLarge(encoded.len()));
    }
    let len = encoded.len() as u32;
    writer.write_all(&len.to_be_bytes()).await?;
    writer.write_all(&encoded).await?;
    Ok(())
}

pub async fn read_frame<R: AsyncRead + Unpin>(reader: &mut R) -> Result<WireMessage, WireError> {
    let mut len_buf = [0u8; 4];
    reader.read_exact(&mut len_buf).await?;
    let len = u32::from_be_bytes(len_buf) as usize;
    if len > MAX_CONTROL_FRAME_BYTES {
        return Err(WireError::FrameTooLarge(len));
    }
    let mut payload = vec![0u8; len];
    reader.read_exact(&mut payload).await?;
    let msg = serde_json::from_slice(&payload)?;
    Ok(msg)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn roundtrip_wire_frame() {
        let msg = WireMessage::FileOffer {
            transfer_id: "abc123".into(),
            relative_path: "movies/demo.mkv".into(),
            total_size: 12_345_678,
            chunk_size: DEFAULT_CHUNK_SIZE,
            total_chunks: 3,
            file_blake3: "deadbeef".into(),
        };
        let mut buf = Vec::new();
        write_frame(&mut buf, &msg).await.unwrap();
        let mut cursor = std::io::Cursor::new(buf);
        let decoded = read_frame(&mut cursor).await.unwrap();
        assert_eq!(msg, decoded);
    }
}
