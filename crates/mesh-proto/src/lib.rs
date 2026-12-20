pub mod net_guard;
pub mod wire;

pub use net_guard::{ensure_local_addr, is_allowed_local_ip, sanitize_relative_path, NetGuardError};
pub use wire::{
    read_frame, write_frame, DiscoveryBeacon, SharedEntry, SwarmPeerSource, WireError, WireMessage,
    ALPN, BEACON_MAGIC, DEFAULT_CHUNK_SIZE, DEFAULT_DISCOVERY_PORT, DEFAULT_PARALLEL_STREAMS,
    DEFAULT_QUIC_PORT, DEFAULT_WEB_PORT, MAX_CONTROL_FRAME_BYTES, SMALL_FILE_THRESHOLD,
};
