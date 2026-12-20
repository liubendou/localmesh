# LocalMesh Wire Protocol Specification (`localmesh/1`)

## 1. Transport & Framing

- **Transport**: QUIC over UDP (default port `7777`), TLS 1.3 mandatory.
- **ALPN**: `localmesh/1`
- **Address Policy**: Both local and remote endpoints MUST satisfy `is_allowed_local_ip(ip)`.
- **Control Framing**: Every control message on a QUIC bidirectional stream is framed as:
  ```text
  +--------------------+----------------------------------+
  | length: u32 (BE)   | JSON-encoded WireMessage (UTF-8) |
  +--------------------+----------------------------------+
  ```
  Maximum control frame size: `4 MiB`.
- **Binary Chunk Framing**: On chunk transfer streams, after a `ChunkHeader` control frame, the exact `chunk_len` raw payload bytes immediately follow on the same stream (zero base64 overhead).

---

## 2. LAN Discovery Beacon (UDP Port `7778`)

Nodes periodically broadcast a compact UDP datagram (max 1200 bytes) to `255.255.255.255:7778` and each local IPv4 interface's directed subnet broadcast address every `2s`:

```json
{
  "magic": "LMESH1",
  "device_id": "<64-char blake3 hex of DER cert>",
  "device_name": "Workstation-Linux",
  "platform": "linux",
  "quic_port": 7777,
  "web_port": 7788,
  "addresses": ["192.168.1.10", "10.0.0.2"],
  "timestamp_ms": 1730000000000
}
```

Receivers discard any beacon whose sender IP fails `is_allowed_local_ip` or whose advertised addresses are non-local.

---

## 3. Pairing Flow (`PairRequest` / `PairResponse`)

1. Node A enables pairing mode (displays 6-digit code `C` valid for 5 minutes or until rotated).
2. Node B opens a QUIC stream to Node A (validating only TLS handshake integrity, recording Node A's DER certificate digest `A_id`).
3. Node B sends:
   ```json
   {
     "type": "PairRequest",
     "device_id": "<B_id>",
     "device_name": "Laptop-Win",
     "platform": "windows",
     "code": "482910"
   }
   ```
4. Node A verifies:
   - `device_id` matches the actual TLS client certificate digest presented on the QUIC connection (prevents spoofing).
   - `code` matches the active pairing code.
5. Node A persists Node B in `peers.json` and replies:
   ```json
   {
     "type": "PairResponse",
     "accepted": true,
     "device_id": "<A_id>",
     "device_name": "Workstation-Linux",
     "platform": "linux",
     "reason": null
   }
   ```
6. Node B verifies `A_id` matches the server TLS certificate digest and persists Node A in `peers.json`.

---

## 4. Resumable File Transfer Flow

Each file transfer uses a dedicated QUIC bidirectional stream (allowing multiple files or parallel streams over a single QUIC connection):

1. **Sender -> Receiver**: `FileOffer`
   ```json
   {
     "type": "FileOffer",
     "transfer_id": "<blake3 hex of relative_path + size + file_hash>",
     "relative_path": "videos/clip01.mp4",
     "total_size": 1073741824,
     "chunk_size": 4194304,
     "total_chunks": 256,
     "file_blake3": "<64-char hex>"
   }
   ```
2. **Receiver Authorization**:
   - Receiver checks that the peer's TLS certificate fingerprint is in `peers.json` (unless `--accept-unpaired` dev flag is explicitly enabled).
   - Receiver sanitizes `relative_path`.
   - If the target final file already exists with matching `total_size` and `file_blake3`, receiver replies:
     ```json
     { "type": "FileAccept", "accepted": true, "already_complete": true, "missing_chunks": [], "reason": null }
     ```
     (Instant LAN deduplication / zero bytes transferred!)
   - Otherwise, receiver inspects any existing `.part` + `.lmeshmeta` for `transfer_id` and returns only the indices of chunks not yet verified:
     ```json
     { "type": "FileAccept", "accepted": true, "already_complete": false, "missing_chunks": [0, 1, 2, ...], "reason": null }
     ```
3. **Sender -> Receiver** (for each index in `missing_chunks`):
   - Control frame:
     ```json
     { "type": "ChunkHeader", "index": 0, "offset": 0, "length": 4194304, "blake3": "<chunk hex>" }
     ```
   - Immediately followed by `length` raw bytes.
   - Receiver reads `length` bytes, checks `blake3(payload) == header.blake3`, writes at `offset` in `.part`, and marks `index` complete in `.lmeshmeta`.
4. **Completion**:
   - Sender sends `{ "type": "FileFinish" }`.
   - Receiver verifies all chunks are marked complete and validates full-file `blake3 == file_blake3`, atomically renames `.part` -> final destination, removes `.lmeshmeta`, and responds:
     ```json
     { "type": "FileComplete", "verified": true, "bytes_received": 1073741824, "reason": null }
     ```

---

## 5. Pull / Shared Directory Listing (`ListShared` / `PullFile`)

Trusted peers can also list and pull files from a remote node's `--share-dir`:
- `ListSharedRequest` -> `ListSharedResponse { entries: [{ relative_path, size, is_dir }] }`
- `PullFileRequest { relative_path }` -> Server responds using the exact same `FileOffer` / `ChunkHeader` / `FileComplete` protocol in reverse direction.
