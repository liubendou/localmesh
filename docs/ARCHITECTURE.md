# LocalMesh Architecture Design

## 1. Design Goals & Non-Negotiable Constraints

LocalMesh is engineered for **many nearby devices** (Linux, Windows, Android) exchanging large volumes of files repeatedly with **zero cloud reliance and zero internet traffic**.

### Hard Offline Invariants
1. **Strict Private-IP Boundary (`mesh-proto::net_guard`)**:
   Every outbound peer address and inbound peer address is checked against a strict local-only allowlist:
   - IPv4: `127.0.0.0/8` (loopback), `10.0.0.0/8`, `172.16.0.0/12`, `192.168.0.0/16` (RFC1918), `169.254.0.0/16` (link-local), `100.64.0.0/10` (disabled by default; strictly local LAN ranges only).
   - IPv6: `::1`, `fc00::/7` (ULA), `fe80::/10` (link-local).
   - Public routable IPs are **hard-rejected** at connection time.
2. **Zero External Dependencies at Runtime**:
   - No STUN/TURN servers, no signaling servers, no telemetry, no update checks.
   - All WebUI HTML/CSS/JS and QR code SVGs are compiled/rendered locally inside the daemon binary.
3. **Zero Cellular Data on Android (Phase 2 Native Wrapper)**:
   - On Android, connecting to an offline Wi-Fi AP or `LocalOnlyHotspot` without internet causes the OS default route to stay on 4G/5G.
   - The Android native shell binds all sockets explicitly via `ConnectivityManager.requestNetwork` (`TRANSPORT_WIFI` / `TRANSPORT_ETHERNET` without `NET_CAPABILITY_INTERNET`) + `bindProcessToNetwork(network)`.

---

## 2. Three-Tier Close-Range Networking

| Tier | Physical Link | Discovery / Bootstrapping | Priority |
| :--- | :--- | :--- | :--- |
| **L1: Existing LAN** | Wi-Fi router / Ethernet switch (even with WAN cable unplugged) | UDP Broadcast Beacon (`:7778`) + Multi-NIC address reporting | Default |
| **L2: Routerless Offline Mesh** | Android `startLocalOnlyHotspot()` or Linux `nmcli`/Windows local AP (5GHz) | Composite offline QR code (`WIFI:...` + peer fingerprint + pairing code) | Offline / Portable |
| **L3: Wired / USB Direct** | Ethernet cable or Android USB Tethering (`RNDIS`/`NCM`, mobile data OFF) | Multi-interface latency/link scoring automatically prefers wired/USB NICs over Wi-Fi | Highest |

---

## 3. Workspace Layout

```text
localmesh/
├── crates/
│   ├── mesh-proto/     # Pure protocol types, local-only IP guard, beacon codec, wire framing
│   ├── mesh-core/      # Identity & trust store, QUIC/TLS 1.3 transport, 4MiB BLAKE3 chunk resume, LAN discovery
│   └── mesh-daemon/    # CLI + background daemon + embedded zero-CDN offline WebUI (axum)
├── web-ui/             # Static offline WebUI source (embedded into mesh-daemon via include_str!)
├── docs/
│   ├── ARCHITECTURE.md
│   └── PROTOCOL.md
└── (Phase 2/3)
    ├── crates/mesh-ffi/# UniFFI Rust->Kotlin bridge for Android native app
    ├── android/        # Kotlin + Jetpack Compose + ForegroundService + LocalOnlyHotspot + bindProcessToNetwork
    └── desktop/        # Tauri v2 tray wrapper for Linux & Windows
```

---

## 4. Core Subsystems

### 4.1 Identity & Trust Circle
- Each node generates a self-signed Ed25519 X.509 certificate on first run and stores it under the platform config directory (`~/.config/localmesh` on Linux, `%APPDATA%\localmesh` on Windows).
- The node's **Device ID** is the `BLAKE3` hex digest of its DER-encoded certificate (`64` hex chars; short fingerprint = first `12` chars).
- QUIC uses **TLS 1.3** (`ALPN: localmesh/1`). During connection establishment, both client and server verify peer certificates by cryptographic fingerprint rather than public WebPKI CAs:
  - **Pairing flow**: A node opens a short-lived 6-digit pairing code. A peer connects over TLS 1.3, presents the code, and both sides mutually pin each other's certificate fingerprint in `peers.json`.
  - **Trusted transfer flow**: Once pinned in `peers.json`, peers authenticate automatically without user confirmation prompts.

### 4.2 High-Speed Resumable Transfer Engine
- **Chunk Size**: `4 MiB` (`4 * 1024 * 1024` bytes) default.
- **Hashing**: `BLAKE3` computed per chunk and over the full file stream.
- **Resume State**:
  - Incoming files write to `<filename>.<transfer_id_prefix>.part` alongside `<filename>.<transfer_id_prefix>.lmeshmeta` (JSON metadata + received chunk bitmap).
  - On reconnect, sender sends `FileOffer` (relative path, size, chunk size, full/deterministic transfer key). Receiver checks existing `.part` + `.lmeshmeta` and replies with `FileAccept { missing_chunks }`.
  - Sender transmits only missing chunks; upon receiving the final chunk, receiver verifies the full-file BLAKE3 digest, atomically renames `.part` to the final path, and deletes `.lmeshmeta`.
- **Path Safety**: All incoming relative paths are sanitized to reject `..`, root prefixes, drive letters, and null bytes so a peer can never write outside `--receive-dir`.

### 4.3 Embedded Offline WebUI
- Served by `mesh-daemon` on `--web-port` (default `7788`), bound to `0.0.0.0` (accepting only local-network peers via middleware IP guard).
- Features:
  - Live view of discovered LAN peers + paired trust circle
  - Offline SVG QR code for instant phone connection & pairing
  - Drag-and-drop multi-file upload directly into `--receive-dir` (streamed straight to disk, no RAM buffering limit)
  - Browse & download files from `--share-dir` (Pull mode)
  - Trigger direct QUIC push from this node to any discovered/paired peer

---

## 5. Multi-Phase Roadmap

- **Phase 1 (Current — v0.1 MVP)**: `mesh-proto`, `mesh-core`, `mesh-daemon` (CLI + embedded offline WebUI), QUIC TLS 1.3 transport, 4 MiB BLAKE3 chunked resume, UDP LAN discovery, trust circle pairing, strict local-only IP guard.
- **Phase 2 (v0.2 — Android Native + Routerless Mesh)**: `mesh-ffi` (UniFFI), Kotlin Android app with `LocalOnlyHotspot`, `bindProcessToNetwork` zero-cellular guarantee, Foreground Service background transfers, composite Wi-Fi+pairing QR scanner.
- **Phase 3 (v0.3–v1.0 — Desktop & Swarm Acceleration)**: Tauri v2 tray app (Win/Linux), USB/Ethernet automatic interface preference, 1-to-N LAN P2P chunk relay, LAN clipboard sync.
