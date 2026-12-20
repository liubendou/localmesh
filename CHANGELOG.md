# Changelog

All notable changes to **LocalMesh** are documented in this file.

## [0.1.0] - 2026-12-20

### Added
- **Hard Local-Only Network Guard (`mesh-proto`)**: Strict RFC1918 / link-local / ULA / loopback IP allowlist rejecting all public internet routes before connecting, plus strict relative path sanitization.
- **High-Speed Encrypted QUIC Engine (`mesh-core`)**:
  - Mutual TLS 1.3 (`localmesh/1`) with persistent Ed25519 device identities and 6-digit trust-circle pairing (`peers.json`).
  - 4 MiB chunked streaming with per-chunk and full-file `BLAKE3` verification, `.lmeshmeta` bitmap resume, and instant 0-byte LAN deduplication.
  - **Multi-Stream Concurrent QUIC** (`--parallel-streams`) for large files.
  - **Small-File Pipelined Batching** (`SmallFileBatch`) bundling `<= 1 MiB` files onto a single continuous QUIC stream.
  - **1-to-N LAN P2P Swarm Relay (`localmesh broadcast`)** uploading each chunk once across N devices with direct sibling LAN exchange and automatic source fallback.
  - Multi-NIC UDP multicast (`239.255.77.78`) + directed subnet broadcast discovery with wired/USB interface priority ranking.
  - Pull mode (`localmesh ls` & `localmesh pull`) for browsing and downloading shared directories.
- **Daemon & Embedded Zero-CDN Offline WebUI (`mesh-daemon` + `web-ui`)**:
  - Single-binary CLI + 4-tab responsive offline control center (Mesh Radar & Pairing, Drag-and-Drop Unlimited Upload + 1-to-N Swarm Broadcast, Shared Folder & Remote Pull Browser, Offline Wi-Fi QR Generator).
  - Pure Rust offline SVG QR generation (`/api/qr.svg`) supporting both LAN WebUI URLs and offline Wi-Fi hotspot credentials.
- **Android Native App & Rust FFI (`crates/mesh-ffi` + `android/`)**:
  - JNI & C-ABI bridge (`libmesh_ffi.so`) exposing the full Rust QUIC engine to Kotlin.
  - Jetpack Compose Material3 4-tab Android app with `MeshForegroundService`, `bindProcessToNetwork()` zero-cellular lock, and one-tap `startLocalOnlyHotspot()` 5GHz offline AP.
- **Desktop Wrapper & Cross-Platform Release Tooling (`desktop/` + `scripts/` + CI)**:
  - Tauri v2 system-tray desktop app for Linux & Windows.
  - Automated build scripts for Linux x86_64, Windows x86_64 (cross-compiled), and Android ABIs, plus GitHub Actions CI/Release workflow.
