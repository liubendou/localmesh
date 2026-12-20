# LocalMesh

<p align="center">
  <strong>100% Offline · Zero Cellular Data · Unlimited-Size High-Speed Local Mesh File Transfer</strong><br/>
  <em>Linux · Windows · Android</em>
</p>

<p align="center">
  <a href="README_ZH.md">中文文档</a> ·
  <a href="docs/ARCHITECTURE.md">Architecture</a> ·
  <a href="docs/PROTOCOL.md">Protocol Spec</a> ·
  <a href="https://github.com/liubendou/localmesh/releases">Releases</a>
</p>

---

**LocalMesh** turns your nearby **Linux, Windows, and Android** devices into a private, encrypted, high-speed file transfer intranet—with **no file size limits**, **no cloud relays**, **no internet dependency**, and **0 bytes of cellular data**.

## Why LocalMesh?

| Feature | LocalMesh | LocalSend | Syncthing | AirDrop |
| :--- | :---: | :---: | :---: | :---: |
| **Linux + Windows + Android** | ✅ | ✅ | ✅ | ❌ (Apple only) |
| **100% Offline / Hard Public-IP Rejection** | ✅ Enforced at socket layer | ⚠️ App-level | ⚠️ Optional relays | ✅ |
| **Android Zero-Cellular Lock (`bindProcessToNetwork`)** | ✅ Native | ❌ | ❌ | N/A |
| **Routerless Offline 5GHz Hotspot Mesh** | ✅ `LocalOnlyHotspot` + Wi-Fi QR | ❌ | ❌ | ✅ |
| **Small-File Pipelined Batching (1000s of files)** | ✅ Single QUIC stream | ❌ Per-file HTTP | ✅ | ⚠️ |
| **Multi-Stream Concurrent QUIC + Resume + Dedup** | ✅ 4 MiB chunks + BLAKE3 | ❌ | ✅ | ❌ |
| **1-to-N LAN P2P Swarm Relay Broadcast** | ✅ Source uploads 1× only | ❌ | ⚠️ Folder sync | ❌ |
| **Zero-Install Offline WebUI Fallback** | ✅ Embedded, zero CDN | ❌ | ⚠️ Admin only | ❌ |

## Real Measured Benchmarks (v0.1.0 Release Binary)

Measured across 3 real `localmesh` processes on Linux x86_64 with full TLS 1.3 encryption + BLAKE3 verification:

- **64 MiB file (QUIC 4-stream parallel)**: **423.04 MiB/s** (byte-for-byte verified)
- **Identical file re-send (LAN dedup)**: **0 bytes transferred** (`SKIPPED`)
- **200 small files folder (`SmallFileBatch`)**: **12 ms total** (200/200 verified on disk)
- **1-to-2 LAN P2P Swarm Broadcast (64 MiB -> 2 peers)**: **128 MiB delivered**, source uploaded only **64 MiB** (50% bandwidth saved via 16 P2P-relayed chunks), effective **529.62 MiB/s**

## Quick Start

Download a prebuilt binary from [GitHub Releases](https://github.com/liubendou/localmesh/releases) or build from source (`cargo build --release`).

### 1. Start a Node with Built-In Offline WebUI (Linux / Windows)

```bash
# Linux
./localmesh-linux-x86_64 up \
  --name "Workstation-Linux" \
  --receive-dir ~/LocalMesh-Inbox \
  --share-dir ~/LocalMesh-Shared \
  --open

# Windows (PowerShell)
.\localmesh-windows-x86_64.exe up `
  --name "Laptop-Win" `
  --receive-dir .\inbox `
  --share-dir .\shared `
  --open
```

Any Android phone or PC on the same LAN / offline hotspot can scan the offline SVG QR code or open `http://<LAN-IP>:7788/` to immediately upload unlimited files, browse shared folders, pair devices, or trigger 1-to-N broadcasts—with **zero internet traffic**.

### 2. CLI Commands (Pair · Send · 1-to-N Broadcast · Pull)

```bash
# Pair once using the 6-digit code displayed on the peer
localmesh pair --addr 192.168.1.10:7777 --code 482910

# Send any file or entire directory (auto small-file batching + multi-stream QUIC + resume)
localmesh send --addr 192.168.1.10:7777 ./dataset.tar ./photos_dir

# 1-to-N LAN P2P Swarm Relay Broadcast to multiple devices simultaneously
localmesh broadcast --addrs 192.168.1.11:7777,192.168.1.12:7777 ./large-image.iso

# Browse & pull from a trusted peer's shared directory
localmesh ls --addr 192.168.1.10:7777
localmesh pull --addr 192.168.1.10:7777 docs/manual.pdf --dest ./pulls

# Discover nearby LocalMesh nodes on all local NICs (Ethernet / USB / Wi-Fi)
localmesh peers
```

## Architecture Overview

```text
localmesh/
├── crates/
│   ├── mesh-proto/    # Wire protocol (localmesh/1), strict local-only IP guard, path sanitizer
│   ├── mesh-core/     # QUIC TLS 1.3 mTLS engine, BLAKE3 chunk resume, SmallFileBatch, 1-to-N P2P relay, discovery
│   ├── mesh-daemon/   # CLI + background daemon + embedded zero-CDN 4-tab WebUI (axum)
│   └── mesh-ffi/      # Android JNI + C-ABI bridge (libmesh_ffi.so)
├── web-ui/            # Zero-CDN responsive offline control dashboard (shared by WebUI & Tauri)
├── desktop/           # Tauri v2 native system-tray desktop app (Linux & Windows)
├── android/           # Kotlin + Jetpack Compose app (bindProcessToNetwork + LocalOnlyHotspot + ForegroundService)
├── scripts/           # Cross-platform build scripts (Linux, Windows cross-compile, Android)
└── docs/              # ARCHITECTURE.md & PROTOCOL.md
```

## Building From Source

```bash
# Run full workspace test suite
cargo test --workspace

# Linux x86_64 release binary -> dist/localmesh-linux-x86_64
./scripts/build-linux.sh

# Cross-compile Windows x86_64 .exe from Linux -> dist/localmesh-windows-x86_64.exe
./scripts/build-windows.sh

# Android libmesh_ffi.so (arm64-v8a / armeabi-v7a / x86_64) & APK
./scripts/build-android.sh
```

See [desktop/README.md](desktop/README.md) for building native Tauri v2 `.deb` / `.AppImage` / `.msi` installers.

## License

MIT — see [LICENSE](LICENSE).
