# Contributing to LocalMesh

Thanks for your interest in contributing to **LocalMesh**!

## Core Project Invariants (Please Keep These Intact)

Every PR must preserve LocalMesh's non-negotiable offline guarantees:

1. **Zero Internet / Zero Cellular Data**: All connections MUST pass through `mesh_proto::ensure_local_addr` / `is_allowed_local_ip`. Never introduce STUN/TURN, cloud signaling, telemetry, or external CDN links in the UI.
2. **Cryptographic Integrity**: All peer-to-peer traffic stays encrypted via QUIC TLS 1.3 mTLS and verified with `BLAKE3`.
3. **Path Safety**: Any peer-supplied file path MUST be sanitized with `mesh_proto::sanitize_relative_path`.

## Development Setup

```bash
# Run all unit & integration tests (mesh-proto, mesh-core, mesh-daemon, mesh-ffi)
cargo test --workspace

# Build Linux release binary
./scripts/build-linux.sh

# Cross-compile Windows x86_64 binary from Linux (requires x86_64-pc-windows-gnu + mingw-w64)
./scripts/build-windows.sh

# Build Android JNI shared libraries (requires Android NDK + cargo-ndk)
./scripts/build-android.sh
```

## Pull Request Checklist

- [ ] `cargo test --workspace` passes with zero warnings.
- [ ] No external CDN links, external fonts, or internet calls introduced.
- [ ] Protocol changes are documented in `docs/PROTOCOL.md`.
- [ ] New features include automated tests under `crates/mesh-core/tests/` or crate unit tests.
