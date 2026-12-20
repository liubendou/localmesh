# Security Policy

## Security Model

LocalMesh is designed specifically for **offline, local-network file transfer** among nearby trusted devices:

- **Strict Local-Only IP Allowlist**: Both inbound and outbound QUIC and HTTP sockets reject all non-private/non-local IP addresses (public IPv4/IPv6, CGNAT `100.64.0.0/10`, unspecified, etc.).
- **Mutual TLS 1.3 (QUIC)**: Every device generates a persistent Ed25519 X.509 certificate. Handshake signatures are cryptographically verified by `rustls`, and peers are pinned by `BLAKE3` certificate fingerprint in `peers.json`.
- **Trust Circle Authorization**: Unpaired LAN devices cannot push files, pull shared files, or participate in swarm chunk relays (unless `--accept-unpaired` is explicitly passed for testing).
- **Path Traversal Protection**: All received relative file paths are strictly sanitized against `..`, absolute roots, Windows drive prefixes, and null bytes.
- **Zero Cellular Data on Android**: The Android native client binds process sockets via `ConnectivityManager.bindProcessToNetwork()` without `NET_CAPABILITY_INTERNET` to prevent OS fallback to 4G/5G.

## Reporting a Vulnerability

If you discover a security vulnerability (such as a path traversal bypass, IP-guard bypass, or authentication flaw), please open a private security advisory on GitHub (`Security -> Advisories -> Report a vulnerability`) instead of posting a public issue before a fix is available.
