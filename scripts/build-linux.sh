#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT_DIR"

mkdir -p dist
echo "[1/2] Running workspace tests..."
cargo test --workspace

echo "[2/2] Building Linux x86_64 release binary (with embedded offline WebUI)..."
cargo build --release -p mesh-daemon
cp target/release/localmesh dist/localmesh-linux-x86_64
chmod +x dist/localmesh-linux-x86_64

echo "Done: dist/localmesh-linux-x86_64"
echo "Run with UI: ./dist/localmesh-linux-x86_64 up --open --share-dir ./shared"
