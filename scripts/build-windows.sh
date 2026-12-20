#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT_DIR"

TARGET="x86_64-pc-windows-gnu"
INSTALLED_TARGETS="$(rustup target list --installed)"
if ! grep -qx "${TARGET}" <<<"${INSTALLED_TARGETS}"; then
  echo "Installing Rust target ${TARGET}..."
  rustup target add "${TARGET}"
fi

mkdir -p dist
echo "Cross-compiling Windows x86_64 binary (${TARGET})..."
cargo build --release --target "${TARGET}" -p mesh-daemon
cp "target/${TARGET}/release/localmesh.exe" dist/localmesh-windows-x86_64.exe

echo "Done: dist/localmesh-windows-x86_64.exe"
echo "Copy to Windows and run: localmesh-windows-x86_64.exe up --open --share-dir C:\\Shared"
