#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT_DIR"

if ! command -v cargo-ndk >/dev/null 2>&1; then
  echo "cargo-ndk is required. Install with: cargo install cargo-ndk"
  exit 1
fi

echo "[1/3] Ensuring Android Rust targets are installed..."
rustup target add aarch64-linux-android armv7-linux-androideabi x86_64-linux-android

JNI_OUT="$ROOT_DIR/android/app/src/main/jniLibs"
mkdir -p "$JNI_OUT"

echo "[2/3] Building libmesh_ffi.so for arm64-v8a, armeabi-v7a, x86_64..."
cargo ndk \
  -t arm64-v8a \
  -t armeabi-v7a \
  -t x86_64 \
  -o "$JNI_OUT" \
  build --release -p mesh-ffi

echo "[3/3] Building Android APK..."
cd "$ROOT_DIR/android"
if [ -x "./gradlew" ]; then
  ./gradlew assembleRelease
elif command -v gradle >/dev/null 2>&1; then
  gradle assembleRelease
else
  echo "libmesh_ffi.so generated in android/app/src/main/jniLibs/."
  echo "Open android/ in Android Studio or run Gradle to package the APK."
fi
