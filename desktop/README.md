# LocalMesh Desktop (Tauri v2 · Linux & Windows)

Native system-tray desktop client wrapping `mesh-core` + `mesh-daemon`'s zero-CDN offline UI in-process:

- Closing the window minimizes to the system tray so large QUIC / 1-to-N P2P transfers continue uninterrupted.
- Shares the exact same `web-ui/index.html` UI and Rust QUIC engine—zero duplicate business logic.
- Strict CSP locked to `127.0.0.1` / `localhost` only.

## Build Native Installers

### Linux (`.deb` / `.AppImage`)
```bash
# Ubuntu/Debian prerequisites:
# sudo apt install libwebkit2gtk-4.1-dev libappindicator3-dev librsvg2-dev patchelf
cargo install tauri-cli --version "^2"
cd desktop/src-tauri
cargo tauri build
```

### Windows (`.exe` / `.msi`)
```powershell
cargo install tauri-cli --version "^2"
cd desktop\src-tauri
cargo tauri build
```
