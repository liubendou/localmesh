# LocalMesh（中文说明）

**100% 离线 · 零蜂窝流量 · 无文件大小上限的近场多设备高速传输内网（Linux / Windows / Android）**

> [English README](README.md) · [架构设计](docs/ARCHITECTURE.md) · [传输协议规范](docs/PROTOCOL.md) · [下载预编译版本](https://github.com/liubendou/localmesh/releases)

---

### 核心痛点与解决思路

设备离得很近却还要忍受网盘限速、聊天软件限制大小、或者担心手机连离线热点时偷偷跑 4G/5G 流量？
**LocalMesh** 直接在你的近距离设备之间组成一条**纯本地、端到端加密、无任何上限的高速传输内网**：

- **三条离线零流量硬铁律**：
  1. **传输层私网 IP 白名单硬拦截**：仅放行私网/链路本地/回环地址，任何公网 IP 在建连前即被拒绝，无云端中转、无 STUN/TURN、无外网 CDN。
  2. **Android 网卡硬锁定**：原生客户端调用 `bindProcessToNetwork()`（移除 `NET_CAPABILITY_INTERNET`），彻底禁止 Android 在连无外网热点时回落 4G/5G 消耗流量。
  3. **无路由器一键自组网**：Android 原生一键拉起 `startLocalOnlyHotspot()` 5GHz 纯本地热点（0 蜂窝流量）+ 本地生成的离线 Wi-Fi SVG 二维码；也支持 USB 线直连虚拟网卡自动优先路由。
- **榨干局域网物理带宽的 QUIC 引擎**：
  - **多流并发 QUIC (TLS 1.3 mTLS)** + **4 MiB 分块 + BLAKE3 校验 + 位图断点续传 + 同文件 0 字节秒传**。
  - **海量小文件流水线合包（`SmallFileBatch`）**：`≤ 1 MiB` 文件自动合并到单条连续 QUIC 流中，200 个小文件仅需 12ms。
  - **1 对 N 局域网 P2P 接力群发（`localmesh broadcast`）**：1 台设备群发给 N 台设备时，源主机只上传 1 遍分片，其余设备在内网互相接力补齐，成倍节省源主机带宽（隔离设备自动兜底补发）。
- **开箱即用的全平台离线 UI**：
  - **内置 4 标签页零 CDN 离线控制台**（设备雷达与一键配对 / 拖拽无限上传与 1 对 N P2P 群发 / 共享目录与远端按需拉取 / 离线 Wi-Fi 二维码）。
  - **Tauri v2 原生系统托盘桌面端（`desktop/`）**：Linux & Windows 关窗自动缩进托盘，后台持续高速传输。
  - **Android 原生 Kotlin + Jetpack Compose 客户端（`android/` + `crates/mesh-ffi`）**：前台服务防锁屏断传、系统分享菜单接入、纯本地离线热点。

### 实测性能（v0.1.0 Release）

- 64 MiB 大文件（4 并发 QUIC 流 + TLS 1.3 + BLAKE3 校验）：**423.04 MiB/s**
- 200 个小文件合包传输：**12 ms 完成并全部校验落盘**
- 1 对 2 局域网 P2P 接力群发（64 MiB）：交付 **128 MiB**，源端仅上传 **64 MiB**（省 50% 上传带宽），等效 **529.62 MiB/s**

### 一分钟上手

从 [Releases](https://github.com/liubendou/localmesh/releases) 下载对应平台单文件程序：

```bash
# Linux 启动节点并自动打开离线 UI
./localmesh-linux-x86_64 up --receive-dir ~/LocalMesh-Inbox --share-dir ~/LocalMesh-Shared --open

# Windows PowerShell 启动节点并自动打开离线 UI
.\localmesh-windows-x86_64.exe up --receive-dir .\inbox --share-dir .\shared --open
```

手机连入同一个 Wi-Fi 或离线热点后，直接扫码打开终端打印的 `http://<局域网IP>:7788/` 即可零流量互传大文件、下载共享目录。

```bash
# 命令行配对（填入对方显示的 6 位配对码，配对一次永久互信）
localmesh pair --addr 192.168.1.10:7777 --code 482910

# 高速发送单文件或整个文件夹（自动合包 + 多流 + 断点续传 + 秒传）
localmesh send --addr 192.168.1.10:7777 ./大文件.iso ./整个素材目录

# 1 对 N 局域网 P2P 接力群发
localmesh broadcast --addrs 192.168.1.11:7777,192.168.1.12:7777 ./镜像包.tar

# 浏览并按需拉取对方共享目录
localmesh ls --addr 192.168.1.10:7777
localmesh pull --addr 192.168.1.10:7777 docs/guide.pdf --dest ./pulls
```

### 开源协议

本项目基于 [MIT License](LICENSE) 开源，欢迎提交 Issue 和 PR！
