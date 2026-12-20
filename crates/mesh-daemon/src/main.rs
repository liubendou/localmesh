use anyhow::{Context, Result};
use clap::{Parser, Subcommand};
use directories::ProjectDirs;
use mesh_core::{list_local_lan_ips, MeshNode, NodeConfig, DEFAULT_PARALLEL_STREAMS};
use mesh_daemon::web;
use mesh_proto::{DEFAULT_DISCOVERY_PORT, DEFAULT_QUIC_PORT, DEFAULT_WEB_PORT};
use std::net::SocketAddr;
use std::path::PathBuf;
use std::time::Duration;
use tracing::info;

#[derive(Parser)]
#[command(
    name = "localmesh",
    version,
    about = "100% offline, zero-cellular-data local mesh for unlimited file transfer (Linux/Windows/Android)"
)]
struct Cli {
    /// Override persistent data directory (identity keys + peers.json)
    #[arg(long, global = true)]
    data_dir: Option<PathBuf>,

    /// Friendly device name shown to LAN peers
    #[arg(long, global = true)]
    name: Option<String>,

    #[command(subcommand)]
    command: Commands,
}

#[derive(Subcommand)]
enum Commands {
    /// Run a LocalMesh node (QUIC server + LAN discovery + offline WebUI)
    Up {
        /// Directory where incoming files are saved
        #[arg(long, default_value = "./localmesh-inbox")]
        receive_dir: PathBuf,

        /// Optional directory shared for Pull mode & WebUI downloads
        #[arg(long)]
        share_dir: Option<PathBuf>,

        /// QUIC transport UDP port
        #[arg(long, default_value_t = DEFAULT_QUIC_PORT)]
        quic_port: u16,

        /// LAN UDP broadcast discovery port
        #[arg(long, default_value_t = DEFAULT_DISCOVERY_PORT)]
        discovery_port: u16,

        /// Embedded zero-CDN WebUI port (0 to disable)
        #[arg(long, default_value_t = DEFAULT_WEB_PORT)]
        web_port: u16,

        /// Concurrent QUIC streams for high-speed transfers
        #[arg(long, default_value_t = DEFAULT_PARALLEL_STREAMS)]
        parallel_streams: usize,

        /// Allow receiving from unpaired LAN devices (testing only)
        #[arg(long, default_value_t = false)]
        accept_unpaired: bool,

        /// Automatically open the offline WebUI in your local browser
        #[arg(long, default_value_t = false)]
        open: bool,
    },

    /// Pair with another local node using its 6-digit pairing code
    Pair {
        /// Local LAN address of the peer, e.g. 192.168.1.10:7777
        #[arg(long)]
        addr: SocketAddr,

        /// 6-digit pairing code shown on the remote peer
        #[arg(long)]
        code: String,
    },

    /// Send one or more files or directories to a local peer over QUIC
    Send {
        /// Local LAN address of the peer, e.g. 192.168.1.10:7777
        #[arg(long)]
        addr: SocketAddr,

        /// Concurrent QUIC streams for large files
        #[arg(long, default_value_t = DEFAULT_PARALLEL_STREAMS)]
        parallel_streams: usize,

        /// Files or directories to send (recursive; small files auto-batched)
        #[arg(required = true)]
        paths: Vec<PathBuf>,
    },

    /// 1-to-N LAN P2P Swarm Relay Broadcast to multiple local peers simultaneously
    Broadcast {
        /// Comma-separated local LAN peer addresses, e.g. 192.168.1.11:7777,192.168.1.12:7777
        #[arg(long, value_delimiter = ',', required = true)]
        addrs: Vec<SocketAddr>,

        /// Files or directories to broadcast across all peers
        #[arg(required = true)]
        paths: Vec<PathBuf>,
    },

    /// List shared files available on a trusted peer
    Ls {
        #[arg(long)]
        addr: SocketAddr,
    },

    /// Pull a file from a trusted peer's shared directory
    Pull {
        #[arg(long)]
        addr: SocketAddr,

        /// Relative path shown by `localmesh ls`
        remote_path: String,

        /// Destination directory on this machine
        #[arg(long, default_value = "./localmesh-pulls")]
        dest: PathBuf,
    },

    /// Show trusted peers and scan LAN for online LocalMesh nodes
    Peers {
        #[arg(long, default_value_t = DEFAULT_DISCOVERY_PORT)]
        discovery_port: u16,

        /// Seconds to listen for LAN beacons
        #[arg(long, default_value_t = 3)]
        wait_secs: u64,
    },
}

fn resolve_data_dir(override_dir: Option<PathBuf>) -> PathBuf {
    if let Some(d) = override_dir {
        return d;
    }
    if let Some(proj) = ProjectDirs::from("org", "localmesh", "localmesh") {
        return proj.data_local_dir().to_path_buf();
    }
    PathBuf::from(".localmesh-data")
}

fn resolve_device_name(override_name: Option<String>) -> String {
    if let Some(name) = override_name {
        return name;
    }
    std::env::var("HOSTNAME")
        .or_else(|_| std::env::var("COMPUTERNAME"))
        .unwrap_or_else(|_| format!("LocalMesh-{}", std::env::consts::OS))
}

fn open_browser(url: &str) {
    #[cfg(target_os = "linux")]
    let _ = std::process::Command::new("xdg-open").arg(url).spawn();
    #[cfg(target_os = "windows")]
    let _ = std::process::Command::new("cmd")
        .args(["/C", "start", "", url])
        .spawn();
    #[cfg(target_os = "macos")]
    let _ = std::process::Command::new("open").arg(url).spawn();
}

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| "info,quinn=warn".into()),
        )
        .init();

    let cli = Cli::parse();
    let data_dir = resolve_data_dir(cli.data_dir);
    let device_name = resolve_device_name(cli.name);

    match cli.command {
        Commands::Up {
            receive_dir,
            share_dir,
            quic_port,
            discovery_port,
            web_port,
            parallel_streams,
            accept_unpaired,
            open,
        } => {
            let mut cfg = NodeConfig::new(device_name, data_dir, receive_dir.clone());
            cfg.share_dir = share_dir.clone();
            cfg.quic_port = quic_port;
            cfg.discovery_port = discovery_port;
            cfg.web_port = web_port;
            cfg.parallel_streams = parallel_streams.max(1);
            cfg.accept_unpaired = accept_unpaired;

            let node = MeshNode::start(cfg).await?;
            let (code, ttl) = node.pairing.current_code();
            let lan_ips = list_local_lan_ips();

            println!("============================================================");
            println!("  LocalMesh Node Online (100% Offline · Zero Internet Data)");
            println!("============================================================");
            println!(
                "  Device Name : {} ({})",
                node.identity.device_name, node.identity.platform
            );
            println!("  Device ID   : {}", node.identity.short_id());
            println!(
                "  QUIC Port   : {} (parallel streams: {})",
                node.local_addr()?.port(),
                node.config.parallel_streams
            );
            println!("  Receive Dir : {}", receive_dir.display());
            if let Some(sd) = &share_dir {
                println!("  Share Dir   : {}", sd.display());
            }
            println!("  Pairing Code: {code} (valid {ttl}s)");
            if web_port > 0 {
                if lan_ips.is_empty() {
                    println!("  Offline Web : http://127.0.0.1:{web_port}/");
                } else {
                    for ip in &lan_ips {
                        println!("  Offline Web : http://{ip}:{web_port}/");
                    }
                }
            }
            println!("============================================================");

            if web_port > 0 {
                let web_node = node.clone();
                tokio::spawn(async move {
                    if let Err(e) = web::serve_web_ui(web_node, web_port).await {
                        tracing::error!("WebUI server error: {e}");
                    }
                });
                if open {
                    tokio::time::sleep(Duration::from_millis(250)).await;
                    open_browser(&format!("http://127.0.0.1:{web_port}/"));
                }
            }

            tokio::signal::ctrl_c().await?;
            info!("shutting down LocalMesh node...");
            node.shutdown();
        }

        Commands::Pair { addr, code } => {
            let mut cfg = NodeConfig::new(device_name, data_dir, PathBuf::from("./localmesh-inbox"));
            cfg.quic_port = 0;
            cfg.enable_discovery = false;
            let node = MeshNode::start(cfg).await?;
            let peer = node.pair_with(addr, &code).await?;
            println!(
                "Paired successfully with '{}' ({}) [{}]",
                peer.device_name,
                &peer.device_id[..12.min(peer.device_id.len())],
                peer.platform
            );
            node.shutdown();
        }

        Commands::Send {
            addr,
            parallel_streams,
            paths,
        } => {
            let mut cfg = NodeConfig::new(device_name, data_dir, PathBuf::from("./localmesh-inbox"));
            cfg.quic_port = 0;
            cfg.enable_discovery = false;
            cfg.parallel_streams = parallel_streams.max(1);
            let node = MeshNode::start(cfg).await?;

            for p in &paths {
                let started = std::time::Instant::now();
                let summaries = node
                    .send_path(addr, p)
                    .await
                    .with_context(|| format!("failed sending {}", p.display()))?;
                let elapsed = started.elapsed().as_secs_f64().max(0.001);
                for s in summaries {
                    let mb_s = (s.bytes_transferred as f64 / (1024.0 * 1024.0)) / elapsed;
                    let note = if s.skipped_existing {
                        "SKIPPED (LAN dedup)"
                    } else if s.batched {
                        "SMALL-FILE BATCH VERIFIED"
                    } else if s.resumed {
                        "RESUMED & VERIFIED"
                    } else if s.parallel_streams_used > 1 {
                        "PARALLEL QUIC VERIFIED"
                    } else {
                        "VERIFIED"
                    };
                    println!(
                        "[OK] {} ({} bytes, sent {}, {:.2} MiB/s, streams={}) — {}",
                        s.relative_path,
                        s.total_size,
                        s.bytes_transferred,
                        mb_s,
                        s.parallel_streams_used,
                        note
                    );
                }
            }
            node.shutdown();
        }

        Commands::Broadcast { addrs, paths } => {
            let mut cfg = NodeConfig::new(device_name, data_dir, PathBuf::from("./localmesh-inbox"));
            cfg.quic_port = 0;
            cfg.enable_discovery = false;
            let node = MeshNode::start(cfg).await?;

            for p in &paths {
                let started = std::time::Instant::now();
                let report = node
                    .broadcast_path(&addrs, p)
                    .await
                    .with_context(|| format!("failed broadcasting {}", p.display()))?;
                let elapsed = started.elapsed().as_secs_f64().max(0.001);
                let eff_mb_s = (report.total_logical_bytes as f64 / (1024.0 * 1024.0)) / elapsed;
                let saved = report
                    .total_logical_bytes
                    .saturating_sub(report.source_bytes_uploaded);
                println!(
                    "[SWARM OK] {} -> {} peers | delivered {} bytes (source uploaded {}, saved {} bytes via {} P2P relayed chunks) | effective {:.2} MiB/s",
                    p.display(),
                    report.peer_count,
                    report.total_logical_bytes,
                    report.source_bytes_uploaded,
                    saved,
                    report.p2p_relayed_chunks,
                    eff_mb_s
                );
            }
            node.shutdown();
        }

        Commands::Ls { addr } => {
            let mut cfg = NodeConfig::new(device_name, data_dir, PathBuf::from("./localmesh-inbox"));
            cfg.quic_port = 0;
            cfg.enable_discovery = false;
            let node = MeshNode::start(cfg).await?;
            let entries = node.list_remote_shared(addr).await?;
            if entries.is_empty() {
                println!("(remote shared directory is empty)");
            } else {
                for e in entries {
                    println!("{:>12}  {}", e.size, e.relative_path);
                }
            }
            node.shutdown();
        }

        Commands::Pull {
            addr,
            remote_path,
            dest,
        } => {
            let mut cfg = NodeConfig::new(device_name, data_dir, PathBuf::from("./localmesh-inbox"));
            cfg.quic_port = 0;
            cfg.enable_discovery = false;
            let node = MeshNode::start(cfg).await?;
            let summary = node.pull_remote_file(addr, &remote_path, &dest).await?;
            println!(
                "[PULLED] {} -> {} ({} bytes, BLAKE3 verified)",
                summary.relative_path,
                dest.display(),
                summary.total_size
            );
            node.shutdown();
        }

        Commands::Peers {
            discovery_port,
            wait_secs,
        } => {
            let mut cfg = NodeConfig::new(device_name, data_dir, PathBuf::from("./localmesh-inbox"));
            cfg.quic_port = 0;
            cfg.discovery_port = discovery_port;
            cfg.enable_discovery = true;
            let node = MeshNode::start(cfg).await?;

            println!("Trusted peers:");
            let trusted = node.trusted_peers();
            if trusted.is_empty() {
                println!("  (none)");
            } else {
                for p in trusted {
                    println!(
                        "  - {} ({}) id={} last_addr={}",
                        p.device_name,
                        p.platform,
                        &p.device_id[..12.min(p.device_id.len())],
                        p.last_addr.unwrap_or_else(|| "-".into())
                    );
                }
            }

            println!("\nScanning LAN for {}s...", wait_secs);
            tokio::time::sleep(Duration::from_secs(wait_secs)).await;
            let online = node.discovered_peers();
            if online.is_empty() {
                println!("  (no other LocalMesh nodes discovered on LAN)");
            } else {
                for p in online {
                    println!(
                        "  - {} ({}) {}:{} web=:{} id={}",
                        p.device_name,
                        p.platform,
                        p.source_ip,
                        p.quic_port,
                        p.web_port,
                        &p.device_id[..12.min(p.device_id.len())]
                    );
                }
            }
            node.shutdown();
        }
    }

    Ok(())
}
