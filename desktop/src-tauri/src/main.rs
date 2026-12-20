#![cfg_attr(not(debug_assertions), windows_subsystem = "windows")]

use directories::{ProjectDirs, UserDirs};
use mesh_core::{MeshNode, NodeConfig};
use mesh_proto::{DEFAULT_DISCOVERY_PORT, DEFAULT_QUIC_PORT, DEFAULT_WEB_PORT};
use std::path::PathBuf;
use std::sync::Arc;
use tauri::menu::{Menu, MenuItem};
use tauri::tray::TrayIconBuilder;
use tauri::{Manager, WindowEvent};

fn default_dirs() -> (PathBuf, PathBuf, PathBuf) {
    let data_dir = ProjectDirs::from("org", "localmesh", "localmesh")
        .map(|p| p.data_local_dir().to_path_buf())
        .unwrap_or_else(|| PathBuf::from(".localmesh-data"));

    let base_user = UserDirs::new()
        .and_then(|u| u.download_dir().map(PathBuf::from))
        .unwrap_or_else(|| PathBuf::from("."));
    let receive_dir = base_user.join("LocalMesh-Inbox");
    let share_dir = base_user.join("LocalMesh-Shared");
    (data_dir, receive_dir, share_dir)
}

fn device_name() -> String {
    std::env::var("HOSTNAME")
        .or_else(|_| std::env::var("COMPUTERNAME"))
        .unwrap_or_else(|_| format!("LocalMesh-{}", std::env::consts::OS))
}

fn main() {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| "info,quinn=warn".into()),
        )
        .init();

    let rt = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .expect("failed to build Tokio runtime");

    let (data_dir, receive_dir, share_dir) = default_dirs();
    let mut cfg = NodeConfig::new(device_name(), data_dir, receive_dir);
    cfg.share_dir = Some(share_dir);
    cfg.quic_port = DEFAULT_QUIC_PORT;
    cfg.discovery_port = DEFAULT_DISCOVERY_PORT;
    cfg.web_port = DEFAULT_WEB_PORT;

    let node: Arc<MeshNode> = rt
        .block_on(MeshNode::start(cfg))
        .expect("failed to start embedded LocalMesh node");

    let web_node = Arc::clone(&node);
    rt.spawn(async move {
        if let Err(e) = mesh_daemon::web::serve_web_ui(web_node, DEFAULT_WEB_PORT).await {
            tracing::error!("embedded WebUI error: {e}");
        }
    });

    let node_for_quit = Arc::clone(&node);

    tauri::Builder::default()
        .setup(move |app| {
            // Point the main native window straight at our local zero-CDN WebUI server
            if let Some(win) = app.get_webview_window("main") {
                let local_url = format!("http://127.0.0.1:{DEFAULT_WEB_PORT}/")
                    .parse()
                    .expect("valid local URL");
                let _ = win.navigate(local_url);
            }

            // Build persistent system tray so closing the window keeps background transfers alive
            let show_i = MenuItem::with_id(app, "show", "打开 LocalMesh 主界面", true, None::<&str>)?;
            let hide_i = MenuItem::with_id(app, "hide", "隐藏到托盘（后台继续传）", true, None::<&str>)?;
            let quit_i = MenuItem::with_id(app, "quit", "完全退出 LocalMesh", true, None::<&str>)?;
            let menu = Menu::with_items(app, &[&show_i, &hide_i, &quit_i])?;

            let quit_node = Arc::clone(&node_for_quit);
            TrayIconBuilder::new()
                .menu(&menu)
                .tooltip("LocalMesh · 离线零流量内网运行中")
                .on_menu_event(move |app, event| match event.id.as_ref() {
                    "show" => {
                        if let Some(w) = app.get_webview_window("main") {
                            let _ = w.show();
                            let _ = w.set_focus();
                        }
                    }
                    "hide" => {
                        if let Some(w) = app.get_webview_window("main") {
                            let _ = w.hide();
                        }
                    }
                    "quit" => {
                        quit_node.shutdown();
                        app.exit(0);
                    }
                    _ => {}
                })
                .build(app)?;

            Ok(())
        })
        .on_window_event(|window, event| {
            // Minimize to tray instead of killing active LAN transfers when user clicks X
            if let WindowEvent::CloseRequested { api, .. } = event {
                let _ = window.hide();
                api.prevent_close();
            }
        })
        .run(tauri::generate_context!())
        .expect("error running LocalMesh desktop application");
}
