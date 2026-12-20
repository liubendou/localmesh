#[cfg(target_os = "android")]
mod jni_bridge;

use anyhow::{anyhow, Result};
use mesh_core::{list_local_lan_ips, MeshNode, NodeConfig};
use serde::Serialize;
use std::ffi::{CStr, CString};
use std::net::SocketAddr;
use std::os::raw::c_char;
use std::path::PathBuf;
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Duration;
use tokio::runtime::Runtime;

struct RunningInstance {
    node: Arc<MeshNode>,
    web_port: u16,
}

static RUNTIME: OnceLock<Runtime> = OnceLock::new();
static INSTANCE: OnceLock<Mutex<Option<RunningInstance>>> = OnceLock::new();

fn runtime() -> &'static Runtime {
    RUNTIME.get_or_init(|| {
        tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .build()
            .expect("failed to initialize Tokio runtime for mesh-ffi")
    })
}

fn instance_slot() -> &'static Mutex<Option<RunningInstance>> {
    INSTANCE.get_or_init(|| Mutex::new(None))
}

#[derive(Serialize)]
struct FfiResponse<T: Serialize> {
    ok: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    data: Option<T>,
    #[serde(skip_serializing_if = "Option::is_none")]
    error: Option<String>,
}

fn ok_json<T: Serialize>(data: T) -> String {
    serde_json::to_string(&FfiResponse {
        ok: true,
        data: Some(data),
        error: None,
    })
    .unwrap_or_else(|e| format!(r#"{{"ok":false,"error":"serialize error: {e}"}}"#))
}

fn err_json(err: impl ToString) -> String {
    serde_json::to_string(&FfiResponse::<serde_json::Value> {
        ok: false,
        data: None,
        error: Some(err.to_string()),
    })
    .unwrap_or_else(|_| r#"{"ok":false,"error":"unknown error"}"#.to_string())
}

fn active_node() -> Result<(Arc<MeshNode>, u16)> {
    let guard = instance_slot().lock().map_err(|_| anyhow!("lock poisoned"))?;
    let inst = guard
        .as_ref()
        .ok_or_else(|| anyhow!("LocalMesh node is not running"))?;
    Ok((Arc::clone(&inst.node), inst.web_port))
}

/// High-level Rust facade shared by JNI (Android) and C-ABI bindings.
pub struct MeshBridge;

impl MeshBridge {
    #[allow(clippy::too_many_arguments)]
    pub fn start_node(
        device_name: &str,
        data_dir: &str,
        receive_dir: &str,
        share_dir: Option<&str>,
        quic_port: u16,
        discovery_port: u16,
        web_port: u16,
        enable_discovery: bool,
    ) -> String {
        let mut cfg = NodeConfig::new(
            device_name.to_string(),
            PathBuf::from(data_dir),
            PathBuf::from(receive_dir),
        );
        cfg.share_dir = share_dir.filter(|s| !s.trim().is_empty()).map(PathBuf::from);
        cfg.quic_port = quic_port;
        cfg.discovery_port = discovery_port;
        cfg.web_port = web_port;
        cfg.enable_discovery = enable_discovery;

        let res: Result<serde_json::Value> = runtime().block_on(async {
            let mut slot = instance_slot().lock().map_err(|_| anyhow!("lock poisoned"))?;
            if let Some(old) = slot.take() {
                old.node.shutdown();
            }

            let node = MeshNode::start(cfg).await?;
            if web_port > 0 {
                let web_node = Arc::clone(&node);
                tokio::spawn(async move {
                    if let Err(e) = mesh_daemon::web::serve_web_ui(web_node, web_port).await {
                        tracing::error!("embedded WebUI error: {e}");
                    }
                });
            }

            let info = build_info_value(&node, web_port);
            *slot = Some(RunningInstance { node, web_port });
            Ok(info)
        });

        match res {
            Ok(v) => ok_json(v),
            Err(e) => err_json(e),
        }
    }

    pub fn stop_node() -> String {
        match instance_slot().lock() {
            Ok(mut guard) => {
                if let Some(inst) = guard.take() {
                    inst.node.shutdown();
                }
                ok_json(serde_json::json!({ "stopped": true }))
            }
            Err(_) => err_json("lock poisoned"),
        }
    }

    pub fn get_info_json() -> String {
        match active_node() {
            Ok((node, web_port)) => ok_json(build_info_value(&node, web_port)),
            Err(e) => err_json(e),
        }
    }

    pub fn rotate_pairing_code() -> String {
        match active_node() {
            Ok((node, _)) => {
                let code = node.pairing.rotate(Duration::from_secs(300));
                ok_json(serde_json::json!({ "pairing_code": code }))
            }
            Err(e) => err_json(e),
        }
    }

    pub fn get_peers_json() -> String {
        match active_node() {
            Ok((node, _)) => ok_json(serde_json::json!({
                "discovered": node.discovered_peers(),
                "trusted": node.trusted_peers(),
            })),
            Err(e) => err_json(e),
        }
    }

    pub fn get_events_json() -> String {
        match active_node() {
            Ok((node, _)) => ok_json(serde_json::json!({
                "events": node.recent_events(),
            })),
            Err(e) => err_json(e),
        }
    }

    pub fn pair_with(addr: &str, code: &str) -> String {
        let res = (|| -> Result<serde_json::Value> {
            let (node, _) = active_node()?;
            let sock: SocketAddr = addr.trim().parse()?;
            let paired = runtime().block_on(node.pair_with(sock, code))?;
            Ok(serde_json::to_value(paired)?)
        })();
        match res {
            Ok(v) => ok_json(v),
            Err(e) => err_json(e),
        }
    }

    pub fn send_path(addr: &str, path: &str) -> String {
        let res = (|| -> Result<serde_json::Value> {
            let (node, _) = active_node()?;
            let sock: SocketAddr = addr.trim().parse()?;
            let summaries = runtime().block_on(node.send_path(sock, &PathBuf::from(path)))?;
            Ok(serde_json::to_value(summaries)?)
        })();
        match res {
            Ok(v) => ok_json(v),
            Err(e) => err_json(e),
        }
    }

    pub fn broadcast_path(addrs_csv: &str, path: &str) -> String {
        let res = (|| -> Result<serde_json::Value> {
            let (node, _) = active_node()?;
            let mut addrs = Vec::new();
            for item in addrs_csv.split(',').map(str::trim).filter(|s| !s.is_empty()) {
                addrs.push(item.parse::<SocketAddr>()?);
            }
            let report = runtime().block_on(node.broadcast_path(&addrs, &PathBuf::from(path)))?;
            Ok(serde_json::to_value(report)?)
        })();
        match res {
            Ok(v) => ok_json(v),
            Err(e) => err_json(e),
        }
    }

    pub fn list_remote_shared(addr: &str) -> String {
        let res = (|| -> Result<serde_json::Value> {
            let (node, _) = active_node()?;
            let sock: SocketAddr = addr.trim().parse()?;
            let entries = runtime().block_on(node.list_remote_shared(sock))?;
            Ok(serde_json::to_value(entries)?)
        })();
        match res {
            Ok(v) => ok_json(v),
            Err(e) => err_json(e),
        }
    }

    pub fn pull_remote_file(addr: &str, relative_path: &str, dest_dir: &str) -> String {
        let res = (|| -> Result<serde_json::Value> {
            let (node, _) = active_node()?;
            let sock: SocketAddr = addr.trim().parse()?;
            let summary = runtime().block_on(node.pull_remote_file(
                sock,
                relative_path,
                &PathBuf::from(dest_dir),
            ))?;
            Ok(serde_json::to_value(summary)?)
        })();
        match res {
            Ok(v) => ok_json(v),
            Err(e) => err_json(e),
        }
    }
}

fn build_info_value(node: &MeshNode, web_port: u16) -> serde_json::Value {
    let (pairing_code, pairing_ttl_secs) = node.pairing.current_code();
    let quic_port = node.local_addr().map(|a| a.port()).unwrap_or(node.config.quic_port);
    let lan_ips: Vec<String> = list_local_lan_ips().into_iter().map(|ip| ip.to_string()).collect();
    serde_json::json!({
        "device_id": node.identity.device_id,
        "short_id": node.identity.short_id(),
        "device_name": node.identity.device_name,
        "platform": node.identity.platform,
        "quic_port": quic_port,
        "web_port": web_port,
        "pairing_code": pairing_code,
        "pairing_ttl_secs": pairing_ttl_secs,
        "lan_ips": lan_ips,
    })
}

fn into_c_string(s: String) -> *mut c_char {
    CString::new(s)
        .unwrap_or_else(|_| CString::new(r#"{"ok":false,"error":"interior nul"}"#).unwrap())
        .into_raw()
}

unsafe fn from_c_str(ptr: *const c_char) -> String {
    if ptr.is_null() {
        return String::new();
    }
    CStr::from_ptr(ptr).to_string_lossy().into_owned()
}

/// Frees a JSON string returned by any `localmesh_*` C-ABI function.
#[no_mangle]
pub unsafe extern "C" fn localmesh_free_string(ptr: *mut c_char) {
    if !ptr.is_null() {
        drop(CString::from_raw(ptr));
    }
}

#[no_mangle]
pub unsafe extern "C" fn localmesh_start_node(
    device_name: *const c_char,
    data_dir: *const c_char,
    receive_dir: *const c_char,
    share_dir: *const c_char,
    quic_port: u16,
    discovery_port: u16,
    web_port: u16,
) -> *mut c_char {
    let name = from_c_str(device_name);
    let data = from_c_str(data_dir);
    let recv = from_c_str(receive_dir);
    let share = from_c_str(share_dir);
    let share_opt = if share.is_empty() { None } else { Some(share.as_str()) };
    into_c_string(MeshBridge::start_node(
        &name,
        &data,
        &recv,
        share_opt,
        quic_port,
        discovery_port,
        web_port,
        true,
    ))
}

#[no_mangle]
pub extern "C" fn localmesh_stop_node() -> *mut c_char {
    into_c_string(MeshBridge::stop_node())
}

#[no_mangle]
pub extern "C" fn localmesh_get_info() -> *mut c_char {
    into_c_string(MeshBridge::get_info_json())
}

#[no_mangle]
pub extern "C" fn localmesh_get_peers() -> *mut c_char {
    into_c_string(MeshBridge::get_peers_json())
}

#[no_mangle]
pub unsafe extern "C" fn localmesh_pair_with(
    addr: *const c_char,
    code: *const c_char,
) -> *mut c_char {
    into_c_string(MeshBridge::pair_with(&from_c_str(addr), &from_c_str(code)))
}

#[no_mangle]
pub unsafe extern "C" fn localmesh_broadcast_path(
    addrs_csv: *const c_char,
    path: *const c_char,
) -> *mut c_char {
    into_c_string(MeshBridge::broadcast_path(
        &from_c_str(addrs_csv),
        &from_c_str(path),
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::TempDir;

    #[test]
    fn bridge_lifecycle_and_public_ip_rejection() {
        let dir = TempDir::new().unwrap();
        let data = dir.path().join("data");
        let recv = dir.path().join("recv");

        let started = MeshBridge::start_node(
            "AndroidTestPhone",
            data.to_str().unwrap(),
            recv.to_str().unwrap(),
            None,
            0,
            0,
            0,
            false,
        );
        let parsed: serde_json::Value = serde_json::from_str(&started).unwrap();
        assert_eq!(parsed["ok"], true);
        assert_eq!(parsed["data"]["device_name"], "AndroidTestPhone");
        assert_eq!(parsed["data"]["pairing_code"].as_str().unwrap().len(), 6);

        // Public IP must be rejected through the FFI bridge too
        let rejected = MeshBridge::pair_with("1.1.1.1:7777", "123456");
        let rej_json: serde_json::Value = serde_json::from_str(&rejected).unwrap();
        assert_eq!(rej_json["ok"], false);
        assert!(rej_json["error"]
            .as_str()
            .unwrap()
            .contains("not an allowed local/LAN IP"));

        let stopped = MeshBridge::stop_node();
        let stop_json: serde_json::Value = serde_json::from_str(&stopped).unwrap();
        assert_eq!(stop_json["ok"], true);
    }
}
