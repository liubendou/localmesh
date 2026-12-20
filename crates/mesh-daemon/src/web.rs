use anyhow::Result;
use axum::body::Body;
use axum::extract::{
    ConnectInfo, DefaultBodyLimit, Multipart, Path as AxumPath, Query, Request, State,
};
use axum::http::{header, StatusCode};
use axum::middleware::{self, Next};
use axum::response::{Html, IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use mesh_core::identity::now_ms;
use mesh_core::transfer::list_shared_dir;
use mesh_core::{list_local_lan_ips, MeshNode, TransferEvent};
use mesh_proto::{is_allowed_local_ip, sanitize_relative_path};
use qrcode::render::svg;
use qrcode::QrCode;
use serde::{Deserialize, Serialize};
use std::net::{Ipv4Addr, SocketAddr, SocketAddrV4};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;
use tokio::fs::File;
use tokio::io::AsyncWriteExt;
use tokio_util::io::ReaderStream;
use tracing::{info, warn};

const INDEX_HTML: &str = include_str!("../../../web-ui/index.html");

#[derive(Clone)]
pub struct WebState {
    pub node: Arc<MeshNode>,
    pub web_port: u16,
}

#[derive(Serialize)]
struct NodeInfoResp {
    device_id: String,
    short_id: String,
    device_name: String,
    platform: String,
    quic_port: u16,
    web_port: u16,
    parallel_streams: usize,
    receive_dir: String,
    share_dir: Option<String>,
    web_urls: Vec<String>,
    pairing_code: String,
    pairing_ttl_secs: u64,
}

#[derive(Serialize)]
struct UploadedFileInfo {
    relative_path: String,
    size: u64,
    blake3: String,
}

#[derive(Serialize)]
struct UploadResp {
    files: Vec<UploadedFileInfo>,
}

#[derive(Deserialize)]
struct QrQuery {
    wifi_ssid: Option<String>,
    wifi_pass: Option<String>,
}

#[derive(Deserialize)]
struct PairApiReq {
    addr: String,
    code: String,
}

#[derive(Deserialize)]
struct PushApiReq {
    addrs: Vec<String>,
    path: String,
}

#[derive(Deserialize)]
struct RemoteSharedQuery {
    addr: String,
}

#[derive(Deserialize)]
struct PullApiReq {
    addr: String,
    relative_path: String,
}

pub fn build_router(state: WebState) -> Router {
    let upload_route = Router::new()
        .route("/api/upload", post(handle_upload))
        .layer(DefaultBodyLimit::disable());

    Router::new()
        .route("/", get(handle_index))
        .route("/api/info", get(handle_info))
        .route("/api/qr.svg", get(handle_qr_svg))
        .route("/api/pair", post(handle_pair_peer))
        .route("/api/pair/rotate", post(handle_rotate_code))
        .route("/api/peers", get(handle_peers))
        .route("/api/push", post(handle_push_or_broadcast))
        .route("/api/shared", get(handle_shared))
        .route("/api/inbox", get(handle_inbox))
        .route("/api/remote-shared", get(handle_remote_shared))
        .route("/api/pull", post(handle_pull_remote))
        .route("/api/events", get(handle_events))
        .route("/api/download/{*path}", get(handle_download))
        .route("/api/inbox-download/{*path}", get(handle_inbox_download))
        .merge(upload_route)
        .layer(middleware::from_fn(local_only_http_guard))
        .with_state(state)
}

pub async fn serve_web_ui(node: Arc<MeshNode>, web_port: u16) -> Result<()> {
    let bind_addr = SocketAddr::V4(SocketAddrV4::new(Ipv4Addr::UNSPECIFIED, web_port));
    let listener = tokio::net::TcpListener::bind(bind_addr).await?;
    let actual_port = listener.local_addr()?.port();
    let state = WebState {
        node,
        web_port: actual_port,
    };
    let app = build_router(state);
    info!("offline WebUI listening on http://0.0.0.0:{actual_port} (LAN/local-only enforced)");
    axum::serve(
        listener,
        app.into_make_service_with_connect_info::<SocketAddr>(),
    )
    .await?;
    Ok(())
}

/// Hard local-only guard on HTTP layer: refuses any non-local client IP.
async fn local_only_http_guard(
    ConnectInfo(addr): ConnectInfo<SocketAddr>,
    req: Request,
    next: Next,
) -> Response {
    if !is_allowed_local_ip(addr.ip()) {
        warn!("blocked non-local HTTP request from {addr}");
        return (
            StatusCode::FORBIDDEN,
            "LocalMesh only accepts local/LAN connections",
        )
            .into_response();
    }
    next.run(req).await
}

async fn handle_index() -> Html<&'static str> {
    Html(INDEX_HTML)
}

async fn handle_info(State(state): State<WebState>) -> Json<NodeInfoResp> {
    let (pairing_code, pairing_ttl_secs) = state.node.pairing.current_code();
    let quic_port = state
        .node
        .local_addr()
        .map(|a| a.port())
        .unwrap_or(state.node.config.quic_port);

    let mut web_urls: Vec<String> = list_local_lan_ips()
        .into_iter()
        .map(|ip| format!("http://{ip}:{}/", state.web_port))
        .collect();
    if web_urls.is_empty() {
        web_urls.push(format!("http://127.0.0.1:{}/", state.web_port));
    }

    Json(NodeInfoResp {
        device_id: state.node.identity.device_id.clone(),
        short_id: state.node.identity.short_id().to_string(),
        device_name: state.node.identity.device_name.clone(),
        platform: state.node.identity.platform.clone(),
        quic_port,
        web_port: state.web_port,
        parallel_streams: state.node.config.parallel_streams,
        receive_dir: state.node.config.receive_dir.display().to_string(),
        share_dir: state
            .node
            .config
            .share_dir
            .as_ref()
            .map(|p| p.display().to_string()),
        web_urls,
        pairing_code,
        pairing_ttl_secs,
    })
}

async fn handle_qr_svg(
    State(state): State<WebState>,
    Query(query): Query<QrQuery>,
) -> Response {
    let payload = if let Some(ssid) = query.wifi_ssid.filter(|s| !s.trim().is_empty()) {
        let pass = query.wifi_pass.unwrap_or_default();
        let esc_ssid = escape_wifi_qr(&ssid);
        let esc_pass = escape_wifi_qr(&pass);
        if esc_pass.is_empty() {
            format!("WIFI:T:nopass;S:{esc_ssid};;")
        } else {
            format!("WIFI:T:WPA;S:{esc_ssid};P:{esc_pass};;")
        }
    } else {
        let primary_ip = list_local_lan_ips()
            .into_iter()
            .next()
            .unwrap_or(Ipv4Addr::LOCALHOST);
        format!("http://{primary_ip}:{}/", state.web_port)
    };

    match QrCode::new(payload.as_bytes()) {
        Ok(code) => {
            let svg_str = code
                .render::<svg::Color>()
                .min_dimensions(220, 220)
                .quiet_zone(true)
                .build();
            ([(header::CONTENT_TYPE, "image/svg+xml")], svg_str).into_response()
        }
        Err(_) => (StatusCode::INTERNAL_SERVER_ERROR, "QR error").into_response(),
    }
}

fn escape_wifi_qr(raw: &str) -> String {
    raw.replace('\\', r"\\")
        .replace(';', r"\;")
        .replace(',', r"\,")
        .replace(':', r"\:")
}

async fn handle_rotate_code(State(state): State<WebState>) -> Json<serde_json::Value> {
    let code = state.node.pairing.rotate(Duration::from_secs(300));
    Json(serde_json::json!({ "pairing_code": code }))
}

async fn handle_pair_peer(
    State(state): State<WebState>,
    Json(req): Json<PairApiReq>,
) -> Result<Json<serde_json::Value>, (StatusCode, String)> {
    let addr: SocketAddr = req
        .addr
        .trim()
        .parse()
        .map_err(|_| (StatusCode::BAD_REQUEST, "invalid LAN address (expected ip:port)".into()))?;
    let peer = state
        .node
        .pair_with(addr, &req.code)
        .await
        .map_err(|e| (StatusCode::BAD_REQUEST, e.to_string()))?;
    Ok(Json(serde_json::json!({ "paired": peer })))
}

async fn handle_push_or_broadcast(
    State(state): State<WebState>,
    Json(req): Json<PushApiReq>,
) -> Result<Json<serde_json::Value>, (StatusCode, String)> {
    if req.addrs.is_empty() {
        return Err((StatusCode::BAD_REQUEST, "at least one peer address is required".into()));
    }
    let mut parsed = Vec::with_capacity(req.addrs.len());
    for raw in &req.addrs {
        let addr: SocketAddr = raw
            .trim()
            .parse()
            .map_err(|_| (StatusCode::BAD_REQUEST, format!("invalid peer address: {raw}")))?;
        parsed.push(addr);
    }
    let path = PathBuf::from(req.path.trim());
    if !path.exists() {
        return Err((
            StatusCode::BAD_REQUEST,
            format!("local path does not exist: {}", path.display()),
        ));
    }

    let report = state
        .node
        .broadcast_path(&parsed, &path)
        .await
        .map_err(|e| (StatusCode::BAD_REQUEST, e.to_string()))?;
    Ok(Json(serde_json::json!({ "report": report })))
}

async fn handle_peers(State(state): State<WebState>) -> Json<serde_json::Value> {
    Json(serde_json::json!({
        "discovered": state.node.discovered_peers(),
        "trusted": state.node.trusted_peers(),
    }))
}

async fn handle_shared(State(state): State<WebState>) -> Json<serde_json::Value> {
    let entries = match &state.node.config.share_dir {
        Some(dir) => list_shared_dir(dir).unwrap_or_default(),
        None => vec![],
    };
    Json(serde_json::json!({ "entries": entries }))
}

async fn handle_inbox(State(state): State<WebState>) -> Json<serde_json::Value> {
    let entries = list_shared_dir(&state.node.config.receive_dir).unwrap_or_default();
    Json(serde_json::json!({ "entries": entries }))
}

async fn handle_remote_shared(
    State(state): State<WebState>,
    Query(query): Query<RemoteSharedQuery>,
) -> Result<Json<serde_json::Value>, (StatusCode, String)> {
    let addr: SocketAddr = query
        .addr
        .trim()
        .parse()
        .map_err(|_| (StatusCode::BAD_REQUEST, "invalid peer address".into()))?;
    let entries = state
        .node
        .list_remote_shared(addr)
        .await
        .map_err(|e| (StatusCode::BAD_REQUEST, e.to_string()))?;
    Ok(Json(serde_json::json!({ "entries": entries })))
}

async fn handle_pull_remote(
    State(state): State<WebState>,
    Json(req): Json<PullApiReq>,
) -> Result<Json<serde_json::Value>, (StatusCode, String)> {
    let addr: SocketAddr = req
        .addr
        .trim()
        .parse()
        .map_err(|_| (StatusCode::BAD_REQUEST, "invalid peer address".into()))?;
    let summary = state
        .node
        .pull_remote_file(addr, &req.relative_path, &state.node.config.receive_dir)
        .await
        .map_err(|e| (StatusCode::BAD_REQUEST, e.to_string()))?;
    Ok(Json(serde_json::json!({ "summary": summary })))
}

async fn handle_events(State(state): State<WebState>) -> Json<serde_json::Value> {
    Json(serde_json::json!({ "events": state.node.recent_events() }))
}

/// Streams uploaded files directly to disk with no size limit and computes BLAKE3 on the fly.
async fn handle_upload(
    State(state): State<WebState>,
    mut multipart: Multipart,
) -> Result<Json<UploadResp>, (StatusCode, String)> {
    let mut uploaded = Vec::new();
    let receive_dir = &state.node.config.receive_dir;

    while let Some(mut field) = multipart
        .next_field()
        .await
        .map_err(|e| (StatusCode::BAD_REQUEST, format!("multipart error: {e}")))?
    {
        let raw_name = field
            .file_name()
            .map(|s| s.to_string())
            .unwrap_or_else(|| format!("upload-{}.bin", uploaded.len() + 1));
        let clean_rel = sanitize_relative_path(&raw_name)
            .map_err(|e| (StatusCode::BAD_REQUEST, e.to_string()))?;
        let dest_path = receive_dir.join(&clean_rel);

        if let Some(parent) = dest_path.parent() {
            tokio::fs::create_dir_all(parent)
                .await
                .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;
        }

        let tmp_path = dest_path.with_extension("webupload.part");
        let mut out = File::create(&tmp_path)
            .await
            .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;
        let mut hasher = blake3::Hasher::new();
        let mut total_size = 0u64;

        while let Some(chunk) = field
            .chunk()
            .await
            .map_err(|e| (StatusCode::BAD_REQUEST, format!("stream error: {e}")))?
        {
            out.write_all(&chunk)
                .await
                .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;
            hasher.update(&chunk);
            total_size += chunk.len() as u64;
        }
        out.flush()
            .await
            .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;
        drop(out);

        tokio::fs::rename(&tmp_path, &dest_path)
            .await
            .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;

        let rel_str = clean_rel.to_string_lossy().replace('\\', "/");
        state.node.record_event(TransferEvent {
            direction: "web-upload".into(),
            peer_id: "lan-browser".into(),
            relative_path: rel_str.clone(),
            total_size,
            bytes_transferred: total_size,
            skipped_existing: false,
            resumed: false,
            batched: false,
            p2p_relayed_chunks: 0,
            timestamp_ms: now_ms(),
        });

        uploaded.push(UploadedFileInfo {
            relative_path: rel_str,
            size: total_size,
            blake3: hasher.finalize().to_hex().to_string(),
        });
    }

    Ok(Json(UploadResp { files: uploaded }))
}

async fn handle_download(
    State(state): State<WebState>,
    AxumPath(raw_path): AxumPath<String>,
) -> Result<Response, (StatusCode, String)> {
    let share_dir = state
        .node
        .config
        .share_dir
        .as_ref()
        .ok_or_else(|| (StatusCode::NOT_FOUND, "no shared directory configured".into()))?;
    stream_file_from_root(share_dir, &raw_path).await
}

async fn handle_inbox_download(
    State(state): State<WebState>,
    AxumPath(raw_path): AxumPath<String>,
) -> Result<Response, (StatusCode, String)> {
    stream_file_from_root(&state.node.config.receive_dir, &raw_path).await
}

async fn stream_file_from_root(root: &Path, raw_path: &str) -> Result<Response, (StatusCode, String)> {
    let clean_rel = sanitize_relative_path(raw_path)
        .map_err(|e| (StatusCode::BAD_REQUEST, e.to_string()))?;
    let target = root.join(&clean_rel);
    if !target.is_file() {
        return Err((StatusCode::NOT_FOUND, "file not found".into()));
    }

    let file = File::open(&target)
        .await
        .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))?;
    let filename = target
        .file_name()
        .map(|s| s.to_string_lossy().to_string())
        .unwrap_or_else(|| "download.bin".into());

    let stream = ReaderStream::new(file);
    let body = Body::from_stream(stream);
    let disp = format!("attachment; filename=\"{}\"", filename.replace('"', "_"));

    Response::builder()
        .status(StatusCode::OK)
        .header(header::CONTENT_TYPE, "application/octet-stream")
        .header(header::CONTENT_DISPOSITION, disp)
        .body(body)
        .map_err(|e| (StatusCode::INTERNAL_SERVER_ERROR, e.to_string()))
}
