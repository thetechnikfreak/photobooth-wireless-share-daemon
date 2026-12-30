// Long-lived wireless share HTTP daemon for PhotoboothProject/photobooth.
//
// Bridges `rqs_lib` (Google Quick Share, including BLE off-network Wi-Fi Direct)
// and optional `owly` CLI (Apple AirDrop) to a local HTTP/JSON API on
// `127.0.0.1:8788` (proxied by `/var/www/html/api/wirelessShare.php`) plus a
// lightweight standalone test UI at `http://<pi>:8788/`.
//
// Standalone build:
//   cargo build --release   (produces target/release/photobooth-share)
//
// Environment variables:
//   RQS_DEVICE_NAME   Name shown on phones (default: "Photobooth")
//   BIND_ADDR         HTTP listen address (default: "127.0.0.1:8788")
//   PHOTOS_DIR        Full-size photobooth images (default: "/var/www/html/data/images")
//   THUMBS_DIR        Photobooth thumbnails (default: "/var/www/html/data/thumbs")
//   ALLOWED_PHOTO_ROOTS  Colon-separated roots that per-request `source_path`
//                     values may point into (default: "/var/www")
//   PREFER            "ble" (default, off-network first) or "auto" (BLE + LAN mDNS)

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use log::{debug, error, info};
use rqs_lib::channel::{ChannelMessage, Message, TransferAction};
use rqs_lib::{DeviceType, EndpointInfo, OutboundPayload, RQS, SendInfo, TransferState, Visibility};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::process::{Child, Command};
use tokio::sync::{Mutex as AsyncMutex, RwLock, broadcast, mpsc};
use tracing_subscriber::EnvFilter;

const ENDPOINT_TTL: Duration = Duration::from_secs(25);
const DISCOVERY_IDLE_TIMEOUT: Duration = Duration::from_secs(60);
const TRANSFER_TIMEOUT: Duration = Duration::from_secs(180);
const MAX_HTTP_HEADER_BYTES: usize = 16 * 1024;
const MAX_HTTP_BODY_BYTES: usize = 64 * 1024;

#[derive(Clone, Debug)]
struct DiscoveredEndpoint {
    info: EndpointInfo,
    last_seen: Instant,
}

#[derive(Clone, Debug)]
struct AirDropDevice {
    id: String,
    name: String,
    addr: String,
}

#[derive(Clone, Debug, Default)]
struct AirDropState {
    available: bool,
    scanning: bool,
    message: String,
    devices: Vec<AirDropDevice>,
    last_scan_epoch: u64,
}

/// Must match rqs_lib's BLE_SEND_MAX_BYTES (hdl/outbound.rs): pure-BLE
/// payloads larger than this are refused up front and surface as Cancelled.
const BLE_OVERSIZE_LIMIT: u64 = 1_048_576;

#[derive(Clone, Debug)]
struct TransferStatus {
    generation: u64,
    active: bool,
    protocol: String,
    status: String, // "idle" | "connecting" | "waiting_accept" | "sending" | "finished" | "rejected" | "cancelled" | "error"
    file: String,
    target_id: String,
    target_name: String,
    pin: Option<String>,
    ack_bytes: u64,
    total_bytes: u64,
    error: Option<String>,
    started_at: Instant,
    ble_oversized: bool,
}

impl Default for TransferStatus {
    fn default() -> Self {
        Self {
            generation: 0,
            active: false,
            protocol: String::new(),
            status: "idle".to_string(),
            file: String::new(),
            target_id: String::new(),
            target_name: String::new(),
            pin: None,
            ack_bytes: 0,
            total_bytes: 0,
            error: None,
            started_at: Instant::now(),
            ble_oversized: false,
        }
    }
}

struct DiscoveryControl {
    running: bool,
    prefer_ble: bool,
    last_poll: Instant,
}

struct AppState {
    device_name: RwLock<String>,
    wifi_iface: Option<String>,
    photos_dir: PathBuf,
    thumbs_dir: PathBuf,
    allowed_roots: Vec<PathBuf>,
    rqs: std::sync::Mutex<Option<RQS>>,
    sender_file: mpsc::Sender<SendInfo>,
    message_sender: broadcast::Sender<ChannelMessage>,
    dch_sender: broadcast::Sender<EndpointInfo>,
    endpoints: RwLock<HashMap<String, DiscoveredEndpoint>>,
    discovery: AsyncMutex<DiscoveryControl>,
    transfer: AsyncMutex<TransferStatus>,
    airdrop: AsyncMutex<AirDropState>,
    owly_radio_child: AsyncMutex<Option<Child>>,
    owly_send_child: AsyncMutex<Option<Child>>,
}

#[tokio::main]
async fn main() -> Result<(), anyhow::Error> {
    tracing_subscriber::fmt()
        .with_writer(std::io::stderr)
        .with_env_filter(if std::env::var("RUST_LOG").is_ok() {
            EnvFilter::builder().from_env_lossy()
        } else {
            EnvFilter::builder().parse_lossy(
                "info,rqs_lib=debug,photobooth_share=info,mdns_sd=off,polling=error,neli=error,bluez_async=error,btleplug=error",
            )
        })
        .init();

    let device_name = std::env::var("RQS_DEVICE_NAME").unwrap_or_else(|_| "Photobooth".to_string());
    let bind_addr = std::env::var("BIND_ADDR").unwrap_or_else(|_| "127.0.0.1:8788".to_string());
    let photos_dir = PathBuf::from(
        std::env::var("PHOTOS_DIR").unwrap_or_else(|_| "/var/www/html/data/images".to_string()),
    );
    let thumbs_dir = PathBuf::from(
        std::env::var("THUMBS_DIR").unwrap_or_else(|_| "/var/www/html/data/thumbs".to_string()),
    );
    // Roots that per-request `source_path` values may point into, so one
    // daemon can serve photos from any photobooth installation.
    let mut allowed_roots: Vec<PathBuf> = std::env::var("ALLOWED_PHOTO_ROOTS")
        .unwrap_or_else(|_| "/var/www".to_string())
        .split(':')
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(PathBuf::from)
        .filter_map(|p| p.canonicalize().ok())
        .collect();
    if allowed_roots.is_empty() {
        allowed_roots.push(PathBuf::from("/var/www"));
    }
    let prefer_env = std::env::var("PREFER").unwrap_or_else(|_| "ble".to_string());
    let prefer_ble = !matches!(prefer_env.to_ascii_lowercase().as_str(), "auto" | "wifi");
    let wifi_iface = std::env::var("RQS_WIFI_IFACE")
        .ok()
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty());

    info!(
        "Starting photobooth_share: device_name={:?}, bind={}, photos_dir={}, prefer_ble={}, wifi_iface={:?}, allowed_roots={:?}",
        device_name,
        bind_addr,
        photos_dir.display(),
        prefer_ble,
        wifi_iface,
        allowed_roots
    );

    let mut rqs = RQS::new(Visibility::Visible, None, None, Some(device_name.clone()));
    let (sender_file, _ble_rx) = rqs.run().await?;
    let message_sender = rqs.message_sender.clone();
    let (dch_sender, mut dch_rx) = broadcast::channel::<EndpointInfo>(64);

    let state = Arc::new(AppState {
        device_name: RwLock::new(device_name),
        wifi_iface,
        photos_dir,
        thumbs_dir,
        allowed_roots,
        rqs: std::sync::Mutex::new(Some(rqs)),
        sender_file,
        message_sender: message_sender.clone(),
        dch_sender,
        endpoints: RwLock::new(HashMap::new()),
        discovery: AsyncMutex::new(DiscoveryControl {
            running: false,
            prefer_ble,
            last_poll: Instant::now(),
        }),
        transfer: AsyncMutex::new(TransferStatus::default()),
        airdrop: AsyncMutex::new(AirDropState::default()),
        owly_radio_child: AsyncMutex::new(None),
        owly_send_child: AsyncMutex::new(None),
    });

    // Background discovery endpoint collector.
    {
        let st = Arc::clone(&state);
        tokio::spawn(async move {
            loop {
                match dch_rx.recv().await {
                    Ok(ei) => {
                        if ei.present == Some(false) {
                            st.endpoints.write().await.remove(&ei.id);
                            continue;
                        }
                        let is_ble = ei.ble_addr.is_some();
                        if !is_ble && (ei.ip.is_none() || ei.port.is_none()) {
                            continue;
                        }
                        let key = ei.id.clone();
                        st.endpoints.write().await.insert(
                            key,
                            DiscoveredEndpoint {
                                info: ei,
                                last_seen: Instant::now(),
                            },
                        );
                    }
                    Err(broadcast::error::RecvError::Lagged(skipped)) => {
                        debug!("Discovery channel lagged by {skipped} messages");
                    }
                    Err(broadcast::error::RecvError::Closed) => break,
                }
            }
        });
    }

    // Background Quick Share transfer state tracker.
    {
        let st = Arc::clone(&state);
        let mut msg_rx = message_sender.subscribe();
        tokio::spawn(async move {
            loop {
                match msg_rx.recv().await {
                    Ok(cm) => handle_rqs_channel_message(&st, cm).await,
                    Err(broadcast::error::RecvError::Lagged(skipped)) => {
                        debug!("Message channel lagged by {skipped} messages");
                    }
                    Err(broadcast::error::RecvError::Closed) => break,
                }
            }
        });
    }

    // Watchdog: stop BLE/mDNS discovery if UI stopped polling for 60s, and expire stuck transfers.
    {
        let st = Arc::clone(&state);
        tokio::spawn(async move {
            let mut ticker = tokio::time::interval(Duration::from_secs(10));
            loop {
                ticker.tick().await;
                let transfer_active = {
                    let mut tr = st.transfer.lock().await;
                    if tr.active && tr.started_at.elapsed() > TRANSFER_TIMEOUT {
                        tr.active = false;
                        tr.status = "error".to_string();
                        tr.error = Some("Transfer timed out".to_string());
                    }
                    tr.active
                };

                let should_stop = {
                    let disc = st.discovery.lock().await;
                    disc.running && !transfer_active && disc.last_poll.elapsed() > DISCOVERY_IDLE_TIMEOUT
                };
                if should_stop {
                    info!("Stopping idle discovery after {:?} without UI polls", DISCOVERY_IDLE_TIMEOUT);
                    stop_quickshare_discovery(&st).await;
                }
            }
        });
    }

    let listener = TcpListener::bind(&bind_addr).await?;
    info!("HTTP API listening on http://{bind_addr}");

    tokio::select! {
        res = accept_loop(listener, Arc::clone(&state)) => {
            if let Err(e) = res {
                error!("HTTP accept loop error: {e}");
            }
        }
        _ = shutdown_signal() => {
            info!("Shutdown signal received, stopping services...");
        }
    }

    cleanup_on_exit(&state).await;
    std::process::exit(0);
}

async fn accept_loop(listener: TcpListener, state: Arc<AppState>) -> Result<(), anyhow::Error> {
    loop {
        let (stream, peer) = listener.accept().await?;
        let st = Arc::clone(&state);
        tokio::spawn(async move {
            if let Err(e) = handle_connection(stream, st).await {
                debug!("HTTP connection error from {peer}: {e}");
            }
        });
    }
}

async fn handle_connection(mut stream: TcpStream, state: Arc<AppState>) -> Result<(), anyhow::Error> {
    let mut buf = Vec::with_capacity(2048);
    let header_end = loop {
        if let Some(pos) = find_double_crlf(&buf) {
            break pos;
        }
        if buf.len() >= MAX_HTTP_HEADER_BYTES {
            return write_json(&mut stream, 431, "Header Too Large", r#"{"ok":false,"error":"Headers too large"}"#).await;
        }
        let mut chunk = [0u8; 2048];
        let n = tokio::time::timeout(Duration::from_secs(10), stream.read(&mut chunk)).await??;
        if n == 0 {
            return Ok(());
        }
        buf.extend_from_slice(&chunk[..n]);
    };

    let header_str = String::from_utf8_lossy(&buf[..header_end]);
    let mut lines = header_str.split("\r\n");
    let request_line = lines.next().unwrap_or("");
    let mut parts = request_line.split_whitespace();
    let method = parts.next().unwrap_or("");
    let raw_target = parts.next().unwrap_or("/");

    let mut content_length: usize = 0;
    for line in lines {
        if let Some((k, v)) = line.split_once(':') {
            if k.trim().eq_ignore_ascii_case("content-length") {
                content_length = v.trim().parse::<usize>().unwrap_or(0);
            }
        }
    }

    if content_length > MAX_HTTP_BODY_BYTES {
        return write_json(&mut stream, 413, "Payload Too Large", r#"{"ok":false,"error":"Body too large"}"#).await;
    }

    let body_start = header_end + 4;
    let mut body = Vec::with_capacity(content_length);
    if buf.len() > body_start {
        let already = buf.len() - body_start;
        let take = already.min(content_length);
        body.extend_from_slice(&buf[body_start..body_start + take]);
    }
    while body.len() < content_length {
        let mut chunk = [0u8; 4096];
        let need = (content_length - body.len()).min(chunk.len());
        let n = tokio::time::timeout(Duration::from_secs(10), stream.read(&mut chunk[..need])).await??;
        if n == 0 {
            break;
        }
        body.extend_from_slice(&chunk[..n]);
    }

    let (path, query) = match raw_target.split_once('?') {
        Some((p, q)) => (p, q),
        None => (raw_target, ""),
    };
    let body_str = String::from_utf8_lossy(&body);

    if method.eq_ignore_ascii_case("OPTIONS") {
        return write_response(
            &mut stream,
            204,
            "No Content",
            "text/plain",
            b"",
        )
        .await;
    }

    route_request(&mut stream, &state, method, path, query, &body_str).await
}

async fn route_request(
    stream: &mut TcpStream,
    state: &Arc<AppState>,
    method: &str,
    path: &str,
    query: &str,
    body: &str,
) -> Result<(), anyhow::Error> {
    if method.eq_ignore_ascii_case("POST") {
        info!("HTTP {method} {path}");
    }
    match (method, path) {
        ("GET", "/") => {
            write_response(stream, 200, "OK", "text/html; charset=utf-8", STANDALONE_HTML.as_bytes()).await
        }
        ("GET", "/api/health") => {
            let dev_name = state.device_name.read().await.clone();
            let json = format!(
                r#"{{"ok":true,"device_name":"{}"}}"#,
                json_escape(&dev_name)
            );
            write_json(stream, 200, "OK", &json).await
        }
        ("GET", "/api/state") => {
            {
                let mut disc = state.discovery.lock().await;
                disc.last_poll = Instant::now();
            }
            let json = build_state_json(state).await;
            write_json(stream, 200, "OK", &json).await
        }
        ("GET", "/api/photos") => {
            let json = build_photos_json(&state.photos_dir);
            write_json(stream, 200, "OK", &json).await
        }
        ("GET", p) if p.starts_with("/photos/") => {
            let raw_name = &p["/photos/".len()..];
            let name = percent_decode(raw_name);
            serve_photo(stream, state, &name, query.contains("thumb=1")).await
        }
        ("POST", "/api/discovery/start") => {
            let name_changed = apply_runtime_settings(state, body).await;
            let force = json_get_bool(body, "force").unwrap_or(false)
                || query.contains("force=1")
                || name_changed;
            match start_quickshare_discovery(state, force).await {
                Ok(()) => write_json(stream, 200, "OK", r#"{"ok":true}"#).await,
                Err(e) => {
                    let err = format!(r#"{{"ok":false,"error":"{}"}}"#, json_escape(&e.to_string()));
                    write_json(stream, 500, "Internal Server Error", &err).await
                }
            }
        }
        ("POST", "/api/discovery/stop") => {
            let transfer_active = state.transfer.lock().await.active;
            if !transfer_active {
                stop_quickshare_discovery(state).await;
            }
            write_json(stream, 200, "OK", r#"{"ok":true}"#).await
        }
        ("POST", "/api/mode") => {
            if let Some(pref) = json_get_bool(body, "prefer_ble") {
                state.discovery.lock().await.prefer_ble = pref;
            } else if let Some(mode) = json_get_str(body, "mode") {
                state.discovery.lock().await.prefer_ble = mode != "auto";
            }
            let pref = state.discovery.lock().await.prefer_ble;
            let resp = format!(r#"{{"ok":true,"prefer_ble":{pref}}}"#);
            write_json(stream, 200, "OK", &resp).await
        }
        ("POST", "/api/send") => handle_quickshare_send(stream, state, body).await,
        ("POST", "/api/cancel") => handle_cancel(stream, state).await,
        ("POST", "/api/transfer/clear") => {
            let mut tr = state.transfer.lock().await;
            if !tr.active {
                let g = tr.generation;
                *tr = TransferStatus {
                    generation: g,
                    ..Default::default()
                };
            }
            write_json(stream, 200, "OK", r#"{"ok":true}"#).await
        }
        ("POST", "/api/airdrop/scan") => handle_airdrop_scan(stream, state, body).await,
        ("POST", "/api/airdrop/send") => handle_airdrop_send(stream, state, body).await,
        _ => write_json(stream, 404, "Not Found", r#"{"ok":false,"error":"Not found"}"#).await,
    }
}

async fn apply_runtime_settings(state: &Arc<AppState>, body: &str) -> bool {
    if body.trim().is_empty() {
        return false;
    }

    let mut name_changed = false;
    if let Some(raw_name) = json_get_str(body, "device_name") {
        let trimmed = raw_name.trim().to_string();
        if !trimmed.is_empty() {
            let updated = {
                let mut current = state.device_name.write().await;
                if *current != trimmed {
                    info!(
                        "Updating wireless device_name from {:?} to {:?}",
                        *current, trimmed
                    );
                    *current = trimmed.clone();
                    true
                } else {
                    false
                }
            };
            if updated {
                name_changed = true;
                if let Ok(mut guard) = state.rqs.lock() {
                    if let Some(rqs) = guard.as_mut() {
                        let _ = rqs.set_device_name(trimmed);
                    }
                }
            }
        }
    }

    if let Some(pref) = json_get_bool(body, "prefer_ble") {
        state.discovery.lock().await.prefer_ble = pref;
    }

    name_changed
}

async fn start_quickshare_discovery(state: &Arc<AppState>, force: bool) -> Result<(), anyhow::Error> {
    {
        let mut tr = state.transfer.lock().await;
        if !tr.active {
            let g = tr.generation;
            *tr = TransferStatus {
                generation: g,
                ..Default::default()
            };
        }
    }

    let was_running = {
        let mut disc = state.discovery.lock().await;
        disc.last_poll = Instant::now();
        disc.running
    };

    if was_running && !force {
        return Ok(());
    }

    release_owly_radio(state).await;

    if was_running {
        stop_quickshare_discovery(state).await;
        // Brief pause avoids BlueZ 0xFE2C advert unregister/register races.
        tokio::time::sleep(Duration::from_millis(180)).await;
    }

    state.endpoints.write().await.clear();

    let res = {
        let mut guard = state.rqs.lock().unwrap();
        match guard.as_mut() {
            Some(rqs) => rqs.discovery(state.dch_sender.clone()),
            None => Err(anyhow::anyhow!("RQS service is stopped")),
        }
    };
    res?;

    {
        let mut disc = state.discovery.lock().await;
        disc.running = true;
        disc.last_poll = Instant::now();
    }
    info!("Quick Share discovery started");
    Ok(())
}

async fn stop_quickshare_discovery(state: &Arc<AppState>) {
    let was_running = {
        let mut disc = state.discovery.lock().await;
        let prev = disc.running;
        disc.running = false;
        prev
    };
    if was_running {
        let mut guard = state.rqs.lock().unwrap();
        if let Some(rqs) = guard.as_mut() {
            rqs.stop_discovery();
        }
        info!("Quick Share discovery stopped");
    }
}

async fn handle_quickshare_send(
    stream: &mut TcpStream,
    state: &Arc<AppState>,
    body: &str,
) -> Result<(), anyhow::Error> {
    let Some(file) = json_get_str(body, "file") else {
        return write_json(stream, 400, "Bad Request", r#"{"ok":false,"error":"Missing file"}"#).await;
    };
    let Some(endpoint_id) = json_get_str(body, "endpoint_id") else {
        return write_json(stream, 400, "Bad Request", r#"{"ok":false,"error":"Missing endpoint_id"}"#).await;
    };

    let use_ble_cache = json_get_bool(body, "use_ble_cache").unwrap_or(false);
    let cache_dir = std::env::temp_dir().join("photobooth-ws-cache");
    let source_path = json_get_str(body, "source_path");
    let cached = if use_ble_cache {
        resolve_safe_photo(&cache_dir, &file)
    } else {
        None
    };
    let resolved = cached
        .or_else(|| source_path.and_then(|sp| resolve_source_path(&sp, &state.allowed_roots)))
        .or_else(|| resolve_safe_photo(&state.photos_dir, &file));
    let Some(photo_path) = resolved else {
        return write_json(stream, 404, "Not Found", r#"{"ok":false,"error":"Photo not found"}"#).await;
    };

    let endpoint = {
        let eps = state.endpoints.read().await;
        eps.get(&endpoint_id).map(|e| e.info.clone())
    };
    let Some(ei) = endpoint else {
        return write_json(
            stream,
            404,
            "Not Found",
            r#"{"ok":false,"error":"Device disappeared. Tap Rescan and open Quick Share on your phone again."}"#,
        )
        .await;
    };

    let is_ble = ei.ble_addr.is_some();
    let target_name = ei.name.clone().unwrap_or_else(|| ei.id.clone());
    let si = SendInfo {
        id: ei.id.clone(),
        name: target_name.clone(),
        addr: if is_ble {
            String::new()
        } else {
            format!(
                "{}:{}",
                ei.ip.clone().unwrap_or_default(),
                ei.port.clone().unwrap_or_default()
            )
        },
        ob: OutboundPayload::Files(vec![photo_path.to_string_lossy().into_owned()]),
        ble: is_ble,
    };

    {
        let mut tr = state.transfer.lock().await;
        if tr.active {
            return write_json(
                stream,
                409,
                "Conflict",
                r#"{"ok":false,"error":"Another transfer is already in progress"}"#,
            )
            .await;
        }
        let file_total = std::fs::metadata(&photo_path).map(|m| m.len()).unwrap_or(0);
        let next_gen = tr.generation.wrapping_add(1);
        *tr = TransferStatus {
            generation: next_gen,
            active: true,
            protocol: "quickshare".to_string(),
            status: "connecting".to_string(),
            file: file.clone(),
            target_id: ei.id.clone(),
            target_name: target_name.clone(),
            pin: None,
            ack_bytes: 0,
            total_bytes: file_total,
            error: None,
            started_at: Instant::now(),
            ble_oversized: is_ble && file_total > BLE_OVERSIZE_LIMIT,
        };
    }

    if is_ble {
        release_owly_radio(state).await;
    }

    info!("Sending {:?} via Quick Share to {:?} (id={:?}, ble={})", file, target_name, ei.id, is_ble);
    if let Err(e) = state.sender_file.send(si).await {
        let mut tr = state.transfer.lock().await;
        tr.active = false;
        tr.status = "error".to_string();
        tr.error = Some(format!("Failed to queue transfer: {e}"));
        let resp = format!(r#"{{"ok":false,"error":"{}"}}"#, json_escape(&e.to_string()));
        return write_json(stream, 500, "Internal Server Error", &resp).await;
    }

    write_json(stream, 200, "OK", r#"{"ok":true}"#).await
}

async fn handle_rqs_channel_message(state: &AppState, cm: ChannelMessage) {
    let Message::Client(mc) = cm.msg else {
        return;
    };

    let mut tr = state.transfer.lock().await;
    if tr.protocol != "quickshare" || tr.target_id != cm.id {
        return;
    }
    if !tr.active {
        return;
    }

    if let Some(md) = &mc.metadata {
        if let Some(pin) = &md.pin_code {
            tr.pin = Some(pin.clone());
        }
        if md.total_bytes > 0 {
            tr.total_bytes = md.total_bytes;
        }
        if md.ack_bytes > tr.ack_bytes {
            tr.ack_bytes = md.ack_bytes;
        }
    }

    if let Some(st) = mc.state {
        match st {
            TransferState::SendingFiles => {
                tr.status = "sending".to_string();
            }
            TransferState::SentIntroduction | TransferState::WaitingForUserConsent => {
                tr.status = "waiting_accept".to_string();
            }
            TransferState::Finished => {
                if tr.total_bytes > 0 {
                    tr.ack_bytes = tr.total_bytes;
                }
                tr.active = false;
                tr.status = "finished".to_string();
            }
            TransferState::Rejected => {
                tr.active = false;
                tr.status = "rejected".to_string();
                tr.error = Some("Declined on phone".to_string());
            }
            TransferState::Cancelled => {
                if tr.total_bytes > 0 && tr.ack_bytes >= tr.total_bytes {
                    tr.active = false;
                    tr.status = "finished".to_string();
                    tr.error = None;
                } else if tr.ble_oversized && tr.ack_bytes == 0 {
                    // Pure-BLE payload exceeded the size limit and was refused
                    // up front (rqs_lib sends Cancelled + disconnect). Report
                    // as error so the UI's on-demand BLE compression retry
                    // (ble_fallback) can kick in.
                    tr.active = false;
                    tr.status = "error".to_string();
                    tr.error = Some(
                        "File is too large for the Bluetooth link; retrying compressed".to_string(),
                    );
                } else {
                    tr.active = false;
                    tr.status = "cancelled".to_string();
                }
            }
            TransferState::Disconnected => {
                if tr.total_bytes > 0 && tr.ack_bytes >= tr.total_bytes {
                    tr.active = false;
                    tr.status = "finished".to_string();
                    tr.error = None;
                } else {
                    tr.active = false;
                    tr.status = "error".to_string();
                    if tr.error.is_none() {
                        tr.error = Some("Connection closed before transfer finished".to_string());
                    }
                }
            }
            _ => {
                if tr.pin.is_some() {
                    tr.status = "waiting_accept".to_string();
                } else {
                    tr.status = "connecting".to_string();
                }
            }
        }
    }
}

async fn handle_cancel(stream: &mut TcpStream, state: &Arc<AppState>) -> Result<(), anyhow::Error> {
    let (protocol, target_id, was_active) = {
        let mut tr = state.transfer.lock().await;
        let proto = tr.protocol.clone();
        let tid = tr.target_id.clone();
        let act = tr.active;
        if act {
            tr.active = false;
            tr.status = "cancelled".to_string();
            tr.error = None;
        }
        (proto, tid, act)
    };

    if was_active {
        if protocol == "quickshare" && !target_id.is_empty() {
            let _ = state.message_sender.send(ChannelMessage {
                id: target_id,
                msg: Message::Lib {
                    action: TransferAction::TransferCancel,
                },
            });
        } else if protocol == "airdrop" {
            let mut child_guard = state.owly_send_child.lock().await;
            if let Some(child) = child_guard.as_mut() {
                let _ = child.kill().await;
            }
            *child_guard = None;
        }
    }

    write_json(stream, 200, "OK", r#"{"ok":true}"#).await
}

async fn check_owly_doctor() -> Result<Option<String>, String> {
    let output = Command::new("owly")
        .args(["doctor", "--json"])
        .output()
        .await
        .map_err(|e| {
            format!(
                "owly CLI not available ({e}). AirDrop requires a compatible USB Wi-Fi dongle (e.g. TP-Link Archer T3U Nano)."
            )
        })?;

    if output.status.success() {
        return Ok(None);
    }

    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);
    let reason = if let Some(say) = json_get_str(&stdout, "say") {
        say
    } else if !stderr.trim().is_empty() {
        stderr.trim().to_string()
    } else {
        "AirDrop radio hardware is not ready (run `owly doctor` on the Pi).".to_string()
    };
    Ok(Some(reason))
}

async fn set_nm_managed(iface: &str, managed: bool) {
    let val = if managed { "yes" } else { "no" };
    let ok = match Command::new("nmcli")
        .args(["dev", "set", iface, "managed", val])
        .output()
        .await
    {
        Ok(out) => out.status.success(),
        Err(_) => false,
    };

    if !ok {
        let _ = Command::new("sudo")
            .args(["-n", "nmcli", "dev", "set", iface, "managed", val])
            .output()
            .await;
    }

    if managed {
        for _ in 0..15 {
            if let Ok(out) = Command::new("nmcli")
                .args(["-g", "GENERAL.STATE", "device", "show", iface])
                .output()
                .await
            {
                let st = String::from_utf8_lossy(&out.stdout).to_ascii_lowercase();
                if out.status.success() && !st.trim().is_empty() && !st.contains("unmanaged") {
                    break;
                }
            }
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
    }
}

async fn release_owly_radio(state: &Arc<AppState>) {
    let taken = {
        let mut guard = state.owly_radio_child.lock().await;
        guard.take()
    };
    if let Some(mut child) = taken {
        let _ = child.kill().await;
        let _ = child.wait().await;
        info!("Released owly radio lease for Quick Share");
    }

    for _ in 0..15 {
        if !Path::new("/sys/class/net/awdl0").exists() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }

    if let Some(iface) = state.wifi_iface.as_deref() {
        set_nm_managed(iface, true).await;
    }
}

async fn wait_for_awdl0(child: &mut Child, deadline: Instant) -> Result<(), String> {
    loop {
        if let Ok(Some(exit)) = child.try_wait() {
            let mut err_buf = String::new();
            if let Some(mut se) = child.stderr.take() {
                let _ = se.read_to_string(&mut err_buf).await;
            }
            return Err(format!(
                "owly radio up exited ({exit}): {}",
                err_buf.trim()
            ));
        }

        if Path::new("/sys/class/net/awdl0").exists() {
            tokio::time::sleep(Duration::from_millis(300)).await;
            return Ok(());
        }

        if Instant::now() >= deadline {
            return Err("Timed out waiting for awdl0 interface to come up".to_string());
        }

        tokio::time::sleep(Duration::from_millis(250)).await;
    }
}

async fn ensure_owly_radio_up(state: &Arc<AppState>) -> Result<(), String> {
    // Check if owly radio interface exists and is already leased / running.
    if Path::new("/sys/class/net/awdl0").exists() {
        if let Ok(out) = Command::new("owly").args(["radio", "peers"]).output().await {
            if out.status.success() {
                return Ok(());
            }
        }
    }

    // Free Quick Share BLE scanning first so AirDrop BLE wake-up works cleanly.
    stop_quickshare_discovery(state).await;

    if let Some(iface) = state.wifi_iface.as_deref() {
        set_nm_managed(iface, false).await;
    }

    let mut guard = state.owly_radio_child.lock().await;
    if let Some(mut existing) = guard.take() {
        if let Ok(None) = existing.try_wait() {
            match wait_for_awdl0(&mut existing, Instant::now() + Duration::from_secs(8)).await {
                Ok(()) => {
                    *guard = Some(existing);
                    return Ok(());
                }
                Err(err) => {
                    let _ = existing.kill().await;
                    let _ = existing.wait().await;
                    return Err(err);
                }
            }
        }
    }

    let mut child = Command::new("owly")
        .args(["radio", "up", "--for", "120"])
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::piped())
        .spawn()
        .map_err(|e| format!("Failed to start owly radio: {e}"))?;

    match wait_for_awdl0(&mut child, Instant::now() + Duration::from_secs(8)).await {
        Ok(()) => {
            *guard = Some(child);
            Ok(())
        }
        Err(err) => {
            let _ = child.kill().await;
            let _ = child.wait().await;
            *guard = None;
            Err(err)
        }
    }
}

async fn handle_airdrop_scan(
    stream: &mut TcpStream,
    state: &Arc<AppState>,
    body: &str,
) -> Result<(), anyhow::Error> {
    let _ = apply_runtime_settings(state, body).await;

    match check_owly_doctor().await {
        Ok(Some(reason)) => {
            let mut ad = state.airdrop.lock().await;
            ad.available = false;
            ad.scanning = false;
            ad.devices.clear();
            ad.message = reason.clone();
            let resp = format!(
                r#"{{"ok":true,"available":false,"message":"{}","devices":[]}}"#,
                json_escape(&reason)
            );
            return write_json(stream, 200, "OK", &resp).await;
        }
        Err(msg) => {
            let mut ad = state.airdrop.lock().await;
            ad.available = false;
            ad.scanning = false;
            ad.devices.clear();
            ad.message = msg.clone();
            let resp = format!(
                r#"{{"ok":true,"available":false,"message":"{}","devices":[]}}"#,
                json_escape(&msg)
            );
            return write_json(stream, 200, "OK", &resp).await;
        }
        Ok(None) => {}
    }

    if let Err(err) = ensure_owly_radio_up(state).await {
        let mut ad = state.airdrop.lock().await;
        ad.available = false;
        ad.scanning = false;
        ad.message = err.clone();
        let resp = format!(
            r#"{{"ok":true,"available":false,"message":"{}","devices":[]}}"#,
            json_escape(&err)
        );
        return write_json(stream, 200, "OK", &resp).await;
    }

    {
        let mut ad = state.airdrop.lock().await;
        ad.available = true;
        ad.scanning = true;
        ad.message = "Scanning for nearby iPhones...".to_string();
    }

    let device_name = state.device_name.read().await.clone();
    let prefer_ble = state.discovery.lock().await.prefer_ble;
    let mut cmd = Command::new("owly");
    cmd.args(["browse", "--seconds", "6", "--name", device_name.as_str()]);
    if !prefer_ble {
        cmd.arg("--no-ble");
    }

    let browse_out = tokio::time::timeout(
        Duration::from_secs(12),
        cmd.output(),
    )
    .await;

    let mut devices = Vec::new();
    let mut msg = String::new();
    match browse_out {
        Ok(Ok(out)) => {
            let text = String::from_utf8_lossy(&out.stdout);
            for line in text.lines() {
                if let Some(dev) = parse_owly_browse_line(line) {
                    devices.push(dev);
                }
            }
            if !out.status.success() && devices.is_empty() {
                let se = String::from_utf8_lossy(&out.stderr);
                if !se.trim().is_empty() {
                    msg = se.trim().to_string();
                }
            }
        }
        Ok(Err(e)) => msg = format!("owly browse failed: {e}"),
        Err(_) => msg = "AirDrop scan timed out".to_string(),
    }

    {
        let mut ad = state.airdrop.lock().await;
        ad.available = true;
        ad.scanning = false;
        ad.devices = devices;
        ad.message = msg;
        ad.last_scan_epoch = epoch_secs();
    }

    let json = build_airdrop_json(&*state.airdrop.lock().await);
    write_json(stream, 200, "OK", &json).await
}

async fn handle_airdrop_send(
    stream: &mut TcpStream,
    state: &Arc<AppState>,
    body: &str,
) -> Result<(), anyhow::Error> {
    let Some(file) = json_get_str(body, "file") else {
        return write_json(stream, 400, "Bad Request", r#"{"ok":false,"error":"Missing file"}"#).await;
    };
    let Some(target) = json_get_str(body, "to") else {
        return write_json(stream, 400, "Bad Request", r#"{"ok":false,"error":"Missing receiver"}"#).await;
    };
    let target_name = json_get_str(body, "name").unwrap_or_else(|| target.clone());

    let source_path = json_get_str(body, "source_path");
    let resolved_airdrop = match source_path {
        Some(sp) => resolve_source_path(&sp, &state.allowed_roots),
        None => resolve_safe_photo(&state.photos_dir, &file),
    };
    let Some(photo_path) = resolved_airdrop else {
        return write_json(stream, 404, "Not Found", r#"{"ok":false,"error":"Photo not found"}"#).await;
    };

    let _ = apply_runtime_settings(state, body).await;

    if let Err(err) = ensure_owly_radio_up(state).await {
        let resp = format!(r#"{{"ok":false,"error":"{}"}}"#, json_escape(&err));
        return write_json(stream, 503, "Service Unavailable", &resp).await;
    }

    let transfer_gen = {
        let mut tr = state.transfer.lock().await;
        if tr.active {
            return write_json(
                stream,
                409,
                "Conflict",
                r#"{"ok":false,"error":"Another transfer is already in progress"}"#,
            )
            .await;
        }
        let next_gen = tr.generation.wrapping_add(1);
        *tr = TransferStatus {
            generation: next_gen,
            active: true,
            protocol: "airdrop".to_string(),
            status: "waiting_accept".to_string(),
            file: file.clone(),
            target_id: target.clone(),
            target_name: target_name.clone(),
            pin: None,
            ack_bytes: 0,
            total_bytes: std::fs::metadata(&photo_path).map(|m| m.len()).unwrap_or(0),
            error: None,
            started_at: Instant::now(),
            ble_oversized: false,
        };
        next_gen
    };

    let device_name = state.device_name.read().await.clone();
    let prefer_ble = state.discovery.lock().await.prefer_ble;
    let photo_str = photo_path.to_string_lossy();
    let mut cmd = Command::new("owly");
    cmd.args([
        "send",
        "--name",
        device_name.as_str(),
        "--to",
        target.as_str(),
    ]);
    if !prefer_ble {
        cmd.arg("--no-ble");
    }
    let child = cmd
        .arg(photo_str.as_ref())
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped())
        .spawn();

    let Ok(child) = child else {
        let mut tr = state.transfer.lock().await;
        if tr.generation == transfer_gen {
            tr.active = false;
            tr.status = "error".to_string();
            tr.error = Some("Failed to launch owly send".to_string());
        }
        return write_json(stream, 500, "Internal Server Error", r#"{"ok":false,"error":"Failed to launch owly send"}"#).await;
    };

    {
        let mut guard = state.owly_send_child.lock().await;
        *guard = Some(child);
    }

    let st = Arc::clone(state);
    tokio::spawn(async move {
        loop {
            tokio::time::sleep(Duration::from_millis(250)).await;
            let done_output = {
                let mut guard = st.owly_send_child.lock().await;
                let Some(ch) = guard.as_mut() else {
                    break;
                };
                match ch.try_wait() {
                    Ok(Some(_)) => guard.take(),
                    Ok(None) => None,
                    Err(_) => guard.take(),
                }
            };
            if let Some(mut finished_child) = done_output {
                let mut stdout_str = String::new();
                let mut stderr_str = String::new();
                if let Some(mut out) = finished_child.stdout.take() {
                    let _ = out.read_to_string(&mut stdout_str).await;
                }
                if let Some(mut err) = finished_child.stderr.take() {
                    let _ = err.read_to_string(&mut stderr_str).await;
                }
                let status = finished_child.wait().await;
                let mut tr = st.transfer.lock().await;
                if tr.generation == transfer_gen && tr.active {
                    tr.active = false;
                    let low = stdout_str.to_ascii_lowercase();
                    if status.as_ref().is_ok_and(|s| s.success()) || low.contains("delivered") {
                        tr.ack_bytes = tr.total_bytes;
                        tr.status = "finished".to_string();
                    } else if low.contains("declined") {
                        tr.status = "rejected".to_string();
                        tr.error = Some("Declined on iPhone".to_string());
                    } else {
                        let reason = if !stdout_str.trim().is_empty() {
                            stdout_str.trim().to_string()
                        } else if !stderr_str.trim().is_empty() {
                            stderr_str.trim().to_string()
                        } else {
                            "AirDrop transfer failed".to_string()
                        };
                        tr.status = "error".to_string();
                        tr.error = Some(reason);
                    }
                }
                break;
            }
        }
    });

    write_json(stream, 200, "OK", r#"{"ok":true}"#).await
}

fn parse_owly_browse_line(line: &str) -> Option<AirDropDevice> {
    // Matches owly browse stdout: `<instance> "<name>" (<addr>)`
    let trimmed = line.trim();
    let q1 = trimmed.find('"')?;
    let instance = trimmed[..q1].trim().to_string();
    let rest = &trimmed[q1 + 1..];
    let q2 = rest.rfind('"')?;
    let raw_name = &rest[..q2];
    let name = raw_name.replace("\\\"", "\"").replace("\\'", "'");
    let addr = rest[q2 + 1..]
        .trim()
        .trim_start_matches('(')
        .trim_end_matches(')')
        .to_string();

    if name.is_empty() && instance.is_empty() {
        return None;
    }
    let id = if instance.is_empty() {
        name.clone()
    } else {
        instance
    };
    Some(AirDropDevice { id, name, addr })
}

async fn build_state_json(state: &AppState) -> String {
    let (discovering, prefer_ble) = {
        let disc = state.discovery.lock().await;
        (disc.running, disc.prefer_ble)
    };

    let mut list: Vec<DiscoveredEndpoint> = {
        let mut map = state.endpoints.write().await;
        map.retain(|_, v| v.last_seen.elapsed() <= ENDPOINT_TTL);
        map.values().cloned().collect()
    };

    list.sort_by(|a, b| {
        let ab = a.info.ble_addr.is_some();
        let bb = b.info.ble_addr.is_some();
        let pref_cmp = if prefer_ble { bb.cmp(&ab) } else { ab.cmp(&bb) };
        pref_cmp.then_with(|| {
            let an = a.info.name.as_deref().unwrap_or("");
            let bn = b.info.name.as_deref().unwrap_or("");
            an.to_lowercase().cmp(&bn.to_lowercase())
        })
    });
    let mut seen_names = std::collections::HashSet::new();
    list.retain(|e| {
        let key = e
            .info
            .name
            .as_deref()
            .filter(|n| !n.is_empty())
            .map(|n| n.to_lowercase())
            .unwrap_or_else(|| e.info.id.clone());
        seen_names.insert(key)
    });
    list.sort_by(|a, b| {
        let an = a.info.name.as_deref().unwrap_or("");
        let bn = b.info.name.as_deref().unwrap_or("");
        an.to_lowercase().cmp(&bn.to_lowercase())
    });

    let mut eps_json = String::from("[");
    for (idx, item) in list.iter().enumerate() {
        if idx > 0 {
            eps_json.push(',');
        }
        let ei = &item.info;
        let is_ble = ei.ble_addr.is_some();
        let dtype = match ei.rtype {
            Some(DeviceType::Phone) => "phone",
            Some(DeviceType::Tablet) => "tablet",
            Some(DeviceType::Laptop) => "laptop",
            _ => "unknown",
        };
        let dname = ei.name.as_deref().unwrap_or("Android Device");
        eps_json.push_str(&format!(
            r#"{{"id":"{}","name":"{}","device_type":"{}","transport":"{}","ble":{}}}"#,
            json_escape(&ei.id),
            json_escape(dname),
            dtype,
            if is_ble { "ble" } else { "wifi" },
            is_ble
        ));
    }
    eps_json.push(']');

    let tr_json = {
        let tr = state.transfer.lock().await;
        let pin_json = match &tr.pin {
            Some(p) => format!(r#""{}""#, json_escape(p)),
            None => "null".to_string(),
        };
        let err_json = match &tr.error {
            Some(e) => format!(r#""{}""#, json_escape(e)),
            None => "null".to_string(),
        };
        format!(
            r#"{{"generation":{},"active":{},"protocol":"{}","status":"{}","file":"{}","target_id":"{}","target_name":"{}","pin":{},"ack_bytes":{},"total_bytes":{},"error":{}}}"#,
            tr.generation,
            tr.active,
            json_escape(&tr.protocol),
            json_escape(&tr.status),
            json_escape(&tr.file),
            json_escape(&tr.target_id),
            json_escape(&tr.target_name),
            pin_json,
            tr.ack_bytes,
            tr.total_bytes,
            err_json
        )
    };

    let ad_json = {
        let ad = state.airdrop.lock().await;
        build_airdrop_json(&ad)
    };

    let dev_name = state.device_name.read().await.clone();

    format!(
        r#"{{"ok":true,"device_name":"{}","discovering":{},"prefer_ble":{},"endpoints":{},"transfer":{},"airdrop":{}}}"#,
        json_escape(&dev_name),
        discovering,
        prefer_ble,
        eps_json,
        tr_json,
        ad_json
    )
}

fn build_airdrop_json(ad: &AirDropState) -> String {
    let mut devs = String::from("[");
    for (idx, d) in ad.devices.iter().enumerate() {
        if idx > 0 {
            devs.push(',');
        }
        devs.push_str(&format!(
            r#"{{"id":"{}","name":"{}","addr":"{}"}}"#,
            json_escape(&d.id),
            json_escape(&d.name),
            json_escape(&d.addr)
        ));
    }
    devs.push(']');
    format!(
        r#"{{"ok":true,"available":{},"scanning":{},"message":"{}","last_scan":{},"devices":{}}}"#,
        ad.available,
        ad.scanning,
        json_escape(&ad.message),
        ad.last_scan_epoch,
        devs
    )
}

fn build_photos_json(photos_dir: &Path) -> String {
    let mut entries: Vec<(SystemTime, String)> = Vec::new();
    if let Ok(rd) = std::fs::read_dir(photos_dir) {
        for ent in rd.flatten() {
            let path = ent.path();
            if !path.is_file() {
                continue;
            }
            let Some(name) = path.file_name().and_then(|s| s.to_str()) else {
                continue;
            };
            let lower = name.to_ascii_lowercase();
            if !(lower.ends_with(".jpg")
                || lower.ends_with(".jpeg")
                || lower.ends_with(".png")
                || lower.ends_with(".webp"))
            {
                continue;
            }
            let mtime = ent
                .metadata()
                .and_then(|m| m.modified())
                .unwrap_or(UNIX_EPOCH);
            entries.push((mtime, name.to_string()));
        }
    }
    entries.sort_by(|a, b| b.0.cmp(&a.0).then_with(|| b.1.cmp(&a.1)));
    entries.truncate(40);

    let mut out = String::from(r#"{"ok":true,"photos":["#);
    for (idx, (_, name)) in entries.iter().enumerate() {
        if idx > 0 {
            out.push(',');
        }
        out.push('"');
        out.push_str(&json_escape(name));
        out.push('"');
    }
    out.push_str("]}");
    out
}

async fn serve_photo(
    stream: &mut TcpStream,
    state: &AppState,
    name: &str,
    prefer_thumb: bool,
) -> Result<(), anyhow::Error> {
    let path = if prefer_thumb {
        resolve_safe_photo(&state.thumbs_dir, name)
            .or_else(|| resolve_safe_photo(&state.photos_dir, name))
    } else {
        resolve_safe_photo(&state.photos_dir, name)
    };

    let Some(path) = path else {
        return write_json(stream, 404, "Not Found", r#"{"ok":false,"error":"Not found"}"#).await;
    };

    let bytes = std::fs::read(&path)?;
    let mime = mime_guess::from_path(&path).first_or_octet_stream();
    write_response(stream, 200, "OK", mime.as_ref(), &bytes).await
}

fn resolve_safe_photo(dir: &Path, filename: &str) -> Option<PathBuf> {
    if filename.is_empty()
        || filename.contains('/')
        || filename.contains('\\')
        || filename.contains("..")
        || !filename
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, '.' | '_' | '-'))
    {
        return None;
    }
    let candidate = dir.join(filename);
    if candidate.is_file() {
        Some(candidate)
    } else {
        None
    }
}

// Resolve an absolute `source_path` supplied by a photobooth instance so a
// single daemon can serve photos from any installation. The path is
// canonicalized (defeating `..` and symlink escapes) and must land inside one
// of the configured allowed roots and be a regular image file.
fn resolve_source_path(source: &str, allowed_roots: &[PathBuf]) -> Option<PathBuf> {
    if source.is_empty() || !source.starts_with('/') {
        return None;
    }
    let candidate = PathBuf::from(source);
    let canonical = candidate.canonicalize().ok()?;
    if !canonical.is_file() {
        return None;
    }
    let is_image = canonical
        .extension()
        .and_then(|e| e.to_str())
        .map(|e| matches!(e.to_ascii_lowercase().as_str(), "jpg" | "jpeg" | "png" | "gif" | "webp" | "bmp"))
        .unwrap_or(false);
    if !is_image {
        return None;
    }
    allowed_roots
        .iter()
        .any(|root| canonical.starts_with(root))
        .then_some(canonical)
}

async fn write_json(
    stream: &mut TcpStream,
    status: u16,
    reason: &str,
    json: &str,
) -> Result<(), anyhow::Error> {
    write_response(stream, status, reason, "application/json; charset=utf-8", json.as_bytes()).await
}

async fn write_response(
    stream: &mut TcpStream,
    status: u16,
    reason: &str,
    content_type: &str,
    body: &[u8],
) -> Result<(), anyhow::Error> {
    let header = format!(
        "HTTP/1.1 {status} {reason}\r\n\
         Content-Type: {content_type}\r\n\
         Content-Length: {}\r\n\
         Cache-Control: no-store\r\n\
         Access-Control-Allow-Origin: *\r\n\
         Access-Control-Allow-Methods: GET, POST, OPTIONS\r\n\
         Access-Control-Allow-Headers: Content-Type\r\n\
         Connection: close\r\n\r\n",
        body.len()
    );
    stream.write_all(header.as_bytes()).await?;
    if !body.is_empty() {
        stream.write_all(body).await?;
    }
    stream.flush().await?;
    Ok(())
}

fn find_double_crlf(buf: &[u8]) -> Option<usize> {
    buf.windows(4).position(|w| w == b"\r\n\r\n")
}

fn json_escape(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for ch in s.chars() {
        match ch {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            c if (c as u32) < 0x20 => {
                use std::fmt::Write as _;
                let _ = write!(out, "\\u{:04x}", c as u32);
            }
            c => out.push(c),
        }
    }
    out
}

fn json_get_str(json: &str, key: &str) -> Option<String> {
    let needle = format!("\"{key}\"");
    let idx = json.find(&needle)?;
    let rest = &json[idx + needle.len()..];
    let colon = rest.find(':')?;
    let after_colon = rest[colon + 1..].trim_start();
    if !after_colon.starts_with('"') {
        return None;
    }
    let mut out = String::new();
    let mut chars = after_colon[1..].chars();
    while let Some(c) = chars.next() {
        if c == '"' {
            return Some(out);
        }
        if c == '\\' {
            match chars.next()? {
                '"' => out.push('"'),
                '\\' => out.push('\\'),
                '/' => out.push('/'),
                'n' => out.push('\n'),
                'r' => out.push('\r'),
                't' => out.push('\t'),
                other => out.push(other),
            }
        } else {
            out.push(c);
        }
    }
    None
}

fn json_get_bool(json: &str, key: &str) -> Option<bool> {
    let needle = format!("\"{key}\"");
    let idx = json.find(&needle)?;
    let rest = &json[idx + needle.len()..];
    let colon = rest.find(':')?;
    let after = rest[colon + 1..].trim_start();
    if after.starts_with("true") {
        Some(true)
    } else if after.starts_with("false") {
        Some(false)
    } else {
        None
    }
}

fn percent_decode(s: &str) -> String {
    let bytes = s.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%' && i + 2 < bytes.len() {
            if let (Some(hi), Some(lo)) = (hex_val(bytes[i + 1]), hex_val(bytes[i + 2])) {
                out.push((hi << 4) | lo);
                i += 3;
                continue;
            }
        }
        out.push(bytes[i]);
        i += 1;
    }
    String::from_utf8_lossy(&out).into_owned()
}

fn hex_val(b: u8) -> Option<u8> {
    match b {
        b'0'..=b'9' => Some(b - b'0'),
        b'a'..=b'f' => Some(b - b'a' + 10),
        b'A'..=b'F' => Some(b - b'A' + 10),
        _ => None,
    }
}

fn epoch_secs() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0)
}

async fn shutdown_signal() {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{SignalKind, signal};
        let mut sigterm = signal(SignalKind::terminate()).expect("sigterm handler");
        tokio::select! {
            _ = tokio::signal::ctrl_c() => {}
            _ = sigterm.recv() => {}
        }
    }
    #[cfg(not(unix))]
    {
        let _ = tokio::signal::ctrl_c().await;
    }
}

async fn cleanup_on_exit(state: &Arc<AppState>) {
    {
        let mut guard = state.owly_send_child.lock().await;
        if let Some(ch) = guard.as_mut() {
            let _ = ch.kill().await;
        }
        *guard = None;
    }
    {
        let mut guard = state.owly_radio_child.lock().await;
        if let Some(ch) = guard.as_mut() {
            let _ = ch.kill().await;
        }
        *guard = None;
    }

    stop_quickshare_discovery(state).await;

    let taken = {
        let mut guard = state.rqs.lock().unwrap();
        guard.take()
    };
    if let Some(mut rqs) = taken {
        let _ = tokio::time::timeout(Duration::from_secs(5), rqs.stop()).await;
    }
}

const STANDALONE_HTML: &str = r#"<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>Photobooth Wireless Share</title>
<style>
  body { margin: 0; font-family: system-ui, sans-serif; background: #11161d; color: #f1f5f9; }
  .wrap { max-width: 780px; margin: 0 auto; padding: 20px; }
  .grid { display: grid; grid-template-columns: repeat(auto-fill, minmax(120px, 1fr)); gap: 10px; margin: 16px 0; }
  .photo { border: 2px solid #2b3441; border-radius: 10px; overflow: hidden; cursor: pointer; background: #1a212b; }
  .photo.sel { border-color: #38bdf8; }
  .photo img { width: 100%; height: 96px; object-fit: cover; display: block; }
  .card { background: #1a212b; border: 1px solid #2b3441; border-radius: 14px; padding: 16px; margin-top: 12px; }
  .btn { background: #0ea5e9; color: #04131d; border: 0; border-radius: 10px; padding: 12px 18px; font-weight: 700; cursor: pointer; font-size: 16px; }
  .dev { display: flex; justify-content: space-between; align-items: center; padding: 14px; border: 1px solid #2b3441; border-radius: 12px; margin-top: 10px; cursor: pointer; }
  .pin { font-size: 48px; letter-spacing: 0.25em; font-weight: 800; color: #38bdf8; text-align: center; margin: 12px 0; }
</style>
</head>
<body>
<div class="wrap">
  <h2>Photobooth Wireless Share (Standalone Test)</h2>
  <p id="status">Loading photos...</p>
  <div id="photos" class="grid"></div>
  <div class="card">
    <button class="btn" onclick="startScan(true)">Scan Quick Share</button>
    <div id="devices"></div>
    <div id="tx"></div>
  </div>
</div>
<script>
let selected = null;
async function loadPhotos() {
  const r = await fetch('/api/photos').then(x => x.json());
  const el = document.getElementById('photos');
  el.innerHTML = '';
  (r.photos || []).slice(0, 12).forEach((p, idx) => {
    if (idx === 0 && !selected) selected = p;
    const d = document.createElement('div');
    d.className = 'photo' + (selected === p ? ' sel' : '');
    d.innerHTML = `<img src="/photos/${encodeURIComponent(p)}?thumb=1" alt="">`;
    d.onclick = () => { selected = p; loadPhotos(); };
    el.appendChild(d);
  });
  document.getElementById('status').textContent = selected ? 'Selected: ' + selected : 'No photos found';
}
async function startScan(force) {
  await fetch('/api/discovery/start', { method: 'POST', body: JSON.stringify({ force: !!force }) });
}
async function sendTo(id) {
  if (!selected) return;
  await fetch('/api/send', { method: 'POST', body: JSON.stringify({ file: selected, endpoint_id: id }) });
}
async function poll() {
  try {
    const s = await fetch('/api/state').then(x => x.json());
    const devs = document.getElementById('devices');
    const tx = document.getElementById('tx');
    if (s.transfer && s.transfer.status !== 'idle') {
      tx.innerHTML = `<h3>${s.transfer.target_name} — ${s.transfer.status}</h3>` +
        (s.transfer.pin ? `<div class="pin">${s.transfer.pin}</div>` : '') +
        (s.transfer.error ? `<p>${s.transfer.error}</p>` : '');
    } else {
      tx.innerHTML = '';
    }
    devs.innerHTML = (s.endpoints || []).map(e =>
      `<div class="dev" onclick="sendTo('${e.id.replace(/'/g, "\\'")}')">
        <span>${e.name} (${e.transport.toUpperCase()})</span><span>Send</span>
      </div>`
    ).join('') || '<p>Open Quick Share → Everyone on your phone...</p>';
  } catch (e) {}
}
loadPhotos();
startScan(false);
setInterval(poll, 600);
</script>
</body>
</html>
"#;
