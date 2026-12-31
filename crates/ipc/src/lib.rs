use neojet_core::{CreateTaskReq, RequestHeaders};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::io::{Read, Write};
use std::net::{Ipv4Addr, SocketAddr, SocketAddrV4, TcpStream};
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;
use thiserror::Error;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio::sync::mpsc::UnboundedSender;

pub const DEFAULT_IPC_PORT: u16 = 19888;
pub const NATIVE_HOST_NAME: &str = "com.neojet.downloader";
/// 由 manifest.json 中固定 RSA-2048 公钥计算出的恒定扩展 ID
pub const PINNED_CHROME_EXT_ID: &str = "jjpahpnikbcahmehpijabfeihnojakoe";
/// 兼容未刷新 key 前基于项目路径计算的本地扩展 ID
pub const FALLBACK_PATH_EXT_ID: &str = "iknbiahbpfplnlgapnknlopgcjhlpfge";

const REQUIRED_CLIENT_HEADER: &str = "x-neojet-client";
const MAX_HEADER_BYTES: usize = 32 * 1024;
const MAX_BODY_BYTES: usize = 256 * 1024;

#[derive(Debug, Error)]
pub enum IpcError {
    #[error("IPC 端口绑定失败: {0}")]
    Io(#[from] std::io::Error),

    #[error("无效的下载链接: {0}")]
    InvalidUrl(String),
}

fn default_true() -> bool {
    true
}

/// 由桌面端全局设置统一维护、同步给浏览器扩展的接管策略
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BrowserTakeoverSettings {
    #[serde(default = "default_true")]
    pub enabled: bool,
    #[serde(default)]
    pub auto_start: bool,
    #[serde(default)]
    pub min_size_mb: u32,
    #[serde(default)]
    pub blacklist: Vec<String>,
}

impl Default for BrowserTakeoverSettings {
    fn default() -> Self {
        Self {
            enabled: true,
            auto_start: false,
            min_size_mb: 0,
            blacklist: Vec::new(),
        }
    }
}

pub fn resolve_app_data_dir() -> std::path::PathBuf {
    std::env::var_os("NEOJET_DATA_DIR")
        .map(std::path::PathBuf::from)
        .unwrap_or_else(|| {
            dirs::data_dir()
                .unwrap_or_else(|| std::path::PathBuf::from("."))
                .join("Neojet")
        })
}

pub fn save_browser_takeover_settings_file(
    app_data_dir: &std::path::Path,
    settings: &BrowserTakeoverSettings,
) {
    let _ = std::fs::create_dir_all(app_data_dir);
    let path = app_data_dir.join("browser_settings.json");
    if let Ok(bytes) = serde_json::to_vec_pretty(settings) {
        let _ = std::fs::write(path, bytes);
    }
}

pub fn load_browser_takeover_settings_file() -> BrowserTakeoverSettings {
    let path = resolve_app_data_dir().join("browser_settings.json");
    std::fs::read(path)
        .ok()
        .and_then(|bytes| serde_json::from_slice::<BrowserTakeoverSettings>(&bytes).ok())
        .unwrap_or_default()
}

/// 浏览器扩展或外部 CLI 投递给本地客户端的完整下载任务载荷（携带 Cookie / Referer / UA / 多镜像源）
#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct BrowserTaskPayload {
    pub url: String,
    #[serde(default)]
    pub file_name: Option<String>,
    #[serde(default)]
    pub referer: Option<String>,
    #[serde(default)]
    pub cookie: Option<String>,
    #[serde(default)]
    pub user_agent: Option<String>,
    #[serde(default)]
    pub auto_start: bool,
    #[serde(default)]
    pub mirror_urls: Vec<String>,
    #[serde(default)]
    pub ytdlp_extract: bool,
}

impl BrowserTaskPayload {
    pub fn into_create_task_req(self) -> CreateTaskReq {
        let mut req = CreateTaskReq::new(self.url);
        req.file_name = self.file_name.filter(|s| !s.trim().is_empty());
        req.max_threads = None;
        req.mirror_urls = self.mirror_urls;
        req.headers = RequestHeaders {
            user_agent: self.user_agent.filter(|s| !s.trim().is_empty()),
            referer: self.referer.filter(|s| !s.trim().is_empty()),
            cookie: self.cookie.filter(|s| !s.trim().is_empty()),
            ..Default::default()
        };
        req
    }
}

/// 校验传入的目标是否为合法的 HTTP/HTTPS/FTP/FTPS 链接、Magnet 磁力链接、eD2k 电驴链接或本地 `.torrent` 种子路径
pub fn is_supported_task_target(raw: &str) -> bool {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return false;
    }
    let lower = trimmed.to_ascii_lowercase();
    if lower.starts_with("magnet:?") {
        return true;
    }
    if lower.starts_with("ed2k://") {
        return neojet_core::ed2k_driver::ParsedEd2kLink::parse(trimmed).is_ok();
    }
    if lower.starts_with("http://")
        || lower.starts_with("https://")
        || lower.starts_with("ftp://")
        || lower.starts_with("ftps://")
    {
        return url::Url::parse(trimmed).is_ok();
    }
    if lower.ends_with(".torrent")
        || (trimmed.len() == 40 && trimmed.bytes().all(|b| b.is_ascii_hexdigit()))
    {
        return true;
    }
    false
}

/// IPC 服务推送给 GPUI 桌面界面的事件
#[derive(Debug, Clone)]
pub enum IpcUiEvent {
    FocusMainWindow,
    OpenSettings,
    BrowserTaskReceived(BrowserTaskPayload),
}

/// 供浏览器扩展 Popup 实时读取的轻量客户端状态共享原子块
pub struct IpcRuntimeMetrics {
    pub active_tasks: AtomicUsize,
    pub global_speed_bps: AtomicU64,
    pub browser_enabled: AtomicBool,
    pub browser_auto_start: AtomicBool,
    pub browser_min_size_mb: AtomicU32,
    pub browser_blacklist: std::sync::RwLock<Vec<String>>,
}

impl Default for IpcRuntimeMetrics {
    fn default() -> Self {
        Self {
            active_tasks: AtomicUsize::new(0),
            global_speed_bps: AtomicU64::new(0),
            browser_enabled: AtomicBool::new(true),
            browser_auto_start: AtomicBool::new(false),
            browser_min_size_mb: AtomicU32::new(0),
            browser_blacklist: std::sync::RwLock::new(Vec::new()),
        }
    }
}

impl IpcRuntimeMetrics {
    pub fn new() -> Arc<Self> {
        Arc::new(Self::default())
    }

    pub fn update(&self, active_tasks: usize, global_speed_bps: u64) {
        self.active_tasks.store(active_tasks, Ordering::Relaxed);
        self.global_speed_bps
            .store(global_speed_bps, Ordering::Relaxed);
    }

    pub fn update_browser_settings(&self, s: BrowserTakeoverSettings) {
        self.browser_enabled.store(s.enabled, Ordering::Relaxed);
        self.browser_auto_start
            .store(s.auto_start, Ordering::Relaxed);
        self.browser_min_size_mb
            .store(s.min_size_mb, Ordering::Relaxed);
        if let Ok(mut guard) = self.browser_blacklist.write() {
            *guard = s.blacklist;
        }
    }

    pub fn browser_settings(&self) -> BrowserTakeoverSettings {
        let blacklist = self
            .browser_blacklist
            .read()
            .map(|g| g.clone())
            .unwrap_or_default();
        BrowserTakeoverSettings {
            enabled: self.browser_enabled.load(Ordering::Relaxed),
            auto_start: self.browser_auto_start.load(Ordering::Relaxed),
            min_size_mb: self.browser_min_size_mb.load(Ordering::Relaxed),
            blacklist,
        }
    }
}

#[derive(Debug, Serialize, Deserialize)]
pub struct StatusResponse {
    pub status: String,
    pub app: String,
    pub version: String,
    pub active_tasks: usize,
    pub global_speed_bps: u64,
    #[serde(default)]
    pub browser_settings: BrowserTakeoverSettings,
}

pub struct IpcServerHandle {
    pub local_addr: SocketAddr,
}

/// 在当前 Tokio 运行时启动本地 `127.0.0.1:<port>` HTTP RPC 服务器
pub async fn spawn_ipc_server(
    port: u16,
    ui_tx: UnboundedSender<IpcUiEvent>,
    metrics: Arc<IpcRuntimeMetrics>,
) -> Result<IpcServerHandle, IpcError> {
    let bind_addr = SocketAddr::V4(SocketAddrV4::new(Ipv4Addr::LOCALHOST, port));
    let listener = TcpListener::bind(bind_addr).await?;
    let local_addr = listener.local_addr()?;

    tracing::info!("Neojet 本地浏览器接管 IPC 服务已监听: http://{local_addr}");

    tokio::spawn(async move {
        while let Ok((mut stream, _peer)) = listener.accept().await {
            let tx = ui_tx.clone();
            let m = Arc::clone(&metrics);
            tokio::spawn(async move {
                let _ = tokio::time::timeout(
                    Duration::from_secs(10),
                    handle_http_connection(&mut stream, tx, m),
                )
                .await;
            });
        }
    });

    Ok(IpcServerHandle { local_addr })
}

/// 启动前单实例探测：若已有 Neojet 实例正在运行，自动唤醒它（或把命令行 URL / 种子移交给它）并返回 `true`
pub fn try_notify_existing_instance(port: u16, cli_url: Option<&str>) -> bool {
    if let Some(u) = cli_url.filter(|s| is_supported_task_target(s)) {
        let payload = BrowserTaskPayload {
            url: u.to_string(),
            auto_start: false,
            ..Default::default()
        };
        post_ipc_task_sync(port, &payload)
    } else {
        post_ipc_focus_sync(port)
    }
}

/// 同步查询本地客户端在线状态（供 Native Messaging Host 快速探活）
pub fn query_ipc_status_sync(port: u16) -> Option<StatusResponse> {
    let raw = send_sync_http_request(port, "GET", "/api/v1/status", "")?;
    let (_, body) = raw.split_once("\r\n\r\n")?;
    serde_json::from_str::<StatusResponse>(body).ok()
}

/// 同步请求唤醒已运行的本地客户端主窗口
pub fn post_ipc_focus_sync(port: u16) -> bool {
    send_sync_http_request(port, "POST", "/api/v1/focus", "{}").is_some()
}

/// 同步请求已运行的本地客户端打开全局设置页面（浏览器接管分区）
pub fn post_ipc_open_settings_sync(port: u16) -> bool {
    send_sync_http_request(port, "POST", "/api/v1/open-settings", "{}").is_some()
}

/// 同步向已运行的本地客户端投递完整浏览器下载任务（携带 Cookie / Referer / UA）
pub fn post_ipc_task_sync(port: u16, payload: &BrowserTaskPayload) -> bool {
    let Ok(body) = serde_json::to_string(payload) else {
        return false;
    };
    send_sync_http_request(port, "POST", "/api/v1/tasks", &body).is_some()
}

fn send_sync_http_request(port: u16, method: &str, path: &str, body: &str) -> Option<String> {
    let addr = SocketAddr::V4(SocketAddrV4::new(Ipv4Addr::LOCALHOST, port));
    let mut stream = TcpStream::connect_timeout(&addr, Duration::from_millis(350)).ok()?;
    let _ = stream.set_nodelay(true);
    let _ = stream.set_read_timeout(Some(Duration::from_millis(2000)));
    let _ = stream.set_write_timeout(Some(Duration::from_millis(2000)));

    let req = format!(
        "{method} {path} HTTP/1.1\r\n\
         Host: 127.0.0.1:{port}\r\n\
         Content-Type: application/json\r\n\
         X-Neojet-Client: native-messaging-host\r\n\
         Content-Length: {}\r\n\
         Connection: close\r\n\r\n\
         {body}",
        body.len()
    );

    stream.write_all(req.as_bytes()).ok()?;
    let _ = stream.flush();

    let mut resp_bytes = Vec::with_capacity(512);
    let mut chunk = [0u8; 512];
    loop {
        match stream.read(&mut chunk) {
            Ok(0) => break,
            Ok(n) => {
                resp_bytes.extend_from_slice(&chunk[..n]);
                // 若已收到完整的 HTTP 200 响应头与 JSON 右括号，即使对端尚未完成 FIN 也可提前确认成功
                if find_subsequence(&resp_bytes, b"\r\n\r\n").is_some() && resp_bytes.ends_with(b"}") {
                    break;
                }
            }
            Err(_) if !resp_bytes.is_empty() => break,
            Err(_) => return None,
        }
    }

    let text = String::from_utf8_lossy(&resp_bytes).into_owned();
    if text.starts_with("HTTP/1.1 200") || text.starts_with("HTTP/1.0 200") {
        Some(text)
    } else {
        None
    }
}

/// 为当前 `neojet-nmh.exe` 生成 Native Messaging 清单并写入当前用户 Chrome / Edge 注册表（无需管理员权限）
pub fn register_native_messaging_host_for_current_exe(
    extra_ext_id: Option<&str>,
) -> std::io::Result<std::path::PathBuf> {
    let exe_path = std::env::current_exe()?;
    register_native_messaging_host_at(&exe_path, extra_ext_id)
}

/// 由主程序 `neojet-app.exe` 启动时调用：自动查找同目录下的 `neojet-nmh.exe` 并幂等写入注册表
pub fn register_native_messaging_host_for_sibling() -> std::io::Result<std::path::PathBuf> {
    let self_exe = std::env::current_exe()?;
    let dir = self_exe.parent().ok_or_else(|| {
        std::io::Error::new(std::io::ErrorKind::NotFound, "无法解析主程序所在目录")
    })?;
    let nmh_name = if cfg!(windows) {
        "neojet-nmh.exe"
    } else {
        "neojet-nmh"
    };
    let nmh_path = dir.join(nmh_name);
    if !nmh_path.exists() {
        return Err(std::io::Error::new(
            std::io::ErrorKind::NotFound,
            format!("未找到同目录 Native Host: {}", nmh_path.display()),
        ));
    }
    register_native_messaging_host_at(&nmh_path, None)
}

pub fn register_native_messaging_host_at(
    nmh_exe_path: &std::path::Path,
    extra_ext_id: Option<&str>,
) -> std::io::Result<std::path::PathBuf> {
    let app_data_dir = dirs::data_dir()
        .unwrap_or_else(|| std::path::PathBuf::from("."))
        .join("Neojet");
    std::fs::create_dir_all(&app_data_dir)?;

    let mut origins = vec![
        format!("chrome-extension://{PINNED_CHROME_EXT_ID}/"),
        format!("chrome-extension://{FALLBACK_PATH_EXT_ID}/"),
    ];
    if let Some(ext) = extra_ext_id.map(str::trim).filter(|s| !s.is_empty()) {
        let formatted = format!("chrome-extension://{}/", ext.trim_matches('/'));
        if !origins.contains(&formatted) {
            origins.push(formatted);
        }
    }

    let clean_exe_str = nmh_exe_path
        .to_string_lossy()
        .trim_start_matches(r"\\?\")
        .to_string();

    let manifest_json = serde_json::json!({
        "name": NATIVE_HOST_NAME,
        "description": "Neojet Native Messaging Host",
        "path": clean_exe_str,
        "type": "stdio",
        "allowed_origins": origins,
    });

    let manifest_path = app_data_dir.join(format!("{NATIVE_HOST_NAME}.json"));
    std::fs::write(
        &manifest_path,
        serde_json::to_vec_pretty(&manifest_json).unwrap_or_default(),
    )?;

    #[cfg(windows)]
    {
        let manifest_str = manifest_path
            .to_string_lossy()
            .trim_start_matches(r"\\?\")
            .to_string();
        let reg_targets = [
            format!(r"Software\Google\Chrome\NativeMessagingHosts\{NATIVE_HOST_NAME}"),
            format!(r"Software\Microsoft\Edge\NativeMessagingHosts\{NATIVE_HOST_NAME}"),
            format!(r"Software\BraveSoftware\Brave-Browser\NativeMessagingHosts\{NATIVE_HOST_NAME}"),
            format!(r"Software\Chromium\NativeMessagingHosts\{NATIVE_HOST_NAME}"),
        ];
        for subkey in reg_targets {
            if let Ok(key) = windows_registry::CURRENT_USER.create(&subkey) {
                let _ = key.set_string("", &manifest_str);
            }
        }
    }

    Ok(manifest_path)
}

struct ParsedHttpRequest {
    method: String,
    path: String,
    headers: HashMap<String, String>,
    body: Vec<u8>,
}

async fn handle_http_connection(
    stream: &mut tokio::net::TcpStream,
    ui_tx: UnboundedSender<IpcUiEvent>,
    metrics: Arc<IpcRuntimeMetrics>,
) -> std::io::Result<()> {
    let Some(req) = read_http_request(stream).await? else {
        return Ok(());
    };

    let origin = req.headers.get("origin").map(String::as_str);
    // 防御普通恶意网页跨域探测或 CSRF：若携带了网页 http(s) Origin 直接 403 拒绝，仅允许浏览器扩展 Origin 或本地进程
    if let Some(orig) = origin {
        if !is_allowed_extension_origin(orig) {
            return write_json_response(
                stream,
                403,
                None,
                r#"{"error":"forbidden_web_origin"}"#,
            )
            .await;
        }
    }

    // 处理浏览器扩展 OPTIONS 预检（支持 Chrome Private Network Access）
    if req.method == "OPTIONS" {
        return write_options_preflight(stream, origin).await;
    }

    match (req.method.as_str(), req.path.as_str()) {
        ("GET", "/api/v1/status") | ("GET", "/api/v1/ping") => {
            let resp = StatusResponse {
                status: "ok".into(),
                app: "Neojet".into(),
                version: env!("CARGO_PKG_VERSION").into(),
                active_tasks: metrics.active_tasks.load(Ordering::Relaxed),
                global_speed_bps: metrics.global_speed_bps.load(Ordering::Relaxed),
                browser_settings: metrics.browser_settings(),
            };
            let json = serde_json::to_string(&resp).unwrap_or_else(|_| r#"{"status":"ok"}"#.into());
            write_json_response(stream, 200, origin, &json).await
        }
        ("POST", "/api/v1/focus") => {
            if !has_valid_client_header(&req.headers) {
                return write_json_response(
                    stream,
                    403,
                    origin,
                    r#"{"error":"missing_client_header"}"#,
                )
                .await;
            }
            let _ = ui_tx.send(IpcUiEvent::FocusMainWindow);
            write_json_response(stream, 200, origin, r#"{"ok":true}"#).await
        }
        ("POST", "/api/v1/open-settings") => {
            if !has_valid_client_header(&req.headers) {
                return write_json_response(
                    stream,
                    403,
                    origin,
                    r#"{"error":"missing_client_header"}"#,
                )
                .await;
            }
            let _ = ui_tx.send(IpcUiEvent::OpenSettings);
            write_json_response(stream, 200, origin, r#"{"ok":true}"#).await
        }
        ("POST", "/api/v1/tasks") => {
            if !has_valid_client_header(&req.headers) {
                return write_json_response(
                    stream,
                    403,
                    origin,
                    r#"{"error":"missing_client_header"}"#,
                )
                .await;
            }

            let payload: BrowserTaskPayload = match serde_json::from_slice(&req.body) {
                Ok(p) => p,
                Err(e) => {
                    let msg = serde_json::json!({ "error": format!("invalid_json: {e}") });
                    return write_json_response(stream, 400, origin, &msg.to_string()).await;
                }
            };

            let trimmed_url = payload.url.trim();
            if !is_supported_task_target(trimmed_url) {
                return write_json_response(
                    stream,
                    400,
                    origin,
                    r#"{"error":"invalid_target_url"}"#,
                )
                .await;
            }

            let _ = ui_tx.send(IpcUiEvent::BrowserTaskReceived(payload));
            write_json_response(stream, 200, origin, r#"{"ok":true,"accepted":true}"#).await
        }
        _ => write_json_response(stream, 404, origin, r#"{"error":"not_found"}"#).await,
    }
}

fn is_allowed_extension_origin(origin: &str) -> bool {
    // 明确拦截一切普通 http/https 网页发起的跨域请求（防 CSRF），允许扩展 Origin 或 Service Worker null Origin
    let lower = origin.trim().to_ascii_lowercase();
    !lower.starts_with("http://") && !lower.starts_with("https://")
}

fn has_valid_client_header(headers: &HashMap<String, String>) -> bool {
    headers
        .get(REQUIRED_CLIENT_HEADER)
        .is_some_and(|v| !v.trim().is_empty())
}

async fn read_http_request(
    stream: &mut tokio::net::TcpStream,
) -> std::io::Result<Option<ParsedHttpRequest>> {
    let mut buf = Vec::with_capacity(4096);
    let mut temp = [0u8; 4096];

    let header_end = loop {
        let n = stream.read(&mut temp).await?;
        if n == 0 {
            if buf.is_empty() {
                return Ok(None);
            }
            return Err(std::io::Error::new(
                std::io::ErrorKind::UnexpectedEof,
                "HTTP 请求头未完整结束",
            ));
        }
        buf.extend_from_slice(&temp[..n]);
        if let Some(pos) = find_subsequence(&buf, b"\r\n\r\n") {
            break pos;
        }
        if buf.len() > MAX_HEADER_BYTES {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "HTTP 请求头超出大小上限",
            ));
        }
    };

    let header_text = String::from_utf8_lossy(&buf[..header_end]);
    let mut lines = header_text.split("\r\n");
    let Some(request_line) = lines.next() else {
        return Ok(None);
    };

    let mut parts = request_line.split_whitespace();
    let method = parts.next().unwrap_or("").to_ascii_uppercase();
    let raw_target = parts.next().unwrap_or("/");
    let path = raw_target
        .split_once('?')
        .map(|(p, _)| p)
        .unwrap_or(raw_target)
        .to_string();

    let mut headers = HashMap::new();
    for line in lines {
        if let Some((k, v)) = line.split_once(':') {
            headers.insert(k.trim().to_ascii_lowercase(), v.trim().to_string());
        }
    }

    let content_length = headers
        .get("content-length")
        .and_then(|v| v.parse::<usize>().ok())
        .unwrap_or(0);

    if content_length > MAX_BODY_BYTES {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            "HTTP 请求体超出大小上限",
        ));
    }

    let body_start = header_end + 4;
    let already_read_body = buf.len().saturating_sub(body_start);
    let mut body = Vec::with_capacity(content_length);
    if already_read_body > 0 {
        let take_len = already_read_body.min(content_length);
        body.extend_from_slice(&buf[body_start..body_start + take_len]);
    }

    while body.len() < content_length {
        let remaining = content_length - body.len();
        let read_cap = remaining.min(temp.len());
        let n = stream.read(&mut temp[..read_cap]).await?;
        if n == 0 {
            return Err(std::io::Error::new(
                std::io::ErrorKind::UnexpectedEof,
                "HTTP 请求体提前断开",
            ));
        }
        body.extend_from_slice(&temp[..n]);
    }

    Ok(Some(ParsedHttpRequest {
        method,
        path,
        headers,
        body,
    }))
}

fn find_subsequence(haystack: &[u8], needle: &[u8]) -> Option<usize> {
    haystack
        .windows(needle.len())
        .position(|window| window == needle)
}

async fn write_options_preflight(
    stream: &mut tokio::net::TcpStream,
    origin: Option<&str>,
) -> std::io::Result<()> {
    let allow_origin = origin.unwrap_or("*");
    let resp = format!(
        "HTTP/1.1 204 No Content\r\n\
         Access-Control-Allow-Origin: {allow_origin}\r\n\
         Access-Control-Allow-Methods: GET, POST, OPTIONS\r\n\
         Access-Control-Allow-Headers: Content-Type, X-Neojet-Client\r\n\
         Access-Control-Allow-Private-Network: true\r\n\
         Access-Control-Max-Age: 86400\r\n\
         Content-Length: 0\r\n\
         Connection: close\r\n\r\n"
    );
    stream.write_all(resp.as_bytes()).await?;
    stream.flush().await
}

async fn write_json_response(
    stream: &mut tokio::net::TcpStream,
    status_code: u16,
    origin: Option<&str>,
    json_body: &str,
) -> std::io::Result<()> {
    let reason = match status_code {
        200 => "OK",
        400 => "Bad Request",
        403 => "Forbidden",
        404 => "Not Found",
        _ => "Internal Server Error",
    };
    let allow_origin = origin.unwrap_or("*");
    let bytes = json_body.as_bytes();
    let header = format!(
        "HTTP/1.1 {status_code} {reason}\r\n\
         Content-Type: application/json; charset=utf-8\r\n\
         Access-Control-Allow-Origin: {allow_origin}\r\n\
         Access-Control-Allow-Private-Network: true\r\n\
         Content-Length: {}\r\n\
         Connection: close\r\n\r\n",
        bytes.len()
    );
    stream.write_all(header.as_bytes()).await?;
    stream.write_all(bytes).await?;
    stream.flush().await?;
    let _ = stream.shutdown().await;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpStream as TokioTcpStream;
    use tokio::sync::mpsc;

    async fn send_raw_http(addr: SocketAddr, raw_req: &str) -> String {
        let mut s = TokioTcpStream::connect(addr).await.expect("connect ipc");
        s.write_all(raw_req.as_bytes()).await.expect("write req");
        let mut resp = String::new();
        s.read_to_string(&mut resp).await.expect("read resp");
        resp
    }

    #[tokio::test]
    async fn test_extension_task_dispatch_and_csrf_protection() {
        let (tx, mut rx) = mpsc::unbounded_channel();
        let metrics = IpcRuntimeMetrics::new();
        metrics.update(2, 10_485_760);
        metrics.update_browser_settings(BrowserTakeoverSettings {
            enabled: true,
            auto_start: true,
            min_size_mb: 15,
            blacklist: vec!["example.com".into(), "*.internal.local".into()],
        });

        let srv = spawn_ipc_server(0, tx, metrics).await.expect("bind ipc");
        let port = srv.local_addr.port();

        // 1. 验证浏览器扩展查询在线状态、实时速度与同步的浏览器接管设置
        let status_req = format!(
            "GET /api/v1/status HTTP/1.1\r\n\
             Host: 127.0.0.1:{port}\r\n\
             Origin: chrome-extension://abcdefghijklmnop\r\n\
             Connection: close\r\n\r\n"
        );
        let status_resp = send_raw_http(srv.local_addr, &status_req).await;
        assert!(status_resp.starts_with("HTTP/1.1 200 OK"));
        assert!(status_resp.contains(r#""active_tasks":2"#));
        assert!(status_resp.contains(r#""auto_start":true"#));
        assert!(status_resp.contains(r#""min_size_mb":15"#));
        assert!(status_resp.contains(r#""blacklist":["example.com","*.internal.local"]"#));

        // 2. 验证恶意普通网页跨域请求被 403 拦截（防 CSRF）
        let csrf_body = r#"{"url":"https://evil.example.com/malware.exe"}"#;
        let csrf_req = format!(
            "POST /api/v1/tasks HTTP/1.1\r\n\
             Host: 127.0.0.1:{port}\r\n\
             Origin: https://evil.example.com\r\n\
             Content-Type: application/json\r\n\
             X-Neojet-Client: browser-extension\r\n\
             Content-Length: {}\r\n\
             Connection: close\r\n\r\n\
             {csrf_body}",
            csrf_body.len()
        );
        let csrf_resp = send_raw_http(srv.local_addr, &csrf_req).await;
        assert!(csrf_resp.starts_with("HTTP/1.1 403 Forbidden"));
        assert!(rx.try_recv().is_err(), "恶意网页请求不得触发任何客户端事件");

        // 3. 验证合法浏览器扩展投递携带 Cookie + Referer 的下载任务
        let ext_body = serde_json::json!({
            "url": "https://private.example.com/files/release_v1.zip",
            "file_name": "release_v1.zip",
            "referer": "https://private.example.com/dashboard",
            "cookie": "SID=token_12345; theme=dark",
            "user_agent": "Mozilla/5.0 Chrome/135.0",
            "auto_start": true
        })
        .to_string();

        let ext_req = format!(
            "POST /api/v1/tasks HTTP/1.1\r\n\
             Host: 127.0.0.1:{port}\r\n\
             Origin: chrome-extension://abcdefghijklmnop\r\n\
             Content-Type: application/json\r\n\
             X-Neojet-Client: browser-extension\r\n\
             Content-Length: {}\r\n\
             Connection: close\r\n\r\n\
             {ext_body}",
            ext_body.len()
        );
        let ext_resp = send_raw_http(srv.local_addr, &ext_req).await;
        assert!(ext_resp.starts_with("HTTP/1.1 200 OK"));

        match rx.recv().await.expect("receive ipc event") {
            IpcUiEvent::BrowserTaskReceived(p) => {
                assert_eq!(p.url, "https://private.example.com/files/release_v1.zip");
                assert_eq!(p.referer.as_deref(), Some("https://private.example.com/dashboard"));
                assert_eq!(p.cookie.as_deref(), Some("SID=token_12345; theme=dark"));
                assert!(p.auto_start);
            }
            other => panic!("unexpected event: {other:?}"),
        }

        // 4. 验证多开单实例唤醒与命令行 URL 移交
        let notified = tokio::task::spawn_blocking(move || {
            try_notify_existing_instance(port, Some("https://mirror.example.com/linux.iso"))
        })
        .await
        .unwrap();
        assert!(notified);

        match rx.recv().await.expect("receive cli handoff") {
            IpcUiEvent::BrowserTaskReceived(p) => {
                assert_eq!(p.url, "https://mirror.example.com/linux.iso");
            }
            other => panic!("unexpected event: {other:?}"),
        }

        // 5. 验证 yt-dlp 网页视频解析载荷透传
        let yt_body = serde_json::json!({
            "url": "https://www.bilibili.com/video/BV1test",
            "file_name": "测试视频",
            "referer": "https://www.bilibili.com/video/BV1test",
            "cookie": "SESSDATA=xyz",
            "ytdlp_extract": true
        })
        .to_string();
        let yt_req = format!(
            "POST /api/v1/tasks HTTP/1.1\r\n\
             Host: 127.0.0.1:{port}\r\n\
             Origin: chrome-extension://abcdefghijklmnop\r\n\
             Content-Type: application/json\r\n\
             X-Neojet-Client: browser-extension\r\n\
             Content-Length: {}\r\n\
             Connection: close\r\n\r\n\
             {yt_body}",
            yt_body.len()
        );
        let yt_resp = send_raw_http(srv.local_addr, &yt_req).await;
        assert!(yt_resp.starts_with("HTTP/1.1 200 OK"));
        match rx.recv().await.expect("receive ytdlp payload") {
            IpcUiEvent::BrowserTaskReceived(p) => {
                assert!(p.ytdlp_extract);
                assert_eq!(p.cookie.as_deref(), Some("SESSDATA=xyz"));
            }
            other => panic!("unexpected event: {other:?}"),
        }

        // 6. 验证打开客户端全局设置接口
        let open_settings_ok =
            tokio::task::spawn_blocking(move || post_ipc_open_settings_sync(port))
                .await
                .unwrap();
        assert!(open_settings_ok);
        match rx.recv().await.expect("receive open settings event") {
            IpcUiEvent::OpenSettings => {}
            other => panic!("unexpected event: {other:?}"),
        }
    }
}
