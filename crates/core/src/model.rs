use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::path::{Path, PathBuf};
use uuid::Uuid;

pub type TaskId = Uuid;
pub type CategoryId = String;

/// 最小可动态切分分片大小：512 KB
pub const MIN_SPLIT_SIZE: u64 = 512 * 1024;
/// 临时未完成文件后缀（致敬经典 FlashGet）
pub const TEMP_FILE_EXT: &str = "fg!";

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
pub enum ProtocolKind {
    #[default]
    Http,
    Ftp,
    BitTorrent,
    Ed2k,
    YtDlp,
}

impl ProtocolKind {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Http => "Http",
            Self::Ftp => "Ftp",
            Self::BitTorrent => "BitTorrent",
            Self::Ed2k => "Ed2k",
            Self::YtDlp => "YtDlp",
        }
    }

    pub fn from_str(s: &str) -> Self {
        match s {
            "Ftp" | "ftp" | "FTPS" | "ftps" => Self::Ftp,
            "BitTorrent" | "bittorrent" | "BT" | "bt" => Self::BitTorrent,
            "Ed2k" | "ed2k" | "ED2K" => Self::Ed2k,
            "YtDlp" | "ytdlp" | "yt-dlp" => Self::YtDlp,
            _ => Self::Http,
        }
    }

    pub fn label(&self) -> &'static str {
        match self {
            Self::Http => "HTTP / HTTPS",
            Self::Ftp => "FTP / FTPS",
            Self::BitTorrent => "BT / Magnet",
            Self::Ed2k => "eD2k 电驴",
            Self::YtDlp => "yt-dlp 流媒体",
        }
    }

    /// 根据输入 URL、磁力链接、eD2k 电驴链接或本地 `.torrent` 种子文件路径自动识别协议引擎
    pub fn detect(raw_target: &str) -> Self {
        let trimmed = raw_target.trim();
        let lower = trimmed.to_ascii_lowercase();

        if lower.starts_with("ed2k://") {
            return Self::Ed2k;
        }
        if lower.starts_with("magnet:") {
            return Self::BitTorrent;
        }
        if lower.starts_with("ftp://") || lower.starts_with("ftps://") {
            return Self::Ftp;
        }
        if lower.starts_with("http://") || lower.starts_with("https://") {
            if let Ok(parsed) = url::Url::parse(trimmed) {
                if parsed.path().to_ascii_lowercase().ends_with(".torrent") {
                    return Self::BitTorrent;
                }
            }
            return Self::Http;
        }
        if lower.ends_with(".torrent")
            || (trimmed.len() == 40 && trimmed.bytes().all(|b| b.is_ascii_hexdigit()))
        {
            return Self::BitTorrent;
        }
        Self::Http
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct YtDlpEnvStatus {
    pub ytdlp_path: Option<PathBuf>,
    pub ytdlp_version: Option<String>,
    pub ffmpeg_path: Option<PathBuf>,
    #[serde(default)]
    pub ffmpeg_version: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct YtDlpQualityOption {
    pub id_label: String,
    pub display_label: String,
    pub format_selector: String,
    pub suggested_ext: String,
    pub estimated_size: Option<u64>,
    pub is_audio_only: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct YtDlpMediaInfo {
    pub webpage_url: String,
    pub title: String,
    pub uploader: Option<String>,
    pub duration_secs: Option<f64>,
    pub is_live: bool,
    pub ffmpeg_available: bool,
    pub options: Vec<YtDlpQualityOption>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum TaskStatus {
    Queued,
    Probing,
    Downloading,
    Paused,
    Verifying,
    Completed,
    Failed,
}

impl TaskStatus {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Queued => "Queued",
            Self::Probing => "Probing",
            Self::Downloading => "Downloading",
            Self::Paused => "Paused",
            Self::Verifying => "Verifying",
            Self::Completed => "Completed",
            Self::Failed => "Failed",
        }
    }

    pub fn from_str(s: &str) -> Self {
        match s {
            "Queued" => Self::Queued,
            "Probing" => Self::Probing,
            "Downloading" => Self::Downloading,
            "Paused" => Self::Paused,
            "Verifying" => Self::Verifying,
            "Completed" => Self::Completed,
            _ => Self::Failed,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct RequestHeaders {
    pub user_agent: Option<String>,
    pub referer: Option<String>,
    pub cookie: Option<String>,
    pub authorization: Option<String>,
    pub extra: HashMap<String, String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum ChecksumAlgo {
    Md5,
    Sha256,
}

impl ChecksumAlgo {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Md5 => "md5",
            Self::Sha256 => "sha256",
        }
    }

    pub fn from_str(s: &str) -> Option<Self> {
        match s.to_ascii_lowercase().as_str() {
            "md5" => Some(Self::Md5),
            "sha256" => Some(Self::Sha256),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BtTorrentFileEntry {
    /// 对应 librqbit metadata.file_infos 的原始索引（用于 AddTorrentOptions::only_files）
    pub index: usize,
    /// 种子内相对路径（统一用 `/` 分隔展示，如 `Season 01/EP01.mkv`）
    pub relative_path: String,
    /// 文件字节大小
    pub size: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct BtTorrentPreview {
    /// 建议的任务名称（即保存子文件夹名）
    pub suggested_name: String,
    /// 40 位十六进制 InfoHash
    pub info_hash: String,
    /// 所有非 padding 有效文件总字节数
    pub total_size: u64,
    /// 所有非 padding 可选文件列表
    pub files: Vec<BtTorrentFileEntry>,
    /// 缓存或本地 `.torrent` 路径
    pub cached_torrent_path: Option<PathBuf>,
    /// BEP-0009 解析期间发现的活跃 Peer (`ip:port`)
    #[serde(default)]
    pub seen_peers: Vec<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DownloadTask {
    pub id: TaskId,
    pub url: String,
    pub final_url: Option<String>,
    pub file_name: String,
    pub save_dir: PathBuf,
    pub category_id: CategoryId,
    pub total_size: Option<u64>,
    pub downloaded_size: u64,
    pub status: TaskStatus,
    pub accept_ranges: bool,
    pub max_threads: u8,
    pub etag: Option<String>,
    pub last_modified: Option<String>,
    pub headers: RequestHeaders,
    pub speed_limit_bps: Option<u64>,
    pub expected_checksum: Option<(ChecksumAlgo, String)>,
    pub error_message: Option<String>,
    pub created_at: i64,
    pub completed_at: Option<i64>,
    #[serde(default)]
    pub protocol: ProtocolKind,
    #[serde(default)]
    pub mirror_urls: Vec<String>,
    #[serde(default)]
    pub bt_info_hash: Option<String>,
    #[serde(default)]
    pub uploaded_size: u64,
    #[serde(default)]
    pub elapsed_ms: u64,
    #[serde(default)]
    pub bt_only_files: Option<Vec<usize>>,
    #[serde(default)]
    pub auto_threads: bool,
}

impl DownloadTask {
    pub fn target_path(&self) -> PathBuf {
        self.save_dir.join(&self.file_name)
    }

    pub fn temp_path(&self) -> PathBuf {
        self.save_dir
            .join(format!("{}.{}", self.file_name, TEMP_FILE_EXT))
    }

    /// 计算已完成任务的平均下载速度 (Bytes/s)：
    /// 优先使用精确累计活跃传输耗时 `elapsed_ms`，对升级前无 `elapsed_ms` 的历史已完成任务回退使用 `completed_at - created_at`。
    pub fn average_speed_bps(&self) -> Option<u64> {
        let bytes = if self.downloaded_size > 0 {
            self.downloaded_size
        } else {
            self.total_size.unwrap_or(0)
        };
        if bytes == 0 {
            return (self.status == TaskStatus::Completed).then_some(0);
        }

        let duration_ms = if self.elapsed_ms > 0 {
            self.elapsed_ms
        } else if let Some(done_at) = self.completed_at {
            let span = done_at.saturating_sub(self.created_at);
            if span <= 0 {
                return None;
            }
            span as u64
        } else {
            return None;
        };

        Some(((bytes as f64 * 1000.0) / (duration_ms as f64)).round() as u64)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum TaskUpdateStatus {
    /// 检测到服务器文件已更新（ETag、服务器时间或文件大小发生变化）
    Updated,
    /// 本地文件与服务器版本一致，无需更新
    UpToDate,
    /// 服务器未返回 ETag / Last-Modified / Content-Length，无法自动比对判断
    Indeterminate,
    /// 当前任务协议不适用静态元数据更新检查（如 BT 磁力链接或 yt-dlp 流媒体任务）
    NotApplicable,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TaskUpdateCheckResult {
    pub status: TaskUpdateStatus,
    pub summary: String,
    pub remote_size: Option<u64>,
    pub remote_last_modified: Option<String>,
    pub remote_etag: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum SegmentStatus {
    Pending,
    Active,
    Completed,
    Error,
}

impl SegmentStatus {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Pending => "Pending",
            Self::Active => "Active",
            Self::Completed => "Completed",
            Self::Error => "Error",
        }
    }

    pub fn from_str(s: &str) -> Self {
        match s {
            "Pending" => Self::Pending,
            "Active" => Self::Active,
            "Completed" => Self::Completed,
            _ => Self::Error,
        }
    }
}

/// 单个下载分片，闭区间 [start_byte, end_byte]
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Segment {
    pub index: u16,
    pub start_byte: u64,
    /// 下一个待写入字节偏移；当分片完成时 current_byte == end_byte + 1
    pub current_byte: u64,
    pub end_byte: u64,
    pub status: SegmentStatus,
}

impl Segment {
    pub fn downloaded(&self) -> u64 {
        self.current_byte.saturating_sub(self.start_byte)
    }

    pub fn remaining(&self) -> u64 {
        if self.current_byte > self.end_byte {
            0
        } else {
            self.end_byte - self.current_byte + 1
        }
    }

    pub fn total(&self) -> u64 {
        if self.end_byte < self.start_byte {
            0
        } else {
            self.end_byte - self.start_byte + 1
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Category {
    pub id: CategoryId,
    pub name: String,
    pub parent_id: Option<CategoryId>,
    pub icon: String,
    pub default_save_dir: PathBuf,
    pub auto_ext_rules: Vec<String>,
    pub sort_order: i32,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
pub enum PostCompleteAction {
    #[default]
    None,
    OpenDownloadFolder,
    ExitApp,
    LockWorkstation,
}

impl PostCompleteAction {
    pub fn label(&self) -> &'static str {
        match self {
            Self::None => "无动作",
            Self::OpenDownloadFolder => "自动打开下载目录",
            Self::ExitApp => "自动退出 Neojet",
            Self::LockWorkstation => "自动锁定电脑屏幕",
        }
    }

    pub fn next(&self) -> Self {
        match self {
            Self::None => Self::OpenDownloadFolder,
            Self::OpenDownloadFolder => Self::ExitApp,
            Self::ExitApp => Self::LockWorkstation,
            Self::LockWorkstation => Self::None,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
pub enum ProxyMode {
    NoProxy,
    #[default]
    System,
    Custom,
}

impl ProxyMode {
    pub fn label(&self) -> &'static str {
        match self {
            Self::NoProxy => "不使用代理",
            Self::System => "系统代理",
            Self::Custom => "自定义代理",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
pub enum CustomProxyScheme {
    #[default]
    Http,
    Https,
    Socks5,
}

impl CustomProxyScheme {
    pub fn label(&self) -> &'static str {
        match self {
            Self::Http => "HTTP",
            Self::Https => "HTTPS",
            Self::Socks5 => "SOCKS5",
        }
    }

    pub fn scheme_prefix(&self) -> &'static str {
        match self {
            Self::Http => "http",
            Self::Https => "https",
            Self::Socks5 => "socks5h",
        }
    }
}

fn default_proxy_host() -> String {
    "127.0.0.1".to_string()
}

fn default_proxy_port() -> u16 {
    7890
}

fn default_proxy_bypass() -> String {
    "localhost, 127.0.0.1, ::1".to_string()
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ProxySettings {
    #[serde(default)]
    pub mode: ProxyMode,
    #[serde(default)]
    pub scheme: CustomProxyScheme,
    #[serde(default = "default_proxy_host")]
    pub host: String,
    #[serde(default = "default_proxy_port")]
    pub port: u16,
    #[serde(default)]
    pub username: String,
    #[serde(default)]
    pub password: String,
    #[serde(default = "default_proxy_bypass")]
    pub bypass_list: String,
}

impl Default for ProxySettings {
    fn default() -> Self {
        Self {
            mode: ProxyMode::System,
            scheme: CustomProxyScheme::Http,
            host: default_proxy_host(),
            port: default_proxy_port(),
            username: String::new(),
            password: String::new(),
            bypass_list: default_proxy_bypass(),
        }
    }
}

impl ProxySettings {
    pub fn no_proxy() -> Self {
        Self {
            mode: ProxyMode::NoProxy,
            ..Self::default()
        }
    }

    /// 解析用户输入的自定义代理地址与端口（兼容纯主机名+端口、`host:port`、`[ipv6]:port` 及完整 URL 粘贴）
    pub fn parse_custom_endpoint(
        default_scheme: CustomProxyScheme,
        raw_host: &str,
        raw_port: &str,
    ) -> Result<(CustomProxyScheme, String, u16), String> {
        let host_trimmed = raw_host.trim();
        let port_trimmed = raw_port.trim();
        if host_trimmed.is_empty() {
            return Err("请输入自定义代理服务器地址".into());
        }

        let parse_port = |s: &str| -> Result<u16, String> {
            let p = s
                .parse::<u16>()
                .map_err(|_| "代理端口必须是 1 ~ 65535 之间的整数".to_string())?;
            if p == 0 {
                return Err("代理端口必须是 1 ~ 65535 之间的整数".into());
            }
            Ok(p)
        };

        if host_trimmed.contains("://") {
            let parsed = url::Url::parse(host_trimmed)
                .map_err(|_| "自定义代理地址格式无效".to_string())?;
            let scheme = match parsed.scheme() {
                "http" => CustomProxyScheme::Http,
                "https" => CustomProxyScheme::Https,
                "socks5" | "socks5h" => CustomProxyScheme::Socks5,
                _ => return Err("不支持的代理协议，仅支持 HTTP / HTTPS / SOCKS5".into()),
            };
            let host = parsed
                .host_str()
                .filter(|h| !h.is_empty())
                .ok_or_else(|| "请输入自定义代理服务器地址".to_string())?
                .to_string();
            let port = match parsed.port() {
                Some(p) if p > 0 => p,
                _ => parse_port(port_trimmed)?,
            };
            return Ok((scheme, host, port));
        }

        // 支持 `[ipv6]:port`
        if let Some(rest) = host_trimmed.strip_prefix('[') {
            if let Some((ipv6_host, after_bracket)) = rest.split_once(']') {
                if ipv6_host.is_empty() {
                    return Err("请输入自定义代理服务器地址".into());
                }
                if let Some(embedded_port) = after_bracket.strip_prefix(':') {
                    if !embedded_port.is_empty() {
                        let p = parse_port(embedded_port)?;
                        if port_trimmed.is_empty() || port_trimmed == embedded_port {
                            return Ok((default_scheme, ipv6_host.to_string(), p));
                        }
                        return Ok((default_scheme, ipv6_host.to_string(), parse_port(port_trimmed)?));
                    }
                }
                return Ok((default_scheme, ipv6_host.to_string(), parse_port(port_trimmed)?));
            }
        }

        // 支持 `host:port`（排除未加方括号的 IPv6 多冒号字面量）
        if let Some((h, embedded_port)) = host_trimmed.split_once(':') {
            if !embedded_port.contains(':') {
                if h.trim().is_empty() || h.contains(char::is_whitespace) || h.contains('/') {
                    return Err("自定义代理服务器地址格式无效".into());
                }
                if port_trimmed.is_empty() || port_trimmed == embedded_port.trim() {
                    return Ok((default_scheme, h.trim().to_string(), parse_port(embedded_port.trim())?));
                }
                return Ok((default_scheme, h.trim().to_string(), parse_port(port_trimmed)?));
            }
        }

        if host_trimmed.contains(char::is_whitespace) || host_trimmed.contains('/') {
            return Err("自定义代理服务器地址格式无效".into());
        }

        Ok((default_scheme, host_trimmed.to_string(), parse_port(port_trimmed)?))
    }

    pub fn custom_endpoint_url(&self) -> Result<String, String> {
        let host = self.host.trim();
        if host.is_empty() {
            return Err("请输入自定义代理服务器地址".into());
        }
        if self.port == 0 {
            return Err("代理端口必须是 1 ~ 65535 之间的整数".into());
        }
        let host_fmt = if host.contains(':') && !host.starts_with('[') {
            format!("[{host}]")
        } else {
            host.to_string()
        };
        let endpoint = format!("{}://{}:{}", self.scheme.scheme_prefix(), host_fmt, self.port);
        url::Url::parse(&endpoint).map_err(|_| format!("自定义代理地址格式无效: {endpoint}"))?;
        Ok(endpoint)
    }

    pub fn normalized_bypass_csv(&self) -> Option<String> {
        let items: Vec<&str> = self
            .bypass_list
            .split(|c: char| c == ',' || c == ';' || c.is_whitespace())
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .collect();
        if items.is_empty() {
            None
        } else {
            Some(items.join(", "))
        }
    }

    /// 仅当自定义模式且协议为 SOCKS5 时返回带认证信息的代理 URL 供 `librqbit` 使用
    pub fn bt_socks5_proxy_url(&self) -> Option<String> {
        if self.mode != ProxyMode::Custom || self.scheme != CustomProxyScheme::Socks5 {
            return None;
        }
        let endpoint = self.custom_endpoint_url().ok()?;
        let mut parsed = url::Url::parse(&endpoint).ok()?;
        if !self.username.trim().is_empty() || !self.password.is_empty() {
            let _ = parsed.set_username(self.username.trim());
            let _ = parsed.set_password(Some(&self.password));
        }
        Some(parsed.to_string())
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
pub enum AppThemeMode {
    #[default]
    Light,
    Dark,
}

impl AppThemeMode {
    pub fn label(&self) -> &'static str {
        match self {
            Self::Light => "经典亮色",
            Self::Dark => "现代暗黑",
        }
    }

    pub fn is_dark(&self) -> bool {
        matches!(self, Self::Dark)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
pub enum CloseWindowAction {
    #[default]
    MinimizeToTray,
    ExitApp,
}

impl CloseWindowAction {
    pub fn label(&self) -> &'static str {
        match self {
            Self::MinimizeToTray => "最小化到托盘",
            Self::ExitApp => "退出程序",
        }
    }
}

fn default_true() -> bool {
    true
}

pub const MAX_EXTRA_BT_TRACKERS: usize = 256;
pub const DEFAULT_DISK_CACHE_MB: u32 = 32;
pub const MIN_DISK_CACHE_MB: u32 = 4;
pub const MAX_DISK_CACHE_MB: u32 = 512;
pub const MAX_TARGET_BANDWIDTH_MBPS: u32 = 10_000;
pub const DEFAULT_ADAPTIVE_MAX_THREADS: u8 = 32;
pub const MIN_ADAPTIVE_MAX_THREADS: u8 = 4;
pub const MAX_ADAPTIVE_MAX_THREADS: u8 = 32;

fn default_disk_cache_mb() -> u32 {
    DEFAULT_DISK_CACHE_MB
}

fn default_adaptive_max_threads() -> u8 {
    DEFAULT_ADAPTIVE_MAX_THREADS
}

/// 内置默认 eD2k 服务器地址（默认直接展示在全局设置文本框中，可自由增删或清空）
pub const DEFAULT_ED2K_SERVERS: &[&str] = &[
    "ed2k://|server|45.82.80.155|5687|/",
    "ed2k://|server|91.208.162.87|4232|/",
    "ed2k://|server|145.239.2.134|4661|/",
    "ed2k://|server|176.123.5.89|4725|/",
];

/// 内置默认 eD2k `server.met` 服务器列表订阅源
pub const DEFAULT_ED2K_SERVER_MET_URLS: &[&str] = &[
    "http://upd.emule-security.org/server.met",
    "https://peerates.net/servers.php",
    "http://www.gruk.org/server.met",
];

/// 内置默认 eMule Kad `nodes.dat` 节点列表订阅源
pub const DEFAULT_ED2K_NODES_DAT_URLS: &[&str] = &[
    "http://upd.emule-security.org/nodes.dat",
    "http://www.nodes-dat.com/dl.php?load=nodes&trace=45992205.4192",
];

pub const MAX_ED2K_MET_SERVERS: usize = 128;
pub const MAX_ED2K_KAD_NODES: usize = 512;

pub fn default_ed2k_servers_text() -> String {
    DEFAULT_ED2K_SERVERS.join("\n")
}

pub fn default_ed2k_server_met_urls_text() -> String {
    DEFAULT_ED2K_SERVER_MET_URLS.join("\n")
}

pub fn default_ed2k_nodes_dat_urls_text() -> String {
    DEFAULT_ED2K_NODES_DAT_URLS.join("\n")
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Ed2kKadNode {
    pub id_hex: String,
    pub ip: String,
    pub udp_port: u16,
    pub tcp_port: u16,
    pub version: u8,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
pub struct Ed2kRuntimeConfig {
    pub servers: Vec<String>,
    pub server_met_urls: Vec<String>,
    pub nodes_dat_urls: Vec<String>,
    pub kad_nodes: Vec<Ed2kKadNode>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, Default)]
pub struct Ed2kSyncReport {
    pub met_servers: Vec<String>,
    pub kad_nodes: Vec<Ed2kKadNode>,
    pub errors: Vec<String>,
}

/// 校验并归一化单条 eD2k 服务器地址（支持 `ed2k://|server|host|port|/`、`server://host:port` 与 `host:port` / `[ipv6]:port`）
pub fn validate_ed2k_server_entry(raw: &str) -> Result<String, String> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err("服务器地址不能为空".into());
    }

    let lower = trimmed.to_ascii_lowercase();
    let (host, port_str) = if lower.starts_with("ed2k://") {
        let body = trimmed[7..].strip_prefix('|').unwrap_or(&trimmed[7..]);
        let parts: Vec<&str> = body.split('|').collect();
        if parts.len() < 3 || !parts[0].eq_ignore_ascii_case("server") {
            return Err("格式应为 ed2k://|server|主机|端口|/".into());
        }
        (parts[1].trim(), parts[2].trim())
    } else {
        let stripped = trimmed
            .strip_prefix("server://")
            .or_else(|| trimmed.strip_prefix("SERVER://"))
            .unwrap_or(trimmed)
            .trim_end_matches('/');
        if let Some(rest) = stripped.strip_prefix('[') {
            let Some((h, after)) = rest.split_once(']') else {
                return Err("IPv6 地址缺少右方括号".into());
            };
            let Some(p) = after.strip_prefix(':') else {
                return Err("缺少端口号，格式应为 [IPv6]:端口".into());
            };
            (h.trim(), p.trim())
        } else {
            let Some((h, p)) = stripped.rsplit_once(':') else {
                return Err("缺少端口号，格式应为 主机:端口 或 ed2k://|server|主机|端口|/".into());
            };
            (h.trim(), p.trim())
        }
    };

    if host.is_empty() || host.contains(char::is_whitespace) || host.contains('/') {
        return Err("主机名或 IP 无效".into());
    }
    let port = port_str
        .parse::<u16>()
        .ok()
        .filter(|&p| p > 0)
        .ok_or_else(|| "端口必须是 1 ~ 65535 之间的整数".to_string())?;

    if host.contains(':') && !host.starts_with('[') {
        Ok(format!("[{host}]:{port}"))
    } else {
        Ok(format!("{host}:{port}"))
    }
}

/// 解析多行 eD2k 服务器地址文本框（严格校验每行并去重返回 `host:port`）
pub fn parse_ed2k_servers_multiline(raw: &str) -> Result<Vec<String>, String> {
    let mut out = Vec::new();
    let mut seen = std::collections::HashSet::new();
    for (idx, line) in raw.lines().enumerate() {
        let trimmed = line.trim();
        if trimmed.is_empty() || trimmed.starts_with('#') {
            continue;
        }
        let endpoint = validate_ed2k_server_entry(trimmed)
            .map_err(|err| format!("第 {} 行 eD2k 服务器地址无效：{err}", idx + 1))?;
        if seen.insert(endpoint.clone()) {
            out.push(endpoint);
        }
    }
    Ok(out)
}

/// 清理多行文本框的空白行与首尾空格，保留注释行与用户原始格式（如 `ed2k://|server|...|/`）
pub fn normalize_multiline_entries(raw: &str) -> String {
    raw.lines()
        .map(str::trim)
        .filter(|l| !l.is_empty())
        .collect::<Vec<_>>()
        .join("\n")
}

/// 校验多行 HTTP/HTTPS URL 列表（用于 `server.met` 与 `nodes.dat` 源配置）
pub fn parse_http_urls_multiline(raw: &str, label: &str) -> Result<Vec<String>, String> {
    let mut out = Vec::new();
    let mut seen = std::collections::HashSet::new();
    for (idx, line) in raw.lines().enumerate() {
        let trimmed = line.trim();
        if trimmed.is_empty() || trimmed.starts_with('#') {
            continue;
        }
        let parsed = url::Url::parse(trimmed)
            .map_err(|_| format!("第 {} 行{label}地址无效：格式错误", idx + 1))?;
        if !matches!(parsed.scheme(), "http" | "https") {
            return Err(format!(
                "第 {} 行{label}地址无效：仅支持 http:// 或 https://",
                idx + 1
            ));
        }
        if parsed.host_str().is_none_or(|h| h.is_empty()) {
            return Err(format!("第 {} 行{label}地址无效：缺少主机名", idx + 1));
        }
        let clean = trimmed.to_string();
        if seen.insert(clean.clone()) {
            out.push(clean);
        }
    }
    Ok(out)
}

/// 解析多行浏览器监听黑名单规则（每行一条：支持域名、子域名通配符、`host:port`、IP 通配及 `host/path`）
pub fn parse_browser_blacklist_multiline(raw: &str) -> Result<Vec<String>, String> {
    let mut out = Vec::new();
    let mut seen = std::collections::HashSet::new();

    for (idx, line) in raw.lines().enumerate() {
        let trimmed = line.trim();
        if trimmed.is_empty() || trimmed.starts_with('#') {
            continue;
        }
        if trimmed.chars().any(char::is_whitespace) {
            return Err(format!(
                "第 {} 行浏览器黑名单规则无效：单行只能配置一条规则，请勿包含空格",
                idx + 1
            ));
        }

        let lower = trimmed.to_ascii_lowercase();
        let without_scheme = if let Some((scheme, rest)) = lower.split_once("://") {
            if !matches!(scheme, "http" | "https" | "ftp" | "ftps") {
                return Err(format!(
                    "第 {} 行浏览器黑名单规则无效：不支持的协议 '{scheme}://'",
                    idx + 1
                ));
            }
            rest
        } else {
            lower.as_str()
        };

        let before_query = without_scheme
            .split(['?', '#'])
            .next()
            .unwrap_or(without_scheme);
        let (host_part, path_part) = match before_query.split_once('/') {
            Some((h, p)) => (h.trim(), format!("/{p}")),
            None => (before_query.trim(), String::new()),
        };

        if host_part.is_empty() {
            return Err(format!(
                "第 {} 行浏览器黑名单规则无效：缺少域名或主机名",
                idx + 1
            ));
        }

        let normalized = if path_part.is_empty() || path_part == "/" {
            host_part.to_string()
        } else {
            format!("{host_part}{path_part}")
        };

        if seen.insert(normalized.clone()) {
            out.push(normalized);
        }
    }

    Ok(out)
}

fn wildcard_glob_match(pattern: &str, text: &str) -> bool {
    let p = pattern.as_bytes();
    let t = text.as_bytes();
    let (mut pi, mut ti) = (0usize, 0usize);
    let (mut star_idx, mut match_idx) = (None, 0usize);

    while ti < t.len() {
        if pi < p.len() && (p[pi] == b'?' || p[pi] == t[ti]) {
            pi += 1;
            ti += 1;
        } else if pi < p.len() && p[pi] == b'*' {
            star_idx = Some(pi);
            match_idx = ti;
            pi += 1;
        } else if let Some(s_idx) = star_idx {
            pi = s_idx + 1;
            match_idx += 1;
            ti = match_idx;
        } else {
            return false;
        }
    }

    while pi < p.len() && p[pi] == b'*' {
        pi += 1;
    }
    pi == p.len()
}

fn matches_blacklist_host(rule_host: &str, url_host: &str, url_host_port: &str) -> bool {
    let r = rule_host.trim().to_ascii_lowercase();
    if r.is_empty() {
        return false;
    }
    let has_port = r.contains(':') && !r.starts_with('[')
        || r.starts_with('[') && r.contains("]:");
    let target = if has_port { url_host_port } else { url_host };

    if r.contains('*') || r.contains('?') {
        if let Some(base) = r.strip_prefix("*.") {
            if url_host == base {
                return true;
            }
        }
        return wildcard_glob_match(&r, target);
    }

    if let Some(base) = r.strip_prefix('.') {
        return url_host == base || url_host.ends_with(&format!(".{base}"));
    }

    target == r || (!has_port && url_host.ends_with(&format!(".{r}")))
}

/// 判断给定 URL 是否命中浏览器监听黑名单规则列表
pub fn is_url_matched_by_browser_blacklist(raw_url: &str, blacklist: &[String]) -> bool {
    if blacklist.is_empty() {
        return false;
    }
    let Ok(parsed) = url::Url::parse(raw_url.trim()) else {
        return false;
    };
    let Some(host) = parsed.host_str().map(|h| h.to_ascii_lowercase()) else {
        return false;
    };
    let host_port = match parsed.port() {
        Some(p) => format!("{host}:{p}"),
        None => host.clone(),
    };
    let path = parsed.path().to_ascii_lowercase();

    for rule in blacklist {
        let r = rule.trim().to_ascii_lowercase();
        if r.is_empty() {
            continue;
        }
        let (rule_host, rule_path) = match r.split_once('/') {
            Some((h, p)) => (h, Some(format!("/{p}"))),
            None => (r.as_str(), None),
        };
        if !matches_blacklist_host(rule_host, &host, &host_port) {
            continue;
        }
        match rule_path {
            None => return true,
            Some(rp) if rp == "/" => return true,
            Some(rp) => {
                if rp.contains('*') || rp.contains('?') {
                    if wildcard_glob_match(&rp, &path) {
                        return true;
                    }
                } else if path.starts_with(&rp) {
                    return true;
                }
            }
        }
    }
    false
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BtTrackerSubscription {
    pub url: String,
    #[serde(default)]
    pub cached_trackers: Vec<String>,
    #[serde(default)]
    pub last_updated_at: Option<i64>,
    #[serde(default)]
    pub last_error: Option<String>,
}

/// 校验 Tracker 订阅地址（仅支持 http / https）
pub fn validate_tracker_subscription_url(raw: &str) -> Result<String, String> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err("请输入 Tracker 订阅地址".into());
    }
    let parsed = url::Url::parse(trimmed).map_err(|_| "订阅地址格式无效".to_string())?;
    if !matches!(parsed.scheme(), "http" | "https") {
        return Err(format!(
            "不支持的订阅协议 '{}'，仅支持 http:// 或 https://",
            parsed.scheme()
        ));
    }
    if parsed.host_str().is_none_or(|h| h.is_empty()) {
        return Err("订阅地址缺少有效主机名".into());
    }
    Ok(trimmed.to_string())
}

/// 校验单条 BT Tracker 地址（支持 http / https / 显式带端口的 udp）
pub fn validate_single_tracker_url(raw: &str) -> Result<String, String> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err("Tracker 地址不能为空".into());
    }
    let parsed = url::Url::parse(trimmed).map_err(|_| format!("格式无效: {trimmed}"))?;
    match parsed.scheme() {
        "http" | "https" => {
            if parsed.host_str().is_none_or(|h| h.is_empty()) {
                return Err("缺少有效主机名".into());
            }
            Ok(trimmed.to_string())
        }
        "udp" => {
            if parsed.host_str().is_none_or(|h| h.is_empty()) {
                return Err("缺少有效主机名".into());
            }
            if parsed.port().is_none() {
                return Err(
                    "UDP Tracker 必须显式包含端口号，如 udp://tracker.example.com:1337/announce"
                        .into(),
                );
            }
            Ok(trimmed.to_string())
        }
        "ws" | "wss" => Err(
            "当前 BT 引擎暂不支持 ws/wss WebTorrent Tracker，请使用 http(s):// 或 udp://".into(),
        ),
        other => Err(format!(
            "不支持的 Tracker 协议 '{other}'，仅支持 http / https / udp"
        )),
    }
}

/// 解析用户在文本框中按行填写的自定义 Tracker（严格校验每行格式并去重）
pub fn parse_custom_trackers_multiline(raw: &str) -> Result<Vec<String>, String> {
    let mut out = Vec::new();
    let mut seen = std::collections::HashSet::new();
    for (idx, line) in raw.lines().enumerate() {
        let trimmed = line.trim();
        if trimmed.is_empty() || trimmed.starts_with('#') {
            continue;
        }
        let valid = validate_single_tracker_url(trimmed)
            .map_err(|err| format!("第 {} 行 Tracker 地址无效：{err}", idx + 1))?;
        if seen.insert(valid.clone()) {
            out.push(valid);
        }
    }
    Ok(out)
}

/// 解析远程 Tracker 订阅响应文本（兼容逐行列表、空行分隔、注释行及 Aria2 逗号分隔格式）
pub fn parse_subscription_trackers_body(body: &str) -> Vec<String> {
    let cleaned = body.strip_prefix('\u{feff}').unwrap_or(body);
    let mut out = Vec::new();
    let mut seen = std::collections::HashSet::new();

    for raw_line in cleaned.lines() {
        let line = raw_line.trim();
        if line.is_empty()
            || line.starts_with('#')
            || line.starts_with(';')
            || line.starts_with("//")
        {
            continue;
        }

        let lower = line.to_ascii_lowercase();
        let is_comma_separated = lower.contains(",http://")
            || lower.contains(",https://")
            || lower.contains(",udp://")
            || lower.contains(",ws://")
            || lower.contains(",wss://")
            || lower.contains(", http://")
            || lower.contains(", https://")
            || lower.contains(", udp://")
            || lower.contains(", ws://")
            || lower.contains(", wss://");

        let tokens: Box<dyn Iterator<Item = &str>> = if is_comma_separated {
            Box::new(line.split(','))
        } else {
            Box::new(line.split_whitespace())
        };

        for token in tokens {
            let trimmed = token.trim().trim_matches(|c| c == '"' || c == '\'');
            if trimmed.is_empty() {
                continue;
            }
            if let Ok(valid) = validate_single_tracker_url(trimmed) {
                if seen.insert(valid.clone()) {
                    out.push(valid);
                }
            }
        }
    }

    out
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AppPreferences {
    pub max_concurrent_tasks: usize,
    pub default_threads_per_task: u8,
    pub default_save_dir: PathBuf,
    pub post_complete_action: PostCompleteAction,
    #[serde(default)]
    pub proxy: ProxySettings,
    #[serde(default)]
    pub ytdlp_path: Option<PathBuf>,
    #[serde(default)]
    pub ffmpeg_path: Option<PathBuf>,
    #[serde(default)]
    pub theme_mode: AppThemeMode,
    #[serde(default = "default_true")]
    pub clipboard_monitoring: bool,
    #[serde(default = "default_true")]
    pub show_dropzone: bool,
    #[serde(default)]
    pub global_speed_limit_bps: Option<u64>,
    #[serde(default = "default_disk_cache_mb")]
    pub disk_cache_mb: u32,
    #[serde(default = "default_true")]
    pub auto_p2sp_accelerate: bool,
    #[serde(default)]
    pub target_bandwidth_mbps: u32,
    #[serde(default = "default_true")]
    pub adaptive_threads: bool,
    #[serde(default = "default_adaptive_max_threads")]
    pub adaptive_max_threads: u8,
    #[serde(default = "default_true")]
    pub browser_intercept_enabled: bool,
    #[serde(default)]
    pub browser_silent_download: bool,
    #[serde(default)]
    pub browser_min_size_mb: u32,
    #[serde(default)]
    pub use_server_time: bool,
    #[serde(default)]
    pub close_remember_choice: bool,
    #[serde(default)]
    pub close_window_action: CloseWindowAction,
    #[serde(default)]
    pub associate_torrent_files: bool,
    #[serde(default)]
    pub bt_tracker_subscriptions: Vec<BtTrackerSubscription>,
    #[serde(default)]
    pub bt_custom_trackers: String,
    #[serde(default = "default_ed2k_servers_text")]
    pub ed2k_servers: String,
    #[serde(default = "default_ed2k_server_met_urls_text")]
    pub ed2k_server_met_urls: String,
    #[serde(default = "default_ed2k_nodes_dat_urls_text")]
    pub ed2k_nodes_dat_urls: String,
    #[serde(default)]
    pub ed2k_cached_met_servers: Vec<String>,
    #[serde(default)]
    pub ed2k_cached_kad_nodes: Vec<Ed2kKadNode>,
    #[serde(default)]
    pub ed2k_last_sync_at: Option<i64>,
    #[serde(default)]
    pub browser_blacklist: String,
}

impl AppPreferences {
    pub fn direct_ed2k_server_list(&self) -> Vec<String> {
        let mut out = Vec::new();
        let mut seen = std::collections::HashSet::new();
        for line in self.ed2k_servers.lines() {
            let trimmed = line.trim();
            if trimmed.is_empty() || trimmed.starts_with('#') {
                continue;
            }
            if let Ok(ep) = validate_ed2k_server_entry(trimmed) {
                if seen.insert(ep.clone()) {
                    out.push(ep);
                }
            }
        }
        out
    }

    pub fn ed2k_server_met_url_list(&self) -> Vec<String> {
        parse_http_urls_multiline(&self.ed2k_server_met_urls, "server.met 源").unwrap_or_default()
    }

    pub fn ed2k_nodes_dat_url_list(&self) -> Vec<String> {
        parse_http_urls_multiline(&self.ed2k_nodes_dat_urls, "nodes.dat 源").unwrap_or_default()
    }

    pub fn effective_ed2k_servers(&self) -> Vec<String> {
        let mut out = Vec::new();
        let mut seen = std::collections::HashSet::new();
        for raw in self
            .direct_ed2k_server_list()
            .into_iter()
            .chain(self.ed2k_cached_met_servers.iter().cloned())
        {
            if let Ok(ep) = validate_ed2k_server_entry(&raw) {
                if seen.insert(ep.clone()) {
                    out.push(ep);
                }
            }
        }
        out
    }

    pub fn build_ed2k_runtime_config(&self) -> Ed2kRuntimeConfig {
        Ed2kRuntimeConfig {
            servers: self.effective_ed2k_servers(),
            server_met_urls: self.ed2k_server_met_url_list(),
            nodes_dat_urls: self.ed2k_nodes_dat_url_list(),
            kad_nodes: self.ed2k_cached_kad_nodes.clone(),
        }
    }

    pub fn browser_blacklist_rules(&self) -> Vec<String> {
        let mut out = Vec::new();
        let mut seen = std::collections::HashSet::new();
        for line in self.browser_blacklist.lines() {
            let trimmed = line.trim();
            if trimmed.is_empty() || trimmed.starts_with('#') {
                continue;
            }
            if let Ok(rules) = parse_browser_blacklist_multiline(trimmed) {
                for r in rules {
                    if seen.insert(r.clone()) {
                        out.push(r);
                    }
                }
            }
        }
        out
    }

    pub fn custom_bt_tracker_list(&self) -> Vec<String> {
        let mut out = Vec::new();
        let mut seen = std::collections::HashSet::new();
        for line in self.bt_custom_trackers.lines() {
            let trimmed = line.trim();
            if trimmed.is_empty() || trimmed.starts_with('#') {
                continue;
            }
            if let Ok(valid) = validate_single_tracker_url(trimmed) {
                if seen.insert(valid.clone()) {
                    out.push(valid);
                }
            }
        }
        out
    }

    pub fn subscribed_bt_tracker_list(&self) -> Vec<String> {
        let mut out = Vec::new();
        let mut seen = std::collections::HashSet::new();
        for sub in &self.bt_tracker_subscriptions {
            for tr in &sub.cached_trackers {
                if let Ok(valid) = validate_single_tracker_url(tr) {
                    if seen.insert(valid.clone()) {
                        out.push(valid);
                    }
                }
            }
        }
        out
    }

    pub fn effective_bt_trackers(&self) -> Vec<String> {
        let mut out = Vec::new();
        let mut seen = std::collections::HashSet::new();
        for tr in self
            .custom_bt_tracker_list()
            .into_iter()
            .chain(self.subscribed_bt_tracker_list())
        {
            if seen.insert(tr.clone()) {
                out.push(tr);
                if out.len() >= MAX_EXTRA_BT_TRACKERS {
                    break;
                }
            }
        }
        out
    }
}

impl Default for AppPreferences {
    fn default() -> Self {
        let default_save_dir = dirs::download_dir()
            .unwrap_or_else(|| PathBuf::from("./downloads"))
            .join("Neojet");
        Self {
            max_concurrent_tasks: 3,
            default_threads_per_task: 8,
            default_save_dir,
            post_complete_action: PostCompleteAction::None,
            proxy: ProxySettings::default(),
            ytdlp_path: None,
            ffmpeg_path: None,
            theme_mode: AppThemeMode::Light,
            clipboard_monitoring: true,
            show_dropzone: true,
            global_speed_limit_bps: None,
            disk_cache_mb: DEFAULT_DISK_CACHE_MB,
            auto_p2sp_accelerate: true,
            target_bandwidth_mbps: 0,
            adaptive_threads: true,
            adaptive_max_threads: DEFAULT_ADAPTIVE_MAX_THREADS,
            browser_intercept_enabled: true,
            browser_silent_download: false,
            browser_min_size_mb: 0,
            use_server_time: false,
            close_remember_choice: false,
            close_window_action: CloseWindowAction::MinimizeToTray,
            associate_torrent_files: false,
            bt_tracker_subscriptions: Vec::new(),
            bt_custom_trackers: String::new(),
            ed2k_servers: default_ed2k_servers_text(),
            ed2k_server_met_urls: default_ed2k_server_met_urls_text(),
            ed2k_nodes_dat_urls: default_ed2k_nodes_dat_urls_text(),
            ed2k_cached_met_servers: Vec::new(),
            ed2k_cached_kad_nodes: Vec::new(),
            ed2k_last_sync_at: None,
            browser_blacklist: String::new(),
        }
    }
}

impl Category {
    pub fn matches_file_name(&self, file_name: &str) -> bool {
        let Some(ext) = Path::new(file_name).extension().and_then(|e| e.to_str()) else {
            return false;
        };
        let ext_lower = ext.to_ascii_lowercase();
        self.auto_ext_rules
            .iter()
            .any(|rule| rule.eq_ignore_ascii_case(&ext_lower))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_legacy_preferences_json_defaults_to_system_proxy() {
        let legacy_json = r#"{
            "max_concurrent_tasks": 5,
            "default_threads_per_task": 16,
            "default_save_dir": "D:/Downloads",
            "post_complete_action": "None"
        }"#;
        let prefs: AppPreferences = serde_json::from_str(legacy_json).expect("deserialize legacy");
        assert_eq!(prefs.max_concurrent_tasks, 5);
        assert_eq!(prefs.proxy.mode, ProxyMode::System);
        assert_eq!(prefs.proxy.scheme, CustomProxyScheme::Http);
        assert_eq!(prefs.proxy.host, "127.0.0.1");
        assert_eq!(prefs.proxy.port, 7890);
        assert_eq!(prefs.theme_mode, AppThemeMode::Light);
        assert!(prefs.clipboard_monitoring);
        assert!(prefs.show_dropzone);
        assert_eq!(prefs.disk_cache_mb, DEFAULT_DISK_CACHE_MB);
        assert!(prefs.auto_p2sp_accelerate);
        assert_eq!(prefs.target_bandwidth_mbps, 0);
        assert!(prefs.adaptive_threads);
        assert_eq!(prefs.adaptive_max_threads, DEFAULT_ADAPTIVE_MAX_THREADS);
        assert_eq!(prefs.global_speed_limit_bps, None);
        assert!(prefs.browser_intercept_enabled);
        assert!(!prefs.browser_silent_download);
        assert_eq!(prefs.browser_min_size_mb, 0);
        assert!(!prefs.use_server_time);
        assert!(!prefs.close_remember_choice);
        assert_eq!(prefs.close_window_action, CloseWindowAction::MinimizeToTray);
        assert!(!prefs.associate_torrent_files);
        assert!(prefs.bt_tracker_subscriptions.is_empty());
        assert!(prefs.bt_custom_trackers.is_empty());
        assert_eq!(prefs.ed2k_servers, default_ed2k_servers_text());
        assert_eq!(prefs.ed2k_server_met_urls, default_ed2k_server_met_urls_text());
        assert_eq!(prefs.ed2k_nodes_dat_urls, default_ed2k_nodes_dat_urls_text());
        assert!(prefs.browser_blacklist.is_empty());

        let cleared_json = r#"{
            "max_concurrent_tasks": 3,
            "default_threads_per_task": 8,
            "default_save_dir": "D:/Downloads",
            "post_complete_action": "None",
            "ed2k_servers": "",
            "ed2k_server_met_urls": "",
            "ed2k_nodes_dat_urls": ""
        }"#;
        let cleared: AppPreferences = serde_json::from_str(cleared_json).expect("deserialize cleared");
        assert!(cleared.ed2k_servers.is_empty());
        assert!(cleared.ed2k_server_met_urls.is_empty());
        assert!(cleared.ed2k_nodes_dat_urls.is_empty());
    }

    #[test]
    fn test_ed2k_parsers_and_browser_blacklist_matching() {
        assert_eq!(
            validate_ed2k_server_entry("ed2k://|server|45.82.80.155|5687|/"),
            Ok("45.82.80.155:5687".into())
        );
        assert_eq!(
            validate_ed2k_server_entry("server://my.ed2k.local:4661/"),
            Ok("my.ed2k.local:4661".into())
        );
        assert_eq!(
            validate_ed2k_server_entry("127.0.0.1:4661"),
            Ok("127.0.0.1:4661".into())
        );
        assert!(validate_ed2k_server_entry("127.0.0.1:0").is_err());
        assert!(validate_ed2k_server_entry("no-port-host").is_err());

        let srvs = parse_ed2k_servers_multiline(
            "# comment\ned2k://|server|1.2.3.4|4661|/\n1.2.3.4:4661\nserver://5.6.7.8:4232\n",
        )
        .expect("parse ed2k servers");
        assert_eq!(srvs, vec!["1.2.3.4:4661", "5.6.7.8:4232"]);
        assert!(parse_ed2k_servers_multiline("bad-entry").is_err());

        let met_urls = parse_http_urls_multiline(
            "http://a.example.com/server.met\n# skip\nhttps://b.example.com/server.met\nhttp://a.example.com/server.met",
            "server.met 源",
        )
        .expect("parse met urls");
        assert_eq!(met_urls.len(), 2);
        assert!(parse_http_urls_multiline("ftp://bad/server.met", "server.met 源").is_err());

        let bl = parse_browser_blacklist_multiline(
            "# internal\nhttps://Example.com/\n*.cdn.test.org\n192.168.1.*\nintra.local:8080\nfiles.site.com/private/\n",
        )
        .expect("parse blacklist");
        assert_eq!(
            bl,
            vec![
                "example.com",
                "*.cdn.test.org",
                "192.168.1.*",
                "intra.local:8080",
                "files.site.com/private/",
            ]
        );
        assert!(parse_browser_blacklist_multiline("bad rule with space").is_err());
        assert!(parse_browser_blacklist_multiline("ftp://").is_err());

        assert!(is_url_matched_by_browser_blacklist("https://example.com/a.zip", &bl));
        assert!(is_url_matched_by_browser_blacklist("https://dl.example.com/a.zip", &bl));
        assert!(!is_url_matched_by_browser_blacklist("https://notexample.com/a.zip", &bl));
        assert!(is_url_matched_by_browser_blacklist("https://cdn.test.org/file.bin", &bl));
        assert!(is_url_matched_by_browser_blacklist("https://edge1.cdn.test.org/file.bin", &bl));
        assert!(is_url_matched_by_browser_blacklist("http://192.168.1.42/rom.iso", &bl));
        assert!(!is_url_matched_by_browser_blacklist("http://192.168.2.42/rom.iso", &bl));
        assert!(is_url_matched_by_browser_blacklist("http://intra.local:8080/dl.7z", &bl));
        assert!(!is_url_matched_by_browser_blacklist("http://intra.local:9090/dl.7z", &bl));
        assert!(is_url_matched_by_browser_blacklist("https://files.site.com/private/doc.pdf", &bl));
        assert!(!is_url_matched_by_browser_blacklist("https://files.site.com/public/doc.pdf", &bl));
    }

    #[test]
    fn test_bt_tracker_validation_and_subscription_parsing() {
        assert!(validate_tracker_subscription_url("https://cf.trackerslist.com/best.txt").is_ok());
        assert!(validate_tracker_subscription_url("http://127.0.0.1:8080/trackers.txt").is_ok());
        assert!(validate_tracker_subscription_url("ftp://example.com/list.txt").is_err());
        assert!(validate_tracker_subscription_url("   ").is_err());

        assert!(validate_single_tracker_url("https://tr.example.com:443/announce").is_ok());
        assert!(validate_single_tracker_url("http://127.0.0.1:6969/announce").is_ok());
        assert!(validate_single_tracker_url("udp://tracker.opentrackr.org:1337/announce").is_ok());
        assert!(validate_single_tracker_url("udp://tracker.opentrackr.org/announce").is_err());
        assert!(validate_single_tracker_url("wss://tracker.openwebtorrent.com").is_err());
        assert!(validate_single_tracker_url("ws://tracker.openwebtorrent.com").is_err());

        let parsed = parse_custom_trackers_multiline(
            "\n# 注释行\nudp://a.example.com:1337/announce\nhttps://b.example.com/announce\nudp://a.example.com:1337/announce\n",
        )
        .expect("parse custom trackers");
        assert_eq!(
            parsed,
            vec![
                "udp://a.example.com:1337/announce",
                "https://b.example.com/announce"
            ]
        );
        assert!(
            parse_custom_trackers_multiline("https://ok.example.com/announce\nudp://missing.port/announce")
                .is_err()
        );

        let sub_body = "\u{feff}# trackerslist\n\nudp://s1.example.com:6969/announce\n\n// comment\n; aria2\nhttps://s2.example.com/announce, udp://s3.example.com:1337/announce, wss://skip.example.com\nudp://missing-port.example.com/announce\nhttps://s2.example.com/announce\n";
        let sub_parsed = parse_subscription_trackers_body(sub_body);
        assert_eq!(
            sub_parsed,
            vec![
                "udp://s1.example.com:6969/announce",
                "https://s2.example.com/announce",
                "udp://s3.example.com:1337/announce",
            ]
        );

        let prefs = AppPreferences {
            bt_custom_trackers: "https://s2.example.com/announce\nhttp://custom.example.com/announce\n".into(),
            bt_tracker_subscriptions: vec![BtTrackerSubscription {
                url: "https://sub.example.com/best.txt".into(),
                cached_trackers: sub_parsed,
                last_updated_at: Some(1),
                last_error: None,
            }],
            ..AppPreferences::default()
        };
        assert_eq!(
            prefs.effective_bt_trackers(),
            vec![
                "https://s2.example.com/announce",
                "http://custom.example.com/announce",
                "udp://s1.example.com:6969/announce",
                "udp://s3.example.com:1337/announce",
            ]
        );
    }

    #[test]
    fn test_parse_custom_endpoint_variants() {
        assert_eq!(
            ProxySettings::parse_custom_endpoint(CustomProxyScheme::Http, "127.0.0.1", "10808"),
            Ok((CustomProxyScheme::Http, "127.0.0.1".into(), 10808))
        );
        assert_eq!(
            ProxySettings::parse_custom_endpoint(
                CustomProxyScheme::Http,
                "socks5://proxy.example.com:1080",
                ""
            ),
            Ok((CustomProxyScheme::Socks5, "proxy.example.com".into(), 1080))
        );
        assert_eq!(
            ProxySettings::parse_custom_endpoint(CustomProxyScheme::Http, "127.0.0.1:7897", ""),
            Ok((CustomProxyScheme::Http, "127.0.0.1".into(), 7897))
        );
        assert_eq!(
            ProxySettings::parse_custom_endpoint(CustomProxyScheme::Https, "[::1]:8443", ""),
            Ok((CustomProxyScheme::Https, "::1".into(), 8443))
        );
        assert!(
            ProxySettings::parse_custom_endpoint(CustomProxyScheme::Http, "", "7890").is_err()
        );
        assert!(
            ProxySettings::parse_custom_endpoint(CustomProxyScheme::Http, "127.0.0.1", "0")
                .is_err()
        );
        assert!(
            ProxySettings::parse_custom_endpoint(CustomProxyScheme::Http, "ftp://127.0.0.1:21", "")
                .is_err()
        );
    }

    #[test]
    fn test_normalized_bypass_and_bt_socks5_url() {
        let mut p = ProxySettings {
            mode: ProxyMode::Custom,
            scheme: CustomProxyScheme::Socks5,
            host: "::1".into(),
            port: 1080,
            username: "user".into(),
            password: "secret".into(),
            bypass_list: "localhost; 127.0.0.1,  192.168.0.0/16 ".into(),
        };
        assert_eq!(
            p.normalized_bypass_csv().as_deref(),
            Some("localhost, 127.0.0.1, 192.168.0.0/16")
        );
        assert_eq!(
            p.bt_socks5_proxy_url().as_deref(),
            Some("socks5h://user:secret@[::1]:1080")
        );

        p.scheme = CustomProxyScheme::Http;
        assert!(p.bt_socks5_proxy_url().is_none());

        p.scheme = CustomProxyScheme::Socks5;
        p.mode = ProxyMode::System;
        assert!(p.bt_socks5_proxy_url().is_none());
    }

    #[test]
    fn test_average_speed_bps_calculation_and_legacy_fallback() {
        let make_task = |status: TaskStatus,
                         downloaded_size: u64,
                         created_at: i64,
                         completed_at: Option<i64>,
                         elapsed_ms: u64|
         -> DownloadTask {
            serde_json::from_value(serde_json::json!({
                "id": "00000000-0000-0000-0000-000000000001",
                "url": "https://example.com/file.bin",
                "final_url": null,
                "file_name": "file.bin",
                "save_dir": "./dl",
                "category_id": "general",
                "total_size": downloaded_size,
                "downloaded_size": downloaded_size,
                "status": status,
                "accept_ranges": true,
                "max_threads": 4,
                "etag": null,
                "last_modified": null,
                "headers": { "extra": {} },
                "speed_limit_bps": null,
                "expected_checksum": null,
                "error_message": null,
                "created_at": created_at,
                "completed_at": completed_at,
                "elapsed_ms": elapsed_ms
            }))
            .expect("deserialize task")
        };

        // 精确 elapsed_ms 计算
        let t1 = make_task(TaskStatus::Completed, 10_485_760, 1_000, Some(10_000), 2_000);
        assert_eq!(t1.average_speed_bps(), Some(5_242_880));

        // 历史任务回退 completed_at - created_at
        let t2 = make_task(TaskStatus::Completed, 4_000_000, 1_000, Some(5_000), 0);
        assert_eq!(t2.average_speed_bps(), Some(1_000_000));

        // 0 字节已完成任务
        let t3 = make_task(TaskStatus::Completed, 0, 1_000, Some(1_000), 0);
        assert_eq!(t3.average_speed_bps(), Some(0));

        // 无耗时也无完成时间
        let t4 = make_task(TaskStatus::Paused, 1_024, 1_000, None, 0);
        assert_eq!(t4.average_speed_bps(), None);
    }
}
