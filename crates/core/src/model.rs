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
            browser_intercept_enabled: true,
            browser_silent_download: false,
            browser_min_size_mb: 0,
            use_server_time: false,
            close_remember_choice: false,
            close_window_action: CloseWindowAction::MinimizeToTray,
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
        assert_eq!(prefs.global_speed_limit_bps, None);
        assert!(prefs.browser_intercept_enabled);
        assert!(!prefs.browser_silent_download);
        assert_eq!(prefs.browser_min_size_mb, 0);
        assert!(!prefs.use_server_time);
        assert!(!prefs.close_remember_choice);
        assert_eq!(prefs.close_window_action, CloseWindowAction::MinimizeToTray);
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
