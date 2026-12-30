pub mod file_assoc;
pub mod tray_clipboard;
pub mod win_dropzone;

pub use file_assoc::sync_torrent_file_association;

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use tokio::sync::mpsc::{UnboundedReceiver, UnboundedSender};

/// 由原生平台层（系统托盘、剪贴板监听、悬浮窗 OLE 拖放）推送给 GPUI 主线程的事件
#[derive(Debug, Clone)]
pub enum PlatformEvent {
    ShowMainWindow,
    ToggleDropZone,
    /// 打开新建任务对话框（可附带从剪贴板或浏览器拖拽捕获的 URL）
    OpenNewTaskModal(Option<String>),
    StartAllTasks,
    PauseAllTasks,
    /// 外部链接正拖拽悬停在悬浮球上方 (true = 进入高亮, false = 离开/放下)
    DropZoneHoverChanged(bool),
    /// 从原生托盘或悬浮窗右键菜单打开全局设置页面
    OpenSettings,
    QuitApp,
}

#[derive(Clone)]
pub struct PlatformController {
    event_tx: UnboundedSender<PlatformEvent>,
    clipboard_enabled: Arc<AtomicBool>,
    last_ignored_url: Arc<Mutex<Option<String>>>,
    msg_hwnd: isize,
}

impl PlatformController {
    pub fn event_sender(&self) -> UnboundedSender<PlatformEvent> {
        self.event_tx.clone()
    }
    pub fn is_clipboard_enabled(&self) -> bool {
        self.clipboard_enabled.load(Ordering::Relaxed)
    }

    pub fn set_clipboard_enabled(&self, enabled: bool) {
        self.clipboard_enabled.store(enabled, Ordering::Relaxed);
    }

    pub fn toggle_clipboard_enabled(&self) -> bool {
        let prev = self.clipboard_enabled.fetch_xor(true, Ordering::Relaxed);
        !prev
    }

    /// 当应用内部主动写入剪贴板（如点击“复制下载链接”）时调用，避免自我触发新建弹窗
    pub fn ignore_clipboard_url_once(&self, url: impl Into<String>) {
        if let Ok(mut guard) = self.last_ignored_url.lock() {
            *guard = Some(url.into());
        }
    }

    /// 动态更新系统托盘悬停提示文本（如实时下载速度）
    pub fn update_tray_tooltip(&self, tooltip: &str) {
        tray_clipboard::post_tooltip_update(self.msg_hwnd, tooltip);
    }

    /// 在当前鼠标位置弹出与系统托盘图标完全一致的原生右键快捷菜单
    pub fn show_context_menu(&self) {
        tray_clipboard::post_show_context_menu(self.msg_hwnd);
    }

    /// 退出前移除系统托盘图标并销毁后台 Win32 消息窗口
    pub fn shutdown(&self) {
        tray_clipboard::post_shutdown(self.msg_hwnd);
    }
}

/// 启动后台系统托盘与零轮询剪贴板监听服务
pub fn start_platform_services(
    initial_clipboard_enabled: bool,
) -> (PlatformController, UnboundedReceiver<PlatformEvent>) {
    let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
    let clipboard_enabled = Arc::new(AtomicBool::new(initial_clipboard_enabled));
    let last_ignored_url = Arc::new(Mutex::new(None));

    let msg_hwnd = tray_clipboard::spawn_tray_and_clipboard_thread(
        tx.clone(),
        Arc::clone(&clipboard_enabled),
        Arc::clone(&last_ignored_url),
    );

    let controller = PlatformController {
        event_tx: tx,
        clipboard_enabled,
        last_ignored_url,
        msg_hwnd,
    };

    (controller, rx)
}

/// 从任意文本中提取合法的 `ed2k://|file|<文件名>|<大小>|<32位MD4>|.../` 链接（兼容文件名包含空格）
fn extract_ed2k_link(raw_text: &str) -> Option<String> {
    let lower = raw_text.to_ascii_lowercase();
    let mut search_from = 0usize;
    while let Some(rel) = lower[search_from..].find("ed2k://|file|") {
        let start = search_from + rel;
        let rest = &raw_text[start..];
        let line_end = rest.find(['\r', '\n']).unwrap_or(rest.len());
        let line = &rest[..line_end];
        let candidate = if let Some(end_idx) = line.rfind("|/") {
            &line[..end_idx + 2]
        } else {
            let ws_end = line.find(char::is_whitespace).unwrap_or(line.len());
            line[..ws_end].trim_matches(|c: char| matches!(c, '"' | '\'' | '<' | '>'))
        };
        let parts: Vec<&str> = candidate[7..]
            .strip_prefix('|')
            .unwrap_or(&candidate[7..])
            .split('|')
            .collect();
        if parts.len() >= 4
            && parts[0].eq_ignore_ascii_case("file")
            && !parts[1].trim().is_empty()
            && parts[2].trim().parse::<u64>().is_ok()
            && parts[3].trim().len() == 32
            && parts[3].trim().bytes().all(|b| b.is_ascii_hexdigit())
        {
            return Some(candidate.to_string());
        }
        search_from = start + 7;
    }
    None
}

/// 判断一段文本是否是常见可自动接管的 HTTP/HTTPS/FTP/FTPS 下载链接、Magnet 磁力链接或 eD2k 电驴链接
pub fn sniff_downloadable_url(raw_text: &str) -> Option<String> {
    const DOWNLOAD_EXTS: &[&str] = &[
        "zip", "7z", "rar", "tar", "gz", "bz2", "xz", "tgz", "exe", "msi", "dmg", "pkg", "deb",
        "rpm", "apk", "iso", "img", "bin", "mp4", "mkv", "avi", "mov", "wmv", "flv", "webm",
        "mp3", "flac", "wav", "aac", "ogg", "m4a", "pdf", "epub", "doc", "docx", "xls", "xlsx",
        "ppt", "pptx", "torrent",
    ];

    if let Some(ed2k) = extract_ed2k_link(raw_text) {
        return Some(ed2k);
    }

    for token in raw_text.split_whitespace() {
        let candidate = token.trim_matches(|c: char| {
            matches!(c, '"' | '\'' | '<' | '>' | '(' | ')' | '[' | ']')
        });
        let lower = candidate.to_ascii_lowercase();

        // 1. 磁力链接直接命中接管
        if lower.starts_with("magnet:?xt=urn:btih:") {
            return Some(candidate.to_string());
        }

        // 2. FTP / FTPS 非根目录文件链接直接接管
        if lower.starts_with("ftp://") || lower.starts_with("ftps://") {
            if let Ok(parsed) = url::Url::parse(candidate) {
                let p = parsed.path();
                if !p.is_empty() && p != "/" && !p.ends_with('/') {
                    return Some(candidate.to_string());
                }
            }
            continue;
        }

        // 3. HTTP / HTTPS 常见下载后缀嗅探
        if !lower.starts_with("http://") && !lower.starts_with("https://") {
            continue;
        }
        let Ok(parsed) = url::Url::parse(candidate) else {
            continue;
        };
        let path_lower = parsed.path().to_ascii_lowercase();
        let has_known_ext = DOWNLOAD_EXTS
            .iter()
            .any(|ext| path_lower.ends_with(&format!(".{ext}")));
        if has_known_ext {
            return Some(candidate.to_string());
        }
    }
    None
}

/// 从拖拽文本中放宽提取任意有效的 HTTP/HTTPS/FTP/FTPS URL、Magnet 磁力链接或 eD2k 电驴链接（用于悬浮球拖拽）
pub fn extract_droppable_url(raw_text: &str) -> Option<String> {
    if let Some(ed2k) = extract_ed2k_link(raw_text) {
        return Some(ed2k);
    }

    for token in raw_text.split_whitespace() {
        let candidate = token.trim_matches(|c: char| {
            matches!(c, '"' | '\'' | '<' | '>' | '(' | ')' | '[' | ']')
        });
        let lower = candidate.to_ascii_lowercase();
        if lower.starts_with("magnet:?") {
            return Some(candidate.to_string());
        }
        if (lower.starts_with("http://")
            || lower.starts_with("https://")
            || lower.starts_with("ftp://")
            || lower.starts_with("ftps://"))
            && url::Url::parse(candidate).is_ok()
        {
            return Some(candidate.to_string());
        }
    }
    None
}

/// 兼容旧接口签名
pub fn extract_any_http_url(raw_text: &str) -> Option<String> {
    extract_droppable_url(raw_text)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_sniff_downloadable_url() {
        assert_eq!(
            sniff_downloadable_url("复制链接: https://mirror.example.com/pub/ubuntu-24.04.iso?token=abc"),
            Some("https://mirror.example.com/pub/ubuntu-24.04.iso?token=abc".into())
        );
        assert_eq!(
            sniff_downloadable_url("磁力分享 magnet:?xt=urn:btih:0123456789abcdef0123456789abcdef01234567&dn=test"),
            Some("magnet:?xt=urn:btih:0123456789abcdef0123456789abcdef01234567&dn=test".into())
        );
        assert_eq!(
            sniff_downloadable_url("FTP直链 ftp://ftp.gnu.org/gnu/gcc/gcc-14.2.0.tar.xz"),
            Some("ftp://ftp.gnu.org/gnu/gcc/gcc-14.2.0.tar.xz".into())
        );
        assert_eq!(
            sniff_downloadable_url("https://example.com/docs/index.html"),
            None
        );
        assert_eq!(
            sniff_downloadable_url(
                "电驴资源 ed2k://|file|Demo File.iso|1024|0123456789ABCDEF0123456789ABCDEF|/ 完"
            ),
            Some("ed2k://|file|Demo File.iso|1024|0123456789ABCDEF0123456789ABCDEF|/".into())
        );
    }

    #[test]
    fn test_extract_any_http_url_for_dropzone() {
        assert_eq!(
            extract_droppable_url("https://cdn.example.com/api/download?id=9981\r\nLink Title"),
            Some("https://cdn.example.com/api/download?id=9981".into())
        );
        assert_eq!(
            extract_droppable_url("magnet:?xt=urn:btih:cab507494d02ebb1178b38f2e9d7be299c86b862"),
            Some("magnet:?xt=urn:btih:cab507494d02ebb1178b38f2e9d7be299c86b862".into())
        );
    }
}
