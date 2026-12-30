use crate::error::{CoreError, CoreResult};
use crate::http_driver::tokio_util_cancel::CancelToken;
use crate::model::{
    CustomProxyScheme, DownloadTask, ProxyMode, ProxySettings, RequestHeaders, Segment,
    SegmentStatus, TaskId, YtDlpEnvStatus, YtDlpMediaInfo, YtDlpQualityOption,
};
use crate::protocol::{EngineEvent, LogLevel};
use chrono::Utc;
use futures_util::StreamExt;
use std::collections::BTreeMap;
use std::net::IpAddr;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::process::Command;
use tokio::sync::mpsc::UnboundedSender;

/// 存放于 `RequestHeaders.extra` 中的 `yt-dlp` 格式选择器键名（复用 SQLite `headers_json` 无损持久化）
pub const HEADER_EXTRA_YTDLP_FORMAT: &str = "x-neojet-ytdlp-format";

const OFFICIAL_YTDLP_WINDOWS_URL: &str =
    "https://github.com/yt-dlp/yt-dlp/releases/latest/download/yt-dlp.exe";
const OFFICIAL_YTDLP_UNIX_URL: &str =
    "https://github.com/yt-dlp/yt-dlp/releases/latest/download/yt-dlp";
const YTDLP_PROGRESS_PREFIX: &str = "NEOJET_PROG|";
const YTDLP_FINAL_PATH_PREFIX: &str = "NEOJET_FINAL_PATH|";
const PROGRESS_BUCKETS: usize = 240;

#[derive(Debug, Clone, Default)]
pub struct YtDlpLiveSnapshot {
    pub downloaded_bytes: u64,
    pub total_bytes: Option<u64>,
    pub speed_bps: u64,
    pub eta_seconds: Option<u64>,
    pub segments: Vec<Segment>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct YtDlpTickParsed {
    pub downloaded_bytes: u64,
    pub total_bytes: Option<u64>,
    pub speed_bps: u64,
    pub eta_seconds: Option<u64>,
    pub frag_index: Option<u64>,
    pub frag_count: Option<u64>,
}

/// 驱动 Neojet 任务表格与 240 格进度条的 `yt-dlp` 实时状态表
#[derive(Default)]
pub struct SharedYtDlpProgress {
    inner: Mutex<YtDlpLiveSnapshot>,
}

impl SharedYtDlpProgress {
    pub fn new() -> Arc<Self> {
        Arc::new(Self::default())
    }

    pub fn apply_tick(&self, tick: &YtDlpTickParsed) {
        let Ok(mut g) = self.inner.lock() else {
            return;
        };
        g.downloaded_bytes = tick.downloaded_bytes.max(g.downloaded_bytes);
        if let Some(tot) = tick.total_bytes {
            g.total_bytes = Some(tot.max(g.downloaded_bytes));
        }
        g.speed_bps = tick.speed_bps;
        g.eta_seconds = tick.eta_seconds;

        let ratio = match (g.total_bytes, tick.frag_index, tick.frag_count) {
            (Some(tot), _, _) if tot > 0 => (g.downloaded_bytes as f64 / tot as f64).clamp(0.0, 1.0),
            (_, Some(fi), Some(fc)) if fc > 0 => (fi as f64 / fc as f64).clamp(0.0, 1.0),
            _ => 0.0,
        };
        g.segments = build_progress_segments(g.total_bytes, ratio);
    }

    pub fn mark_completed(&self, final_size: u64) {
        if let Ok(mut g) = self.inner.lock() {
            g.downloaded_bytes = final_size;
            g.total_bytes = Some(final_size);
            g.speed_bps = 0;
            g.eta_seconds = Some(0);
            g.segments = build_progress_segments(Some(final_size), 1.0);
        }
    }

    pub fn snapshot(&self) -> YtDlpLiveSnapshot {
        self.inner
            .lock()
            .map(|g| g.clone())
            .unwrap_or_default()
    }
}

fn build_progress_segments(total_bytes: Option<u64>, ratio: f64) -> Vec<Segment> {
    let total = total_bytes.unwrap_or(PROGRESS_BUCKETS as u64).max(PROGRESS_BUCKETS as u64);
    let done_cells = ((ratio * PROGRESS_BUCKETS as f64).round() as usize).min(PROGRESS_BUCKETS);
    let mut segs = Vec::with_capacity(PROGRESS_BUCKETS);

    for i in 0..PROGRESS_BUCKETS {
        let start = (i as u64 * total) / PROGRESS_BUCKETS as u64;
        let end = if i + 1 == PROGRESS_BUCKETS {
            total - 1
        } else {
            (((i + 1) as u64 * total) / PROGRESS_BUCKETS as u64)
                .saturating_sub(1)
                .max(start)
        };
        let (cur, status) = if i < done_cells {
            (end + 1, SegmentStatus::Completed)
        } else if i == done_cells && ratio > 0.0 && ratio < 1.0 {
            (start, SegmentStatus::Active)
        } else {
            (start, SegmentStatus::Pending)
        };
        segs.push(Segment {
            index: i as u16,
            start_byte: start,
            current_byte: cur,
            end_byte: end,
            status,
        });
    }
    segs
}

fn configure_hidden_command(cmd: &mut Command) {
    cmd.env("PYTHONUTF8", "1").env("PYTHONIOENCODING", "utf-8");
    #[cfg(windows)]
    {
        const CREATE_NO_WINDOW: u32 = 0x0800_0000;
        cmd.creation_flags(CREATE_NO_WINDOW);
    }
}

/// 按优先级查找 `yt-dlp` 或 `ffmpeg` 可执行文件：自定义路径 -> 同目录/tools -> 数据目录/bin -> 系统 PATH
pub fn resolve_tool_binary(
    tool_base: &str,
    custom: Option<&Path>,
    app_data_dir: Option<&Path>,
) -> Option<PathBuf> {
    if let Some(p) = custom {
        if !p.as_os_str().is_empty() && p.is_file() {
            return Some(p.to_path_buf());
        }
    }

    let file_name = if cfg!(windows) {
        format!("{tool_base}.exe")
    } else {
        tool_base.to_string()
    };

    if let Ok(self_exe) = std::env::current_exe() {
        if let Some(dir) = self_exe.parent() {
            let direct = dir.join(&file_name);
            if direct.is_file() {
                return Some(direct);
            }
            let in_tools = dir.join("tools").join(&file_name);
            if in_tools.is_file() {
                return Some(in_tools);
            }
        }
    }

    if let Some(data_dir) = app_data_dir {
        let in_bin = data_dir.join("bin").join(&file_name);
        if in_bin.is_file() {
            return Some(in_bin);
        }
    }

    if let Some(path_os) = std::env::var_os("PATH") {
        for dir in std::env::split_paths(&path_os) {
            let candidate = dir.join(&file_name);
            if candidate.is_file() {
                return Some(candidate);
            }
            #[cfg(windows)]
            {
                let cmd_cand = dir.join(format!("{tool_base}.cmd"));
                if cmd_cand.is_file() {
                    return Some(cmd_cand);
                }
            }
        }
    }

    None
}

async fn query_tool_version(bin_path: &Path) -> Option<String> {
    let mut cmd = Command::new(bin_path);
    cmd.arg("--version")
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::null());
    configure_hidden_command(&mut cmd);

    let out = tokio::time::timeout(Duration::from_secs(5), cmd.output())
        .await
        .ok()?
        .ok()?;
    if !out.status.success() {
        return None;
    }
    let text = String::from_utf8_lossy(&out.stdout).trim().to_string();
    text.lines().next().map(|l| l.trim().to_string()).filter(|s| !s.is_empty())
}

/// 解析 `ffmpeg -version` 首行输出，返回 `(版本标识, 可选的 (major, minor))`
/// - `ffmpeg version 7.1-full_build-www.gyan.dev Copyright ...` -> `("7.1-full_build-www.gyan.dev", Some((7, 1)))`
/// - `ffmpeg version n7.1-latest-win64-gpl-7.1 ...` -> `("n7.1-latest-win64-gpl-7.1", Some((7, 1)))`
/// - `ffmpeg version N-118015-gabcdef ...` -> `("N-118015-gabcdef", None)` (git master 构建)
pub fn parse_ffmpeg_version_line(output: &str) -> Option<(String, Option<(u32, u32)>)> {
    let first_line = output.lines().map(str::trim).find(|l| !l.is_empty())?;
    let after_prefix = if let Some(idx) = first_line.to_ascii_lowercase().find("ffmpeg version ") {
        &first_line[idx + "ffmpeg version ".len()..]
    } else {
        first_line
    };
    let token = after_prefix
        .split_whitespace()
        .next()
        .filter(|s| !s.is_empty() && !s.eq_ignore_ascii_case("copyright"))?
        .to_string();

    let maj_min = parse_ffmpeg_semver_prefix(&token);
    Some((token, maj_min))
}

fn parse_ffmpeg_semver_prefix(token: &str) -> Option<(u32, u32)> {
    // 排除 git master 快照（如 `N-118015-g...`）
    if token.starts_with("N-") {
        return None;
    }
    let stripped = token
        .strip_prefix('n')
        .or_else(|| token.strip_prefix('v'))
        .unwrap_or(token);
    let numeric_part: String = stripped
        .chars()
        .take_while(|c| c.is_ascii_digit() || *c == '.')
        .collect();
    let mut parts = numeric_part.split('.').filter(|s| !s.is_empty());
    let major = parts.next()?.parse::<u32>().ok()?;
    let minor = parts
        .next()
        .and_then(|s| s.parse::<u32>().ok())
        .unwrap_or(0);
    Some((major, minor))
}

/// 根据已检测到的 FFmpeg 版本标识给出升级建议（返回 `None` 表示版本符合推荐要求）
pub fn evaluate_ffmpeg_version_hint(version_token: &str) -> Option<String> {
    let (_, maj_min) = parse_ffmpeg_version_line(&format!("ffmpeg version {version_token}"))?;
    let (maj, min) = maj_min?;
    if (maj, min) < (5, 1) {
        Some(
            "当前版本低于 5.1，合并 1080p/4K AV1·VP9 或 HLS 分片可能失败，强烈建议升级至 FFmpeg 7.1 或 yt-dlp 定制版"
                .into(),
        )
    } else if (maj, min) < (6, 1) {
        Some("建议升级至 FFmpeg 7.1（或 6.1+）以获得更佳的 AV1 编码与时间戳合并兼容性".into())
    } else {
        None
    }
}

async fn query_ffmpeg_version(bin_path: &Path) -> Option<String> {
    let mut cmd = Command::new(bin_path);
    cmd.arg("-version")
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());
    configure_hidden_command(&mut cmd);

    let out = tokio::time::timeout(Duration::from_secs(5), cmd.output())
        .await
        .ok()?
        .ok()?;
    if !out.status.success() {
        return None;
    }
    let stdout = String::from_utf8_lossy(&out.stdout);
    let text = if stdout.trim().is_empty() {
        String::from_utf8_lossy(&out.stderr)
    } else {
        stdout
    };
    parse_ffmpeg_version_line(&text).map(|(ver, _)| ver)
}

pub async fn probe_ytdlp_env(
    custom_ytdlp: Option<&Path>,
    custom_ffmpeg: Option<&Path>,
    app_data_dir: Option<&Path>,
) -> YtDlpEnvStatus {
    let ytdlp_path = resolve_tool_binary("yt-dlp", custom_ytdlp, app_data_dir);
    let ytdlp_version = match &ytdlp_path {
        Some(p) => query_tool_version(p).await,
        None => None,
    };
    let ffmpeg_path = resolve_tool_binary("ffmpeg", custom_ffmpeg, app_data_dir);
    let ffmpeg_version = match &ffmpeg_path {
        Some(p) => query_ffmpeg_version(p).await,
        None => None,
    };
    YtDlpEnvStatus {
        ytdlp_path,
        ytdlp_version,
        ffmpeg_path,
        ffmpeg_version,
    }
}

/// 复用 Neojet 的 `reqwest::Client`（含全局代理设置）一键下载官方 `yt-dlp.exe` 到应用数据目录
pub async fn download_official_ytdlp(
    client: &reqwest::Client,
    dest_dir: &Path,
) -> CoreResult<(PathBuf, String)> {
    std::fs::create_dir_all(dest_dir)?;
    let (dl_url, file_name) = if cfg!(windows) {
        (OFFICIAL_YTDLP_WINDOWS_URL, "yt-dlp.exe")
    } else {
        (OFFICIAL_YTDLP_UNIX_URL, "yt-dlp")
    };

    let tmp_path = dest_dir.join(format!("{file_name}.tmp"));
    let final_path = dest_dir.join(file_name);

    let resp = client.get(dl_url).send().await?;
    if !resp.status().is_success() {
        return Err(CoreError::YtDlp(format!(
            "下载官方 yt-dlp 失败 (HTTP {})",
            resp.status().as_u16()
        )));
    }

    let mut file = tokio::fs::File::create(&tmp_path).await?;
    let mut stream = resp.bytes_stream();
    let mut total_written: u64 = 0;
    let mut head_bytes = Vec::with_capacity(4);

    while let Some(chunk_res) = stream.next().await {
        let chunk = chunk_res?;
        if head_bytes.len() < 2 {
            let need = 2 - head_bytes.len();
            head_bytes.extend_from_slice(&chunk[..chunk.len().min(need)]);
        }
        file.write_all(&chunk).await?;
        total_written += chunk.len() as u64;
    }
    file.flush().await?;
    drop(file);

    if total_written < 512 * 1024 {
        let _ = tokio::fs::remove_file(&tmp_path).await;
        return Err(CoreError::YtDlp(format!(
            "下载的 yt-dlp 文件异常过小 ({total_written} 字节)"
        )));
    }

    #[cfg(windows)]
    if head_bytes.len() < 2 || &head_bytes[..2] != b"MZ" {
        let _ = tokio::fs::remove_file(&tmp_path).await;
        return Err(CoreError::YtDlp("下载的文件不是有效的 Windows 可执行程序".into()));
    }

    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let _ = std::fs::set_permissions(&tmp_path, std::fs::Permissions::from_mode(0o755));
    }

    if final_path.exists() {
        let _ = tokio::fs::remove_file(&final_path).await;
    }
    tokio::fs::rename(&tmp_path, &final_path).await?;

    let version = query_tool_version(&final_path)
        .await
        .unwrap_or_else(|| "unknown".into());
    Ok((final_path, version))
}

/// 将 Neojet 的全局代理配置转换为 `yt-dlp --proxy` 参数值
pub fn build_ytdlp_proxy_arg(proxy: &ProxySettings) -> Option<String> {
    match proxy.mode {
        ProxyMode::NoProxy => Some(String::new()),
        ProxyMode::System => None,
        ProxyMode::Custom => {
            let scheme = match proxy.scheme {
                CustomProxyScheme::Http => "http",
                CustomProxyScheme::Https => "https",
                CustomProxyScheme::Socks5 => "socks5h",
            };
            let host = proxy.host.trim();
            if host.is_empty() || proxy.port == 0 {
                return None;
            }
            let host_fmt = if host.contains(':') && !host.starts_with('[') {
                format!("[{host}]")
            } else {
                host.to_string()
            };
            let base = format!("{scheme}://{host_fmt}:{}", proxy.port);
            let mut parsed = url::Url::parse(&base).ok()?;
            if !proxy.username.trim().is_empty() || !proxy.password.is_empty() {
                let _ = parsed.set_username(proxy.username.trim());
                let _ = parsed.set_password(Some(&proxy.password));
            }
            Some(parsed.to_string())
        }
    }
}

/// 将浏览器/手动输入的 `Cookie` 请求头字符串转换为标准 Netscape cookies.txt 格式供 `yt-dlp --cookies` 使用
pub fn build_netscape_cookie_content(target_url: &str, raw_cookie: &str) -> Option<String> {
    let trimmed_cookie = raw_cookie.trim();
    if trimmed_cookie.is_empty() {
        return None;
    }
    let parsed = url::Url::parse(target_url).ok()?;
    let host = parsed.host_str()?.trim();
    if host.is_empty() {
        return None;
    }

    let is_ip_or_local = host.eq_ignore_ascii_case("localhost")
        || host.trim_matches(['[', ']']).parse::<IpAddr>().is_ok();
    let (domain_field, include_subdomains) = if is_ip_or_local {
        (host.to_string(), "FALSE")
    } else {
        (format!(".{}", host.trim_start_matches('.')), "TRUE")
    };
    let secure_flag = if parsed.scheme().eq_ignore_ascii_case("https") {
        "TRUE"
    } else {
        "FALSE"
    };
    let expiry = Utc::now().timestamp() + 365 * 24 * 3600;

    let mut out = String::from("# Netscape HTTP Cookie File\n");
    let mut count = 0usize;
    for pair in trimmed_cookie.split(';') {
        let Some((name, val)) = pair.split_once('=') else {
            continue;
        };
        let n = name.trim();
        let v = val.trim();
        if n.is_empty() {
            continue;
        }
        out.push_str(&format!(
            "{domain_field}\t{include_subdomains}\t/\t{secure_flag}\t{expiry}\t{n}\t{v}\n"
        ));
        count += 1;
    }

    (count > 0).then_some(out)
}

fn write_temp_cookie_file(temp_dir: &Path, target_url: &str, raw_cookie: &str) -> Option<PathBuf> {
    let content = build_netscape_cookie_content(target_url, raw_cookie)?;
    let _ = std::fs::create_dir_all(temp_dir);
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or(0);
    let path = temp_dir.join(format!("neojet_ytdlp_cookies_{nanos}.txt"));
    std::fs::write(&path, content).ok()?;
    Some(path)
}

/// 解析 `yt-dlp --dump-single-json` 输出并生成面向用户的清晰度选项列表
pub fn parse_ytdlp_dump_json(
    raw_json: &str,
    fallback_url: &str,
    ffmpeg_available: bool,
) -> CoreResult<YtDlpMediaInfo> {
    let trimmed = raw_json.trim();
    let json_start = trimmed.find('{').unwrap_or(0);
    let v: serde_json::Value = serde_json::from_str(&trimmed[json_start..])
        .map_err(|e| CoreError::YtDlp(format!("解析 yt-dlp JSON 失败: {e}")))?;

    let webpage_url = v
        .get("webpage_url")
        .or_else(|| v.get("original_url"))
        .and_then(|x| x.as_str())
        .unwrap_or(fallback_url)
        .to_string();

    let title = v
        .get("title")
        .and_then(|x| x.as_str())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or("video")
        .to_string();

    let uploader = v
        .get("uploader")
        .or_else(|| v.get("channel"))
        .and_then(|x| x.as_str())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(ToOwned::to_owned);

    let duration_secs = v.get("duration").and_then(|x| x.as_f64());
    let is_live = v.get("is_live").and_then(|x| x.as_bool()).unwrap_or(false);

    let mut best_audio_size: Option<u64> = None;
    let mut best_audio_abr: f64 = 0.0;
    let mut height_best: BTreeMap<u64, (bool, f64, Option<u64>, String)> = BTreeMap::new();

    if let Some(formats) = v.get("formats").and_then(|x| x.as_array()) {
        for f in formats {
            let vcodec = f.get("vcodec").and_then(|x| x.as_str()).unwrap_or("none");
            let acodec = f.get("acodec").and_then(|x| x.as_str()).unwrap_or("none");
            let size = f
                .get("filesize")
                .or_else(|| f.get("filesize_approx"))
                .and_then(|x| x.as_u64())
                .filter(|&s| s > 0);
            let ext = f
                .get("ext")
                .and_then(|x| x.as_str())
                .unwrap_or("mp4")
                .to_string();

            if vcodec == "none" && acodec != "none" {
                let abr = f.get("abr").or_else(|| f.get("tbr")).and_then(|x| x.as_f64()).unwrap_or(0.0);
                if abr >= best_audio_abr {
                    best_audio_abr = abr;
                    best_audio_size = size;
                }
                continue;
            }

            let Some(height) = f.get("height").and_then(|x| x.as_u64()).filter(|&h| h >= 144)
            else {
                continue;
            };
            let is_muxed = acodec != "none";
            if !ffmpeg_available && !is_muxed {
                continue;
            }
            let fps = f.get("fps").and_then(|x| x.as_f64()).unwrap_or(0.0);
            let tbr = f.get("tbr").and_then(|x| x.as_f64()).unwrap_or(0.0);

            let replace = match height_best.get(&height) {
                None => true,
                Some((_, old_tbr, old_sz, _)) => tbr > *old_tbr || (tbr == *old_tbr && size > *old_sz),
            };
            if replace {
                height_best.insert(height, (is_muxed, fps, size, ext));
            }
        }
    }

    let mut options = Vec::new();
    let top_est = height_best
        .values()
        .next_back()
        .and_then(|(is_muxed, _, sz, _)| match (sz, is_muxed) {
            (Some(s), true) => Some(*s),
            (Some(s), false) => Some(s.saturating_add(best_audio_size.unwrap_or(0))),
            _ => None,
        });

    options.push(YtDlpQualityOption {
        id_label: "best".into(),
        display_label: if ffmpeg_available {
            "最佳画质（自动合并最高音视频）".into()
        } else {
            "最佳画质（单文件直出，无需 FFmpeg）".into()
        },
        format_selector: if ffmpeg_available {
            "bv*+ba/b".into()
        } else {
            "b".into()
        },
        suggested_ext: "mp4".into(),
        estimated_size: top_est,
        is_audio_only: false,
    });

    for (h, (is_muxed, fps, sz, ext)) in height_best.into_iter().rev() {
        let tag = match h {
            2160.. => format!("4K {h}p"),
            1440..=2159 => format!("2K {h}p"),
            _ => format!("{h}p"),
        };
        let fps_tag = if fps >= 50.0 {
            format!(" {:.0}fps", fps)
        } else {
            String::new()
        };
        let est = match (sz, is_muxed) {
            (Some(s), true) => Some(s),
            (Some(s), false) => Some(s.saturating_add(best_audio_size.unwrap_or(0))),
            _ => None,
        };
        let selector = if ffmpeg_available {
            format!("bv*[height<={h}]+ba/b[height<={h}]/b")
        } else {
            format!("b[height<={h}]/b")
        };
        let ext_out = if ffmpeg_available { "mp4".into() } else { ext };

        options.push(YtDlpQualityOption {
            id_label: format!("{h}p"),
            display_label: format!("{tag}{fps_tag}{}", if ffmpeg_available && !is_muxed { " · 音视频合并" } else { "" }),
            format_selector: selector,
            suggested_ext: ext_out,
            estimated_size: est,
            is_audio_only: false,
        });
    }

    options.push(YtDlpQualityOption {
        id_label: "audio".into(),
        display_label: "仅提取最佳音频 (M4A / WebM)".into(),
        format_selector: "ba[ext=m4a]/ba/b".into(),
        suggested_ext: "m4a".into(),
        estimated_size: best_audio_size,
        is_audio_only: true,
    });

    Ok(YtDlpMediaInfo {
        webpage_url,
        title,
        uploader,
        duration_secs,
        is_live,
        ffmpeg_available,
        options,
    })
}

fn parse_opt_f64_u64(s: &str) -> Option<u64> {
    let t = s.trim();
    if t.is_empty() || t.eq_ignore_ascii_case("na") || t.eq_ignore_ascii_case("none") {
        return None;
    }
    t.parse::<f64>().ok().filter(|v| v.is_finite() && *v >= 0.0).map(|v| v.round() as u64)
}

/// 解析 `yt-dlp --progress-template "download:NEOJET_PROG|..."` 行
pub fn parse_ytdlp_progress_line(line: &str) -> Option<YtDlpTickParsed> {
    let rest = line.trim().strip_prefix(YTDLP_PROGRESS_PREFIX)?;
    let parts: Vec<&str> = rest.split('|').collect();
    if parts.len() < 7 {
        return None;
    }
    let downloaded_bytes = parse_opt_f64_u64(parts[0]).unwrap_or(0);
    let total_bytes = parse_opt_f64_u64(parts[1]).or_else(|| parse_opt_f64_u64(parts[2]));
    let speed_bps = parse_opt_f64_u64(parts[3]).unwrap_or(0);
    let eta_seconds = parse_opt_f64_u64(parts[4]);
    let frag_index = parse_opt_f64_u64(parts[5]);
    let frag_count = parse_opt_f64_u64(parts[6]);
    Some(YtDlpTickParsed {
        downloaded_bytes,
        total_bytes,
        speed_bps,
        eta_seconds,
        frag_index,
        frag_count,
    })
}

/// 调用 `yt-dlp --dump-single-json` 解析网页视频元数据与可用清晰度
pub async fn extract_ytdlp_info(
    ytdlp_bin: &Path,
    ffmpeg_bin: Option<&Path>,
    proxy: &ProxySettings,
    temp_dir: &Path,
    target_url: &str,
    headers: &RequestHeaders,
) -> CoreResult<YtDlpMediaInfo> {
    let mut cmd = Command::new(ytdlp_bin);
    configure_hidden_command(&mut cmd);
    cmd.args([
        "--encoding",
        "utf-8",
        "--dump-single-json",
        "--no-warnings",
        "--no-playlist",
    ]);

    if let Some(proxy_arg) = build_ytdlp_proxy_arg(proxy) {
        cmd.arg("--proxy").arg(proxy_arg);
    }

    let cookie_file = headers
        .cookie
        .as_deref()
        .and_then(|c| write_temp_cookie_file(temp_dir, target_url, c));
    if let Some(ref cf) = cookie_file {
        cmd.arg("--cookies").arg(cf);
    }

    if let Some(ref r) = headers.referer {
        if !r.trim().is_empty() {
            cmd.arg("--referer").arg(r.trim());
        }
    }
    if let Some(ref ua) = headers.user_agent {
        if !ua.trim().is_empty() {
            cmd.arg("--user-agent").arg(ua.trim());
        }
    }

    cmd.arg("--")
        .arg(target_url.trim())
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true);

    let output = tokio::time::timeout(Duration::from_secs(60), cmd.output())
        .await
        .map_err(|_| CoreError::YtDlp("调用 yt-dlp 解析超时（60 秒）".into()))?
        .map_err(|e| CoreError::YtDlp(format!("启动 yt-dlp 失败: {e}")))?;

    if let Some(cf) = cookie_file {
        let _ = tokio::fs::remove_file(cf).await;
    }

    if !output.status.success() {
        let err_text = String::from_utf8_lossy(&output.stderr).trim().to_string();
        let detail = if err_text.is_empty() {
            format!("退出码 {:?}", output.status.code())
        } else {
            err_text
        };
        return Err(CoreError::YtDlp(detail));
    }

    let stdout = String::from_utf8_lossy(&output.stdout);
    parse_ytdlp_dump_json(&stdout, target_url, ffmpeg_bin.is_some())
}

pub(crate) fn sanitize_ytdlp_stem(file_name: &str) -> String {
    let base = match file_name.rsplit_once('.') {
        Some((stem, ext))
            if matches!(
                ext.to_ascii_lowercase().as_str(),
                "mp4" | "mkv" | "webm" | "flv" | "mov" | "ts" | "m4a" | "mp3" | "opus" | "aac"
            ) && !stem.trim().is_empty() =>
        {
            stem.trim()
        }
        _ => file_name.trim(),
    };
    let clean: String = base
        .chars()
        .map(|c| {
            if matches!(c, '<' | '>' | ':' | '"' | '/' | '\\' | '|' | '?' | '*') || c.is_control() {
                '_'
            } else {
                c
            }
        })
        .collect::<String>()
        .trim()
        .trim_end_matches('.')
        .to_string();
    if clean.is_empty() {
        format!("video_{}", Utc::now().timestamp())
    } else {
        clean.chars().take(96).collect()
    }
}

/// 托管运行 `yt-dlp` 子进程执行多线程分片拉取、续传与 FFmpeg 混流，实时回传进度与日志
#[allow(clippy::too_many_arguments)]
pub async fn execute_ytdlp_download(
    ytdlp_bin: PathBuf,
    ffmpeg_bin: Option<PathBuf>,
    proxy: ProxySettings,
    temp_dir: PathBuf,
    task: DownloadTask,
    effective_speed_limit_bps: Option<u64>,
    use_server_time: bool,
    progress: Arc<SharedYtDlpProgress>,
    event_tx: UnboundedSender<EngineEvent>,
    cancel_token: CancelToken,
) -> CoreResult<(PathBuf, String, u64)> {
    std::fs::create_dir_all(&task.save_dir)?;

    let format_selector = task
        .headers
        .extra
        .get(HEADER_EXTRA_YTDLP_FORMAT)
        .cloned()
        .unwrap_or_else(|| {
            if ffmpeg_bin.is_some() {
                "bv*+ba/b".into()
            } else {
                "b".into()
            }
        });
    let is_audio_only = format_selector.starts_with("ba");

    let stem = sanitize_ytdlp_stem(&task.file_name);
    let output_template = task
        .save_dir
        .join(format!("{stem}.%(ext)s"))
        .to_string_lossy()
        .into_owned();

    let mut cmd = Command::new(&ytdlp_bin);
    configure_hidden_command(&mut cmd);
    cmd.args([
        "--encoding",
        "utf-8",
        "--no-simulate",
        "--newline",
        "--continue",
        "--no-warnings",
        "--no-playlist",
    ]);
    cmd.arg("-N")
        .arg(task.max_threads.clamp(1, 32).to_string());
    cmd.arg("-f").arg(&format_selector);

    if let Some(ref ff) = ffmpeg_bin {
        cmd.arg("--ffmpeg-location").arg(ff);
        if !is_audio_only {
            cmd.args(["--merge-output-format", "mp4"]);
        }
    }

    if let Some(proxy_arg) = build_ytdlp_proxy_arg(&proxy) {
        cmd.arg("--proxy").arg(proxy_arg);
    }

    let cookie_file = task
        .headers
        .cookie
        .as_deref()
        .and_then(|c| write_temp_cookie_file(&temp_dir, &task.url, c));
    if let Some(ref cf) = cookie_file {
        cmd.arg("--cookies").arg(cf);
    }

    if let Some(ref r) = task.headers.referer {
        if !r.trim().is_empty() {
            cmd.arg("--referer").arg(r.trim());
        }
    }
    if let Some(ref ua) = task.headers.user_agent {
        if !ua.trim().is_empty() {
            cmd.arg("--user-agent").arg(ua.trim());
        }
    }
    if let Some(bps) = effective_speed_limit_bps.filter(|&v| v > 0) {
        cmd.arg("--limit-rate").arg(bps.to_string());
    }
    cmd.arg(if use_server_time {
        "--mtime"
    } else {
        "--no-mtime"
    });

    cmd.args([
        "--progress-template",
        "download:NEOJET_PROG|%(progress.downloaded_bytes)s|%(progress.total_bytes)s|%(progress.total_bytes_estimate)s|%(progress.speed)s|%(progress.eta)s|%(progress.fragment_index)s|%(progress.fragment_count)s",
        "--print",
        "after_move:NEOJET_FINAL_PATH|%(filepath)s",
        "-o",
    ])
    .arg(&output_template)
    .arg("--")
    .arg(task.url.trim())
    .stdin(Stdio::null())
    .stdout(Stdio::piped())
    .stderr(Stdio::piped())
    .kill_on_drop(true);

    emit_worker_log(
        &event_tx,
        task.id,
        0,
        LogLevel::Info,
        format!("启动 yt-dlp 引擎（格式: {format_selector}，并发分片: {}）...", task.max_threads.clamp(1, 32)),
    );

    let mut child = cmd
        .spawn()
        .map_err(|e| CoreError::YtDlp(format!("启动 yt-dlp 下载进程失败: {e}")))?;

    let stdout = child.stdout.take();
    let stderr = child.stderr.take();

    let final_path_slot: Arc<Mutex<Option<PathBuf>>> = Arc::new(Mutex::new(None));
    let stderr_tail: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));

    let stdout_task = stdout.map(|out| {
        let prog = Arc::clone(&progress);
        let fp_slot = Arc::clone(&final_path_slot);
        let tx = event_tx.clone();
        let tid = task.id;
        tokio::spawn(async move {
            let mut lines = BufReader::new(out).lines();
            while let Ok(Some(line)) = lines.next_line().await {
                if let Some(tick) = parse_ytdlp_progress_line(&line) {
                    prog.apply_tick(&tick);
                    continue;
                }
                if let Some(path_str) = line.trim().strip_prefix(YTDLP_FINAL_PATH_PREFIX) {
                    if !path_str.trim().is_empty() {
                        if let Ok(mut g) = fp_slot.lock() {
                            *g = Some(PathBuf::from(path_str.trim()));
                        }
                    }
                    continue;
                }
                let trimmed = line.trim();
                if !trimmed.is_empty()
                    && (trimmed.starts_with("[download]")
                        || trimmed.starts_with("[Merger]")
                        || trimmed.starts_with("[ExtractAudio]")
                        || trimmed.starts_with("[info]"))
                {
                    emit_worker_log(&tx, tid, 0, LogLevel::Info, trimmed.to_string());
                }
            }
        })
    });

    let stderr_task = stderr.map(|err| {
        let tail = Arc::clone(&stderr_tail);
        let tx = event_tx.clone();
        let tid = task.id;
        tokio::spawn(async move {
            let mut lines = BufReader::new(err).lines();
            while let Ok(Some(line)) = lines.next_line().await {
                let trimmed = line.trim();
                if trimmed.is_empty() {
                    continue;
                }
                if let Ok(mut g) = tail.lock() {
                    if g.len() >= 12 {
                        g.remove(0);
                    }
                    g.push(trimmed.to_string());
                }
                emit_worker_log(&tx, tid, 0, LogLevel::Warn, trimmed.to_string());
            }
        })
    });

    let status = tokio::select! {
        _ = cancel_token.cancelled() => {
            let _ = child.kill().await;
            let _ = child.wait().await;
            if let Some(cf) = cookie_file {
                let _ = tokio::fs::remove_file(cf).await;
            }
            return Err(CoreError::Cancelled);
        }
        res = child.wait() => {
            res.map_err(|e| CoreError::YtDlp(format!("等待 yt-dlp 进程失败: {e}")))?
        }
    };

    if let Some(h) = stdout_task {
        let _ = h.await;
    }
    if let Some(h) = stderr_task {
        let _ = h.await;
    }
    if let Some(cf) = cookie_file {
        let _ = tokio::fs::remove_file(cf).await;
    }

    if !status.success() {
        let tail_msg = stderr_tail
            .lock()
            .ok()
            .map(|v| v.join(" | "))
            .unwrap_or_default();
        let detail = if tail_msg.is_empty() {
            format!("yt-dlp 下载失败（退出码 {:?}）", status.code())
        } else {
            tail_msg
        };
        return Err(CoreError::YtDlp(detail));
    }

    let resolved_path = final_path_slot
        .lock()
        .ok()
        .and_then(|g| g.clone())
        .or_else(|| find_downloaded_file_fallback(&task.save_dir, &stem))
        .ok_or_else(|| CoreError::YtDlp("yt-dlp 执行完成但未定位到输出文件".into()))?;

    if use_server_time {
        if let Ok(mtime) = std::fs::metadata(&resolved_path).and_then(|m| m.modified()) {
            let _ = crate::disk::apply_server_file_time(&resolved_path, mtime);
        }
    }

    let final_size = tokio::fs::metadata(&resolved_path)
        .await
        .map(|m| m.len())
        .unwrap_or_else(|_| progress.snapshot().downloaded_bytes);
    let final_name = resolved_path
        .file_name()
        .map(|s| s.to_string_lossy().into_owned())
        .unwrap_or_else(|| task.file_name.clone());

    progress.mark_completed(final_size);
    Ok((resolved_path, final_name, final_size))
}

fn find_downloaded_file_fallback(save_dir: &Path, stem: &str) -> Option<PathBuf> {
    let entries = std::fs::read_dir(save_dir).ok()?;
    for entry in entries.flatten() {
        let p = entry.path();
        if !p.is_file() {
            continue;
        }
        let name = p.file_name()?.to_string_lossy();
        if name.starts_with(stem) && !name.ends_with(".part") && !name.ends_with(".ytdl") {
            return Some(p);
        }
    }
    None
}

fn emit_worker_log(
    tx: &UnboundedSender<EngineEvent>,
    task_id: TaskId,
    worker_id: u8,
    level: LogLevel,
    message: String,
) {
    let _ = tx.send(EngineEvent::WorkerLog {
        task_id,
        worker_id,
        timestamp: Utc::now().timestamp_millis(),
        level,
        message,
    });
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_build_netscape_cookie_content_and_proxy_args() {
        let cookie = build_netscape_cookie_content(
            "https://www.bilibili.com/video/BV1xx",
            "SESSDATA=abc123; bili_jct=def456",
        )
        .expect("netscape cookies");
        assert!(cookie.starts_with("# Netscape HTTP Cookie File\n"));
        assert!(cookie.contains(".www.bilibili.com\tTRUE\t/\tTRUE\t"));
        assert!(cookie.contains("\tSESSDATA\tabc123\n"));
        assert!(cookie.contains("\tbili_jct\tdef456\n"));

        assert_eq!(build_ytdlp_proxy_arg(&ProxySettings::no_proxy()), Some(String::new()));
        assert_eq!(build_ytdlp_proxy_arg(&ProxySettings::default()), None);
        let custom = ProxySettings {
            mode: ProxyMode::Custom,
            scheme: CustomProxyScheme::Socks5,
            host: "127.0.0.1".into(),
            port: 10808,
            username: "u".into(),
            password: "p".into(),
            bypass_list: String::new(),
        };
        assert_eq!(
            build_ytdlp_proxy_arg(&custom),
            Some("socks5h://u:p@127.0.0.1:10808".into())
        );
    }

    #[test]
    fn test_parse_ytdlp_dump_json_with_and_without_ffmpeg() {
        let json = r#"{
            "webpage_url": "https://example.com/watch?v=1",
            "title": "Sample 4K Video",
            "uploader": "Neojet Studio",
            "duration": 185.0,
            "is_live": false,
            "formats": [
                {"format_id": "140", "ext": "m4a", "vcodec": "none", "acodec": "mp4a.40.2", "abr": 128, "filesize": 3000000},
                {"format_id": "137", "ext": "mp4", "vcodec": "avc1", "acodec": "none", "height": 1080, "fps": 60, "tbr": 4500, "filesize": 80000000},
                {"format_id": "22", "ext": "mp4", "vcodec": "avc1", "acodec": "mp4a", "height": 720, "fps": 30, "tbr": 2200, "filesize": 40000000}
            ]
        }"#;

        let with_ff = parse_ytdlp_dump_json(json, "https://example.com/watch?v=1", true).unwrap();
        assert_eq!(with_ff.title, "Sample 4K Video");
        assert_eq!(with_ff.options[0].id_label, "best");
        assert_eq!(with_ff.options[0].format_selector, "bv*+ba/b");
        assert_eq!(with_ff.options[1].id_label, "1080p");
        assert_eq!(with_ff.options[1].estimated_size, Some(83_000_000));
        assert_eq!(with_ff.options[2].id_label, "720p");
        assert!(with_ff.options.last().unwrap().is_audio_only);

        let no_ff = parse_ytdlp_dump_json(json, "https://example.com/watch?v=1", false).unwrap();
        assert_eq!(no_ff.options[0].format_selector, "b");
        assert_eq!(no_ff.options[1].id_label, "720p");
        assert_eq!(no_ff.options[1].format_selector, "b[height<=720]/b");
    }

    #[test]
    fn test_parse_ytdlp_progress_template_lines() {
        let tick = parse_ytdlp_progress_line("NEOJET_PROG|524288|1048576|NA|262144.5|2|3|6")
            .expect("parse progress");
        assert_eq!(tick.downloaded_bytes, 524_288);
        assert_eq!(tick.total_bytes, Some(1_048_576));
        assert_eq!(tick.speed_bps, 262_145);
        assert_eq!(tick.eta_seconds, Some(2));
        assert_eq!(tick.frag_index, Some(3));
        assert_eq!(tick.frag_count, Some(6));
        assert!(parse_ytdlp_progress_line("[download] 50.0% of 1.00MiB").is_none());
    }

    #[test]
    fn test_parse_and_evaluate_ffmpeg_versions() {
        assert_eq!(
            parse_ffmpeg_version_line(
                "ffmpeg version 7.1-full_build-www.gyan.dev Copyright (c) 2000-2024"
            ),
            Some(("7.1-full_build-www.gyan.dev".into(), Some((7, 1))))
        );
        assert_eq!(
            parse_ffmpeg_version_line(
                "ffmpeg version n7.1-latest-win64-gpl-7.1 Copyright (c) 2000-2024"
            ),
            Some(("n7.1-latest-win64-gpl-7.1".into(), Some((7, 1))))
        );
        assert_eq!(
            parse_ffmpeg_version_line("ffmpeg version N-118015-gabcdef-20241201 Copyright"),
            Some(("N-118015-gabcdef-20241201".into(), None))
        );
        assert_eq!(
            parse_ffmpeg_version_line("ffmpeg version 6.0-essentials_build-www.gyan.dev"),
            Some(("6.0-essentials_build-www.gyan.dev".into(), Some((6, 0))))
        );
        assert_eq!(
            parse_ffmpeg_version_line("ffmpeg version 4.4.2 Copyright (c) 2000-2021"),
            Some(("4.4.2".into(), Some((4, 4))))
        );

        assert!(evaluate_ffmpeg_version_hint("7.1-full_build-www.gyan.dev").is_none());
        assert!(evaluate_ffmpeg_version_hint("n7.1-latest-win64-gpl-7.1").is_none());
        assert!(evaluate_ffmpeg_version_hint("N-118015-gabcdef-20241201").is_none());
        assert!(
            evaluate_ffmpeg_version_hint("6.0-essentials_build-www.gyan.dev")
                .is_some_and(|s| s.contains("7.1"))
        );
        assert!(evaluate_ffmpeg_version_hint("4.4.2").is_some_and(|s| s.contains("5.1")));
    }
}
