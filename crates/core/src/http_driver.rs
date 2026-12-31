use crate::disk::{RandomAccessFile, SegmentWriteBuffer, compute_worker_flush_chunk_bytes};
use crate::error::{CoreError, CoreResult};
use crate::ftp_driver::{
    download_ftp_segment, execute_ftp_unknown_size_download, probe_ftp_url,
};
use crate::limiter::HierarchicalLimiter;
use crate::model::*;
use crate::protocol::{EngineEvent, LogLevel};
use chrono::Utc;
use encoding_rs::GBK;
use futures_util::StreamExt;
use percent_encoding::percent_decode_str;
use reqwest::header::{
    HeaderMap, HeaderName, HeaderValue, ACCEPT_ENCODING, ACCEPT_RANGES, AUTHORIZATION,
    CONTENT_DISPOSITION, CONTENT_LENGTH, CONTENT_RANGE, COOKIE, ETAG, LAST_MODIFIED, RANGE,
    REFERER, USER_AGENT,
};
use std::str::FromStr;
use std::sync::atomic::{AtomicBool, AtomicU8, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::sync::mpsc::UnboundedSender;
use tokio_util_cancel::CancelToken;

/// 轻量取消令牌封装（避免额外引入外部依赖）
pub mod tokio_util_cancel {
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::Arc;
    use tokio::sync::Notify;

    #[derive(Clone, Default)]
    pub struct CancelToken {
        cancelled: Arc<AtomicBool>,
        notify: Arc<Notify>,
    }

    impl CancelToken {
        pub fn new() -> Self {
            Self::default()
        }

        pub fn cancel(&self) {
            self.cancelled.store(true, Ordering::SeqCst);
            self.notify.notify_waiters();
        }

        pub fn is_cancelled(&self) -> bool {
            self.cancelled.load(Ordering::SeqCst)
        }

        pub async fn cancelled(&self) {
            if self.is_cancelled() {
                return;
            }
            let notified = self.notify.notified();
            if self.is_cancelled() {
                return;
            }
            notified.await;
        }
    }
}

const DEFAULT_USER_AGENT: &str =
    concat!("Mozilla/5.0 (Windows NT 10.0; Win64; x64) Neojet/", env!("CARGO_PKG_VERSION"));
const MAX_SEGMENT_RETRIES: u8 = 5;
const HTTP_CLIENT_POOL_SIZE: usize = 4;
const STREAM_STALL_TIMEOUT: Duration = Duration::from_secs(15);

#[derive(Debug, Clone)]
pub struct ProbeMetadata {
    pub final_url: String,
    pub suggested_filename: Option<String>,
    pub total_size: Option<u64>,
    pub accept_ranges: bool,
    pub etag: Option<String>,
    pub last_modified: Option<String>,
}

/// 线程安全的运行时分片表，维护严格不重叠的分片区间不变式
pub struct SharedSegmentTable {
    inner: Mutex<SegmentTableInner>,
}

struct SegmentTableInner {
    segments: Vec<Segment>,
    flushed_bytes: Vec<u64>,
    retries: Vec<u8>,
}

#[derive(Debug, Clone)]
pub struct AssignedSegmentWork {
    pub seg_index: u16,
    pub start_offset: u64,
    pub initial_end: u64,
    pub stolen_from: Option<u16>,
}

impl SharedSegmentTable {
    pub fn new(mut initial_segments: Vec<Segment>) -> Self {
        for seg in &mut initial_segments {
            if seg.status == SegmentStatus::Active || seg.status == SegmentStatus::Error {
                if seg.current_byte <= seg.end_byte {
                    seg.status = SegmentStatus::Pending;
                } else {
                    seg.status = SegmentStatus::Completed;
                }
            }
        }
        let flushed_bytes = initial_segments.iter().map(|s| s.current_byte).collect();
        let len = initial_segments.len();
        Self {
            inner: Mutex::new(SegmentTableInner {
                segments: initial_segments,
                flushed_bytes,
                retries: vec![0; len],
            }),
        }
    }

    pub fn snapshot(&self) -> (u64, Vec<Segment>) {
        let guard = self.inner.lock().expect("segment table mutex poisoned");
        let downloaded = guard.segments.iter().map(Segment::downloaded).sum();
        (downloaded, guard.segments.clone())
    }

    /// 返回严格已物理落盘的双水位断点快照（供 SQLite 1 秒定时刷库与异常恢复使用）
    pub fn persisted_snapshot(&self) -> (u64, Vec<Segment>) {
        let guard = self.inner.lock().expect("segment table mutex poisoned");
        let mut persisted = Vec::with_capacity(guard.segments.len());
        let mut downloaded: u64 = 0;
        for (i, seg) in guard.segments.iter().enumerate() {
            let mut copy = seg.clone();
            let flushed = guard
                .flushed_bytes
                .get(i)
                .copied()
                .unwrap_or(seg.start_byte)
                .clamp(seg.start_byte, seg.end_byte.saturating_add(1));
            copy.current_byte = flushed;
            if copy.status == SegmentStatus::Completed && flushed <= copy.end_byte {
                copy.status = SegmentStatus::Pending;
            }
            downloaded = downloaded.saturating_add(copy.downloaded());
            persisted.push(copy);
        }
        (downloaded, persisted)
    }

    pub fn confirm_flushed(&self, seg_index: u16, flushed_offset: u64) {
        let mut guard = self.inner.lock().expect("segment table mutex poisoned");
        let idx = seg_index as usize;
        if let Some(seg) = guard.segments.get(idx) {
            let clamped = flushed_offset.clamp(seg.start_byte, seg.end_byte.saturating_add(1));
            if let Some(slot) = guard.flushed_bytes.get_mut(idx) {
                if clamped > *slot {
                    *slot = clamped;
                }
            }
        }
    }

    pub fn rollback_unflushed(&self, seg_index: u16) -> u8 {
        let mut guard = self.inner.lock().expect("segment table mutex poisoned");
        let idx = seg_index as usize;
        let flushed = guard.flushed_bytes.get(idx).copied().unwrap_or(0);
        let completed = {
            let seg = &mut guard.segments[idx];
            seg.current_byte = flushed.clamp(seg.start_byte, seg.end_byte.saturating_add(1));
            if seg.current_byte > seg.end_byte {
                seg.status = SegmentStatus::Completed;
                true
            } else {
                seg.status = SegmentStatus::Error;
                false
            }
        };
        if completed {
            return 0;
        }
        guard.retries[idx] = guard.retries[idx].saturating_add(1);
        guard.retries[idx]
    }

    pub fn is_all_completed(&self) -> bool {
        let guard = self.inner.lock().expect("segment table mutex poisoned");
        !guard.segments.is_empty()
            && guard
                .segments
                .iter()
                .all(|s| s.status == SegmentStatus::Completed)
    }

    /// 领取待处理分片，或对当前剩余量最大的活跃分片执行动态对半窃取 (Work-Stealing)
    pub fn acquire_work(&self) -> Option<AssignedSegmentWork> {
        self.acquire_work_for_parts(None, 0)
    }

    /// 根据 Peer 的 `OP_FILESTATUS` 分块位图领取或对半窃取可用分片
    pub fn acquire_work_for_parts(
        &self,
        part_bitmap: Option<&[bool]>,
        part_size: u64,
    ) -> Option<AssignedSegmentWork> {
        let can_serve = |offset: u64| -> bool {
            match part_bitmap {
                None => true,
                Some(_) if part_size == 0 => true,
                Some(bm) => {
                    let idx = (offset / part_size) as usize;
                    bm.get(idx).copied().unwrap_or(false)
                }
            }
        };

        let mut guard = self.inner.lock().expect("segment table mutex poisoned");

        // 1. 优先领取 Pending 或未超过重试次数的 Error 分片
        for i in 0..guard.segments.len() {
            let can_pick = match guard.segments[i].status {
                SegmentStatus::Pending => true,
                SegmentStatus::Error => guard.retries[i] < MAX_SEGMENT_RETRIES,
                _ => false,
            };
            if can_pick {
                if guard.segments[i].current_byte > guard.segments[i].end_byte {
                    guard.segments[i].status = SegmentStatus::Completed;
                    continue;
                }
                if !can_serve(guard.segments[i].current_byte) {
                    continue;
                }
                guard.segments[i].status = SegmentStatus::Active;
                let seg = &guard.segments[i];
                return Some(AssignedSegmentWork {
                    seg_index: seg.index,
                    start_offset: seg.current_byte,
                    initial_end: seg.end_byte,
                    stolen_from: None,
                });
            }
        }

        // 2. 无待领分片时，扫描所有 Active 分片寻找剩余量最大的目标进行对半切分
        let mut best_idx: Option<usize> = None;
        let mut best_remaining: u64 = 0;

        for (i, seg) in guard.segments.iter().enumerate() {
            if seg.status == SegmentStatus::Active {
                let rem = seg.remaining();
                let mid = seg.current_byte + rem / 2;
                if rem >= 2 * MIN_SPLIT_SIZE && rem > best_remaining && can_serve(mid) {
                    best_remaining = rem;
                    best_idx = Some(i);
                }
            }
        }

        let target_i = best_idx?;
        let old_end = guard.segments[target_i].end_byte;
        let cur = guard.segments[target_i].current_byte;
        let stolen_from_index = guard.segments[target_i].index;
        let mid = cur + (old_end - cur + 1) / 2;

        // 原子收窄原分片上界
        guard.segments[target_i].end_byte = mid - 1;

        let new_index = guard.segments.len() as u16;
        guard.segments.push(Segment {
            index: new_index,
            start_byte: mid,
            current_byte: mid,
            end_byte: old_end,
            status: SegmentStatus::Active,
        });
        guard.flushed_bytes.push(mid);
        guard.retries.push(0);

        Some(AssignedSegmentWork {
            seg_index: new_index,
            start_offset: mid,
            initial_end: old_end,
            stolen_from: Some(stolen_from_index),
        })
    }

    pub fn current_segment_bounds(&self, seg_index: u16) -> Option<(u64, u64)> {
        let guard = self.inner.lock().expect("segment table mutex poisoned");
        let seg = guard.segments.get(seg_index as usize)?;
        if seg.current_byte > seg.end_byte {
            None
        } else {
            Some((seg.current_byte, seg.end_byte))
        }
    }

    /// 认领当前收到的网络数据块写入区间，返回 (允许写入的字节数, 该分片是否已触达上界完成)
    pub fn claim_chunk(&self, seg_index: u16, expected_offset: u64, chunk_len: usize) -> (usize, bool) {
        let mut guard = self.inner.lock().expect("segment table mutex poisoned");
        let seg = &mut guard.segments[seg_index as usize];
        if expected_offset > seg.end_byte {
            seg.status = SegmentStatus::Completed;
            return (0, true);
        }

        let max_writable = (seg.end_byte - expected_offset + 1) as usize;
        let write_len = chunk_len.min(max_writable);
        seg.current_byte = expected_offset + write_len as u64;

        let completed = seg.current_byte > seg.end_byte;
        if completed {
            seg.status = SegmentStatus::Completed;
        }
        (write_len, completed)
    }

    /// 当磁盘写入或网络流中途异常时回滚偏移或记录重试计数
    pub fn mark_failure(&self, seg_index: u16, rollback_to: Option<u64>) -> u8 {
        let mut guard = self.inner.lock().expect("segment table mutex poisoned");
        let idx = seg_index as usize;
        if let Some(pos) = rollback_to {
            guard.segments[idx].current_byte = pos;
        }
        if guard.segments[idx].current_byte > guard.segments[idx].end_byte {
            guard.segments[idx].status = SegmentStatus::Completed;
            return 0;
        }
        guard.retries[idx] = guard.retries[idx].saturating_add(1);
        guard.segments[idx].status = SegmentStatus::Error;
        guard.retries[idx]
    }

    pub fn mark_paused(&self, seg_index: u16) {
        let mut guard = self.inner.lock().expect("segment table mutex poisoned");
        let seg = &mut guard.segments[seg_index as usize];
        if seg.status == SegmentStatus::Active {
            if seg.current_byte > seg.end_byte {
                seg.status = SegmentStatus::Completed;
            } else {
                seg.status = SegmentStatus::Pending;
            }
        }
    }

    /// P2P Peer 断线或排队超时时，将未完成的 `Active` 分片无损退回 `Pending`（不消耗重试配额）
    pub fn release_to_pending(&self, seg_index: u16) {
        self.mark_paused(seg_index);
    }
}

/// 4 实例条带化 HTTP 客户端池：让多线程分片分散到多条独立 TCP/TLS 连接上，避免单 HTTP/2 连接队头阻塞
#[derive(Clone)]
pub struct HttpClientPool {
    clients: Arc<Vec<reqwest::Client>>,
}

impl HttpClientPool {
    pub fn new(proxy: &ProxySettings) -> CoreResult<Self> {
        let mut clients = Vec::with_capacity(HTTP_CLIENT_POOL_SIZE);
        for _ in 0..HTTP_CLIENT_POOL_SIZE {
            clients.push(build_http_client(proxy)?);
        }
        Ok(Self {
            clients: Arc::new(clients),
        })
    }

    pub fn from_single(client: reqwest::Client) -> Self {
        Self {
            clients: Arc::new(vec![client]),
        }
    }

    pub fn primary(&self) -> &reqwest::Client {
        &self.clients[0]
    }

    pub fn pick(&self, worker_id: u8) -> &reqwest::Client {
        let idx = usize::from(worker_id.saturating_sub(1)) % self.clients.len();
        &self.clients[idx]
    }
}

pub fn build_http_client(proxy: &ProxySettings) -> CoreResult<reqwest::Client> {
    let mut builder = reqwest::Client::builder()
        .connect_timeout(Duration::from_secs(15))
        .read_timeout(Duration::from_secs(30))
        .redirect(reqwest::redirect::Policy::limited(10))
        .tcp_nodelay(true)
        .tcp_keepalive(Duration::from_secs(30))
        .pool_idle_timeout(Duration::from_secs(90))
        .pool_max_idle_per_host(32)
        .http2_adaptive_window(true)
        .http2_initial_stream_window_size(4 * 1024 * 1024)
        .http2_initial_connection_window_size(16 * 1024 * 1024)
        .http2_keep_alive_interval(Duration::from_secs(20))
        .http2_keep_alive_while_idle(true);

    match proxy.mode {
        ProxyMode::NoProxy => {
            builder = builder.no_proxy();
        }
        ProxyMode::System => {
            // 默认启用 reqwest system-proxy（自动读取 Windows Internet Settings 注册表与环境变量）
        }
        ProxyMode::Custom => {
            let endpoint = proxy
                .custom_endpoint_url()
                .map_err(CoreError::UnsupportedTarget)?;
            let mut req_proxy = reqwest::Proxy::all(&endpoint)?;
            if !proxy.username.trim().is_empty() || !proxy.password.is_empty() {
                req_proxy = req_proxy.basic_auth(proxy.username.trim(), &proxy.password);
            }
            if let Some(bypass_csv) = proxy.normalized_bypass_csv() {
                req_proxy = req_proxy.no_proxy(reqwest::NoProxy::from_string(&bypass_csv));
            }
            builder = builder.proxy(req_proxy);
        }
    }

    Ok(builder.build()?)
}

fn build_header_map(headers: &RequestHeaders, disable_compression: bool) -> HeaderMap {
    let mut map = HeaderMap::new();
    let ua = headers
        .user_agent
        .as_deref()
        .unwrap_or(DEFAULT_USER_AGENT);
    if let Ok(v) = HeaderValue::from_str(ua) {
        map.insert(USER_AGENT, v);
    }
    if let Some(referer) = &headers.referer {
        if let Ok(v) = HeaderValue::from_str(referer) {
            map.insert(REFERER, v);
        }
    }
    if let Some(cookie) = &headers.cookie {
        if let Ok(v) = HeaderValue::from_str(cookie) {
            map.insert(COOKIE, v);
        }
    }
    if let Some(auth) = &headers.authorization {
        if let Ok(v) = HeaderValue::from_str(auth) {
            map.insert(AUTHORIZATION, v);
        }
    }
    if disable_compression {
        // Range 分片下载禁用传输层动态压缩，确保字节偏移与原始文件严格 1:1 对应
        map.insert(ACCEPT_ENCODING, HeaderValue::from_static("identity"));
    }
    for (k, v) in &headers.extra {
        if let (Ok(name), Ok(val)) = (HeaderName::from_str(k), HeaderValue::from_str(v)) {
            map.insert(name, val);
        }
    }
    map
}

/// 统一探测 HTTP / HTTPS / FTP / FTPS 源；当主链接探测失败且配置了多镜像源时自动回退至首个可用镜像
pub async fn probe_task_sources(
    client: &reqwest::Client,
    primary_url: &str,
    mirror_urls: &[String],
    headers: &RequestHeaders,
) -> CoreResult<ProbeMetadata> {
    let mut candidates = Vec::with_capacity(1 + mirror_urls.len());
    candidates.push(primary_url.trim().to_string());
    for m in mirror_urls {
        let trimmed = m.trim();
        if !trimmed.is_empty() && !candidates.iter().any(|c| c == trimmed) {
            candidates.push(trimmed.to_string());
        }
    }

    let mut last_err: Option<CoreError> = None;
    for candidate in candidates {
        let res = match ProtocolKind::detect(&candidate) {
            ProtocolKind::Ftp => probe_ftp_url(&candidate).await,
            ProtocolKind::Http => probe_url(client, &candidate, headers).await,
            ProtocolKind::BitTorrent => Err(CoreError::UnsupportedTarget(
                "BT/磁力任务请由 BtDriver 调度".into(),
            )),
            ProtocolKind::Ed2k => Err(CoreError::UnsupportedTarget(
                "eD2k 任务请由 Ed2kDriver 调度".into(),
            )),
            ProtocolKind::YtDlp => Err(CoreError::UnsupportedTarget(
                "yt-dlp 任务请由 YtDlpDriver 调度".into(),
            )),
        };
        match res {
            Ok(meta) => return Ok(meta),
            Err(e) => last_err = Some(e),
        }
    }

    Err(last_err.unwrap_or_else(|| CoreError::UnsupportedTarget("无有效下载源".into())))
}

/// 探测目标 HTTP/HTTPS URL：优先使用 `GET + Range: bytes=0-0`，对不支持 Range 的服务器自动回退普通 GET
pub async fn probe_url(
    client: &reqwest::Client,
    raw_url: &str,
    headers: &RequestHeaders,
) -> CoreResult<ProbeMetadata> {
    let _parsed = url::Url::parse(raw_url)
        .map_err(|e| CoreError::InvalidUrl(raw_url.to_string(), e))?;

    let mut req_headers = build_header_map(headers, true);
    req_headers.insert(RANGE, HeaderValue::from_static("bytes=0-0"));

    let resp = client
        .get(raw_url)
        .headers(req_headers)
        .send()
        .await?;

    if resp.status() == reqwest::StatusCode::PARTIAL_CONTENT {
        let final_url = resp.url().to_string();
        let h = resp.headers();
        let total_size = parse_content_range_total(h).or_else(|| parse_content_length(h));
        let suggested_filename = extract_filename(h, &final_url);
        let etag = header_to_string(h, ETAG);
        let last_modified = header_to_string(h, LAST_MODIFIED);
        return Ok(ProbeMetadata {
            final_url,
            suggested_filename,
            total_size,
            accept_ranges: total_size.is_some(),
            etag,
            last_modified,
        });
    }

    if resp.status().is_success() {
        let final_url = resp.url().to_string();
        let h = resp.headers();
        let total_size = parse_content_length(h);
        let accept_ranges = h
            .get(ACCEPT_RANGES)
            .and_then(|v| v.to_str().ok())
            .map(|s| s.eq_ignore_ascii_case("bytes"))
            .unwrap_or(false)
            && total_size.is_some();
        let suggested_filename = extract_filename(h, &final_url);
        let etag = header_to_string(h, ETAG);
        let last_modified = header_to_string(h, LAST_MODIFIED);
        return Ok(ProbeMetadata {
            final_url,
            suggested_filename,
            total_size,
            accept_ranges,
            etag,
            last_modified,
        });
    }

    // 某些服务器拒绝 Range: bytes=0-0，回退无 Range 的普通 GET 探测头信息
    let fallback_headers = build_header_map(headers, true);
    let resp_fb = client.get(raw_url).headers(fallback_headers).send().await?;
    if !resp_fb.status().is_success() {
        return Err(CoreError::HttpStatus(resp_fb.status().as_u16()));
    }

    let final_url = resp_fb.url().to_string();
    let h = resp_fb.headers();
    let total_size = parse_content_length(h);
    let accept_ranges = h
        .get(ACCEPT_RANGES)
        .and_then(|v| v.to_str().ok())
        .map(|s| s.eq_ignore_ascii_case("bytes"))
        .unwrap_or(false)
        && total_size.is_some();

    Ok(ProbeMetadata {
        suggested_filename: extract_filename(h, &final_url),
        final_url,
        total_size,
        accept_ranges,
        etag: header_to_string(h, ETAG),
        last_modified: header_to_string(h, LAST_MODIFIED),
    })
}

/// 根据文件总大小与最大线程数生成初始等分分片列表
pub fn plan_initial_segments(total_size: u64, accept_ranges: bool, max_threads: u8) -> Vec<Segment> {
    if total_size == 0 {
        return Vec::new();
    }
    if !accept_ranges || max_threads <= 1 || total_size < MIN_SPLIT_SIZE * 2 {
        return vec![Segment {
            index: 0,
            start_byte: 0,
            current_byte: 0,
            end_byte: total_size - 1,
            status: SegmentStatus::Pending,
        }];
    }

    let max_by_size = (total_size / MIN_SPLIT_SIZE).max(1) as u8;
    let count = max_threads.clamp(1, 32).min(max_by_size) as u64;
    let chunk_size = total_size / count;

    let mut segments = Vec::with_capacity(count as usize);
    for i in 0..count {
        let start = i * chunk_size;
        let end = if i == count - 1 {
            total_size - 1
        } else {
            (i + 1) * chunk_size - 1
        };
        segments.push(Segment {
            index: i as u16,
            start_byte: start,
            current_byte: start,
            end_byte: end,
            status: SegmentStatus::Pending,
        });
    }
    segments
}

struct MirrorEntry {
    url: String,
    host_tag: String,
    protocol: ProtocolKind,
    failures: AtomicU8,
    quarantined: AtomicBool,
}

/// MHT (Multi-server Hyper-threading) 多镜像源调度池：支持 HTTP/HTTPS 与 FTP/FTPS 混合并发条带化与故障隔离漂移
pub struct MirrorSourcePool {
    entries: Vec<MirrorEntry>,
}

impl MirrorSourcePool {
    pub fn from_task(task: &DownloadTask) -> Self {
        let primary = task
            .final_url
            .clone()
            .unwrap_or_else(|| task.url.clone());

        let mut raw_urls = Vec::with_capacity(1 + task.mirror_urls.len());
        raw_urls.push(primary);
        for m in &task.mirror_urls {
            let trimmed = m.trim();
            if !trimmed.is_empty()
                && !raw_urls.iter().any(|u| u == trimmed)
                && matches!(
                    ProtocolKind::detect(trimmed),
                    ProtocolKind::Http | ProtocolKind::Ftp
                )
            {
                raw_urls.push(trimmed.to_string());
            }
        }

        let entries = raw_urls
            .into_iter()
            .enumerate()
            .map(|(idx, u)| {
                let protocol = ProtocolKind::detect(&u);
                let host = url::Url::parse(&u)
                    .ok()
                    .and_then(|parsed| {
                        let h = parsed.host_str()?.to_string();
                        match parsed.port() {
                            Some(p) => Some(format!("{h}:{p}")),
                            None => Some(h),
                        }
                    })
                    .unwrap_or_else(|| format!("源#{}", idx + 1));
                let host_tag = if idx == 0 {
                    format!("主源 {host}")
                } else {
                    format!("镜像#{idx} {host}")
                };
                MirrorEntry {
                    url: u,
                    host_tag,
                    protocol,
                    failures: AtomicU8::new(0),
                    quarantined: AtomicBool::new(false),
                }
            })
            .collect();

        Self { entries }
    }

    pub fn len(&self) -> usize {
        self.entries.len()
    }

    pub fn is_multi_mirror(&self) -> bool {
        self.entries.len() > 1
    }

    fn pick_healthy(&self, worker_id: u8, attempt: usize) -> Option<(usize, &MirrorEntry)> {
        if self.entries.is_empty() {
            return None;
        }
        let n = self.entries.len();
        let start = (usize::from(worker_id.saturating_sub(1)) + attempt) % n;
        for step in 0..n {
            let idx = (start + step) % n;
            if !self.entries[idx].quarantined.load(Ordering::Relaxed) {
                return Some((idx, &self.entries[idx]));
            }
        }
        None
    }

    /// 记录某个源下载失败；若池内仍存在其他健康源，则在连续失败或致命状态码时自动隔离坏源返回 `true`
    fn report_failure(&self, idx: usize, err: &CoreError) -> bool {
        if self.entries.len() <= 1 {
            return false;
        }
        let has_other_healthy = self
            .entries
            .iter()
            .enumerate()
            .any(|(i, e)| i != idx && !e.quarantined.load(Ordering::Relaxed));
        if !has_other_healthy {
            return false;
        }

        let count = self.entries[idx]
            .failures
            .fetch_add(1, Ordering::Relaxed)
            .saturating_add(1);

        let immediate_quarantine = matches!(
            err,
            CoreError::HttpStatus(400..=599) | CoreError::InvalidUrl(_, _) | CoreError::UnsupportedTarget(_)
        );

        if immediate_quarantine || count >= 1 {
            self.entries[idx].quarantined.store(true, Ordering::Relaxed);
            return true;
        }
        false
    }
}

/// 执行多线程分片下载（带动态对半窃取 + 写后置双缓冲聚合 + MHT HTTP/FTP 多镜像并发与故障自动漂移）
#[allow(clippy::too_many_arguments)]
pub async fn execute_segmented_download(
    client_pool: HttpClientPool,
    task: DownloadTask,
    seg_table: Arc<SharedSegmentTable>,
    disk: RandomAccessFile,
    limiter: HierarchicalLimiter,
    disk_cache_mb: u32,
    event_tx: UnboundedSender<EngineEvent>,
    cancel_token: CancelToken,
) -> CoreResult<()> {
    let mirror_pool = Arc::new(MirrorSourcePool::from_task(&task));

    let worker_count = if task.accept_ranges {
        task.max_threads.clamp(1, 32)
    } else {
        1
    };
    let flush_chunk_bytes = compute_worker_flush_chunk_bytes(disk_cache_mb, worker_count);

    if mirror_pool.is_multi_mirror() {
        emit_worker_log(
            &event_tx,
            task.id,
            0,
            LogLevel::Info,
            format!(
                "已启用 MHT 多镜像超线程加速，共挂载 {} 个下载源并发条带化传输",
                mirror_pool.len()
            ),
        );
    }

    let mut handles = Vec::with_capacity(worker_count as usize);
    for worker_id in 1..=worker_count {
        let client_c = client_pool.pick(worker_id).clone();
        let pool_c = Arc::clone(&mirror_pool);
        let headers_c = task.headers.clone();
        let accept_ranges = task.accept_ranges;
        let table_c = Arc::clone(&seg_table);
        let disk_c = disk.clone();
        let limiter_c = limiter.clone();
        let tx_c = event_tx.clone();
        let cancel_c = cancel_token.clone();
        let task_id = task.id;

        handles.push(tokio::spawn(async move {
            run_segment_worker(
                worker_id,
                task_id,
                client_c,
                pool_c,
                headers_c,
                accept_ranges,
                table_c,
                disk_c,
                limiter_c,
                flush_chunk_bytes,
                tx_c,
                cancel_c,
            )
            .await
        }));
    }

    let mut first_err: Option<CoreError> = None;
    for h in handles {
        match h.await {
            Ok(Ok(())) => {}
            Ok(Err(CoreError::Cancelled)) => {
                if first_err.is_none() {
                    first_err = Some(CoreError::Cancelled);
                }
            }
            Ok(Err(e)) => {
                cancel_token.cancel();
                first_err = Some(e);
            }
            Err(join_err) => {
                cancel_token.cancel();
                first_err = Some(CoreError::Internal(format!("下载协程崩溃: {join_err}")));
            }
        }
    }

    if cancel_token.is_cancelled() {
        if let Some(err) = first_err {
            return Err(err);
        }
        return Err(CoreError::Cancelled);
    }

    if let Some(err) = first_err {
        return Err(err);
    }

    if !seg_table.is_all_completed() {
        return Err(CoreError::Internal("部分分片未能完成下载".into()));
    }

    disk.sync_data().await?;
    Ok(())
}

#[allow(clippy::too_many_arguments)]
async fn run_segment_worker(
    worker_id: u8,
    task_id: TaskId,
    client: reqwest::Client,
    mirror_pool: Arc<MirrorSourcePool>,
    headers: RequestHeaders,
    accept_ranges: bool,
    seg_table: Arc<SharedSegmentTable>,
    disk: RandomAccessFile,
    limiter: HierarchicalLimiter,
    flush_chunk_bytes: usize,
    event_tx: UnboundedSender<EngineEvent>,
    cancel_token: CancelToken,
) -> CoreResult<()> {
    let mut dispatch_round: usize = 0;

    loop {
        if cancel_token.is_cancelled() {
            return Err(CoreError::Cancelled);
        }

        let Some(mut work) = seg_table.acquire_work() else {
            // 当前已无待领分片且无满足 >= 2 * MIN_SPLIT_SIZE 的可窃取分片，该 Worker 功成身退
            return Ok(());
        };

        // 在同一分片内支持坏镜像无缝漂移（不浪费分片重试配额）
        loop {
            let Some((src_idx, src)) = mirror_pool.pick_healthy(worker_id, dispatch_round) else {
                return Err(CoreError::Internal("所有主源与镜像源均不可用".into()));
            };
            dispatch_round = dispatch_round.wrapping_add(1);

            let src_prefix = if mirror_pool.is_multi_mirror() {
                format!("[{}] ", src.host_tag)
            } else {
                String::new()
            };

            if let Some(victim) = work.stolen_from.take() {
                emit_worker_log(
                    &event_tx,
                    task_id,
                    worker_id,
                    LogLevel::Info,
                    format!(
                        "{src_prefix}动态窃取分片 #{victim} 后半段 -> 新分片 #{} [{}..={}]",
                        work.seg_index, work.start_offset, work.initial_end
                    ),
                );
            } else {
                emit_worker_log(
                    &event_tx,
                    task_id,
                    worker_id,
                    LogLevel::Info,
                    format!(
                        "{src_prefix}开始下载分片 #{} 偏移 [{}-{}]",
                        work.seg_index, work.start_offset, work.initial_end
                    ),
                );
            }

            let res = match src.protocol {
                ProtocolKind::Ftp => {
                    download_ftp_segment(
                        &src.url,
                        accept_ranges,
                        &work,
                        &seg_table,
                        &disk,
                        &limiter,
                        flush_chunk_bytes,
                        &cancel_token,
                    )
                    .await
                }
                _ => {
                    download_single_assignment(
                        &client,
                        &src.url,
                        &headers,
                        accept_ranges,
                        &work,
                        &seg_table,
                        &disk,
                        &limiter,
                        flush_chunk_bytes,
                        &cancel_token,
                    )
                    .await
                }
            };

            match res {
                Ok(()) => {
                    emit_worker_log(
                        &event_tx,
                        task_id,
                        worker_id,
                        LogLevel::Info,
                        format!("{src_prefix}分片 #{} 下载完成", work.seg_index),
                    );
                    break;
                }
                Err(CoreError::Cancelled) => {
                    seg_table.mark_paused(work.seg_index);
                    return Err(CoreError::Cancelled);
                }
                Err(err) => {
                    if mirror_pool.report_failure(src_idx, &err) {
                        emit_worker_log(
                            &event_tx,
                            task_id,
                            worker_id,
                            LogLevel::Warn,
                            format!(
                                "源 [{}] 异常 ({err})，已自动隔离并漂移至健康镜像继续分片 #{}",
                                src.host_tag, work.seg_index
                            ),
                        );
                        // 从该分片当前最新已落盘字节无缝接续到新镜像
                        if let Some((cur_start, cur_end)) =
                            seg_table.current_segment_bounds(work.seg_index)
                        {
                            work.start_offset = cur_start;
                            work.initial_end = cur_end;
                            continue;
                        } else {
                            // 该分片实际上已被写满完成
                            break;
                        }
                    }

                    let retries = seg_table.mark_failure(work.seg_index, None);
                    emit_worker_log(
                        &event_tx,
                        task_id,
                        worker_id,
                        LogLevel::Warn,
                        format!(
                            "{src_prefix}分片 #{} 异常 (第 {retries}/{MAX_SEGMENT_RETRIES} 次重试): {err}",
                            work.seg_index
                        ),
                    );
                    if retries >= MAX_SEGMENT_RETRIES {
                        return Err(err);
                    }
                    let backoff = Duration::from_millis(300 * u64::from(retries));
                    tokio::select! {
                        _ = cancel_token.cancelled() => {
                            seg_table.mark_paused(work.seg_index);
                            return Err(CoreError::Cancelled);
                        }
                        _ = tokio::time::sleep(backoff) => {}
                    }
                    break;
                }
            }
        }
    }
}

#[allow(clippy::too_many_arguments)]
pub(crate) async fn download_single_assignment(
    client: &reqwest::Client,
    url: &str,
    headers: &RequestHeaders,
    accept_ranges: bool,
    work: &AssignedSegmentWork,
    seg_table: &Arc<SharedSegmentTable>,
    disk: &RandomAccessFile,
    limiter: &HierarchicalLimiter,
    flush_chunk_bytes: usize,
    cancel_token: &CancelToken,
) -> CoreResult<()> {
    let mut req_headers = build_header_map(headers, accept_ranges);
    if accept_ranges {
        let range_val = format!("bytes={}-{}", work.start_offset, work.initial_end);
        req_headers.insert(
            RANGE,
            HeaderValue::from_str(&range_val)
                .map_err(|_| CoreError::Internal("非法 Range 请求头".into()))?,
        );
    }

    let resp = tokio::select! {
        _ = cancel_token.cancelled() => return Err(CoreError::Cancelled),
        r = client.get(url).headers(req_headers).send() => r?,
    };

    let status = resp.status();
    if !status.is_success() {
        return Err(CoreError::HttpStatus(status.as_u16()));
    }
    // 当请求起始偏移 > 0 时，服务端必须返回 206 Partial Content，否则会把文件头写进中间偏移造成文件损坏
    if work.start_offset > 0 && status != reqwest::StatusCode::PARTIAL_CONTENT {
        return Err(CoreError::HttpStatus(status.as_u16()));
    }

    let table_for_flush = Arc::clone(seg_table);
    let seg_idx = work.seg_index;
    let mut write_buf = SegmentWriteBuffer::new(disk.clone(), flush_chunk_bytes, move |end| {
        table_for_flush.confirm_flushed(seg_idx, end);
    });

    let mut stream = resp.bytes_stream();
    let mut offset = work.start_offset;
    let mut stream_err: Option<CoreError> = None;

    loop {
        let maybe_chunk = tokio::select! {
            _ = cancel_token.cancelled() => {
                stream_err = Some(CoreError::Cancelled);
                break;
            }
            item = tokio::time::timeout(STREAM_STALL_TIMEOUT, stream.next()) => {
                match item {
                    Ok(v) => v,
                    Err(_) => {
                        stream_err = Some(CoreError::Io(std::io::Error::new(
                            std::io::ErrorKind::TimedOut,
                            "HTTP 数据流 15 秒无响应，自动重连",
                        )));
                        break;
                    }
                }
            }
        };

        let Some(chunk_res) = maybe_chunk else {
            break;
        };
        let chunk = match chunk_res {
            Ok(c) => c,
            Err(e) => {
                stream_err = Some(e.into());
                break;
            }
        };
        if chunk.is_empty() {
            continue;
        }

        let (write_len, reached_end) =
            seg_table.claim_chunk(work.seg_index, offset, chunk.len());

        if write_len > 0 {
            limiter.acquire(write_len).await;
            if let Err(io_err) = write_buf.write(offset, &chunk[..write_len]).await {
                let _ = write_buf.finish().await;
                seg_table.rollback_unflushed(work.seg_index);
                return Err(io_err);
            }
            offset += write_len as u64;
        }

        if reached_end {
            // 若该分片后半段已被其他空闲线程动态窃取，主动断开多余连接并刷盘收尾
            break;
        }
    }

    if let Err(flush_err) = write_buf.finish().await {
        seg_table.rollback_unflushed(work.seg_index);
        return Err(flush_err);
    }

    if let Some(err) = stream_err {
        return Err(err);
    }

    // 校验流自然结束时是否确实写完了本分片（防止服务端提前静默断流）
    let (_, reached_end) = seg_table.claim_chunk(work.seg_index, offset, 0);
    if !reached_end {
        return Err(CoreError::Io(std::io::Error::new(
            std::io::ErrorKind::UnexpectedEof,
            "HTTP 响应流提前断开",
        )));
    }

    Ok(())
}

/// 单线程流式下载（用于未知总大小 `total_size == None` 的动态流或无 SIZE 的 FTP 响应）
pub async fn execute_unknown_size_download(
    client: reqwest::Client,
    task: DownloadTask,
    downloaded_counter: Arc<std::sync::atomic::AtomicU64>,
    disk: RandomAccessFile,
    limiter: HierarchicalLimiter,
    disk_cache_mb: u32,
    cancel_token: CancelToken,
) -> CoreResult<u64> {
    let flush_chunk_bytes = compute_worker_flush_chunk_bytes(disk_cache_mb, 1);
    let target_url = task.final_url.as_deref().unwrap_or(&task.url);
    if ProtocolKind::detect(target_url) == ProtocolKind::Ftp {
        return execute_ftp_unknown_size_download(
            target_url,
            downloaded_counter,
            disk,
            limiter,
            flush_chunk_bytes,
            cancel_token,
        )
        .await;
    }

    let req_headers = build_header_map(&task.headers, false);

    let resp = tokio::select! {
        _ = cancel_token.cancelled() => return Err(CoreError::Cancelled),
        r = client.get(target_url).headers(req_headers).send() => r?,
    };

    if !resp.status().is_success() {
        return Err(CoreError::HttpStatus(resp.status().as_u16()));
    }

    let mut write_buf = SegmentWriteBuffer::new(disk.clone(), flush_chunk_bytes, |_| {});
    let mut stream = resp.bytes_stream();
    let mut offset: u64 = 0;
    let mut stream_err: Option<CoreError> = None;

    loop {
        let maybe_chunk = tokio::select! {
            _ = cancel_token.cancelled() => {
                stream_err = Some(CoreError::Cancelled);
                break;
            }
            item = tokio::time::timeout(STREAM_STALL_TIMEOUT, stream.next()) => {
                match item {
                    Ok(v) => v,
                    Err(_) => {
                        stream_err = Some(CoreError::Io(std::io::Error::new(
                            std::io::ErrorKind::TimedOut,
                            "HTTP 流 15 秒无响应",
                        )));
                        break;
                    }
                }
            }
        };
        let Some(chunk_res) = maybe_chunk else {
            break;
        };
        let chunk = match chunk_res {
            Ok(c) => c,
            Err(e) => {
                stream_err = Some(e.into());
                break;
            }
        };
        if chunk.is_empty() {
            continue;
        }
        limiter.acquire(chunk.len()).await;
        let len = chunk.len() as u64;
        if let Err(io_err) = write_buf.write(offset, &chunk).await {
            let _ = write_buf.finish().await;
            return Err(io_err);
        }
        offset += len;
        downloaded_counter.store(offset, Ordering::Relaxed);
    }

    write_buf.finish().await?;
    if let Some(err) = stream_err {
        return Err(err);
    }

    disk.sync_data().await?;
    Ok(offset)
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

fn header_to_string(headers: &HeaderMap, name: HeaderName) -> Option<String> {
    headers
        .get(name)
        .and_then(|v| v.to_str().ok())
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
}

fn parse_content_length(headers: &HeaderMap) -> Option<u64> {
    headers
        .get(CONTENT_LENGTH)
        .and_then(|v| v.to_str().ok())
        .and_then(|s| s.trim().parse::<u64>().ok())
}

/// 解析 `Content-Range: bytes 0-0/123456` 中的总大小 `123456`
fn parse_content_range_total(headers: &HeaderMap) -> Option<u64> {
    let raw = headers.get(CONTENT_RANGE)?.to_str().ok()?;
    let (_, total_part) = raw.rsplit_once('/')?;
    let trimmed = total_part.trim();
    if trimmed == "*" {
        None
    } else {
        trimmed.parse::<u64>().ok()
    }
}

/// 按 RFC 5987 `filename*` -> `filename` (UTF-8 / GBK 嗅探) -> URL 路径解析建议文件名
pub fn extract_filename(headers: &HeaderMap, final_url: &str) -> Option<String> {
    if let Some(cd_val) = headers.get(CONTENT_DISPOSITION) {
        let bytes = cd_val.as_bytes();
        let decoded = match std::str::from_utf8(bytes) {
            Ok(s) => s.to_string(),
            Err(_) => {
                let (cow, _, _) = GBK.decode(bytes);
                cow.into_owned()
            }
        };

        if let Some(name) = parse_content_disposition(&decoded) {
            return Some(name);
        }
    }

    if let Ok(parsed) = url::Url::parse(final_url) {
        if let Some(seg) = parsed
            .path_segments()
            .and_then(|mut segments| segments.rfind(|s| !s.is_empty()))
        {
            let decoded = percent_decode_str(seg).decode_utf8_lossy().into_owned();
            if !decoded.trim().is_empty() {
                return Some(decoded);
            }
        }
    }

    None
}

fn parse_content_disposition(header_str: &str) -> Option<String> {
    let mut fallback_filename: Option<String> = None;

    for part in header_str.split(';').skip(1) {
        let part = part.trim();
        let Some((k, v)) = part.split_once('=') else {
            continue;
        };
        let key = k.trim().to_ascii_lowercase();
        let val = v.trim().trim_matches('"');

        if key == "filename*" {
            // 格式如 UTF-8''%E6%B5%8B%E8%AF%95.zip
            let encoded = val
                .split_once("''")
                .map(|(_, rest)| rest)
                .unwrap_or(val);
            let decoded = percent_decode_str(encoded).decode_utf8_lossy().into_owned();
            if !decoded.is_empty() {
                return Some(decoded);
            }
        } else if key == "filename" && !val.is_empty() {
            let decoded = percent_decode_str(val).decode_utf8_lossy().into_owned();
            fallback_filename = Some(decoded);
        }
    }

    fallback_filename
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_shared_segment_table_dual_watermark_and_rollback() {
        let segs = vec![Segment {
            index: 0,
            start_byte: 0,
            current_byte: 0,
            end_byte: 1023,
            status: SegmentStatus::Pending,
        }];
        let table = SharedSegmentTable::new(segs);
        let work = table.acquire_work().expect("acquire work");
        assert_eq!(work.seg_index, 0);

        let (claimed, done) = table.claim_chunk(0, 0, 512);
        assert_eq!(claimed, 512);
        assert!(!done);
        // 网络已认领 512，但磁盘尚未确认刷盘 -> persisted_snapshot 仍为 0
        assert_eq!(table.snapshot().0, 512);
        assert_eq!(table.persisted_snapshot().0, 0);

        table.confirm_flushed(0, 256);
        assert_eq!(table.persisted_snapshot().0, 256);

        let retries = table.rollback_unflushed(0);
        assert_eq!(retries, 1);
        assert_eq!(table.snapshot().0, 256);
        assert_eq!(table.persisted_snapshot().0, 256);
    }
}
