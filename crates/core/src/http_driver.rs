use crate::disk::{RandomAccessFile, SegmentWriteBuffer, compute_worker_flush_chunk_bytes};
use crate::error::{CoreError, CoreResult};
use crate::ftp_driver::{
    download_ftp_segment, execute_ftp_unknown_size_download, probe_ftp_url,
};
use crate::limiter::HierarchicalLimiter;
use crate::model::*;
use crate::p2sp::{extract_p2sp_hints_from_headers, run_http_p2sp_coordinator, HttpP2spAssistConfig, ProbeP2spHints};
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
use std::sync::atomic::{AtomicBool, AtomicU16, AtomicU32, AtomicU8, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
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
const HTTP_CLIENT_POOL_SIZE: usize = 8;
const STREAM_STALL_TIMEOUT: Duration = Duration::from_secs(15);
const AGGRESSIVE_MIN_SPLIT_SIZE: u64 = 64 * 1024;
const PRIMARY_SLOW_YIELD_BPS: u64 = 256 * 1024;

/// 按文件大小分档 + 单 FTP 宿主保护 + 全局上限，计算自适应并发 `(初始线程数, 扩容上限线程数)`
pub fn compute_adaptive_thread_bounds(
    total_size: u64,
    accept_ranges: bool,
    all_ftp_sources: bool,
    healthy_source_count: usize,
    global_max_threads: u8,
) -> (u8, u8) {
    if !accept_ranges || total_size < MIN_SPLIT_SIZE * 2 {
        return (1, 1);
    }

    const MB: u64 = 1024 * 1024;
    const GB: u64 = 1024 * MB;
    let (start, size_cap) = if total_size < 2 * MB {
        (1, 1)
    } else if total_size < 16 * MB {
        (2, 4)
    } else if total_size < 128 * MB {
        (4, 12)
    } else if total_size < GB {
        (6, 24)
    } else {
        (8, 32)
    };

    let max_by_split = (total_size / MIN_SPLIT_SIZE).clamp(1, 32) as u8;
    let ftp_cap = if all_ftp_sources {
        (8usize.saturating_mul(healthy_source_count.max(1))).min(32) as u8
    } else {
        32
    };
    let global_cap = global_max_threads.clamp(1, 32);
    let cap = size_cap
        .min(max_by_split)
        .min(ftp_cap)
        .min(global_cap)
        .max(1);
    let initial = start.min(cap).max(1);
    (initial, cap)
}

/// 识别服务端并发限流、过载或连接超时等拥塞信号，返回对应状态码供 AIMD 收缩调度
pub fn classify_congestion_error(err: &CoreError) -> Option<u16> {
    match err {
        CoreError::HttpStatus(code @ (429 | 503 | 509)) => Some(*code),
        CoreError::Ftp(msg) => {
            let lower = msg.to_ascii_lowercase();
            if msg.contains("421") || lower.contains("too many") || lower.contains("refused") {
                Some(421)
            } else {
                None
            }
        }
        CoreError::Io(io_err)
            if matches!(
                io_err.kind(),
                std::io::ErrorKind::TimedOut
                    | std::io::ErrorKind::ConnectionReset
                    | std::io::ErrorKind::ConnectionRefused
                    | std::io::ErrorKind::ConnectionAborted
            ) =>
        {
            Some(504)
        }
        CoreError::Http(req_err) if req_err.is_timeout() || req_err.is_connect() => Some(504),
        _ => None,
    }
}

/// 任务级运行时并发伸缩控制器（由 `DownloadManager` AIMD 循环与 `execute_segmented_download` 共享）
pub struct AdaptiveThreadControl {
    enabled: AtomicBool,
    total_size: u64,
    accept_ranges: AtomicBool,
    desired_workers: AtomicU8,
    spawned_live: AtomicU8,
    max_cap_workers: AtomicU8,
    healthy_mirrors: AtomicU8,
    all_ftp_sources: AtomicBool,
    congestion_events: AtomicU32,
    last_congestion_code: AtomicU16,
    scale_notify: tokio::sync::Notify,
}

impl AdaptiveThreadControl {
    pub fn new_fixed(workers: u8) -> Arc<Self> {
        let w = workers.clamp(1, 32);
        Arc::new(Self {
            enabled: AtomicBool::new(false),
            total_size: 0,
            accept_ranges: AtomicBool::new(w > 1),
            desired_workers: AtomicU8::new(w),
            spawned_live: AtomicU8::new(0),
            max_cap_workers: AtomicU8::new(w),
            healthy_mirrors: AtomicU8::new(1),
            all_ftp_sources: AtomicBool::new(false),
            congestion_events: AtomicU32::new(0),
            last_congestion_code: AtomicU16::new(0),
            scale_notify: tokio::sync::Notify::new(),
        })
    }

    pub fn new_adaptive(
        total_size: u64,
        accept_ranges: bool,
        initial: u8,
        max_cap: u8,
        healthy_mirrors: u8,
        all_ftp: bool,
    ) -> Arc<Self> {
        let cap = max_cap.clamp(1, 32);
        let init = initial.clamp(1, cap);
        Arc::new(Self {
            enabled: AtomicBool::new(true),
            total_size,
            accept_ranges: AtomicBool::new(accept_ranges),
            desired_workers: AtomicU8::new(init),
            spawned_live: AtomicU8::new(0),
            max_cap_workers: AtomicU8::new(cap),
            healthy_mirrors: AtomicU8::new(healthy_mirrors.max(1)),
            all_ftp_sources: AtomicBool::new(all_ftp),
            congestion_events: AtomicU32::new(0),
            last_congestion_code: AtomicU16::new(0),
            scale_notify: tokio::sync::Notify::new(),
        })
    }

    pub fn is_enabled(&self) -> bool {
        self.enabled.load(Ordering::Relaxed)
    }

    pub fn desired_workers(&self) -> u8 {
        self.desired_workers.load(Ordering::Relaxed)
    }

    pub fn live_workers(&self) -> u8 {
        self.spawned_live.load(Ordering::Relaxed)
    }

    pub fn max_cap(&self) -> u8 {
        self.max_cap_workers.load(Ordering::Relaxed)
    }

    pub fn healthy_mirrors(&self) -> u8 {
        self.healthy_mirrors.load(Ordering::Relaxed)
    }

    pub fn congestion_events(&self) -> u32 {
        self.congestion_events.load(Ordering::Relaxed)
    }

    pub fn last_congestion_code(&self) -> u16 {
        self.last_congestion_code.load(Ordering::Relaxed)
    }

    pub fn set_desired_workers(&self, desired: u8) {
        let cap = self.max_cap_workers.load(Ordering::Relaxed).max(1);
        let clamped = desired.clamp(1, cap);
        self.desired_workers.store(clamped, Ordering::Release);
        self.scale_notify.notify_waiters();
    }

    pub fn refresh_cap_with_global_max(&self, global_max: u8) -> u8 {
        if !self.enabled.load(Ordering::Relaxed) {
            return self.max_cap_workers.load(Ordering::Relaxed);
        }
        let mirrors = usize::from(self.healthy_mirrors.load(Ordering::Relaxed).max(1));
        let all_ftp = self.all_ftp_sources.load(Ordering::Relaxed);
        let accept_ranges = self.accept_ranges.load(Ordering::Relaxed);
        let (_, new_cap) = compute_adaptive_thread_bounds(
            self.total_size,
            accept_ranges,
            all_ftp,
            mirrors,
            global_max,
        );
        self.max_cap_workers.store(new_cap, Ordering::Release);
        let _ = self
            .desired_workers
            .try_update(Ordering::AcqRel, Ordering::Acquire, |cur| {
                (cur > new_cap).then_some(new_cap)
            });
        new_cap
    }

    pub fn refresh_caps_from_mirrors(&self, pool: &MirrorSourcePool, global_max: u8) -> u8 {
        let mirrors = pool.healthy_count().clamp(1, u8::MAX as usize) as u8;
        let all_ftp = pool.is_all_ftp_healthy();
        self.healthy_mirrors.store(mirrors, Ordering::Release);
        self.all_ftp_sources.store(all_ftp, Ordering::Release);
        self.refresh_cap_with_global_max(global_max)
    }

    pub fn notified(&self) -> tokio::sync::futures::Notified<'_> {
        self.scale_notify.notified()
    }

    fn acquire_live_guard(self: &Arc<Self>) -> LiveWorkerGuard {
        self.spawned_live.fetch_add(1, Ordering::AcqRel);
        LiveWorkerGuard {
            ctrl: Arc::clone(self),
            released: false,
        }
    }
}

/// RAII 活跃 Worker 计数守卫：确保无竞态收缩多余线程并杜绝重复递减
struct LiveWorkerGuard {
    ctrl: Arc<AdaptiveThreadControl>,
    released: bool,
}

impl LiveWorkerGuard {
    fn try_retire_if_excess(&mut self) -> bool {
        if self.released || !self.ctrl.is_enabled() {
            return false;
        }
        let desired = self.ctrl.desired_workers.load(Ordering::Acquire).max(1);
        let shrunk = self
            .ctrl
            .spawned_live
            .try_update(Ordering::AcqRel, Ordering::Acquire, |cur| {
                (cur > desired && cur > 1).then_some(cur - 1)
            })
            .is_ok();
        if shrunk {
            self.released = true;
        }
        shrunk
    }

    fn record_congestion_and_try_shed(&mut self, code: u16) -> bool {
        self.ctrl
            .last_congestion_code
            .store(code, Ordering::Release);
        self.ctrl.congestion_events.fetch_add(1, Ordering::AcqRel);

        if self.released || !self.ctrl.is_enabled() {
            return false;
        }
        if !matches!(code, 429 | 503 | 509 | 421) {
            return false;
        }

        let updated = self
            .ctrl
            .spawned_live
            .try_update(Ordering::AcqRel, Ordering::Acquire, |cur| {
                (cur > 1).then_some(cur - 1)
            });
        if let Ok(prev) = updated {
            let remaining = prev - 1;
            let _ = self
                .ctrl
                .desired_workers
                .try_update(Ordering::AcqRel, Ordering::Acquire, |d| {
                    (d > remaining).then_some(remaining)
                });
            self.released = true;
            return true;
        }
        false
    }
}

impl Drop for LiveWorkerGuard {
    fn drop(&mut self) {
        if !self.released {
            let _ = self
                .ctrl
                .spawned_live
                .try_update(Ordering::AcqRel, Ordering::Acquire, |cur| {
                    (cur > 0).then_some(cur - 1)
                });
            self.released = true;
        }
    }
}

#[derive(Debug, Clone)]
pub struct ProbeMetadata {
    pub final_url: String,
    pub suggested_filename: Option<String>,
    pub total_size: Option<u64>,
    pub accept_ranges: bool,
    pub etag: Option<String>,
    pub last_modified: Option<String>,
    pub p2sp_hints: ProbeP2spHints,
}

/// 线程安全的运行时分片表，维护严格不重叠的分片区间不变式
pub struct SharedSegmentTable {
    inner: Mutex<SegmentTableInner>,
    aggressive_split: AtomicBool,
    all_done_token: CancelToken,
}

struct SegmentTableInner {
    segments: Vec<Segment>,
    flushed_bytes: Vec<u64>,
    retries: Vec<u8>,
    external_verified: Vec<(u64, u64)>,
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
                external_verified: Vec::new(),
            }),
            aggressive_split: AtomicBool::new(false),
            all_done_token: CancelToken::new(),
        }
    }

    pub fn set_aggressive_split(&self, enabled: bool) {
        self.aggressive_split.store(enabled, Ordering::Relaxed);
    }

    pub fn is_aggressive_split(&self) -> bool {
        self.aggressive_split.load(Ordering::Relaxed)
    }

    pub fn all_done_token(&self) -> CancelToken {
        self.all_done_token.clone()
    }

    fn check_and_signal_done(guard: &SegmentTableInner, done_tok: &CancelToken) {
        if !guard.segments.is_empty()
            && guard
                .segments
                .iter()
                .all(|s| s.status == SegmentStatus::Completed)
        {
            done_tok.cancel();
        }
    }

    /// 提取最多 2 段已确认物理落盘的样本区间 `(offset, len)` 供 P2SP 4 KB 重叠校验使用
    pub fn flushed_sample_ranges(&self, max_len: usize) -> Vec<(u64, usize)> {
        let guard = self.inner.lock().expect("segment table mutex poisoned");
        let mut ranges: Vec<(u64, usize)> = Vec::new();
        for (i, seg) in guard.segments.iter().enumerate() {
            let flushed = guard
                .flushed_bytes
                .get(i)
                .copied()
                .unwrap_or(seg.start_byte)
                .clamp(seg.start_byte, seg.end_byte.saturating_add(1));
            let avail = flushed.saturating_sub(seg.start_byte);
            if avail >= 64 {
                let take = avail.min(max_len as u64) as usize;
                ranges.push((seg.start_byte, take));
            }
        }
        ranges.sort_unstable_by_key(|&(off, _)| off);
        if ranges.len() <= 2 {
            ranges
        } else {
            vec![ranges[0], ranges[ranges.len() - 1]]
        }
    }

    /// 判断闭区间 `[start, end_inclusive]` 是否已 100% 物理落盘（按偏移排序合并所有已落盘片段与外部强校验片段）
    pub fn is_range_flushed(&self, start: u64, end_inclusive: u64) -> bool {
        if start > end_inclusive {
            return true;
        }
        let guard = self.inner.lock().expect("segment table mutex poisoned");
        let mut intervals: Vec<(u64, u64)> = guard
            .segments
            .iter()
            .enumerate()
            .filter_map(|(i, seg)| {
                let flushed = guard
                    .flushed_bytes
                    .get(i)
                    .copied()
                    .unwrap_or(seg.start_byte)
                    .clamp(seg.start_byte, seg.end_byte.saturating_add(1));
                (flushed > seg.start_byte).then(|| (seg.start_byte, flushed - 1))
            })
            .collect();
        intervals.extend_from_slice(&guard.external_verified);
        if intervals.is_empty() {
            return false;
        }
        intervals.sort_unstable_by_key(|&(s, _)| s);
        let mut covered_end: Option<u64> = None;
        for (s, e) in intervals {
            match covered_end {
                None => {
                    if s <= start {
                        covered_end = Some(e);
                    }
                }
                Some(cur) => {
                    if s <= cur.saturating_add(1) {
                        if e > cur {
                            covered_end = Some(e);
                        }
                    } else if cur >= end_inclusive {
                        return true;
                    } else if s <= start {
                        covered_end = Some(e);
                    } else {
                        return false;
                    }
                }
            }
            if covered_end.is_some_and(|c| c >= end_inclusive) {
                return true;
            }
        }
        false
    }

    /// 将经 BT Piece SHA-1 等强校验落盘的外部区间推进到分片表与已落盘水位（支持乱序到达自动合并），返回新推进字节数
    pub fn mark_verified_external_range(&self, start: u64, end_inclusive: u64) -> u64 {
        if start > end_inclusive {
            return 0;
        }
        let mut guard = self.inner.lock().expect("segment table mutex poisoned");
        guard.external_verified.push((start, end_inclusive));
        guard.external_verified.sort_unstable_by_key(|&(s, _)| s);
        let mut merged: Vec<(u64, u64)> = Vec::with_capacity(guard.external_verified.len());
        for (s, e) in guard.external_verified.drain(..) {
            if let Some(last) = merged.last_mut() {
                if s <= last.1.saturating_add(1) {
                    if e > last.1 {
                        last.1 = e;
                    }
                    continue;
                }
            }
            merged.push((s, e));
        }
        guard.external_verified = merged;

        let mut advanced = 0u64;
        for i in 0..guard.segments.len() {
            loop {
                let cur = guard.segments[i].current_byte;
                let seg_end = guard.segments[i].end_byte;
                if cur > seg_end {
                    guard.segments[i].status = SegmentStatus::Completed;
                    break;
                }
                let next_end = guard
                    .external_verified
                    .iter()
                    .find(|&&(s, e)| s <= cur && e >= cur)
                    .map(|&(_, e)| e);
                let Some(cov_e) = next_end else {
                    break;
                };
                let new_pos = cov_e.saturating_add(1).min(seg_end.saturating_add(1));
                if new_pos <= cur {
                    break;
                }
                advanced = advanced.saturating_add(new_pos.saturating_sub(cur));
                guard.segments[i].current_byte = new_pos;
                if new_pos > guard.flushed_bytes[i] {
                    guard.flushed_bytes[i] = new_pos;
                }
                if new_pos > seg_end {
                    guard.segments[i].status = SegmentStatus::Completed;
                    break;
                }
            }
        }
        Self::check_and_signal_done(&guard, &self.all_done_token);
        advanced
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

    /// 判断当前分片表是否仍存在待领取分片，或可对半切分的新目标分片（用于动态扩容前预判）
    pub fn has_unclaimed_or_splittable_work(&self) -> bool {
        let guard = self.inner.lock().expect("segment table mutex poisoned");
        let min_split = if self.aggressive_split.load(Ordering::Relaxed) {
            AGGRESSIVE_MIN_SPLIT_SIZE
        } else {
            MIN_SPLIT_SIZE
        };
        for (i, seg) in guard.segments.iter().enumerate() {
            match seg.status {
                SegmentStatus::Pending if seg.current_byte <= seg.end_byte => return true,
                SegmentStatus::Error
                    if guard.retries[i] < MAX_SEGMENT_RETRIES
                        && seg.current_byte <= seg.end_byte =>
                {
                    return true;
                }
                SegmentStatus::Active if seg.remaining() >= 2 * min_split => return true,
                _ => {}
            }
        }
        false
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
        let min_split = if self.aggressive_split.load(Ordering::Relaxed) {
            AGGRESSIVE_MIN_SPLIT_SIZE
        } else {
            MIN_SPLIT_SIZE
        };
        let mut best_idx: Option<usize> = None;
        let mut best_remaining: u64 = 0;

        for (i, seg) in guard.segments.iter().enumerate() {
            if seg.status == SegmentStatus::Active {
                let rem = seg.remaining();
                let mid = seg.current_byte + rem / 2;
                if rem >= 2 * min_split && rem > best_remaining && can_serve(mid) {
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
        let completed = {
            let seg = &mut guard.segments[seg_index as usize];
            if expected_offset > seg.end_byte || seg.current_byte > seg.end_byte {
                seg.status = SegmentStatus::Completed;
                true
            } else if expected_offset < seg.current_byte {
                // 外部已校验加速源（如 BT 混合 Piece）已推进本分片游标，直接跳过重叠旧数据
                return (0, seg.current_byte > seg.end_byte);
            } else {
                let max_writable = (seg.end_byte - expected_offset + 1) as usize;
                let write_len = chunk_len.min(max_writable);
                seg.current_byte = expected_offset + write_len as u64;

                // 若紧随其后的区间已被 BT 等外部强校验源写盘，立即跳跃合并跳过重复下载
                let mut cur = seg.current_byte;
                let seg_end = seg.end_byte;
                while cur <= seg_end {
                    let Some(&(_, cov_e)) = guard
                        .external_verified
                        .iter()
                        .find(|&&(s, e)| s <= cur && e >= cur)
                    else {
                        break;
                    };
                    let next_pos = cov_e.saturating_add(1).min(seg_end.saturating_add(1));
                    if next_pos <= cur {
                        break;
                    }
                    cur = next_pos;
                }
                if cur > guard.segments[seg_index as usize].current_byte {
                    guard.segments[seg_index as usize].current_byte = cur;
                    if cur > guard.flushed_bytes[seg_index as usize] {
                        guard.flushed_bytes[seg_index as usize] = cur;
                    }
                }

                let done = guard.segments[seg_index as usize].current_byte > seg_end;
                if done {
                    guard.segments[seg_index as usize].status = SegmentStatus::Completed;
                    Self::check_and_signal_done(&guard, &self.all_done_token);
                    return (write_len, true);
                }
                return (write_len, false);
            }
        };
        if completed {
            Self::check_and_signal_done(&guard, &self.all_done_token);
        }
        (0, completed)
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
        let p2sp_hints = extract_p2sp_hints_from_headers(h, &final_url);
        return Ok(ProbeMetadata {
            final_url,
            suggested_filename,
            total_size,
            accept_ranges: total_size.is_some(),
            etag,
            last_modified,
            p2sp_hints,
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
        let p2sp_hints = extract_p2sp_hints_from_headers(h, &final_url);
        return Ok(ProbeMetadata {
            final_url,
            suggested_filename,
            total_size,
            accept_ranges,
            etag,
            last_modified,
            p2sp_hints,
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
    let p2sp_hints = extract_p2sp_hints_from_headers(h, &final_url);

    Ok(ProbeMetadata {
        suggested_filename: extract_filename(h, &final_url),
        final_url,
        total_size,
        accept_ranges,
        etag: header_to_string(h, ETAG),
        last_modified: header_to_string(h, LAST_MODIFIED),
        p2sp_hints,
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
    is_dynamic: bool,
    failures: AtomicU8,
    quarantined: AtomicBool,
}

#[derive(Clone)]
struct PickedMirror {
    idx: usize,
    url: String,
    host_tag: String,
    protocol: ProtocolKind,
    is_dynamic: bool,
}

/// MHT (Multi-server Hyper-threading) 多镜像源调度池：
/// 支持 HTTP/HTTPS 与 FTP/FTPS 混合并发条带化、故障隔离漂移与 P2SP 运行时动态热注入
pub struct MirrorSourcePool {
    entries: Mutex<Vec<Arc<MirrorEntry>>>,
    dynamic_added: AtomicUsize,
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
                Arc::new(MirrorEntry {
                    url: u,
                    host_tag,
                    protocol,
                    is_dynamic: false,
                    failures: AtomicU8::new(0),
                    quarantined: AtomicBool::new(false),
                })
            })
            .collect();

        Self {
            entries: Mutex::new(entries),
            dynamic_added: AtomicUsize::new(0),
        }
    }

    pub fn len(&self) -> usize {
        self.entries.lock().map(|g| g.len()).unwrap_or(0)
    }

    pub fn is_multi_mirror(&self) -> bool {
        self.len() > 1
    }

    pub fn healthy_count(&self) -> usize {
        let Ok(g) = self.entries.lock() else {
            return 1;
        };
        if g.is_empty() {
            return 0;
        }
        g.iter()
            .filter(|e| !e.quarantined.load(Ordering::Relaxed))
            .count()
            .max(1)
    }

    pub fn is_all_ftp_healthy(&self) -> bool {
        let Ok(g) = self.entries.lock() else {
            return false;
        };
        let mut saw_healthy = false;
        for e in g.iter() {
            if !e.quarantined.load(Ordering::Relaxed) {
                saw_healthy = true;
                if e.protocol != ProtocolKind::Ftp {
                    return false;
                }
            }
        }
        saw_healthy
    }

    pub fn contains_url(&self, url: &str) -> bool {
        self.entries
            .lock()
            .is_ok_and(|g| g.iter().any(|e| e.url == url))
    }

    pub fn has_healthy_dynamic_mirrors(&self) -> bool {
        if self.dynamic_added.load(Ordering::Relaxed) == 0 {
            return false;
        }
        self.entries.lock().is_ok_and(|g| {
            g.iter()
                .any(|e| e.is_dynamic && !e.quarantined.load(Ordering::Relaxed))
        })
    }

    /// 运行时热注入已通过 3 道防污染校验的新镜像源
    pub fn add_verified_mirror(&self, url: String, host_tag: String) -> bool {
        let protocol = ProtocolKind::detect(&url);
        if !matches!(protocol, ProtocolKind::Http | ProtocolKind::Ftp) {
            return false;
        }
        let Ok(mut g) = self.entries.lock() else {
            return false;
        };
        if g.iter().any(|e| e.url == url) {
            return false;
        }
        g.push(Arc::new(MirrorEntry {
            url,
            host_tag,
            protocol,
            is_dynamic: true,
            failures: AtomicU8::new(0),
            quarantined: AtomicBool::new(false),
        }));
        self.dynamic_added.fetch_add(1, Ordering::Relaxed);
        true
    }

    fn pick_healthy(&self, worker_id: u8, attempt: usize) -> Option<PickedMirror> {
        let g = self.entries.lock().ok()?;
        if g.is_empty() {
            return None;
        }
        // 当存在已通过校验的动态 P2SP 高速源时，新领任务优先调度动态源
        if self.dynamic_added.load(Ordering::Relaxed) > 0 {
            let dyn_indices: Vec<usize> = g
                .iter()
                .enumerate()
                .filter(|(_, e)| e.is_dynamic && !e.quarantined.load(Ordering::Relaxed))
                .map(|(i, _)| i)
                .collect();
            if !dyn_indices.is_empty() {
                let pick_i = dyn_indices[(usize::from(worker_id) + attempt) % dyn_indices.len()];
                let e = &g[pick_i];
                return Some(PickedMirror {
                    idx: pick_i,
                    url: e.url.clone(),
                    host_tag: e.host_tag.clone(),
                    protocol: e.protocol,
                    is_dynamic: e.is_dynamic,
                });
            }
        }

        let n = g.len();
        let start = (usize::from(worker_id.saturating_sub(1)) + attempt) % n;
        for step in 0..n {
            let idx = (start + step) % n;
            let e = &g[idx];
            if !e.quarantined.load(Ordering::Relaxed) {
                return Some(PickedMirror {
                    idx,
                    url: e.url.clone(),
                    host_tag: e.host_tag.clone(),
                    protocol: e.protocol,
                    is_dynamic: e.is_dynamic,
                });
            }
        }
        None
    }

    /// 记录某个源下载失败；若池内仍存在其他健康源，则在连续失败或致命状态码时自动隔离坏源返回 `true`
    fn report_failure(&self, idx: usize, err: &CoreError) -> bool {
        let Ok(g) = self.entries.lock() else {
            return false;
        };
        if g.len() <= 1 || idx >= g.len() {
            return false;
        }
        let has_other_healthy = g
            .iter()
            .enumerate()
            .any(|(i, e)| i != idx && !e.quarantined.load(Ordering::Relaxed));
        if !has_other_healthy {
            return false;
        }

        let count = g[idx]
            .failures
            .fetch_add(1, Ordering::Relaxed)
            .saturating_add(1);

        let immediate_quarantine = matches!(
            err,
            CoreError::HttpStatus(400..=599)
                | CoreError::InvalidUrl(_, _)
                | CoreError::UnsupportedTarget(_)
        );

        if immediate_quarantine || count >= 1 {
            g[idx].quarantined.store(true, Ordering::Relaxed);
            return true;
        }
        false
    }
}

/// 执行多线程分片下载（带动态对半窃取 + 写后置双缓冲聚合 + MHT 多镜像 + 全协议 P2SP 自动寻源加速 + 自适应线程伸缩）
#[allow(clippy::too_many_arguments)]
pub async fn execute_segmented_download(
    client_pool: HttpClientPool,
    task: DownloadTask,
    seg_table: Arc<SharedSegmentTable>,
    disk: RandomAccessFile,
    limiter: HierarchicalLimiter,
    disk_cache_mb: u32,
    p2sp_ctx: Option<HttpP2spAssistConfig>,
    adaptive_ctrl: Arc<AdaptiveThreadControl>,
    global_max_threads: Arc<AtomicU8>,
    event_tx: UnboundedSender<EngineEvent>,
    cancel_token: CancelToken,
) -> CoreResult<()> {
    let mirror_pool = Arc::new(MirrorSourcePool::from_task(&task));
    if adaptive_ctrl.is_enabled() {
        adaptive_ctrl.refresh_caps_from_mirrors(&mirror_pool, global_max_threads.load(Ordering::Relaxed));
    }

    let initial_workers = if !task.accept_ranges {
        1
    } else if adaptive_ctrl.is_enabled() {
        adaptive_ctrl.desired_workers().clamp(1, 32)
    } else {
        task.max_threads.clamp(1, 32)
    };
    let budget_workers = if adaptive_ctrl.is_enabled() {
        adaptive_ctrl.max_cap().max(initial_workers)
    } else {
        initial_workers
    };
    let flush_chunk_bytes = compute_worker_flush_chunk_bytes(disk_cache_mb, budget_workers);

    if adaptive_ctrl.is_enabled() && task.accept_ranges {
        emit_worker_log(
            &event_tx,
            task.id,
            0,
            LogLevel::Info,
            format!(
                "已启用动态线程调度：初始 {initial_workers} 线程，按文件大小与带宽可扩容上限 {} 线程",
                adaptive_ctrl.max_cap()
            ),
        );
    }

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

    let (dyn_tx, mut dyn_rx) = tokio::sync::mpsc::unbounded_channel::<()>();
    let p2sp_handle = p2sp_ctx.map(|cfg| {
        let cp = client_pool.clone();
        let mp = Arc::clone(&mirror_pool);
        let hdrs = task.headers.clone();
        let st = Arc::clone(&seg_table);
        let dsk = disk.clone();
        let lim = limiter.clone();
        let tx = event_tx.clone();
        let ct = cancel_token.clone();
        tokio::spawn(async move {
            run_http_p2sp_coordinator(
                cfg,
                cp,
                mp,
                hdrs,
                st,
                dsk,
                lim,
                flush_chunk_bytes,
                tx,
                ct,
                move || {
                    let _ = dyn_tx.send(());
                },
            )
            .await;
        })
    });

    let mut worker_set = tokio::task::JoinSet::new();
    for worker_id in 1..=initial_workers {
        let client_c = client_pool.pick(worker_id).clone();
        let pool_c = Arc::clone(&mirror_pool);
        let headers_c = task.headers.clone();
        let accept_ranges = task.accept_ranges;
        let table_c = Arc::clone(&seg_table);
        let disk_c = disk.clone();
        let limiter_c = limiter.clone();
        let tx_c = event_tx.clone();
        let cancel_c = cancel_token.clone();
        let live_guard = adaptive_ctrl.acquire_live_guard();
        let task_id = task.id;

        worker_set.spawn(async move {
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
                live_guard,
                tx_c,
                cancel_c,
            )
            .await
        });
    }

    let mut next_dyn_worker_id: u8 = initial_workers.saturating_add(1);
    let mut first_err: Option<CoreError> = None;

    while !worker_set.is_empty() {
        let spawn_adaptive_if_needed = |worker_set: &mut tokio::task::JoinSet<_>,
                                        next_id: &mut u8| {
            if !adaptive_ctrl.is_enabled()
                || !task.accept_ranges
                || seg_table.is_all_completed()
                || cancel_token.is_cancelled()
            {
                return;
            }
            while adaptive_ctrl.live_workers() < adaptive_ctrl.desired_workers()
                && seg_table.has_unclaimed_or_splittable_work()
            {
                let wid = *next_id;
                *next_id = if *next_id >= 95 { 1 } else { *next_id + 1 };
                let client_c = client_pool.pick(wid).clone();
                let pool_c = Arc::clone(&mirror_pool);
                let headers_c = task.headers.clone();
                let table_c = Arc::clone(&seg_table);
                let disk_c = disk.clone();
                let limiter_c = limiter.clone();
                let tx_c = event_tx.clone();
                let cancel_c = cancel_token.clone();
                let live_guard = adaptive_ctrl.acquire_live_guard();
                let task_id = task.id;
                worker_set.spawn(async move {
                    run_segment_worker(
                        wid,
                        task_id,
                        client_c,
                        pool_c,
                        headers_c,
                        true,
                        table_c,
                        disk_c,
                        limiter_c,
                        flush_chunk_bytes,
                        live_guard,
                        tx_c,
                        cancel_c,
                    )
                    .await
                });
            }
        };

        tokio::select! {
            _ = adaptive_ctrl.notified() => {
                spawn_adaptive_if_needed(&mut worker_set, &mut next_dyn_worker_id);
            }
            maybe_boost = dyn_rx.recv() => {
                if maybe_boost.is_some() && !seg_table.is_all_completed() && !cancel_token.is_cancelled() {
                    if adaptive_ctrl.is_enabled() {
                        let new_cap = adaptive_ctrl.refresh_caps_from_mirrors(
                            &mirror_pool,
                            global_max_threads.load(Ordering::Relaxed),
                        );
                        let target = adaptive_ctrl.desired_workers().saturating_add(2).min(new_cap);
                        adaptive_ctrl.set_desired_workers(target);
                        spawn_adaptive_if_needed(&mut worker_set, &mut next_dyn_worker_id);
                    } else {
                        let spawn_n = 2usize;
                        for _ in 0..spawn_n {
                            let wid = next_dyn_worker_id.max(40);
                            next_dyn_worker_id = next_dyn_worker_id.saturating_add(1).min(89);
                            let client_c = client_pool.pick(wid).clone();
                            let pool_c = Arc::clone(&mirror_pool);
                            let headers_c = task.headers.clone();
                            let table_c = Arc::clone(&seg_table);
                            let disk_c = disk.clone();
                            let limiter_c = limiter.clone();
                            let tx_c = event_tx.clone();
                            let cancel_c = cancel_token.clone();
                            let live_guard = adaptive_ctrl.acquire_live_guard();
                            let task_id = task.id;
                            worker_set.spawn(async move {
                                run_segment_worker(
                                    wid,
                                    task_id,
                                    client_c,
                                    pool_c,
                                    headers_c,
                                    true,
                                    table_c,
                                    disk_c,
                                    limiter_c,
                                    flush_chunk_bytes,
                                    live_guard,
                                    tx_c,
                                    cancel_c,
                                )
                                .await
                            });
                        }
                    }
                }
            }
            joined = worker_set.join_next() => {
                match joined {
                    Some(Ok(Ok(()))) => {
                        spawn_adaptive_if_needed(&mut worker_set, &mut next_dyn_worker_id);
                    }
                    Some(Ok(Err(CoreError::Cancelled))) => {
                        if first_err.is_none() {
                            first_err = Some(CoreError::Cancelled);
                        }
                    }
                    Some(Ok(Err(e))) => {
                        cancel_token.cancel();
                        first_err = Some(e);
                    }
                    Some(Err(join_err)) => {
                        cancel_token.cancel();
                        first_err = Some(CoreError::Internal(format!("下载协程崩溃: {join_err}")));
                    }
                    None => break,
                }
            }
        }
    }

    if let Some(h) = p2sp_handle {
        h.abort();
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
    mut live_guard: LiveWorkerGuard,
    event_tx: UnboundedSender<EngineEvent>,
    cancel_token: CancelToken,
) -> CoreResult<()> {
    let mut dispatch_round: usize = 0;

    loop {
        if cancel_token.is_cancelled() {
            return Err(CoreError::Cancelled);
        }

        if live_guard.try_retire_if_excess() {
            emit_worker_log(
                &event_tx,
                task_id,
                worker_id,
                LogLevel::Info,
                format!("动态线程调度：并发超出目标 {}，本线程已完成当前分片并平滑退出", live_guard.ctrl.desired_workers()),
            );
            return Ok(());
        }

        let Some(mut work) = seg_table.acquire_work() else {
            // 当前已无待领分片且无满足 >= 2 * MIN_SPLIT_SIZE 的可窃取分片，该 Worker 功成身退
            return Ok(());
        };

        // 在同一分片内支持坏镜像无缝漂移（不浪费分片重试配额）
        loop {
            let Some(src) = mirror_pool.pick_healthy(worker_id, dispatch_round) else {
                return Err(CoreError::Internal("所有主源与镜像源均不可用".into()));
            };
            let src_idx = src.idx;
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
                    download_single_assignment_with_yield(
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
                        if !src.is_dynamic {
                            Some(Arc::clone(&mirror_pool))
                        } else {
                            None
                        },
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
                Err(CoreError::Internal(ref msg)) if msg == "__p2sp_yield__" => {
                    if let Some((cur_start, cur_end)) =
                        seg_table.current_segment_bounds(work.seg_index)
                    {
                        work.start_offset = cur_start;
                        work.initial_end = cur_end;
                        continue;
                    }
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

                    if let Some(code) = classify_congestion_error(&err) {
                        if live_guard.record_congestion_and_try_shed(code) {
                            seg_table.release_to_pending(work.seg_index);
                            emit_worker_log(
                                &event_tx,
                                task_id,
                                worker_id,
                                LogLevel::Warn,
                                format!(
                                    "{src_prefix}检测到服务端连接限流/繁忙 (状态码 {code})，自动收缩多余并发连接并无损退回分片 #{}",
                                    work.seg_index
                                ),
                            );
                            return Ok(());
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
    download_single_assignment_with_yield(
        client,
        url,
        headers,
        accept_ranges,
        work,
        seg_table,
        disk,
        limiter,
        flush_chunk_bytes,
        cancel_token,
        None,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
async fn download_single_assignment_with_yield(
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
    yield_pool: Option<Arc<MirrorSourcePool>>,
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

    let done_tok = seg_table.all_done_token();
    let resp = tokio::select! {
        _ = cancel_token.cancelled() => return Err(CoreError::Cancelled),
        _ = done_tok.cancelled() => return Ok(()),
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
    let mut window_started = Instant::now();
    let mut window_bytes: u64 = 0;

    loop {
        let need_sample_flush = seg_table.is_aggressive_split()
            && seg_table.flushed_sample_ranges(64).is_empty();
        if need_sample_flush {
            let _ = write_buf.flush_now().await;
        }

        let maybe_chunk = tokio::select! {
            _ = cancel_token.cancelled() => {
                stream_err = Some(CoreError::Cancelled);
                break;
            }
            _ = done_tok.cancelled() => {
                break;
            }
            _ = tokio::time::sleep(Duration::from_millis(80)), if need_sample_flush => {
                continue;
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
            window_bytes = window_bytes.saturating_add(write_len as u64);
            if seg_table.is_aggressive_split() && seg_table.flushed_sample_ranges(64).is_empty() {
                let _ = write_buf.flush_now().await;
            }
        }

        if reached_end {
            // 若该分片后半段已被其他空闲线程动态窃取，主动断开多余连接并刷盘收尾
            break;
        }

        if let Some(ref yp) = yield_pool {
            if yp.has_healthy_dynamic_mirrors() {
                let elapsed = window_started.elapsed();
                if elapsed >= Duration::from_millis(600) {
                    let cur_bps = (window_bytes as f64 / elapsed.as_secs_f64()) as u64;
                    if cur_bps < PRIMARY_SLOW_YIELD_BPS {
                        stream_err = Some(CoreError::Internal("__p2sp_yield__".into()));
                        break;
                    }
                    window_started = Instant::now();
                    window_bytes = 0;
                }
            }
        }
    }

    if let Err(flush_err) = write_buf.finish().await {
        seg_table.rollback_unflushed(work.seg_index);
        return Err(flush_err);
    }

    if let Some(err) = stream_err {
        return Err(err);
    }

    if done_tok.is_cancelled() || seg_table.is_all_completed() {
        return Ok(());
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

    #[test]
    fn test_adaptive_thread_bounds_tiers_and_ftp_protection() {
        const MB: u64 = 1024 * 1024;
        const GB: u64 = 1024 * MB;

        // 5 档文件大小区间
        assert_eq!(compute_adaptive_thread_bounds(MB, true, false, 1, 32), (1, 1));
        assert_eq!(compute_adaptive_thread_bounds(4 * MB, true, false, 1, 32), (2, 4));
        assert_eq!(compute_adaptive_thread_bounds(32 * MB, true, false, 1, 32), (4, 12));
        assert_eq!(compute_adaptive_thread_bounds(256 * MB, true, false, 1, 32), (6, 24));
        assert_eq!(compute_adaptive_thread_bounds(2 * GB, true, false, 1, 32), (8, 32));

        // 不支持 Range 时强制单线程
        assert_eq!(compute_adaptive_thread_bounds(2 * GB, false, false, 1, 32), (1, 1));

        // 单 FTP 宿主保护 <= 8，多 FTP 镜像解锁上限
        assert_eq!(compute_adaptive_thread_bounds(2 * GB, true, true, 1, 32), (8, 8));
        assert_eq!(compute_adaptive_thread_bounds(2 * GB, true, true, 2, 32), (8, 16));
        assert_eq!(compute_adaptive_thread_bounds(2 * GB, true, true, 5, 32), (8, 32));

        // 全局上限裁剪
        assert_eq!(compute_adaptive_thread_bounds(2 * GB, true, false, 1, 6), (6, 6));
        assert_eq!(compute_adaptive_thread_bounds(32 * MB, true, false, 1, 10), (4, 10));
    }

    #[test]
    fn test_congestion_error_classification() {
        assert_eq!(classify_congestion_error(&CoreError::HttpStatus(429)), Some(429));
        assert_eq!(classify_congestion_error(&CoreError::HttpStatus(503)), Some(503));
        assert_eq!(classify_congestion_error(&CoreError::HttpStatus(509)), Some(509));
        assert_eq!(classify_congestion_error(&CoreError::HttpStatus(404)), None);
        assert_eq!(
            classify_congestion_error(&CoreError::Ftp("421 Too many connections from your IP".into())),
            Some(421)
        );
        assert_eq!(
            classify_congestion_error(&CoreError::Io(std::io::Error::new(
                std::io::ErrorKind::TimedOut,
                "timeout"
            ))),
            Some(504)
        );
    }
}
