use crate::bt_driver::{
    execute_bt_download, extract_provisional_bt_name, fetch_tracker_subscription_list,
    inspect_bt_target, is_safe_torrent_relative_path, peek_local_torrent_suggested_name,
    read_torrent_relative_paths, sanitize_bt_folder_name, BtDownloadOutcome, BtP2spAssistConfig,
    BtResolvedMeta, BtSessionManager, SharedBtProgress,
};
use crate::disk::{
    apply_server_file_time, parse_server_timestamp, sanitize_and_resolve_filename,
    verify_file_checksum, RandomAccessFile,
};
use crate::ed2k_driver::{
    execute_ed2k_download, sync_ed2k_remote_sources, verify_ed2k_file_hash, ParsedEd2kLink,
};
use crate::error::{CoreError, CoreResult};
use crate::ftp_driver::ParsedFtpTarget;
use crate::http_driver::{
    compute_adaptive_thread_bounds, execute_segmented_download, execute_unknown_size_download,
    plan_initial_segments, probe_task_sources, tokio_util_cancel::CancelToken,
    AdaptiveThreadControl, HttpClientPool, ProbeMetadata, SharedSegmentTable,
};
use crate::ytdlp_driver::{
    download_official_ytdlp, execute_ytdlp_download, extract_ytdlp_info, probe_ytdlp_env,
    resolve_tool_binary, sanitize_ytdlp_stem, SharedYtDlpProgress, HEADER_EXTRA_YTDLP_FORMAT,
};
use crate::limiter::{HierarchicalLimiter, RateLimiter};
use crate::model::*;
use crate::protocol::*;
use crate::storage::Storage;
use chrono::Utc;
use std::collections::{HashMap, VecDeque};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, AtomicU8, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::mpsc::{self, UnboundedReceiver, UnboundedSender};
use tokio::sync::oneshot;
use uuid::Uuid;

#[derive(Debug, Clone)]
pub struct ManagerConfig {
    pub max_concurrent_tasks: usize,
    pub global_speed_limit_bps: Option<u64>,
    pub default_save_dir: Option<PathBuf>,
    pub bt_session_dir: Option<PathBuf>,
    pub disable_bt_dht: bool,
    pub bt_extra_trackers: Vec<String>,
    pub ed2k_config: Option<Ed2kRuntimeConfig>,
    pub proxy: ProxySettings,
    pub ytdlp_path: Option<PathBuf>,
    pub ffmpeg_path: Option<PathBuf>,
    pub app_data_dir: Option<PathBuf>,
    pub use_server_time: bool,
    pub disk_cache_mb: u32,
    pub auto_p2sp_accelerate: bool,
    pub target_bandwidth_mbps: u32,
    pub p2sp_trigger_delay: Duration,
    pub adaptive_threads: bool,
    pub adaptive_max_threads: u8,
    pub adaptive_eval_interval: Duration,
}

impl Default for ManagerConfig {
    fn default() -> Self {
        Self {
            max_concurrent_tasks: 3,
            global_speed_limit_bps: None,
            default_save_dir: None,
            bt_session_dir: None,
            disable_bt_dht: false,
            bt_extra_trackers: Vec::new(),
            ed2k_config: None,
            proxy: ProxySettings::no_proxy(),
            ytdlp_path: None,
            ffmpeg_path: None,
            app_data_dir: None,
            use_server_time: false,
            disk_cache_mb: DEFAULT_DISK_CACHE_MB,
            auto_p2sp_accelerate: true,
            target_bandwidth_mbps: 0,
            p2sp_trigger_delay: Duration::from_secs(6),
            adaptive_threads: false,
            adaptive_max_threads: DEFAULT_ADAPTIVE_MAX_THREADS,
            adaptive_eval_interval: Duration::from_millis(2500),
        }
    }
}

/// 供 UI 层、CLI 或 IPC 调用的线程安全引擎句柄
#[derive(Clone)]
pub struct EngineHandle {
    cmd_tx: UnboundedSender<ManagerEnvelope>,
}

enum ManagerEnvelope {
    Ui(UiCommand),
    CreateWithReply(CreateTaskReq, oneshot::Sender<CoreResult<DownloadTask>>),
    ListTasks(oneshot::Sender<Vec<DownloadTask>>),
    CheckYtDlpStatus(oneshot::Sender<YtDlpEnvStatus>),
    InstallYtDlp(oneshot::Sender<CoreResult<(PathBuf, String)>>),
    ExtractYtDlpInfo {
        url: String,
        headers: RequestHeaders,
        reply: oneshot::Sender<CoreResult<YtDlpMediaInfo>>,
    },
    RenameTask {
        id: TaskId,
        new_name: String,
        reply: oneshot::Sender<CoreResult<DownloadTask>>,
    },
    CheckTaskUpdate {
        id: TaskId,
        reply: oneshot::Sender<CoreResult<TaskUpdateCheckResult>>,
    },
    FetchTrackerSubscription {
        url: String,
        reply: oneshot::Sender<CoreResult<Vec<String>>>,
    },
    SyncEd2kSources {
        server_met_urls: Vec<String>,
        nodes_dat_urls: Vec<String>,
        reply: oneshot::Sender<Ed2kSyncReport>,
    },
    InspectBtTarget {
        target: String,
        headers: RequestHeaders,
        extra_mirrors: Vec<String>,
        cancel_token: CancelToken,
        reply: oneshot::Sender<CoreResult<BtTorrentPreview>>,
    },
    Internal(InternalOutcome),
}

enum InternalOutcome {
    Probed {
        task_id: TaskId,
        final_url: String,
        file_name: String,
        save_dir: PathBuf,
        category_id: CategoryId,
        total_size: Option<u64>,
        accept_ranges: bool,
        etag: Option<String>,
        last_modified: Option<String>,
        bt_info_hash: Option<String>,
        segments: Vec<Segment>,
        progress_src: ProgressSource,
        adaptive_ctrl: Option<Arc<AdaptiveThreadControl>>,
    },
    TaskRenamed {
        task_id: TaskId,
        new_file_name: String,
    },
    Verifying(TaskId),
    Finished {
        task_id: TaskId,
        final_size: u64,
    },
    Stopped {
        task_id: TaskId,
        reason: StopReason,
        segments: Option<(u64, Vec<Segment>)>,
    },
}

enum StopReason {
    Paused,
    Failed(String),
}

#[derive(Clone)]
enum ProgressSource {
    None,
    Segmented(Arc<SharedSegmentTable>),
    Ed2k {
        table: Arc<SharedSegmentTable>,
        connected_peers: Arc<AtomicU32>,
    },
    UnknownSize(Arc<AtomicU64>),
    BitTorrent(Arc<SharedBtProgress>),
    YtDlp(Arc<SharedYtDlpProgress>),
}

impl ProgressSource {
    fn current_snapshot(&self) -> (u64, Vec<Segment>) {
        match self {
            Self::None => (0, Vec::new()),
            Self::Segmented(table) => table.snapshot(),
            Self::Ed2k { table, .. } => table.snapshot(),
            Self::UnknownSize(counter) => (counter.load(Ordering::Relaxed), Vec::new()),
            Self::BitTorrent(bt) => {
                let snap = bt.snapshot();
                (snap.downloaded_bytes, snap.segments)
            }
            Self::YtDlp(yt) => {
                let snap = yt.snapshot();
                (snap.downloaded_bytes, snap.segments)
            }
        }
    }

    fn persisted_snapshot(&self) -> (u64, Vec<Segment>) {
        match self {
            Self::Segmented(table) => table.persisted_snapshot(),
            Self::Ed2k { table, .. } => table.persisted_snapshot(),
            other => other.current_snapshot(),
        }
    }
}

const SPEED_WINDOW: Duration = Duration::from_secs(3);
const SPEED_MIN_SPAN: Duration = Duration::from_millis(200);
const SPEED_DISPLAY_INTERVAL: Duration = Duration::from_millis(400);
const ETA_DISPLAY_INTERVAL: Duration = Duration::from_millis(500);

/// 3 秒滑动时间窗平滑测速器（对标 IDM / qBittorrent）：
/// - 保留窗口起点前最近一个锚点样本，使时间分母稳定保持在 ~3s；
/// - 经 0.30/0.70 二阶平滑后按 400ms 更新展示速度、500ms 更新 ETA，彻底消除短窗跳变。
struct SlidingSpeedEstimator {
    samples: VecDeque<(Instant, u64)>,
    smoothed_bps: f64,
    displayed_bps: u64,
    last_display_at: Option<Instant>,
    eta_bps: u64,
    last_eta_at: Option<Instant>,
}

impl SlidingSpeedEstimator {
    fn new(now: Instant, initial_bytes: u64) -> Self {
        let mut samples = VecDeque::with_capacity(36);
        samples.push_back((now, initial_bytes));
        Self {
            samples,
            smoothed_bps: 0.0,
            displayed_bps: 0,
            last_display_at: None,
            eta_bps: 0,
            last_eta_at: None,
        }
    }

    fn reset(&mut self, now: Instant, bytes: u64) {
        self.samples.clear();
        self.samples.push_back((now, bytes));
        self.smoothed_bps = 0.0;
        self.displayed_bps = 0;
        self.last_display_at = None;
        self.eta_bps = 0;
        self.last_eta_at = None;
    }

    fn record_at(&mut self, now: Instant, total_bytes: u64) -> (u64, u64) {
        if self.samples.back().is_some_and(|&(_, prev)| total_bytes < prev) {
            self.reset(now, total_bytes);
            return (0, 0);
        }

        if let Some(last) = self.samples.back_mut() {
            if last.0 == now {
                last.1 = total_bytes;
            } else {
                self.samples.push_back((now, total_bytes));
            }
        } else {
            self.samples.push_back((now, total_bytes));
        }

        while self.samples.len() >= 2
            && now.saturating_duration_since(self.samples[1].0) >= SPEED_WINDOW
        {
            self.samples.pop_front();
        }

        if self.samples.len() >= 2 {
            let (t0, b0) = self.samples[0];
            let span = now.saturating_duration_since(t0);
            if span >= SPEED_MIN_SPAN {
                let raw_bps = total_bytes.saturating_sub(b0) as f64 / span.as_secs_f64();
                if self.smoothed_bps <= 1.0 {
                    self.smoothed_bps = raw_bps;
                } else {
                    self.smoothed_bps = 0.30 * raw_bps + 0.70 * self.smoothed_bps;
                }
            }
        }

        let target = self.smoothed_bps.max(0.0).round() as u64;
        let should_update_display = (self.displayed_bps == 0 && target > 0)
            || self
                .last_display_at
                .is_none_or(|t| now.saturating_duration_since(t) >= SPEED_DISPLAY_INTERVAL);
        if should_update_display {
            self.displayed_bps = target;
            self.last_display_at = Some(now);
        }

        let should_update_eta = (self.eta_bps == 0 && target > 0)
            || self
                .last_eta_at
                .is_none_or(|t| now.saturating_duration_since(t) >= ETA_DISPLAY_INTERVAL);
        if should_update_eta {
            self.eta_bps = target;
            self.last_eta_at = Some(now);
        }

        (self.displayed_bps, self.eta_bps)
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum StopIntent {
    Pause,
    Redownload,
    Delete { delete_file: bool },
}

struct ActiveRuntime {
    cancel_token: CancelToken,
    limiter: HierarchicalLimiter,
    progress_src: ProgressSource,
    stop_intent: Option<StopIntent>,
    speed_estimator: SlidingSpeedEstimator,
    transfer_started_at: Option<Instant>,
    p2sp_trigger: CancelToken,
    p2sp_triggered: bool,
    under_bandwidth_since: Option<Instant>,
    dynamic_peers: Arc<AtomicU32>,
    adaptive_ctrl: Option<Arc<AdaptiveThreadControl>>,
    aimd: AimdState,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum AimdDecision {
    Hold,
    ScaleUp { from: u8, to: u8, max_cap: u8 },
    LockPlateau { locked_at: u8 },
    CongestionBackoff { from: u8, to: u8, code: u16 },
}

#[derive(Debug, Clone)]
pub(crate) struct AimdState {
    last_eval_at: Option<Instant>,
    cooldown_until: Option<Instant>,
    probe_prev_bps: Option<u64>,
    low_gain_streak: u8,
    plateau_locked: bool,
    last_seen_congestion: u32,
    last_seen_mirrors: u8,
}

impl Default for AimdState {
    fn default() -> Self {
        Self {
            last_eval_at: None,
            cooldown_until: None,
            probe_prev_bps: None,
            low_gain_streak: 0,
            plateau_locked: false,
            last_seen_congestion: 0,
            last_seen_mirrors: 1,
        }
    }
}

impl AimdState {
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn evaluate(
        &mut self,
        now: Instant,
        eval_interval: Duration,
        desired: u8,
        max_cap: u8,
        healthy_mirrors: u8,
        congestion_events: u32,
        last_congestion_code: u16,
        task_speed_bps: u64,
        global_bps: u64,
        cfg_bw_mbps: u32,
        learned_peak_bps: u64,
        limiter_saturated: bool,
        remaining_bytes: u64,
        has_splittable_work: bool,
        eta_seconds: Option<u64>,
    ) -> AimdDecision {
        // 1. 立即响应服务端限流/过载/超时拥塞信号：乘性减半 + 冷却期
        if congestion_events > self.last_seen_congestion {
            self.last_seen_congestion = congestion_events;
            let floor = if matches!(last_congestion_code, 429 | 503 | 509 | 421) {
                1
            } else {
                2.min(desired.max(1))
            };
            let new_desired = (desired / 2).max(floor);
            self.cooldown_until = Some(now + eval_interval.saturating_mul(2));
            self.last_eval_at = Some(now);
            self.probe_prev_bps = None;
            return if new_desired < desired {
                AimdDecision::CongestionBackoff {
                    from: desired,
                    to: new_desired,
                    code: last_congestion_code,
                }
            } else {
                AimdDecision::Hold
            };
        }

        // 2. 新镜像源热注入后自动解除边际收益平台期锁定
        if healthy_mirrors > self.last_seen_mirrors {
            self.last_seen_mirrors = healthy_mirrors;
            self.plateau_locked = false;
            self.low_gain_streak = 0;
            self.probe_prev_bps = None;
        }

        if let Some(until) = self.cooldown_until {
            if now < until {
                return AimdDecision::Hold;
            }
            self.cooldown_until = None;
        }

        if let Some(last) = self.last_eval_at {
            if now.saturating_duration_since(last) < eval_interval {
                return AimdDecision::Hold;
            }
        } else {
            self.last_eval_at = Some(now);
            return AimdDecision::Hold;
        }
        self.last_eval_at = Some(now);

        let target_bps = if cfg_bw_mbps > 0 {
            u64::from(cfg_bw_mbps) * 125_000
        } else {
            learned_peak_bps
        };
        let explicit_bw_hit = cfg_bw_mbps > 0 && target_bps > 0 && global_bps >= (target_bps * 85) / 100;

        // 3. 检查上一轮扩容的边际收益（低于 5% 连续见顶则锁定最优并发）
        if let Some(prev_bps) = self.probe_prev_bps.take() {
            if prev_bps > 0 && task_speed_bps > 0 {
                let gain_pct =
                    ((task_speed_bps as f64 - prev_bps as f64) / prev_bps as f64) * 100.0;
                if gain_pct < 5.0 {
                    self.low_gain_streak = self.low_gain_streak.saturating_add(1);
                    let peak_saturated =
                        cfg_bw_mbps == 0 && learned_peak_bps > 0 && global_bps >= (learned_peak_bps * 85) / 100;
                    let lock_after = if peak_saturated { 1 } else { 2 };
                    if self.low_gain_streak >= lock_after {
                        self.plateau_locked = true;
                        return AimdDecision::LockPlateau { locked_at: desired };
                    }
                } else {
                    self.low_gain_streak = 0;
                }
            }
        }

        // 4. 加性扩容检查
        if self.plateau_locked
            || limiter_saturated
            || explicit_bw_hit
            || task_speed_bps == 0
            || desired >= max_cap
            || remaining_bytes < 2 * 1024 * 1024
            || !has_splittable_work
            || eta_seconds.is_some_and(|eta| eta < 4)
        {
            return AimdDecision::Hold;
        }

        let step = if cfg_bw_mbps > 0 && global_bps < target_bps / 3 && max_cap >= 12 {
            4
        } else {
            2
        };
        let to = desired.saturating_add(step).min(max_cap);
        if to <= desired {
            return AimdDecision::Hold;
        }
        self.probe_prev_bps = Some(task_speed_bps);
        AimdDecision::ScaleUp {
            from: desired,
            to,
            max_cap,
        }
    }
}

impl ActiveRuntime {
    fn settle_transfer_elapsed_ms(&mut self, ensure_nonzero: bool) -> u64 {
        if let Some(start) = self.transfer_started_at.take() {
            let ms = Instant::now().saturating_duration_since(start).as_millis() as u64;
            if ensure_nonzero {
                ms.max(1)
            } else {
                ms
            }
        } else {
            0
        }
    }
}

pub struct DownloadManager {
    storage: Storage,
    client_pool: HttpClientPool,
    bt_mgr: BtSessionManager,
    config: ManagerConfig,
    global_limiter: Arc<RateLimiter>,
    use_server_time_flag: Arc<AtomicBool>,
    disk_cache_mb: Arc<AtomicU32>,
    auto_p2sp_flag: Arc<AtomicBool>,
    target_bw_mbps: Arc<AtomicU32>,
    adaptive_threads_flag: Arc<AtomicBool>,
    adaptive_max_threads: Arc<AtomicU8>,
    learned_peak_bps: u64,
    tasks: HashMap<TaskId, DownloadTask>,
    active: HashMap<TaskId, ActiveRuntime>,
    event_tx: UnboundedSender<EngineEvent>,
    self_tx: UnboundedSender<ManagerEnvelope>,
    was_busy_last_tick: bool,
}

impl EngineHandle {
    pub fn send(&self, cmd: UiCommand) -> CoreResult<()> {
        self.cmd_tx
            .send(ManagerEnvelope::Ui(cmd))
            .map_err(|_| CoreError::Internal("下载引擎已关闭".into()))
    }

    /// 创建任务并异步等待任务元数据入库返回（方便 CLI 与新建任务弹窗直接拿到 TaskId）
    pub async fn create_task(&self, req: CreateTaskReq) -> CoreResult<DownloadTask> {
        let (tx, rx) = oneshot::channel();
        self.cmd_tx
            .send(ManagerEnvelope::CreateWithReply(req, tx))
            .map_err(|_| CoreError::Internal("下载引擎已关闭".into()))?;
        rx.await
            .map_err(|_| CoreError::Internal("下载引擎未响应".into()))?
    }

    pub async fn list_tasks(&self) -> CoreResult<Vec<DownloadTask>> {
        let (tx, rx) = oneshot::channel();
        self.cmd_tx
            .send(ManagerEnvelope::ListTasks(tx))
            .map_err(|_| CoreError::Internal("下载引擎已关闭".into()))?;
        rx.await
            .map_err(|_| CoreError::Internal("下载引擎未响应".into()))
    }

    pub async fn check_ytdlp_status(&self) -> CoreResult<YtDlpEnvStatus> {
        let (tx, rx) = oneshot::channel();
        self.cmd_tx
            .send(ManagerEnvelope::CheckYtDlpStatus(tx))
            .map_err(|_| CoreError::Internal("下载引擎已关闭".into()))?;
        rx.await
            .map_err(|_| CoreError::Internal("下载引擎未响应".into()))
    }

    pub async fn install_ytdlp(&self) -> CoreResult<(PathBuf, String)> {
        let (tx, rx) = oneshot::channel();
        self.cmd_tx
            .send(ManagerEnvelope::InstallYtDlp(tx))
            .map_err(|_| CoreError::Internal("下载引擎已关闭".into()))?;
        rx.await
            .map_err(|_| CoreError::Internal("下载引擎未响应".into()))?
    }

    pub async fn extract_ytdlp_info(
        &self,
        url: String,
        headers: RequestHeaders,
    ) -> CoreResult<YtDlpMediaInfo> {
        let (tx, rx) = oneshot::channel();
        self.cmd_tx
            .send(ManagerEnvelope::ExtractYtDlpInfo {
                url,
                headers,
                reply: tx,
            })
            .map_err(|_| CoreError::Internal("下载引擎已关闭".into()))?;
        rx.await
            .map_err(|_| CoreError::Internal("下载引擎未响应".into()))?
    }

    pub async fn rename_task(&self, id: TaskId, new_name: String) -> CoreResult<DownloadTask> {
        let (tx, rx) = oneshot::channel();
        self.cmd_tx
            .send(ManagerEnvelope::RenameTask {
                id,
                new_name,
                reply: tx,
            })
            .map_err(|_| CoreError::Internal("下载引擎已关闭".into()))?;
        rx.await
            .map_err(|_| CoreError::Internal("下载引擎未响应".into()))?
    }

    pub async fn check_task_update(&self, id: TaskId) -> CoreResult<TaskUpdateCheckResult> {
        let (tx, rx) = oneshot::channel();
        self.cmd_tx
            .send(ManagerEnvelope::CheckTaskUpdate { id, reply: tx })
            .map_err(|_| CoreError::Internal("下载引擎已关闭".into()))?;
        rx.await
            .map_err(|_| CoreError::Internal("下载引擎未响应".into()))?
    }

    pub async fn fetch_tracker_subscription(&self, url: String) -> CoreResult<Vec<String>> {
        let (tx, rx) = oneshot::channel();
        self.cmd_tx
            .send(ManagerEnvelope::FetchTrackerSubscription { url, reply: tx })
            .map_err(|_| CoreError::Internal("下载引擎已关闭".into()))?;
        rx.await
            .map_err(|_| CoreError::Internal("下载引擎未响应".into()))?
    }

    pub async fn sync_ed2k_sources(
        &self,
        server_met_urls: Vec<String>,
        nodes_dat_urls: Vec<String>,
    ) -> CoreResult<Ed2kSyncReport> {
        let (tx, rx) = oneshot::channel();
        self.cmd_tx
            .send(ManagerEnvelope::SyncEd2kSources {
                server_met_urls,
                nodes_dat_urls,
                reply: tx,
            })
            .map_err(|_| CoreError::Internal("下载引擎已关闭".into()))?;
        rx.await
            .map_err(|_| CoreError::Internal("下载引擎未响应".into()))
    }

    pub async fn inspect_bt_target(
        &self,
        target: String,
        headers: RequestHeaders,
        extra_mirrors: Vec<String>,
        cancel_token: CancelToken,
    ) -> CoreResult<BtTorrentPreview> {
        let (tx, rx) = oneshot::channel();
        self.cmd_tx
            .send(ManagerEnvelope::InspectBtTarget {
                target,
                headers,
                extra_mirrors,
                cancel_token,
                reply: tx,
            })
            .map_err(|_| CoreError::Internal("下载引擎已关闭".into()))?;
        rx.await
            .map_err(|_| CoreError::Internal("下载引擎未响应".into()))?
    }
}

impl DownloadManager {
    fn torrents_cache_dir(&self) -> PathBuf {
        self.config
            .app_data_dir
            .as_ref()
            .map(|d| d.join("torrents"))
            .or_else(|| self.config.bt_session_dir.as_ref().map(|d| d.join("torrents")))
            .or_else(|| self.config.default_save_dir.as_ref().map(|d| d.join(".bt_torrents")))
            .unwrap_or_else(|| std::env::temp_dir().join("neojet_bt_torrents"))
    }
    /// 在当前 Tokio 运行时中启动后台管理器协程，返回控制句柄与事件流接收端
    pub fn spawn(
        storage: Storage,
        config: ManagerConfig,
    ) -> CoreResult<(EngineHandle, UnboundedReceiver<EngineEvent>)> {
        let client_pool = HttpClientPool::new(&config.proxy).or_else(|e| {
            tracing::warn!("初始化代理客户端池失败 ({e})，回退直连模式");
            HttpClientPool::new(&ProxySettings::no_proxy())
        })?;
        let existing_tasks = storage.list_tasks()?;
        let mut tasks_map = HashMap::with_capacity(existing_tasks.len());
        for t in existing_tasks {
            tasks_map.insert(t.id, t);
        }

        let (cmd_tx, cmd_rx) = mpsc::unbounded_channel();
        let (event_tx, event_rx) = mpsc::unbounded_channel();
        let global_limiter = Arc::new(RateLimiter::new(config.global_speed_limit_bps));
        let use_server_time_flag = Arc::new(AtomicBool::new(config.use_server_time));
        let disk_cache_mb = Arc::new(AtomicU32::new(
            config
                .disk_cache_mb
                .clamp(MIN_DISK_CACHE_MB, MAX_DISK_CACHE_MB),
        ));
        let auto_p2sp_flag = Arc::new(AtomicBool::new(config.auto_p2sp_accelerate));
        let target_bw_mbps = Arc::new(AtomicU32::new(
            config.target_bandwidth_mbps.min(MAX_TARGET_BANDWIDTH_MBPS),
        ));
        let adaptive_threads_flag = Arc::new(AtomicBool::new(config.adaptive_threads));
        let adaptive_max_threads = Arc::new(AtomicU8::new(
            config
                .adaptive_max_threads
                .clamp(MIN_ADAPTIVE_MAX_THREADS, MAX_ADAPTIVE_MAX_THREADS),
        ));
        let bt_dir = config
            .bt_session_dir
            .clone()
            .or_else(|| config.default_save_dir.as_ref().map(|d| d.join(".bt_session")))
            .unwrap_or_else(|| std::env::temp_dir().join("neojet_bt_session"));
        let bt_mgr = BtSessionManager::new(
            bt_dir,
            config.disable_bt_dht,
            config.proxy.bt_socks5_proxy_url(),
        );
        bt_mgr.set_extra_trackers(config.bt_extra_trackers.clone());

        let mgr = Self {
            storage,
            client_pool,
            bt_mgr,
            config,
            global_limiter,
            use_server_time_flag,
            disk_cache_mb,
            auto_p2sp_flag,
            target_bw_mbps,
            adaptive_threads_flag,
            adaptive_max_threads,
            learned_peak_bps: 4 * 1024 * 1024,
            tasks: tasks_map,
            active: HashMap::new(),
            event_tx,
            self_tx: cmd_tx.clone(),
            was_busy_last_tick: false,
        };

        tokio::spawn(mgr.run_loop(cmd_rx));

        Ok((EngineHandle { cmd_tx }, event_rx))
    }

    async fn run_loop(mut self, mut cmd_rx: UnboundedReceiver<ManagerEnvelope>) {
        let mut tick_interval = tokio::time::interval(Duration::from_millis(100));
        tick_interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

        let mut flush_interval = tokio::time::interval(Duration::from_secs(1));
        flush_interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

        self.schedule_queued_tasks();

        loop {
            tokio::select! {
                maybe_msg = cmd_rx.recv() => {
                    let Some(msg) = maybe_msg else {
                        self.graceful_shutdown().await;
                        break;
                    };
                    match msg {
                        ManagerEnvelope::Ui(UiCommand::Shutdown) => {
                            self.graceful_shutdown().await;
                            break;
                        }
                        ManagerEnvelope::Ui(cmd) => self.handle_ui_command(cmd),
                        ManagerEnvelope::CreateWithReply(req, reply) => {
                            let res = self.create_task_internal(req);
                            let _ = reply.send(res);
                        }
                        ManagerEnvelope::ListTasks(reply) => {
                            let mut list: Vec<_> = self.tasks.values().cloned().collect();
                            list.sort_by(|a, b| b.created_at.cmp(&a.created_at));
                            let _ = reply.send(list);
                        }
                        ManagerEnvelope::CheckYtDlpStatus(reply) => {
                            let y = self.config.ytdlp_path.clone();
                            let f = self.config.ffmpeg_path.clone();
                            let d = self.config.app_data_dir.clone();
                            tokio::spawn(async move {
                                let status =
                                    probe_ytdlp_env(y.as_deref(), f.as_deref(), d.as_deref()).await;
                                let _ = reply.send(status);
                            });
                        }
                        ManagerEnvelope::InstallYtDlp(reply) => {
                            let client = self.client_pool.primary().clone();
                            let bin_dir = self
                                .config
                                .app_data_dir
                                .clone()
                                .unwrap_or_else(|| std::env::temp_dir().join("Neojet"))
                                .join("bin");
                            tokio::spawn(async move {
                                let res = download_official_ytdlp(&client, &bin_dir).await;
                                let _ = reply.send(res);
                            });
                        }
                        ManagerEnvelope::ExtractYtDlpInfo {
                            url,
                            headers,
                            reply,
                        } => {
                            let custom_y = self.config.ytdlp_path.clone();
                            let custom_f = self.config.ffmpeg_path.clone();
                            let data_dir = self.config.app_data_dir.clone();
                            let proxy = self.config.proxy.clone();
                            let temp_dir = data_dir
                                .clone()
                                .unwrap_or_else(|| std::env::temp_dir().join("Neojet"))
                                .join("tmp");
                            tokio::spawn(async move {
                                let Some(ytdlp_bin) = resolve_tool_binary(
                                    "yt-dlp",
                                    custom_y.as_deref(),
                                    data_dir.as_deref(),
                                ) else {
                                    let _ = reply.send(Err(CoreError::YtDlp(
                                        "尚未检测到 yt-dlp，请先点击「一键下载官方 yt-dlp.exe」或在设置中指定路径".into(),
                                    )));
                                    return;
                                };
                                let ffmpeg_bin = resolve_tool_binary(
                                    "ffmpeg",
                                    custom_f.as_deref(),
                                    data_dir.as_deref(),
                                );
                                let res = extract_ytdlp_info(
                                    &ytdlp_bin,
                                    ffmpeg_bin.as_deref(),
                                    &proxy,
                                    &temp_dir,
                                    &url,
                                    &headers,
                                )
                                .await;
                                let _ = reply.send(res);
                            });
                        }
                        ManagerEnvelope::RenameTask {
                            id,
                            new_name,
                            reply,
                        } => {
                            let res = self.rename_task_internal(id, new_name);
                            let _ = reply.send(res);
                        }
                        ManagerEnvelope::CheckTaskUpdate { id, reply } => {
                            let Some(task) = self.tasks.get(&id).cloned() else {
                                let _ = reply.send(Err(CoreError::TaskNotFound(id)));
                                continue;
                            };
                            let client = self.client_pool.primary().clone();
                            tokio::spawn(async move {
                                let res = check_task_update_async(&client, &task).await;
                                let _ = reply.send(res);
                            });
                        }
                        ManagerEnvelope::FetchTrackerSubscription { url, reply } => {
                            let client = self.client_pool.primary().clone();
                            tokio::spawn(async move {
                                let res = fetch_tracker_subscription_list(&client, &url).await;
                                let _ = reply.send(res);
                            });
                        }
                        ManagerEnvelope::SyncEd2kSources {
                            server_met_urls,
                            nodes_dat_urls,
                            reply,
                        } => {
                            let client = self.client_pool.primary().clone();
                            tokio::spawn(async move {
                                let report = sync_ed2k_remote_sources(
                                    &client,
                                    &server_met_urls,
                                    &nodes_dat_urls,
                                )
                                .await;
                                let _ = reply.send(report);
                            });
                        }
                        ManagerEnvelope::InspectBtTarget {
                            target,
                            headers,
                            extra_mirrors,
                            cancel_token,
                            reply,
                        } => {
                            let bt_mgr = self.bt_mgr.clone();
                            let client = self.client_pool.primary().clone();
                            let cache_dir = self.torrents_cache_dir();
                            tokio::spawn(async move {
                                let res = inspect_bt_target(
                                    bt_mgr,
                                    client,
                                    target,
                                    headers,
                                    extra_mirrors,
                                    cache_dir,
                                    cancel_token,
                                )
                                .await;
                                let _ = reply.send(res);
                            });
                        }
                        ManagerEnvelope::Internal(outcome) => self.handle_internal_outcome(outcome),
                    }
                }
                _ = tick_interval.tick() => {
                    self.emit_tick_snapshot();
                }
                _ = flush_interval.tick() => {
                    self.flush_active_segments_to_db();
                }
            }
        }
    }

    fn handle_ui_command(&mut self, cmd: UiCommand) {
        match cmd {
            UiCommand::CreateTask(req) => {
                let _ = self.create_task_internal(req);
            }
            UiCommand::PauseTask(id) => self.pause_task(id),
            UiCommand::ResumeTask(id) => self.resume_task(id),
            UiCommand::RedownloadTask(id) => self.redownload_task(id),
            UiCommand::CancelTask { id, delete_file } => self.cancel_or_remove_task(id, delete_file),
            UiCommand::PauseAll => {
                let ids: Vec<TaskId> = self
                    .tasks
                    .values()
                    .filter(|t| {
                        matches!(
                            t.status,
                            TaskStatus::Queued | TaskStatus::Probing | TaskStatus::Downloading
                        )
                    })
                    .map(|t| t.id)
                    .collect();
                for id in ids {
                    self.pause_task(id);
                }
            }
            UiCommand::ResumeAll => {
                let ids: Vec<TaskId> = self
                    .tasks
                    .values()
                    .filter(|t| matches!(t.status, TaskStatus::Paused | TaskStatus::Failed))
                    .map(|t| t.id)
                    .collect();
                for id in ids {
                    self.resume_task(id);
                }
            }
            UiCommand::UpdateGlobalSpeedLimit(limit) => {
                self.config.global_speed_limit_bps = limit;
                self.global_limiter.set_limit(limit);
            }
            UiCommand::UpdateDiskCacheMb(mb) => {
                let clamped = mb.clamp(MIN_DISK_CACHE_MB, MAX_DISK_CACHE_MB);
                self.config.disk_cache_mb = clamped;
                self.disk_cache_mb.store(clamped, Ordering::Relaxed);
            }
            UiCommand::UpdateAutoP2spConfig {
                enabled,
                target_bandwidth_mbps,
            } => {
                let clamped_bw = target_bandwidth_mbps.min(MAX_TARGET_BANDWIDTH_MBPS);
                self.config.auto_p2sp_accelerate = enabled;
                self.config.target_bandwidth_mbps = clamped_bw;
                self.auto_p2sp_flag.store(enabled, Ordering::Relaxed);
                self.target_bw_mbps.store(clamped_bw, Ordering::Relaxed);
            }
            UiCommand::UpdateAdaptiveThreadConfig {
                enabled,
                max_threads,
            } => {
                let clamped_max = max_threads
                    .clamp(MIN_ADAPTIVE_MAX_THREADS, MAX_ADAPTIVE_MAX_THREADS);
                self.config.adaptive_threads = enabled;
                self.config.adaptive_max_threads = clamped_max;
                self.adaptive_threads_flag.store(enabled, Ordering::Relaxed);
                self.adaptive_max_threads.store(clamped_max, Ordering::Relaxed);
                if enabled {
                    for rt in self.active.values() {
                        if let Some(ref ctrl) = rt.adaptive_ctrl {
                            ctrl.refresh_cap_with_global_max(clamped_max);
                        }
                    }
                }
            }
            UiCommand::UpdateTaskSpeedLimit { id, limit_bps } => {
                if let Some(task) = self.tasks.get_mut(&id) {
                    task.speed_limit_bps = limit_bps;
                    let _ = self.storage.upsert_task(task);
                    let _ = self.event_tx.send(EngineEvent::TaskUpdated(task.clone()));
                }
                if let Some(rt) = self.active.get(&id) {
                    rt.limiter.set_task_limit(limit_bps);
                }
            }
            UiCommand::UpdateMaxConcurrentTasks(max) => {
                self.config.max_concurrent_tasks = max.max(1);
                self.schedule_queued_tasks();
            }
            UiCommand::UpdateDefaultSaveDir(dir) => {
                self.config.default_save_dir = Some(dir);
            }
            UiCommand::UpdateUseServerTime(enabled) => {
                self.config.use_server_time = enabled;
                self.use_server_time_flag.store(enabled, Ordering::Relaxed);
            }
            UiCommand::UpdateProxySettings(proxy) => {
                match HttpClientPool::new(&proxy) {
                    Ok(new_pool) => {
                        self.client_pool = new_pool;
                        self.bt_mgr.update_socks_proxy(proxy.bt_socks5_proxy_url());
                        self.config.proxy = proxy;
                    }
                    Err(e) => {
                        tracing::warn!("更新全局代理设置失败，保留当前客户端配置: {e}");
                    }
                }
            }
            UiCommand::UpdateYtDlpTools {
                ytdlp_path,
                ffmpeg_path,
            } => {
                self.config.ytdlp_path = ytdlp_path.filter(|p| !p.as_os_str().is_empty());
                self.config.ffmpeg_path = ffmpeg_path.filter(|p| !p.as_os_str().is_empty());
            }
            UiCommand::UpdateBtTrackers(trackers) => {
                self.config.bt_extra_trackers = trackers.clone();
                self.bt_mgr.set_extra_trackers(trackers);
            }
            UiCommand::UpdateEd2kConfig(cfg) => {
                self.config.ed2k_config = Some(cfg);
            }
            UiCommand::MoveCategory { id, category_id } => {
                if let Some(task) = self.tasks.get_mut(&id) {
                    task.category_id = category_id;
                    let _ = self.storage.upsert_task(task);
                    let _ = self.event_tx.send(EngineEvent::TaskUpdated(task.clone()));
                }
            }
            UiCommand::UpdateTaskMirrors { id, mirror_urls } => {
                if let Some(task) = self.tasks.get_mut(&id) {
                    let cleaned: Vec<String> = mirror_urls
                        .into_iter()
                        .map(|s| s.trim().to_string())
                        .filter(|s| !s.is_empty() && s != &task.url)
                        .collect();
                    task.mirror_urls = cleaned;
                    let _ = self.storage.upsert_task(task);
                    let _ = self.event_tx.send(EngineEvent::TaskUpdated(task.clone()));
                }
            }
            UiCommand::Shutdown => {}
        }
    }

    fn create_task_internal(&mut self, mut req: CreateTaskReq) -> CoreResult<DownloadTask> {
        let trimmed_url = req.url.trim().to_string();
        if trimmed_url.is_empty() {
            return Err(CoreError::UnsupportedTarget("下载链接或种子路径不能为空".into()));
        }

        let is_ytdlp = req.ytdlp_format.is_some()
            || req.headers.extra.contains_key(HEADER_EXTRA_YTDLP_FORMAT);
        if let Some(fmt) = req.ytdlp_format.take() {
            if !fmt.trim().is_empty() {
                req.headers
                    .extra
                    .insert(HEADER_EXTRA_YTDLP_FORMAT.to_string(), fmt.trim().to_string());
            }
        }

        let protocol = if is_ytdlp {
            ProtocolKind::YtDlp
        } else {
            ProtocolKind::detect(&trimmed_url)
        };
        let mut ed2k_meta: Option<(u64, String)> = None;
        let provisional_name = match protocol {
            ProtocolKind::BitTorrent => {
                if req.bt_only_files.as_ref().is_some_and(|v| v.is_empty()) {
                    return Err(CoreError::BitTorrent("请至少选择一个要下载的文件".into()));
                }
                req.file_name
                    .clone()
                    .filter(|s| !s.trim().is_empty())
                    .or_else(|| peek_local_torrent_suggested_name(&trimmed_url))
                    .unwrap_or_else(|| extract_provisional_bt_name(&trimmed_url))
            }
            ProtocolKind::Ed2k => {
                let parsed_ed2k = ParsedEd2kLink::parse(&trimmed_url)?;
                ed2k_meta = Some((parsed_ed2k.file_size, parsed_ed2k.file_hash_hex.clone()));
                req.file_name
                    .clone()
                    .filter(|s| !s.trim().is_empty())
                    .unwrap_or(parsed_ed2k.file_name)
            }
            ProtocolKind::Ftp => {
                let parsed_ftp = ParsedFtpTarget::parse(&trimmed_url)?;
                req.file_name
                    .clone()
                    .filter(|s| !s.trim().is_empty())
                    .or(parsed_ftp.file_name)
                    .unwrap_or_else(|| format!("ftp_download_{}.bin", Utc::now().timestamp()))
            }
            ProtocolKind::YtDlp => req
                .file_name
                .clone()
                .filter(|s| !s.trim().is_empty())
                .unwrap_or_else(|| format!("video_{}.mp4", Utc::now().timestamp())),
            ProtocolKind::Http => {
                let parsed = url::Url::parse(&trimmed_url)
                    .map_err(|e| CoreError::InvalidUrl(trimmed_url.clone(), e))?;
                if parsed.scheme() != "http" && parsed.scheme() != "https" {
                    return Err(CoreError::UnsupportedTarget(trimmed_url));
                }
                req.file_name
                    .clone()
                    .filter(|s| !s.trim().is_empty())
                    .unwrap_or_else(|| {
                        parsed
                            .path_segments()
                            .and_then(|mut s| s.rfind(|seg| !seg.is_empty()))
                            .map(|s| {
                                percent_encoding::percent_decode_str(s)
                                    .decode_utf8_lossy()
                                    .into_owned()
                            })
                            .filter(|s| !s.trim().is_empty())
                            .unwrap_or_else(|| format!("download_{}.bin", Utc::now().timestamp()))
                    })
            }
        };

        let matched_cat = if protocol == ProtocolKind::BitTorrent {
            self.storage
                .list_categories()?
                .into_iter()
                .find(|c| c.id == "bt")
                .unwrap_or(self.storage.match_category_for_file(&provisional_name)?)
        } else if protocol == ProtocolKind::YtDlp {
            let is_audio = req
                .headers
                .extra
                .get(HEADER_EXTRA_YTDLP_FORMAT)
                .is_some_and(|s| s.starts_with("ba"));
            let target_cat = if is_audio { "music" } else { "video" };
            self.storage
                .list_categories()?
                .into_iter()
                .find(|c| c.id == target_cat)
                .unwrap_or(self.storage.match_category_for_file(&provisional_name)?)
        } else {
            self.storage.match_category_for_file(&provisional_name)?
        };

        let category_id = req
            .category_id
            .clone()
            .unwrap_or_else(|| matched_cat.id.clone());

        let save_dir = req
            .save_dir
            .clone()
            .or_else(|| self.config.default_save_dir.clone())
            .unwrap_or(matched_cat.default_save_dir);

        let safe_name = if protocol == ProtocolKind::BitTorrent {
            let base = sanitize_bt_folder_name(&provisional_name);
            resolve_bt_folder_name_avoiding_file_collision(&save_dir, &base)
        } else {
            sanitize_and_resolve_filename(&save_dir, &provisional_name)
        };

        let bt_only_files = if protocol == ProtocolKind::BitTorrent {
            req.bt_only_files.take().map(|mut idxs| {
                idxs.sort_unstable();
                idxs.dedup();
                idxs
            })
        } else {
            None
        };

        let initial_status = if req.start_immediately {
            TaskStatus::Queued
        } else {
            TaskStatus::Paused
        };

        let mut cleaned_mirrors = Vec::new();
        for m in req.mirror_urls {
            let t = m.trim().to_string();
            if !t.is_empty() && t != trimmed_url && !cleaned_mirrors.contains(&t) {
                cleaned_mirrors.push(t);
            }
        }

        let (initial_total_size, initial_bt_hash) = match ed2k_meta {
            Some((sz, hash_hex)) => (Some(sz), Some(hash_hex)),
            None => (None, None),
        };

        let global_adaptive = self.adaptive_threads_flag.load(Ordering::Relaxed);
        let global_max = self
            .adaptive_max_threads
            .load(Ordering::Relaxed)
            .clamp(MIN_ADAPTIVE_MAX_THREADS, MAX_ADAPTIVE_MAX_THREADS);
        let auto_threads = match req.auto_threads {
            Some(v) => v,
            None => global_adaptive && req.max_threads.is_none(),
        };
        let resolved_max_threads = if auto_threads {
            req.max_threads.unwrap_or(global_max).clamp(1, 32)
        } else {
            req.max_threads.unwrap_or(8).clamp(1, 32)
        };

        let task = DownloadTask {
            id: Uuid::new_v4(),
            url: trimmed_url,
            final_url: None,
            file_name: safe_name,
            save_dir,
            category_id,
            total_size: initial_total_size,
            downloaded_size: 0,
            status: initial_status,
            accept_ranges: matches!(protocol, ProtocolKind::BitTorrent | ProtocolKind::Ed2k),
            max_threads: resolved_max_threads,
            etag: None,
            last_modified: None,
            headers: req.headers,
            speed_limit_bps: None,
            expected_checksum: req.expected_checksum,
            error_message: None,
            created_at: Utc::now().timestamp_millis(),
            completed_at: None,
            protocol,
            mirror_urls: cleaned_mirrors,
            bt_info_hash: initial_bt_hash,
            uploaded_size: 0,
            elapsed_ms: 0,
            bt_only_files,
            auto_threads,
        };

        self.storage.upsert_task(&task)?;
        self.tasks.insert(task.id, task.clone());
        let _ = self.event_tx.send(EngineEvent::TaskAdded(task.clone()));

        if req.start_immediately {
            self.schedule_queued_tasks();
        }

        Ok(task)
    }

    fn pause_task(&mut self, id: TaskId) {
        if let Some(rt) = self.active.get_mut(&id) {
            rt.stop_intent = Some(StopIntent::Pause);
            rt.cancel_token.cancel();
            return;
        }
        if let Some(task) = self.tasks.get_mut(&id) {
            if task.status == TaskStatus::Queued {
                task.status = TaskStatus::Paused;
                let _ = self.storage.upsert_task(task);
                let _ = self.event_tx.send(EngineEvent::TaskUpdated(task.clone()));
            }
        }
    }

    fn resume_task(&mut self, id: TaskId) {
        if self.active.contains_key(&id) {
            return;
        }
        if let Some(task) = self.tasks.get_mut(&id) {
            if matches!(task.status, TaskStatus::Paused | TaskStatus::Failed) {
                task.status = TaskStatus::Queued;
                task.error_message = None;
                let _ = self.storage.upsert_task(task);
                let _ = self.event_tx.send(EngineEvent::TaskUpdated(task.clone()));
                self.schedule_queued_tasks();
            }
        }
    }

    fn redownload_task(&mut self, id: TaskId) {
        if let Some(rt) = self.active.get_mut(&id) {
            rt.stop_intent = Some(StopIntent::Redownload);
            rt.cancel_token.cancel();
            return;
        }
        self.finalize_redownload_task(id);
    }

    fn finalize_redownload_task(&mut self, id: TaskId) {
        let boundary_dir = self.torrents_cache_dir().join("boundary").join(id.to_string());
        let found = if let Some(task) = self.tasks.get_mut(&id) {
            let _ = std::fs::remove_file(task.temp_path());
            let _ = std::fs::remove_dir_all(&boundary_dir);
            let target = task.target_path();
            if target.is_dir() && task.protocol == ProtocolKind::BitTorrent {
                let _ = std::fs::remove_dir_all(&target);
            } else {
                let _ = std::fs::remove_file(&target);
            }
            let _ = self.storage.save_segments(id, 0, &[]);
            if task.final_url.is_none() {
                task.final_url = Some(task.url.clone());
            }
            task.total_size = None;
            task.downloaded_size = 0;
            task.uploaded_size = 0;
            task.elapsed_ms = 0;
            task.completed_at = None;
            task.error_message = None;
            task.etag = None;
            task.last_modified = None;
            task.status = TaskStatus::Queued;
            let _ = self.storage.upsert_task(task);
            let _ = self.event_tx.send(EngineEvent::TaskUpdated(task.clone()));
            true
        } else {
            false
        };
        if found {
            self.schedule_queued_tasks();
        }
    }

    fn rename_task_internal(&mut self, id: TaskId, new_name: String) -> CoreResult<DownloadTask> {
        if self.active.contains_key(&id) {
            return Err(CoreError::Internal(
                "任务正在下载中，请等待完成或暂停后再重命名".into(),
            ));
        }
        let clean = new_name.trim();
        if clean.is_empty() || clean == "." || clean == ".." {
            return Err(CoreError::Internal("文件名不能为空".into()));
        }
        if clean.ends_with('.') || clean.ends_with(' ') {
            return Err(CoreError::Internal(
                "Windows 文件名不能以句点或空格结尾".into(),
            ));
        }
        if clean.chars().any(|c| {
            matches!(c, '<' | '>' | ':' | '"' | '/' | '\\' | '|' | '?' | '*') || c.is_control()
        }) {
            return Err(CoreError::Internal(
                "文件名不能包含 \\ / : * ? \" < > | 等非法字符".into(),
            ));
        }

        let Some(task) = self.tasks.get_mut(&id) else {
            return Err(CoreError::TaskNotFound(id));
        };
        if clean == task.file_name {
            return Ok(task.clone());
        }

        let old_target = task.target_path();
        let new_target = task.save_dir.join(clean);
        let old_temp = task.temp_path();
        let new_temp = task.save_dir.join(format!("{clean}.{TEMP_FILE_EXT}"));
        let is_case_only = task.file_name.eq_ignore_ascii_case(clean);
        if !is_case_only && (new_target.exists() || new_temp.exists()) {
            return Err(CoreError::Internal(format!(
                "目标目录下已存在同名文件“{clean}”"
            )));
        }

        if old_target.exists() {
            std::fs::rename(&old_target, &new_target)?;
        }
        if old_temp.exists() {
            std::fs::rename(&old_temp, &new_temp)?;
        }

        task.file_name = clean.to_string();
        if task.final_url.is_none() {
            task.final_url = Some(task.url.clone());
        }
        if task.protocol != ProtocolKind::BitTorrent {
            if let Ok(cat) = self.storage.match_category_for_file(&task.file_name) {
                task.category_id = cat.id;
            }
        }
        self.storage.upsert_task(task)?;
        let _ = self.event_tx.send(EngineEvent::TaskUpdated(task.clone()));
        Ok(task.clone())
    }

    fn cancel_or_remove_task(&mut self, id: TaskId, delete_file: bool) {
        if let Some(rt) = self.active.get_mut(&id) {
            rt.stop_intent = Some(StopIntent::Delete { delete_file });
            rt.cancel_token.cancel();
            return;
        }
        self.finalize_remove_task(id, delete_file);
    }

    fn finalize_remove_task(&mut self, id: TaskId, delete_file: bool) {
        if let Some(task) = self.tasks.remove(&id) {
            let cache_dir = self.torrents_cache_dir();
            let _ = std::fs::remove_dir_all(cache_dir.join("boundary").join(id.to_string()));
            if delete_file {
                delete_task_disk_files(&task, Some(&cache_dir));
            }
            let _ = self.storage.delete_task(id);
            let _ = self.event_tx.send(EngineEvent::TaskRemoved(id));
        }
    }

    fn schedule_queued_tasks(&mut self) {
        while self.active.len() < self.config.max_concurrent_tasks {
            let next_id = self
                .tasks
                .values()
                .filter(|t| t.status == TaskStatus::Queued && !self.active.contains_key(&t.id))
                .min_by_key(|t| t.created_at)
                .map(|t| t.id);

            let Some(task_id) = next_id else {
                break;
            };
            self.start_task_execution(task_id);
        }
    }

    fn start_task_execution(&mut self, task_id: TaskId) {
        let Some(task) = self.tasks.get_mut(&task_id) else {
            return;
        };

        task.status = TaskStatus::Probing;
        task.error_message = None;
        let _ = self.storage.upsert_task(task);
        let _ = self.event_tx.send(EngineEvent::TaskUpdated(task.clone()));

        let task_snapshot = task.clone();
        let cancel_token = CancelToken::new();
        let limiter = HierarchicalLimiter::new(
            Arc::clone(&self.global_limiter),
            task_snapshot.speed_limit_bps,
        );

        let p2sp_trigger = CancelToken::new();
        let dynamic_peers = Arc::new(AtomicU32::new(0));

        self.active.insert(
            task_id,
            ActiveRuntime {
                cancel_token: cancel_token.clone(),
                limiter: limiter.clone(),
                progress_src: ProgressSource::None,
                stop_intent: None,
                speed_estimator: SlidingSpeedEstimator::new(
                    Instant::now(),
                    task_snapshot.downloaded_size,
                ),
                transfer_started_at: None,
                p2sp_trigger: p2sp_trigger.clone(),
                p2sp_triggered: false,
                under_bandwidth_since: None,
                dynamic_peers: Arc::clone(&dynamic_peers),
                adaptive_ctrl: None,
                aimd: AimdState::default(),
            },
        );

        let client_pool = self.client_pool.clone();
        let disk_cache_mb = self.disk_cache_mb.load(Ordering::Relaxed);
        let auto_p2sp_enabled = self.auto_p2sp_flag.load(Ordering::Relaxed);
        let adaptive_max_threads = Arc::clone(&self.adaptive_max_threads);
        let bt_mgr = self.bt_mgr.clone();
        let torrents_cache_dir = self.torrents_cache_dir();
        let storage = self.storage.clone();
        let event_tx = self.event_tx.clone();
        let self_tx = self.self_tx.clone();
        let custom_ytdlp = self.config.ytdlp_path.clone();
        let custom_ffmpeg = self.config.ffmpeg_path.clone();
        let app_data_dir = self.config.app_data_dir.clone();
        let proxy = self.config.proxy.clone();
        let ed2k_config = self.config.ed2k_config.clone();
        let use_server_time_flag = Arc::clone(&self.use_server_time_flag);
        let effective_limit = task_snapshot
            .speed_limit_bps
            .or(self.config.global_speed_limit_bps);
        let bt_p2sp_ctx = auto_p2sp_enabled.then(|| BtP2spAssistConfig {
            trigger: p2sp_trigger.clone(),
            client_pool: client_pool.clone(),
            limiter: limiter.clone(),
        });
        let socks_proxy_for_http = proxy.bt_socks5_proxy_url();

        let ytdlp_progress = if task_snapshot.protocol == ProtocolKind::YtDlp {
            let p = SharedYtDlpProgress::new();
            if let Some(rt) = self.active.get_mut(&task_id) {
                rt.progress_src = ProgressSource::YtDlp(Arc::clone(&p));
            }
            Some(p)
        } else {
            None
        };

        tokio::spawn(async move {
            if task_snapshot.protocol == ProtocolKind::BitTorrent {
                run_bt_task_lifecycle(
                    bt_mgr,
                    client_pool.primary().clone(),
                    torrents_cache_dir,
                    disk_cache_mb,
                    task_snapshot,
                    bt_p2sp_ctx,
                    cancel_token,
                    event_tx,
                    self_tx,
                )
                .await;
            } else if task_snapshot.protocol == ProtocolKind::Ed2k {
                run_ed2k_task_lifecycle(
                    client_pool.primary().clone(),
                    storage,
                    task_snapshot,
                    limiter,
                    disk_cache_mb,
                    socks_proxy_for_http,
                    ed2k_config,
                    use_server_time_flag,
                    adaptive_max_threads.load(Ordering::Relaxed),
                    auto_p2sp_enabled.then_some(p2sp_trigger),
                    cancel_token,
                    event_tx,
                    self_tx,
                )
                .await;
            } else if let Some(yt_prog) = ytdlp_progress {
                run_ytdlp_task_lifecycle(
                    custom_ytdlp,
                    custom_ffmpeg,
                    app_data_dir,
                    proxy,
                    task_snapshot,
                    effective_limit,
                    use_server_time_flag.load(Ordering::Relaxed),
                    yt_prog,
                    cancel_token,
                    event_tx,
                    self_tx,
                )
                .await;
            } else {
                run_task_lifecycle(
                    client_pool,
                    bt_mgr,
                    ed2k_config,
                    socks_proxy_for_http,
                    storage,
                    task_snapshot,
                    limiter,
                    disk_cache_mb,
                    use_server_time_flag,
                    auto_p2sp_enabled.then_some(p2sp_trigger),
                    dynamic_peers,
                    adaptive_max_threads,
                    cancel_token,
                    event_tx,
                    self_tx,
                )
                .await;
            }
        });
    }

    fn handle_internal_outcome(&mut self, outcome: InternalOutcome) {
        match outcome {
            InternalOutcome::Probed {
                task_id,
                final_url,
                file_name,
                save_dir,
                category_id,
                total_size,
                accept_ranges,
                etag,
                last_modified,
                bt_info_hash,
                segments,
                progress_src,
                adaptive_ctrl,
            } => {
                let (downloaded, _) = progress_src.current_snapshot();
                let downloaded = if downloaded > 0 {
                    downloaded
                } else {
                    segments.iter().map(Segment::downloaded).sum()
                };
                let mut reset_elapsed = false;
                if let Some(rt) = self.active.get_mut(&task_id) {
                    rt.progress_src = progress_src;
                    rt.adaptive_ctrl = adaptive_ctrl;
                    rt.aimd = AimdState::default();
                    rt.speed_estimator.reset(Instant::now(), downloaded);
                    if rt.transfer_started_at.is_none() {
                        rt.transfer_started_at = Some(Instant::now());
                        reset_elapsed = downloaded == 0;
                    }
                }
                if let Some(task) = self.tasks.get_mut(&task_id) {
                    if reset_elapsed {
                        task.elapsed_ms = 0;
                    }
                    task.final_url = Some(final_url);
                    task.file_name = file_name;
                    task.save_dir = save_dir;
                    task.category_id = category_id;
                    task.total_size = total_size;
                    task.downloaded_size = downloaded;
                    task.accept_ranges = accept_ranges;
                    task.etag = etag;
                    task.last_modified = last_modified;
                    if bt_info_hash.is_some() {
                        task.bt_info_hash = bt_info_hash;
                    }
                    task.status = TaskStatus::Downloading;
                    let _ = self.storage.upsert_task(task);
                    if !segments.is_empty() {
                        let _ = self.storage.save_segments(task_id, downloaded, &segments);
                    }
                    let _ = self.event_tx.send(EngineEvent::TaskUpdated(task.clone()));
                }
            }
            InternalOutcome::TaskRenamed {
                task_id,
                new_file_name,
            } => {
                if let Some(task) = self.tasks.get_mut(&task_id) {
                    task.file_name = new_file_name;
                    let _ = self.storage.upsert_task(task);
                    let _ = self.event_tx.send(EngineEvent::TaskUpdated(task.clone()));
                }
            }
            InternalOutcome::Verifying(task_id) => {
                let added_ms = self
                    .active
                    .get_mut(&task_id)
                    .map(|rt| rt.settle_transfer_elapsed_ms(true))
                    .unwrap_or(0);
                if let Some(task) = self.tasks.get_mut(&task_id) {
                    if let Some(total) = task.total_size {
                        task.downloaded_size = total;
                    }
                    task.elapsed_ms = task.elapsed_ms.saturating_add(added_ms);
                    task.status = TaskStatus::Verifying;
                    let _ = self.storage.upsert_task(task);
                    let _ = self.event_tx.send(EngineEvent::TaskUpdated(task.clone()));
                }
            }
            InternalOutcome::Finished {
                task_id,
                final_size,
            } => {
                let added_ms = if let Some(mut rt) = self.active.remove(&task_id) {
                    let (_, segs) = rt.progress_src.current_snapshot();
                    if !segs.is_empty() {
                        let _ = self.storage.save_segments(task_id, final_size, &segs);
                    }
                    rt.settle_transfer_elapsed_ms(true)
                } else {
                    0
                };
                if let Some(task) = self.tasks.get_mut(&task_id) {
                    task.downloaded_size = final_size;
                    if task.total_size.is_none() {
                        task.total_size = Some(final_size);
                    }
                    task.elapsed_ms = task.elapsed_ms.saturating_add(added_ms);
                    if task.elapsed_ms == 0 && final_size > 0 {
                        task.elapsed_ms = 1;
                    }
                    task.status = TaskStatus::Completed;
                    task.completed_at = Some(Utc::now().timestamp_millis());
                    task.error_message = None;
                    let _ = self.storage.upsert_task(task);
                    let _ = self.event_tx.send(EngineEvent::TaskUpdated(task.clone()));
                }
                self.schedule_queued_tasks();
            }
            InternalOutcome::Stopped {
                task_id,
                reason,
                segments,
            } => {
                let (intent, added_ms) = match self.active.remove(&task_id) {
                    Some(mut rt) => (rt.stop_intent, rt.settle_transfer_elapsed_ms(false)),
                    None => (None, 0),
                };

                if let Some(StopIntent::Delete { delete_file }) = intent {
                    self.finalize_remove_task(task_id, delete_file);
                    self.schedule_queued_tasks();
                    return;
                }

                if let Some(StopIntent::Redownload) = intent {
                    self.finalize_redownload_task(task_id);
                    return;
                }

                if let Some((downloaded, segs)) = segments {
                    if !segs.is_empty() {
                        let _ = self.storage.save_segments(task_id, downloaded, &segs);
                    }
                    if let Some(task) = self.tasks.get_mut(&task_id) {
                        task.downloaded_size = downloaded;
                    }
                }

                if let Some(task) = self.tasks.get_mut(&task_id) {
                    task.elapsed_ms = task.elapsed_ms.saturating_add(added_ms);
                    match (intent, reason) {
                        (Some(StopIntent::Pause), _) | (_, StopReason::Paused) => {
                            task.status = TaskStatus::Paused;
                        }
                        (_, StopReason::Failed(err_msg)) => {
                            task.status = TaskStatus::Failed;
                            task.error_message = Some(err_msg);
                        }
                    }
                    let _ = self.storage.upsert_task(task);
                    let _ = self.event_tx.send(EngineEvent::TaskUpdated(task.clone()));
                }

                self.schedule_queued_tasks();
            }
        }
    }

    fn emit_tick_snapshot(&mut self) {
        if self.active.is_empty() {
            if self.was_busy_last_tick {
                self.was_busy_last_tick = false;
                let _ = self.event_tx.send(EngineEvent::TickSnapshot {
                    global_download_bps: 0,
                    tasks: Vec::new(),
                });
            }
            return;
        }

        self.was_busy_last_tick = true;
        let now = Instant::now();
        let mut global_bps: u64 = 0;
        let mut snapshots = Vec::with_capacity(self.active.len());

        for (&task_id, rt) in &mut self.active {
            let (downloaded, speed_sample_bytes, segments, bt_extra, yt_extra) =
                match &rt.progress_src {
                    ProgressSource::BitTorrent(bt) => {
                        let s = bt.snapshot();
                        (
                            s.downloaded_bytes,
                            s.wire_fetched_bytes.max(s.downloaded_bytes),
                            s.segments,
                            Some((s.upload_speed_bps, s.connected_peers, s.total_bytes, s.uploaded_bytes)),
                            None,
                        )
                    }
                    ProgressSource::YtDlp(yt) => {
                        let s = yt.snapshot();
                        if let Some(task) = self.tasks.get_mut(&task_id) {
                            if s.total_bytes.is_some() {
                                task.total_size = s.total_bytes;
                            }
                        }
                        (
                            s.downloaded_bytes,
                            s.downloaded_bytes,
                            s.segments,
                            None,
                            Some((s.speed_bps, s.eta_seconds)),
                        )
                    }
                    ProgressSource::Ed2k {
                        table,
                        connected_peers,
                    } => {
                        let (dl, segs) = table.snapshot();
                        let peers = connected_peers.load(Ordering::Relaxed);
                        (dl, dl, segs, Some((0, peers, None, 0)), None)
                    }
                    other => {
                        let (dl, segs) = other.current_snapshot();
                        (dl, dl, segs, None, None)
                    }
                };

            let (smoothed_bps, eta_bps) = rt.speed_estimator.record_at(now, speed_sample_bytes);
            let mut speed_bps = smoothed_bps;
            let mut upload_speed_bps = 0u64;
            let mut connected_peers = None;

            if let Some((bt_ul_bps, peers, bt_total, uploaded_total)) = bt_extra {
                upload_speed_bps = bt_ul_bps;
                connected_peers = Some(peers);
                if let Some(task) = self.tasks.get_mut(&task_id) {
                    task.uploaded_size = uploaded_total;
                    if task.total_size.is_none() && bt_total.is_some() {
                        task.total_size = bt_total;
                    }
                }
            } else {
                let dyn_p = rt.dynamic_peers.load(Ordering::Relaxed);
                if dyn_p > 0 {
                    connected_peers = Some(dyn_p);
                }
            }

            let total_size = self.tasks.get(&task_id).and_then(|t| t.total_size);
            let task_status = self.tasks.get(&task_id).map(|t| t.status);
            let task_limit = self.tasks.get(&task_id).and_then(|t| t.speed_limit_bps);
            if let Some(task) = self.tasks.get_mut(&task_id) {
                task.downloaded_size = downloaded;
            }

            // 低速未跑满带宽检测与全协议 P2SP 自动寻源触发
            if self.auto_p2sp_flag.load(Ordering::Relaxed)
                && !rt.p2sp_triggered
                && task_status == Some(TaskStatus::Downloading)
                && total_size.is_some_and(|t| t.saturating_sub(downloaded) >= 256 * 1024)
            {
                let cfg_mbps = self.target_bw_mbps.load(Ordering::Relaxed);
                let ref_bps = if cfg_mbps > 0 {
                    u64::from(cfg_mbps) * 125_000
                } else {
                    self.learned_peak_bps
                };
                let effective_cap = match (self.config.global_speed_limit_bps, task_limit) {
                    (Some(g), Some(l)) => Some(g.min(l)),
                    (Some(g), None) => Some(g),
                    (None, Some(l)) => Some(l),
                    (None, None) => None,
                };
                let capped_by_limiter =
                    effective_cap.is_some_and(|cap| cap > 0 && speed_bps >= (cap * 85) / 100);
                let threshold_bps = ref_bps / 2;

                if !capped_by_limiter && speed_bps < threshold_bps {
                    let since = *rt.under_bandwidth_since.get_or_insert(now);
                    if now.saturating_duration_since(since) >= self.config.p2sp_trigger_delay {
                        rt.p2sp_triggered = true;
                        rt.p2sp_trigger.cancel();
                    }
                } else {
                    rt.under_bandwidth_since = None;
                }
            }

            let eta_seconds = if let Some((yt_speed, yt_eta)) = yt_extra {
                if yt_speed > 0 {
                    speed_bps = yt_speed;
                }
                yt_eta.or_else(|| match (total_size, eta_bps > 0) {
                    (Some(total), true) if total > downloaded => Some((total - downloaded) / eta_bps),
                    (Some(_), true) => Some(0),
                    _ => None,
                })
            } else {
                match (total_size, eta_bps > 0) {
                    (Some(total), true) if total > downloaded => Some((total - downloaded) / eta_bps),
                    (Some(_), true) => Some(0),
                    _ => None,
                }
            };

            global_bps = global_bps.saturating_add(speed_bps);

            let (active_threads, target_threads) = match &rt.adaptive_ctrl {
                Some(ctrl) => (Some(ctrl.live_workers()), Some(ctrl.desired_workers())),
                None => (None, None),
            };

            snapshots.push(TaskProgressRuntime {
                task_id,
                downloaded_size: downloaded,
                total_size,
                speed_bps,
                upload_speed_bps,
                connected_peers,
                active_threads,
                target_threads,
                eta_seconds,
                segments,
            });
        }

        if global_bps > self.learned_peak_bps {
            self.learned_peak_bps = global_bps;
        }

        // 执行自适应并发线程 AIMD 评估（拥塞收缩、边际收益止损、带宽余量扩容）
        let global_adaptive_on = self.adaptive_threads_flag.load(Ordering::Relaxed);
        let global_max_thr = self
            .adaptive_max_threads
            .load(Ordering::Relaxed)
            .clamp(MIN_ADAPTIVE_MAX_THREADS, MAX_ADAPTIVE_MAX_THREADS);
        let cfg_bw_mbps = self.target_bw_mbps.load(Ordering::Relaxed);
        let learned_peak_bps = self.learned_peak_bps;
        let eval_interval = self.config.adaptive_eval_interval;
        let global_limit = self.config.global_speed_limit_bps;
        for snap in &mut snapshots {
            let Some(rt) = self.active.get_mut(&snap.task_id) else {
                continue;
            };
            let Some(ctrl) = rt.adaptive_ctrl.as_ref().cloned() else {
                continue;
            };
            if !ctrl.is_enabled() {
                continue;
            }
            let Some(task) = self.tasks.get(&snap.task_id) else {
                continue;
            };
            if task.status != TaskStatus::Downloading {
                continue;
            }
            if global_adaptive_on {
                ctrl.refresh_cap_with_global_max(global_max_thr);
            }
            let remaining_bytes = snap
                .total_size
                .map(|t| t.saturating_sub(snap.downloaded_size))
                .unwrap_or(0);
            let has_splittable_work = match &rt.progress_src {
                ProgressSource::Segmented(tbl) => tbl.has_unclaimed_or_splittable_work(),
                _ => false,
            };
            let effective_cap = match (global_limit, task.speed_limit_bps) {
                (Some(g), Some(l)) => Some(g.min(l)),
                (Some(g), None) => Some(g),
                (None, Some(l)) => Some(l),
                (None, None) => None,
            };
            let limiter_saturated = !global_adaptive_on
                || global_limit.is_some_and(|g| g > 0 && global_bps >= (g * 85) / 100)
                || effective_cap.is_some_and(|cap| cap > 0 && snap.speed_bps >= (cap * 85) / 100);

            let decision = rt.aimd.evaluate(
                now,
                eval_interval,
                ctrl.desired_workers(),
                ctrl.max_cap(),
                ctrl.healthy_mirrors(),
                ctrl.congestion_events(),
                ctrl.last_congestion_code(),
                snap.speed_bps,
                global_bps,
                cfg_bw_mbps,
                learned_peak_bps,
                limiter_saturated,
                remaining_bytes,
                has_splittable_work,
                snap.eta_seconds,
            );
            match decision {
                AimdDecision::Hold => {}
                AimdDecision::ScaleUp { from, to, max_cap } => {
                    ctrl.set_desired_workers(to);
                    snap.target_threads = Some(to);
                    let _ = self.event_tx.send(EngineEvent::WorkerLog {
                        task_id: snap.task_id,
                        worker_id: 0,
                        timestamp: Utc::now().timestamp_millis(),
                        level: LogLevel::Info,
                        message: format!(
                            "动态线程调度：按带宽余量自动扩容并发线程 {from} -> {to} (上限 {max_cap})"
                        ),
                    });
                }
                AimdDecision::LockPlateau { locked_at } => {
                    let _ = self.event_tx.send(EngineEvent::WorkerLog {
                        task_id: snap.task_id,
                        worker_id: 0,
                        timestamp: Utc::now().timestamp_millis(),
                        level: LogLevel::Info,
                        message: format!(
                            "动态线程调度：扩容边际提速已见顶 (< 5%)，锁定当前最优并发 {locked_at} 线程"
                        ),
                    });
                }
                AimdDecision::CongestionBackoff { from, to, code } => {
                    ctrl.set_desired_workers(to);
                    snap.target_threads = Some(to);
                    let _ = self.event_tx.send(EngineEvent::WorkerLog {
                        task_id: snap.task_id,
                        worker_id: 0,
                        timestamp: Utc::now().timestamp_millis(),
                        level: LogLevel::Warn,
                        message: format!(
                            "动态线程调度：检测到拥塞/限流信号 ({code})，乘性收缩并发线程 {from} -> {to}"
                        ),
                    });
                }
            }
        }

        let _ = self.event_tx.send(EngineEvent::TickSnapshot {
            global_download_bps: global_bps,
            tasks: snapshots,
        });
    }

    fn flush_active_segments_to_db(&self) {
        for (&task_id, rt) in &self.active {
            let (downloaded, segs) = rt.progress_src.persisted_snapshot();
            if !segs.is_empty() {
                let _ = self.storage.save_segments(task_id, downloaded, &segs);
            }
        }
    }

    async fn graceful_shutdown(&mut self) {
        for (&task_id, rt) in &mut self.active {
            rt.stop_intent = Some(StopIntent::Pause);
            rt.cancel_token.cancel();
            let added_ms = rt.settle_transfer_elapsed_ms(false);
            let (downloaded, segs) = rt.progress_src.persisted_snapshot();
            if !segs.is_empty() {
                let _ = self.storage.save_segments(task_id, downloaded, &segs);
            }
            if let Some(task) = self.tasks.get_mut(&task_id) {
                task.downloaded_size = downloaded;
                task.elapsed_ms = task.elapsed_ms.saturating_add(added_ms);
                task.status = TaskStatus::Paused;
                let _ = self.storage.upsert_task(task);
            }
        }
        self.active.clear();
        self.bt_mgr.shutdown().await;
    }
}

#[allow(clippy::too_many_arguments)]
async fn run_bt_task_lifecycle(
    bt_mgr: BtSessionManager,
    client: reqwest::Client,
    torrents_cache_dir: PathBuf,
    disk_cache_mb: u32,
    task: DownloadTask,
    p2sp_ctx: Option<BtP2spAssistConfig>,
    cancel_token: CancelToken,
    event_tx: UnboundedSender<EngineEvent>,
    self_tx: UnboundedSender<ManagerEnvelope>,
) {
    let bt_progress = SharedBtProgress::new();
    let progress_for_cb = Arc::clone(&bt_progress);
    let self_tx_for_cb = self_tx.clone();
    let task_for_cb = task.clone();

    let res = execute_bt_download(
        bt_mgr,
        client,
        torrents_cache_dir,
        disk_cache_mb,
        task.clone(),
        Arc::clone(&bt_progress),
        p2sp_ctx,
        event_tx,
        cancel_token,
        move |resolved: BtResolvedMeta| {
            let snap = progress_for_cb.snapshot();
            let _ = self_tx_for_cb.send(ManagerEnvelope::Internal(InternalOutcome::Probed {
                task_id: task_for_cb.id,
                final_url: task_for_cb.url.clone(),
                file_name: resolved.display_name,
                save_dir: task_for_cb.save_dir.clone(),
                category_id: task_for_cb.category_id.clone(),
                total_size: resolved.total_bytes,
                accept_ranges: true,
                etag: None,
                last_modified: None,
                bt_info_hash: Some(resolved.info_hash),
                segments: snap.segments,
                progress_src: ProgressSource::BitTorrent(progress_for_cb),
                adaptive_ctrl: None,
            }));
        },
    )
    .await;

    match res {
        Ok(BtDownloadOutcome {
            final_size,
            final_folder_name,
            single_selected_file,
        }) => {
            if final_folder_name != task.file_name {
                let _ = self_tx.send(ManagerEnvelope::Internal(InternalOutcome::TaskRenamed {
                    task_id: task.id,
                    new_file_name: final_folder_name.clone(),
                }));
            }
            if let Some((algo, expected_hex)) = &task.expected_checksum {
                let folder_path = task.save_dir.join(&final_folder_name);
                let target_file = single_selected_file
                    .filter(|rel| is_safe_torrent_relative_path(rel))
                    .map(|rel| folder_path.join(rel))
                    .unwrap_or(folder_path);
                if target_file.is_file() {
                    let _ = self_tx.send(ManagerEnvelope::Internal(InternalOutcome::Verifying(
                        task.id,
                    )));
                    if let Err(err) =
                        verify_file_checksum(target_file, *algo, expected_hex.clone()).await
                    {
                        let _ =
                            self_tx.send(ManagerEnvelope::Internal(InternalOutcome::Stopped {
                                task_id: task.id,
                                reason: StopReason::Failed(err.to_string()),
                                segments: None,
                            }));
                        return;
                    }
                }
            }
            let _ = self_tx.send(ManagerEnvelope::Internal(InternalOutcome::Finished {
                task_id: task.id,
                final_size,
            }));
        }
        Err(CoreError::Cancelled) => {
            let snap = bt_progress.snapshot();
            let _ = self_tx.send(ManagerEnvelope::Internal(InternalOutcome::Stopped {
                task_id: task.id,
                reason: StopReason::Paused,
                segments: Some((snap.downloaded_bytes, snap.segments)),
            }));
        }
        Err(err) => {
            let snap = bt_progress.snapshot();
            let _ = self_tx.send(ManagerEnvelope::Internal(InternalOutcome::Stopped {
                task_id: task.id,
                reason: StopReason::Failed(err.to_string()),
                segments: Some((snap.downloaded_bytes, snap.segments)),
            }));
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn run_ed2k_task_lifecycle(
    client: reqwest::Client,
    storage: Storage,
    mut task: DownloadTask,
    limiter: HierarchicalLimiter,
    disk_cache_mb: u32,
    socks_proxy: Option<String>,
    ed2k_config: Option<Ed2kRuntimeConfig>,
    use_server_time_flag: Arc<AtomicBool>,
    adaptive_max_threads: u8,
    p2sp_trigger: Option<CancelToken>,
    cancel_token: CancelToken,
    event_tx: UnboundedSender<EngineEvent>,
    self_tx: UnboundedSender<ManagerEnvelope>,
) {
    let link = match ParsedEd2kLink::parse(&task.url) {
        Ok(l) => l,
        Err(e) => {
            let _ = self_tx.send(ManagerEnvelope::Internal(InternalOutcome::Stopped {
                task_id: task.id,
                reason: StopReason::Failed(e.to_string()),
                segments: None,
            }));
            return;
        }
    };

    let existing_segments = storage.load_segments(task.id).unwrap_or_default();
    let is_resuming = !existing_segments.is_empty() && task.temp_path().exists();

    task.total_size = Some(link.file_size);
    task.accept_ranges = true;
    task.bt_info_hash = Some(link.file_hash_hex.clone());
    task.final_url = Some(task.url.clone());

    let temp_path = task.temp_path();
    let segments = if is_resuming {
        existing_segments
    } else {
        let initial_segs_n = if task.auto_threads {
            compute_adaptive_thread_bounds(
                link.file_size,
                true,
                false,
                1,
                adaptive_max_threads,
            )
            .0
        } else {
            task.max_threads
        };
        plan_initial_segments(link.file_size, true, initial_segs_n)
    };

    let disk = match RandomAccessFile::open_or_create(temp_path.clone(), Some(link.file_size)).await
    {
        Ok(d) => d,
        Err(e) => {
            let _ = self_tx.send(ManagerEnvelope::Internal(InternalOutcome::Stopped {
                task_id: task.id,
                reason: StopReason::Failed(e.to_string()),
                segments: None,
            }));
            return;
        }
    };

    let seg_table = Arc::new(SharedSegmentTable::new(segments));
    let connected_peers = Arc::new(AtomicU32::new(0));
    let (_, normalized_segs) = seg_table.snapshot();

    let _ = self_tx.send(ManagerEnvelope::Internal(InternalOutcome::Probed {
        task_id: task.id,
        final_url: task.url.clone(),
        file_name: task.file_name.clone(),
        save_dir: task.save_dir.clone(),
        category_id: task.category_id.clone(),
        total_size: Some(link.file_size),
        accept_ranges: true,
        etag: None,
        last_modified: None,
        bt_info_hash: Some(link.file_hash_hex.clone()),
        segments: normalized_segs,
        progress_src: ProgressSource::Ed2k {
            table: Arc::clone(&seg_table),
            connected_peers: Arc::clone(&connected_peers),
        },
        adaptive_ctrl: None,
    }));

    if link.file_size > 0 {
        let dl_res = execute_ed2k_download(
            client,
            task.clone(),
            link.clone(),
            Arc::clone(&seg_table),
            disk,
            limiter,
            disk_cache_mb,
            socks_proxy,
            ed2k_config,
            connected_peers,
            adaptive_max_threads,
            p2sp_trigger,
            event_tx.clone(),
            cancel_token,
        )
        .await;

        if let Err(err) = dl_res {
            let snap = seg_table.persisted_snapshot();
            let reason = match err {
                CoreError::Cancelled => StopReason::Paused,
                other => StopReason::Failed(other.to_string()),
            };
            let _ = self_tx.send(ManagerEnvelope::Internal(InternalOutcome::Stopped {
                task_id: task.id,
                reason,
                segments: Some(snap),
            }));
            return;
        }
    }

    let _ = self_tx.send(ManagerEnvelope::Internal(InternalOutcome::Verifying(
        task.id,
    )));

    if let Err(err) = verify_ed2k_file_hash(
        temp_path,
        link.file_size,
        link.file_hash,
        link.part_hashes,
    )
    .await
    {
        let _ = self_tx.send(ManagerEnvelope::Internal(InternalOutcome::Stopped {
            task_id: task.id,
            reason: StopReason::Failed(err.to_string()),
            segments: None,
        }));
        return;
    }

    finalize_verification_and_rename(
        &task,
        link.file_size,
        &use_server_time_flag,
        &event_tx,
        &self_tx,
    )
    .await;
}

#[allow(clippy::too_many_arguments)]
async fn run_ytdlp_task_lifecycle(
    custom_ytdlp: Option<PathBuf>,
    custom_ffmpeg: Option<PathBuf>,
    app_data_dir: Option<PathBuf>,
    proxy: ProxySettings,
    task: DownloadTask,
    effective_speed_limit_bps: Option<u64>,
    use_server_time: bool,
    yt_progress: Arc<SharedYtDlpProgress>,
    cancel_token: CancelToken,
    event_tx: UnboundedSender<EngineEvent>,
    self_tx: UnboundedSender<ManagerEnvelope>,
) {
    let Some(ytdlp_bin) =
        resolve_tool_binary("yt-dlp", custom_ytdlp.as_deref(), app_data_dir.as_deref())
    else {
        let _ = self_tx.send(ManagerEnvelope::Internal(InternalOutcome::Stopped {
            task_id: task.id,
            reason: StopReason::Failed(
                "尚未检测到 yt-dlp，请先在「视频解析 (yt-dlp)」面板点击一键下载或在全局设置指定路径"
                    .into(),
            ),
            segments: None,
        }));
        return;
    };
    let ffmpeg_bin =
        resolve_tool_binary("ffmpeg", custom_ffmpeg.as_deref(), app_data_dir.as_deref());
    let temp_dir = app_data_dir
        .unwrap_or_else(|| std::env::temp_dir().join("Neojet"))
        .join("tmp");

    let _ = self_tx.send(ManagerEnvelope::Internal(InternalOutcome::Probed {
        task_id: task.id,
        final_url: task.url.clone(),
        file_name: task.file_name.clone(),
        save_dir: task.save_dir.clone(),
        category_id: task.category_id.clone(),
        total_size: task.total_size,
        accept_ranges: true,
        etag: None,
        last_modified: None,
        bt_info_hash: None,
        segments: Vec::new(),
        progress_src: ProgressSource::YtDlp(Arc::clone(&yt_progress)),
        adaptive_ctrl: None,
    }));

    match execute_ytdlp_download(
        ytdlp_bin,
        ffmpeg_bin,
        proxy,
        temp_dir,
        task.clone(),
        effective_speed_limit_bps,
        use_server_time,
        Arc::clone(&yt_progress),
        event_tx,
        cancel_token,
    )
    .await
    {
        Ok((_resolved_path, resolved_name, final_size)) => {
            if let Some(t) = {
                let mut tmp = task.clone();
                tmp.file_name = resolved_name.clone();
                Some(tmp)
            } {
                let _ = self_tx.send(ManagerEnvelope::Internal(InternalOutcome::Probed {
                    task_id: t.id,
                    final_url: t.url.clone(),
                    file_name: t.file_name.clone(),
                    save_dir: t.save_dir.clone(),
                    category_id: t.category_id.clone(),
                    total_size: Some(final_size),
                    accept_ranges: true,
                    etag: None,
                    last_modified: None,
                    bt_info_hash: None,
                    segments: yt_progress.snapshot().segments,
                    progress_src: ProgressSource::YtDlp(Arc::clone(&yt_progress)),
                    adaptive_ctrl: None,
                }));
            }
            let _ = self_tx.send(ManagerEnvelope::Internal(InternalOutcome::Finished {
                task_id: task.id,
                final_size,
            }));
        }
        Err(CoreError::Cancelled) => {
            let snap = yt_progress.snapshot();
            let _ = self_tx.send(ManagerEnvelope::Internal(InternalOutcome::Stopped {
                task_id: task.id,
                reason: StopReason::Paused,
                segments: Some((snap.downloaded_bytes, snap.segments)),
            }));
        }
        Err(err) => {
            let snap = yt_progress.snapshot();
            let _ = self_tx.send(ManagerEnvelope::Internal(InternalOutcome::Stopped {
                task_id: task.id,
                reason: StopReason::Failed(err.to_string()),
                segments: Some((snap.downloaded_bytes, snap.segments)),
            }));
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn run_task_lifecycle(
    client_pool: HttpClientPool,
    bt_mgr: BtSessionManager,
    ed2k_config: Option<Ed2kRuntimeConfig>,
    socks_proxy: Option<String>,
    storage: Storage,
    mut task: DownloadTask,
    limiter: HierarchicalLimiter,
    disk_cache_mb: u32,
    use_server_time_flag: Arc<AtomicBool>,
    p2sp_trigger: Option<CancelToken>,
    dynamic_peers: Arc<AtomicU32>,
    adaptive_max_threads: Arc<AtomicU8>,
    cancel_token: CancelToken,
    event_tx: UnboundedSender<EngineEvent>,
    self_tx: UnboundedSender<ManagerEnvelope>,
) {
    let client = client_pool.primary();
    let existing_segments = storage.load_segments(task.id).unwrap_or_default();
    let is_resuming = !existing_segments.is_empty() && task.temp_path().exists();

    let probe = tokio::select! {
        _ = cancel_token.cancelled() => {
            let _ = self_tx.send(ManagerEnvelope::Internal(InternalOutcome::Stopped {
                task_id: task.id,
                reason: StopReason::Paused,
                segments: None,
            }));
            return;
        }
        res = probe_task_sources(client, &task.url, &task.mirror_urls, &task.headers) => {
            match res {
                Ok(p) => p,
                Err(e) => {
                    let _ = self_tx.send(ManagerEnvelope::Internal(InternalOutcome::Stopped {
                        task_id: task.id,
                        reason: StopReason::Failed(e.to_string()),
                        segments: None,
                    }));
                    return;
                }
            }
        }
    };

    // 若不是断点恢复，且尚未锁定过最终文件名（首次下载），才采纳服务端 Content-Disposition 给出的建议文件名
    if !is_resuming && task.final_url.is_none() {
        if let Some(suggested) = &probe.suggested_filename {
            if !suggested.trim().is_empty() && suggested != &task.file_name {
                task.file_name = sanitize_and_resolve_filename(&task.save_dir, suggested);
                if let Ok(cat) = storage.match_category_for_file(&task.file_name) {
                    task.category_id = cat.id;
                }
            }
        }
    }

    // 校验续传一致性：若远程 ETag 或文件大小已改变，自动丢弃旧断点重新规划分片
    let remote_changed = is_resuming
        && ((task.etag.is_some() && probe.etag.is_some() && task.etag != probe.etag)
            || (task.total_size.is_some() && task.total_size != probe.total_size));

    task.final_url = Some(probe.final_url.clone());
    task.total_size = probe.total_size;
    task.accept_ranges = probe.accept_ranges;
    task.etag = probe.etag.clone();
    task.last_modified = probe.last_modified.clone();

    if remote_changed {
        let _ = std::fs::remove_file(task.temp_path());
    }

    let temp_path = task.temp_path();
    let parsed_server_time = task
        .last_modified
        .as_deref()
        .and_then(parse_server_timestamp);

    if let Some(total_size) = probe.total_size {
        let initial_sources_len = 1 + task.mirror_urls.len();
        let all_ftp_initial = {
            let primary_is_ftp = ProtocolKind::detect(&probe.final_url) == ProtocolKind::Ftp;
            primary_is_ftp
                && task
                    .mirror_urls
                    .iter()
                    .all(|m| ProtocolKind::detect(m) == ProtocolKind::Ftp)
        };
        let (adaptive_initial, adaptive_cap) = compute_adaptive_thread_bounds(
            total_size,
            probe.accept_ranges,
            all_ftp_initial,
            initial_sources_len,
            adaptive_max_threads.load(Ordering::Relaxed),
        );
        let adaptive_ctrl = if task.auto_threads && probe.accept_ranges {
            AdaptiveThreadControl::new_adaptive(
                total_size,
                probe.accept_ranges,
                adaptive_initial,
                adaptive_cap,
                initial_sources_len.clamp(1, u8::MAX as usize) as u8,
                all_ftp_initial,
            )
        } else {
            let fixed = if probe.accept_ranges {
                task.max_threads.clamp(1, 32)
            } else {
                1
            };
            AdaptiveThreadControl::new_fixed(fixed)
        };

        let segments = if is_resuming && !remote_changed && probe.accept_ranges {
            existing_segments
        } else {
            let plan_threads = if task.auto_threads {
                adaptive_initial
            } else {
                task.max_threads
            };
            plan_initial_segments(total_size, probe.accept_ranges, plan_threads)
        };

        let disk = match RandomAccessFile::open_or_create(temp_path.clone(), Some(total_size)).await
        {
            Ok(d) => d,
            Err(e) => {
                let _ = self_tx.send(ManagerEnvelope::Internal(InternalOutcome::Stopped {
                    task_id: task.id,
                    reason: StopReason::Failed(e.to_string()),
                    segments: None,
                }));
                return;
            }
        };

        if use_server_time_flag.load(Ordering::Relaxed) {
            if let Some(st) = parsed_server_time {
                if let Err(e) = disk.apply_server_time(st).await {
                    tracing::warn!("设置临时文件服务器时间失败: {e}");
                }
            }
        }

        let seg_table = Arc::new(SharedSegmentTable::new(segments.clone()));
        let (_, normalized_segs) = seg_table.snapshot();

        let _ = self_tx.send(ManagerEnvelope::Internal(InternalOutcome::Probed {
            task_id: task.id,
            final_url: probe.final_url,
            file_name: task.file_name.clone(),
            save_dir: task.save_dir.clone(),
            category_id: task.category_id.clone(),
            total_size: Some(total_size),
            accept_ranges: probe.accept_ranges,
            etag: probe.etag,
            last_modified: probe.last_modified,
            bt_info_hash: None,
            segments: normalized_segs,
            progress_src: ProgressSource::Segmented(Arc::clone(&seg_table)),
            adaptive_ctrl: Some(Arc::clone(&adaptive_ctrl)),
        }));

        if total_size > 0 {
            let p2sp_ctx = p2sp_trigger.map(|trigger| crate::p2sp::HttpP2spAssistConfig {
                task_id: task.id,
                trigger,
                bt_mgr,
                ed2k_config,
                socks_proxy,
                initial_hints: probe.p2sp_hints.clone(),
                orig_url: task.url.clone(),
                final_url: task.final_url.clone().unwrap_or_else(|| task.url.clone()),
                file_name: task.file_name.clone(),
                total_size,
                expected_sha256: task
                    .expected_checksum
                    .as_ref()
                    .and_then(|(algo, h)| (*algo == ChecksumAlgo::Sha256).then(|| h.clone())),
                dynamic_peers,
            });
            let dl_res = execute_segmented_download(
                client_pool,
                task.clone(),
                Arc::clone(&seg_table),
                disk,
                limiter,
                disk_cache_mb,
                p2sp_ctx,
                adaptive_ctrl,
                adaptive_max_threads,
                event_tx.clone(),
                cancel_token,
            )
            .await;

            if let Err(err) = dl_res {
                let snap = seg_table.persisted_snapshot();
                let reason = match err {
                    CoreError::Cancelled => StopReason::Paused,
                    other => StopReason::Failed(other.to_string()),
                };
                let _ = self_tx.send(ManagerEnvelope::Internal(InternalOutcome::Stopped {
                    task_id: task.id,
                    reason,
                    segments: Some(snap),
                }));
                return;
            }
        }

        finalize_verification_and_rename(
            &task,
            total_size,
            &use_server_time_flag,
            &event_tx,
            &self_tx,
        )
        .await;
    } else {
        // 未知大小的流式单连接下载
        let _ = std::fs::remove_file(&temp_path);
        let disk = match RandomAccessFile::open_or_create(temp_path, None).await {
            Ok(d) => d,
            Err(e) => {
                let _ = self_tx.send(ManagerEnvelope::Internal(InternalOutcome::Stopped {
                    task_id: task.id,
                    reason: StopReason::Failed(e.to_string()),
                    segments: None,
                }));
                return;
            }
        };

        if use_server_time_flag.load(Ordering::Relaxed) {
            if let Some(st) = parsed_server_time {
                if let Err(e) = disk.apply_server_time(st).await {
                    tracing::warn!("设置临时文件服务器时间失败: {e}");
                }
            }
        }

        let counter = Arc::new(AtomicU64::new(0));
        let _ = self_tx.send(ManagerEnvelope::Internal(InternalOutcome::Probed {
            task_id: task.id,
            final_url: probe.final_url,
            file_name: task.file_name.clone(),
            save_dir: task.save_dir.clone(),
            category_id: task.category_id.clone(),
            total_size: None,
            accept_ranges: false,
            etag: probe.etag,
            last_modified: probe.last_modified,
            bt_info_hash: None,
            segments: Vec::new(),
            progress_src: ProgressSource::UnknownSize(Arc::clone(&counter)),
            adaptive_ctrl: None,
        }));

        match execute_unknown_size_download(
            client_pool.primary().clone(),
            task.clone(),
            counter,
            disk,
            limiter,
            disk_cache_mb,
            cancel_token,
        )
        .await
        {
            Ok(final_bytes) => {
                finalize_verification_and_rename(
                    &task,
                    final_bytes,
                    &use_server_time_flag,
                    &event_tx,
                    &self_tx,
                )
                .await;
            }
            Err(CoreError::Cancelled) => {
                let _ = self_tx.send(ManagerEnvelope::Internal(InternalOutcome::Stopped {
                    task_id: task.id,
                    reason: StopReason::Paused,
                    segments: None,
                }));
            }
            Err(other) => {
                let _ = self_tx.send(ManagerEnvelope::Internal(InternalOutcome::Stopped {
                    task_id: task.id,
                    reason: StopReason::Failed(other.to_string()),
                    segments: None,
                }));
            }
        }
    }
}

async fn finalize_verification_and_rename(
    task: &DownloadTask,
    final_size: u64,
    use_server_time_flag: &AtomicBool,
    event_tx: &UnboundedSender<EngineEvent>,
    self_tx: &UnboundedSender<ManagerEnvelope>,
) {
    let _ = self_tx.send(ManagerEnvelope::Internal(InternalOutcome::Verifying(
        task.id,
    )));

    let temp_path = task.temp_path();
    if let Some((algo, expected_hex)) = &task.expected_checksum {
        if let Err(err) = verify_file_checksum(temp_path.clone(), *algo, expected_hex.clone()).await
        {
            let _ = self_tx.send(ManagerEnvelope::Internal(InternalOutcome::Stopped {
                task_id: task.id,
                reason: StopReason::Failed(err.to_string()),
                segments: None,
            }));
            return;
        }
    }

    let server_time_opt = use_server_time_flag
        .load(Ordering::Relaxed)
        .then(|| {
            task.last_modified
                .as_deref()
                .and_then(parse_server_timestamp)
        })
        .flatten();

    let target_path = task.target_path();
    let rename_res = tokio::task::spawn_blocking(move || {
        if target_path.exists() {
            std::fs::remove_file(&target_path)?;
        }
        std::fs::rename(&temp_path, &target_path)?;

        let mut applied_server_time = false;
        if let Some(st) = server_time_opt {
            match apply_server_file_time(&target_path, st) {
                Ok(()) => applied_server_time = true,
                Err(e) => tracing::warn!("应用服务器文件时间失败 ({:?}): {e}", target_path),
            }
        }
        Ok::<bool, std::io::Error>(applied_server_time)
    })
    .await;

    match rename_res {
        Ok(Ok(applied_server_time)) => {
            if applied_server_time {
                let _ = event_tx.send(EngineEvent::WorkerLog {
                    task_id: task.id,
                    worker_id: 0,
                    timestamp: Utc::now().timestamp_millis(),
                    level: LogLevel::Info,
                    message: format!(
                        "已按服务器时间设置本地文件创建与修改时间 ({})",
                        task.last_modified.as_deref().unwrap_or("--")
                    ),
                });
            }
            let _ = self_tx.send(ManagerEnvelope::Internal(InternalOutcome::Finished {
                task_id: task.id,
                final_size,
            }));
        }
        Ok(Err(io_err)) => {
            let _ = self_tx.send(ManagerEnvelope::Internal(InternalOutcome::Stopped {
                task_id: task.id,
                reason: StopReason::Failed(format!("重命名最终文件失败: {io_err}")),
                segments: None,
            }));
        }
        Err(join_err) => {
            let _ = self_tx.send(ManagerEnvelope::Internal(InternalOutcome::Stopped {
                task_id: task.id,
                reason: StopReason::Failed(format!("重命名线程崩溃: {join_err}")),
                segments: None,
            }));
        }
    }
}

async fn check_task_update_async(
    client: &reqwest::Client,
    task: &DownloadTask,
) -> CoreResult<TaskUpdateCheckResult> {
    match task.protocol {
        ProtocolKind::BitTorrent => Ok(TaskUpdateCheckResult {
            status: TaskUpdateStatus::NotApplicable,
            summary: "BT / 磁力任务由 InfoHash 哈希值唯一决定内容，文件固定不变，无需检查更新。"
                .into(),
            remote_size: task.total_size,
            remote_last_modified: None,
            remote_etag: None,
        }),
        ProtocolKind::Ed2k => Ok(TaskUpdateCheckResult {
            status: TaskUpdateStatus::NotApplicable,
            summary: "eD2k 电驴任务由 MD4 文件哈希唯一决定内容，文件固定不变，无需检查更新。"
                .into(),
            remote_size: task.total_size,
            remote_last_modified: None,
            remote_etag: None,
        }),
        ProtocolKind::YtDlp => Ok(TaskUpdateCheckResult {
            status: TaskUpdateStatus::NotApplicable,
            summary: "流媒体解析任务无静态文件校验头；如需重新抓取最新流媒体内容，可直接点击「重新下载」。"
                .into(),
            remote_size: task.total_size,
            remote_last_modified: None,
            remote_etag: None,
        }),
        ProtocolKind::Http | ProtocolKind::Ftp => {
            let probe =
                probe_task_sources(client, &task.url, &task.mirror_urls, &task.headers).await?;
            Ok(evaluate_probe_update(task, &probe))
        }
    }
}

fn evaluate_probe_update(task: &DownloadTask, probe: &ProbeMetadata) -> TaskUpdateCheckResult {
    let mut comparable_fields: usize = 0;
    let mut reasons: Vec<&'static str> = Vec::new();

    if let (Some(local_etag), Some(remote_etag)) = (&task.etag, &probe.etag) {
        comparable_fields += 1;
        if local_etag.trim() != remote_etag.trim() {
            reasons.push("ETag 校验标已变更");
        }
    }

    if let (Some(local_lm), Some(remote_lm)) = (&task.last_modified, &probe.last_modified) {
        comparable_fields += 1;
        let changed = match (
            parse_server_timestamp(local_lm),
            parse_server_timestamp(remote_lm),
        ) {
            (Some(lt), Some(rt)) => lt != rt,
            _ => local_lm.trim() != remote_lm.trim(),
        };
        if changed {
            reasons.push("服务器文件时间已更新");
        }
    }

    let local_size = task
        .total_size
        .or_else(|| (task.downloaded_size > 0).then_some(task.downloaded_size));
    if let (Some(l_sz), Some(r_sz)) = (local_size, probe.total_size) {
        comparable_fields += 1;
        if l_sz != r_sz {
            reasons.push("远程文件大小已变化");
        }
    }

    let (status, summary) = if !reasons.is_empty() {
        (
            TaskUpdateStatus::Updated,
            format!(
                "检测到服务器文件有更新（{}），可点击「立即重新下载」更新本地文件。",
                reasons.join("、")
            ),
        )
    } else if comparable_fields == 0 {
        (
            TaskUpdateStatus::Indeterminate,
            "服务器未返回 ETag、修改时间或文件大小，无法自动判断远程文件是否更新。".into(),
        )
    } else {
        (
            TaskUpdateStatus::UpToDate,
            "当前本地文件与服务器版本一致，已是最新版本。".into(),
        )
    };

    TaskUpdateCheckResult {
        status,
        summary,
        remote_size: probe.total_size,
        remote_last_modified: probe.last_modified.clone(),
        remote_etag: probe.etag.clone(),
    }
}

fn resolve_bt_folder_name_avoiding_file_collision(save_dir: &Path, base: &str) -> String {
    if !save_dir.join(base).is_file() {
        return base.to_string();
    }
    for n in 1..=999 {
        let candidate = format!("{base} ({n})");
        if !save_dir.join(&candidate).is_file() {
            return candidate;
        }
    }
    format!("{base}_{}", Utc::now().timestamp())
}

fn collect_task_disk_targets(
    task: &DownloadTask,
    torrents_cache_dir: Option<&Path>,
) -> (Vec<(PathBuf, bool)>, Vec<PathBuf>) {
    let mut targets: Vec<(PathBuf, bool)> = Vec::new();
    let mut empty_dirs_to_prune: Vec<PathBuf> = Vec::new();
    let temp = task.temp_path();
    targets.push((temp, false));

    let target = task.target_path();
    let target_exists = target.exists();
    let target_is_dir = target.is_dir();
    targets.push((target, target_is_dir));

    // 兼容历史旧版 (<= v0.3.0) 将多文件 BT 散落写入 save_dir 根目录的任务：
    // 若专属文件夹 target_path() 不存在，则尝试解析原 .torrent 或缓存元数据清理散落文件与空子目录
    if task.protocol == ProtocolKind::BitTorrent && !target_exists {
        let mut candidate_torrents: Vec<PathBuf> = Vec::new();
        let raw_url = task.url.trim();
        let lower_url = raw_url.to_ascii_lowercase();
        if lower_url.starts_with("file://") {
            if let Ok(u) = url::Url::parse(raw_url) {
                if let Ok(p) = u.to_file_path() {
                    candidate_torrents.push(p);
                }
            }
        } else if !lower_url.starts_with("magnet:")
            && !lower_url.starts_with("http://")
            && !lower_url.starts_with("https://")
            && lower_url.ends_with(".torrent")
        {
            candidate_torrents.push(PathBuf::from(raw_url.trim_matches('"')));
        }
        if let (Some(cache_dir), Some(hash)) = (torrents_cache_dir, task.bt_info_hash.as_deref()) {
            let clean_hash: String = hash
                .chars()
                .filter(|c| c.is_ascii_hexdigit())
                .collect::<String>()
                .to_ascii_lowercase();
            if clean_hash.len() == 40 {
                candidate_torrents.push(cache_dir.join(format!("{clean_hash}.torrent")));
            }
        }

        for torrent_path in candidate_torrents {
            if let Some(rel_paths) = read_torrent_relative_paths(&torrent_path) {
                for rel in rel_paths {
                    let full = task.save_dir.join(&rel);
                    let temp_full = crate::bt_driver::bt_temp_file_path(&full);
                    if !targets.iter().any(|(p, _)| p == &full) {
                        targets.push((full, false));
                    }
                    if !targets.iter().any(|(p, _)| p == &temp_full) {
                        targets.push((temp_full, false));
                    }
                    let mut cur = rel.parent();
                    while let Some(p) = cur {
                        if p.as_os_str().is_empty() {
                            break;
                        }
                        let dir_full = task.save_dir.join(p);
                        if !empty_dirs_to_prune.contains(&dir_full) {
                            empty_dirs_to_prune.push(dir_full);
                        }
                        cur = p.parent();
                    }
                }
                break;
            }
        }
    }

    if task.protocol == ProtocolKind::YtDlp {
        let stem = sanitize_ytdlp_stem(&task.file_name);
        let stem_dot = format!("{stem}.");
        let name_dot = format!("{}.", task.file_name);
        let temp_prefix = format!("{stem}.temp.");
        let frag_prefix = format!("{stem}.f");

        if let Ok(entries) = std::fs::read_dir(&task.save_dir) {
            for entry in entries.flatten() {
                let path = entry.path();
                if !path.is_file() {
                    continue;
                }
                let Some(name) = path.file_name().and_then(|s| s.to_str()) else {
                    continue;
                };
                if !name.starts_with(&stem_dot) && !name.starts_with(&name_dot) {
                    continue;
                }
                let is_temp_artifact = name.ends_with(".part")
                    || name.ends_with(".ytdl")
                    || name.contains(".part-Frag")
                    || name.starts_with(&temp_prefix)
                    || name.strip_prefix(&frag_prefix).is_some_and(|rest| {
                        rest.starts_with(|c: char| c.is_ascii_digit()) && rest.contains('.')
                    });
                if is_temp_artifact && !targets.iter().any(|(p, _)| p == &path) {
                    targets.push((path, false));
                }
            }
        }
    }

    empty_dirs_to_prune.sort_by_key(|p| std::cmp::Reverse(p.components().count()));
    (targets, empty_dirs_to_prune)
}

fn prune_empty_dirs_safely(dirs: &[PathBuf], stop_at: &Path) {
    for d in dirs {
        if d == stop_at || !d.starts_with(stop_at) || !d.is_dir() {
            continue;
        }
        if let Ok(mut entries) = std::fs::read_dir(d) {
            if entries.next().is_none() {
                let _ = std::fs::remove_dir(d);
            }
        }
    }
}

fn try_remove_path(path: &PathBuf, is_dir: bool) -> Result<(), std::io::Error> {
    if is_dir || path.is_dir() {
        std::fs::remove_dir_all(path)
    } else {
        std::fs::remove_file(path)
    }
}

fn delete_task_disk_files(task: &DownloadTask, torrents_cache_dir: Option<&Path>) {
    let (targets, empty_dirs) = collect_task_disk_targets(task, torrents_cache_dir);
    let save_dir = task.save_dir.clone();
    let mut pending_retry: Vec<(PathBuf, bool)> = Vec::new();
    for (path, is_dir) in targets {
        match try_remove_path(&path, is_dir) {
            Ok(()) => {}
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => {}
            Err(err) => {
                tracing::warn!(
                    "删除任务磁盘文件暂时失败 ({})，将后台重试: {err}",
                    path.display()
                );
                pending_retry.push((path, is_dir));
            }
        }
    }
    prune_empty_dirs_safely(&empty_dirs, &save_dir);

    if !pending_retry.is_empty() {
        tokio::spawn(async move {
            let backoffs_ms = [50u64, 100, 150, 250, 400, 600, 900, 1200];
            for (idx, delay) in backoffs_ms.iter().enumerate() {
                tokio::time::sleep(Duration::from_millis(*delay)).await;
                let mut still_pending = Vec::new();
                for (path, is_dir) in pending_retry {
                    match try_remove_path(&path, is_dir) {
                        Ok(()) => {}
                        Err(err) if err.kind() == std::io::ErrorKind::NotFound => {}
                        Err(err) => {
                            if idx + 1 == backoffs_ms.len() {
                                tracing::warn!(
                                    "彻底删除任务磁盘文件重试 {} 次后仍失败 ({}): {err}",
                                    backoffs_ms.len(),
                                    path.display()
                                );
                            }
                            still_pending.push((path, is_dir));
                        }
                    }
                }
                if !empty_dirs.is_empty() {
                    prune_empty_dirs_safely(&empty_dirs, &save_dir);
                }
                if still_pending.is_empty() {
                    break;
                }
                pending_retry = still_pending;
            }
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_ytdlp_permanent_delete_cleans_only_matching_artifacts() {
        let dir = tempfile::TempDir::new().expect("temp dir");
        let save_dir = dir.path().to_path_buf();

        let files_to_remove = [
            "sample.mp4",
            "sample.mp4.part",
            "sample.mp4.ytdl",
            "sample.mp4.part-Frag3",
            "sample.f137.mp4",
            "sample.f140.m4a",
            "sample.temp.mkv",
        ];
        let files_to_keep = ["sample 2.mp4", "sample_backup.mp4", "other.mp4.part"];

        for f in files_to_remove.iter().chain(files_to_keep.iter()) {
            std::fs::write(save_dir.join(f), b"data").expect("write fixture");
        }

        let task = DownloadTask {
            id: Uuid::new_v4(),
            url: "https://example.com/watch?v=1".into(),
            final_url: None,
            file_name: "sample.mp4".into(),
            save_dir: save_dir.clone(),
            category_id: "video".into(),
            total_size: None,
            downloaded_size: 0,
            status: TaskStatus::Paused,
            accept_ranges: true,
            max_threads: 4,
            etag: None,
            last_modified: None,
            headers: RequestHeaders::default(),
            speed_limit_bps: None,
            expected_checksum: None,
            error_message: None,
            created_at: 0,
            completed_at: None,
            protocol: ProtocolKind::YtDlp,
            mirror_urls: Vec::new(),
            bt_info_hash: None,
            uploaded_size: 0,
            elapsed_ms: 0,
            bt_only_files: None,
            auto_threads: false,
        };

        delete_task_disk_files(&task, None);

        for f in files_to_remove {
            assert!(
                !save_dir.join(f).exists(),
                "yt-dlp 关联临时/目标文件应被彻底删除: {f}"
            );
        }
        for f in files_to_keep {
            assert!(
                save_dir.join(f).exists(),
                "无关文件绝不应被误删: {f}"
            );
        }
    }

    #[test]
    fn test_sliding_speed_estimator_smooths_bursty_piece_steps() {
        let t0 = Instant::now();
        let mut est = SlidingSpeedEstimator::new(t0, 0);

        // 模拟真实平均速率 2 MB/s，但每次都在第 0/1/2 秒一次性跳跃 2 MB（类似 BT 整块校验步进）
        let mut total: u64 = 0;
        let mut max_displayed: u64 = 0;
        for step in 1..=50 {
            let now = t0 + Duration::from_millis(step * 100);
            if step % 10 == 0 {
                total += 2 * 1024 * 1024;
            }
            let (disp, _) = est.record_at(now, total);
            if disp > max_displayed {
                max_displayed = disp;
            }
        }

        // 若用旧的 100ms 微分算法，峰值会飙到 20 MB/s；3 秒滑窗后最高值应稳态收敛在 2 MB/s 附近
        assert!(
            max_displayed <= 4 * 1024 * 1024,
            "3 秒滑动测速器不应放大脉冲尖峰，实际 max_displayed={max_displayed}"
        );
        let (final_disp, final_eta_bps) = est.record_at(t0 + Duration::from_millis(5000), total);
        assert!(
            final_disp >= 1_200_000 && final_disp <= 2_800_000,
            "稳态显示速度应靠近真实均值 2 MB/s，实际={final_disp}"
        );
        assert!(
            final_eta_bps >= 1_200_000 && final_eta_bps <= 2_800_000,
            "ETA 速度应靠近真实均值 2 MB/s，实际={final_eta_bps}"
        );
    }

    #[test]
    fn test_aimd_marginal_gain_plateau_and_congestion_backoff() {
        let t0 = Instant::now();
        let interval = Duration::from_secs(2);
        let mut aimd = AimdState::default();

        // 首次评估仅建立基准时间
        assert_eq!(
            aimd.evaluate(t0, interval, 4, 12, 1, 0, 0, 1_000_000, 1_000_000, 100, 4_000_000, false, 20_000_000, true, Some(20)),
            AimdDecision::Hold
        );

        // 带宽未饱和且有剩余字节 -> 扩容 (global 1MB/s < 100Mbps/3 ≈ 4.16MB/s 且 cap >= 12 -> +4)
        assert_eq!(
            aimd.evaluate(t0 + interval, interval, 4, 12, 1, 0, 0, 1_000_000, 1_000_000, 100, 4_000_000, false, 20_000_000, true, Some(20)),
            AimdDecision::ScaleUp { from: 4, to: 8, max_cap: 12 }
        );

        // 边际提速仅 +2% (<5%) 一次 -> 仍继续试探一次
        assert_eq!(
            aimd.evaluate(t0 + interval * 2, interval, 8, 12, 1, 0, 0, 1_020_000, 1_020_000, 100, 4_000_000, false, 18_000_000, true, Some(18)),
            AimdDecision::ScaleUp { from: 8, to: 12, max_cap: 12 }
        );

        // 连续第二次边际提速 <5% -> 锁定平台期
        assert_eq!(
            aimd.evaluate(t0 + interval * 3, interval, 12, 12, 1, 0, 0, 1_030_000, 1_030_000, 100, 4_000_000, false, 15_000_000, true, Some(15)),
            AimdDecision::LockPlateau { locked_at: 12 }
        );

        // 平台期锁定期间不再扩容
        assert_eq!(
            aimd.evaluate(t0 + interval * 4, interval, 6, 12, 1, 0, 0, 1_030_000, 1_030_000, 100, 4_000_000, false, 15_000_000, true, Some(15)),
            AimdDecision::Hold
        );

        // 热注入新镜像源 -> 自动解锁继续扩容
        assert_eq!(
            aimd.evaluate(t0 + interval * 5, interval, 6, 12, 2, 0, 0, 1_030_000, 1_030_000, 100, 4_000_000, false, 15_000_000, true, Some(15)),
            AimdDecision::ScaleUp { from: 6, to: 10, max_cap: 12 }
        );

        // 收到 HTTP 429 拥塞信号 -> 立即乘性减半并进入冷却期
        assert_eq!(
            aimd.evaluate(t0 + interval * 5 + Duration::from_millis(200), interval, 10, 12, 2, 1, 429, 1_500_000, 1_500_000, 100, 4_000_000, false, 14_000_000, true, Some(10)),
            AimdDecision::CongestionBackoff { from: 10, to: 5, code: 429 }
        );

        // 冷却期内保持不扩容
        assert_eq!(
            aimd.evaluate(t0 + interval * 6, interval, 5, 12, 2, 1, 429, 1_500_000, 1_500_000, 100, 4_000_000, false, 14_000_000, true, Some(10)),
            AimdDecision::Hold
        );
    }
}
