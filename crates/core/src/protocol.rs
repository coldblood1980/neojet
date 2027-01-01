use crate::model::*;
use std::path::PathBuf;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LogLevel {
    Info,
    Warn,
    Error,
}

/// UI / IPC -> 下载引擎指令
#[derive(Debug, Clone)]
pub enum UiCommand {
    CreateTask(CreateTaskReq),
    PauseTask(TaskId),
    ResumeTask(TaskId),
    RedownloadTask(TaskId),
    CancelTask {
        id: TaskId,
        delete_file: bool,
    },
    PauseAll,
    ResumeAll,
    UpdateGlobalSpeedLimit(Option<u64>),
    UpdateDiskCacheMb(u32),
    UpdateAutoP2spConfig {
        enabled: bool,
        target_bandwidth_mbps: u32,
    },
    UpdateAdaptiveThreadConfig {
        enabled: bool,
        max_threads: u8,
    },
    UpdateTaskSpeedLimit {
        id: TaskId,
        limit_bps: Option<u64>,
    },
    UpdateMaxConcurrentTasks(usize),
    UpdateDefaultSaveDir(PathBuf),
    UpdateUseServerTime(bool),
    UpdateProxySettings(ProxySettings),
    UpdateYtDlpTools {
        ytdlp_path: Option<PathBuf>,
        ffmpeg_path: Option<PathBuf>,
    },
    UpdateBtTrackers(Vec<String>),
    UpdateEd2kConfig(Ed2kRuntimeConfig),
    MoveCategory {
        id: TaskId,
        category_id: CategoryId,
    },
    UpdateTaskMirrors {
        id: TaskId,
        mirror_urls: Vec<String>,
    },
    Shutdown,
}

#[derive(Debug, Clone, serde::Serialize, serde::Deserialize)]
pub struct CreateTaskReq {
    pub url: String,
    pub file_name: Option<String>,
    pub save_dir: Option<PathBuf>,
    pub category_id: Option<CategoryId>,
    pub max_threads: Option<u8>,
    pub headers: RequestHeaders,
    pub expected_checksum: Option<(ChecksumAlgo, String)>,
    pub start_immediately: bool,
    #[serde(default)]
    pub mirror_urls: Vec<String>,
    #[serde(default)]
    pub ytdlp_format: Option<String>,
    #[serde(default)]
    pub bt_only_files: Option<Vec<usize>>,
    #[serde(default)]
    pub auto_threads: Option<bool>,
}

impl CreateTaskReq {
    pub fn new(url: impl Into<String>) -> Self {
        Self {
            url: url.into(),
            file_name: None,
            save_dir: None,
            category_id: None,
            max_threads: Some(8),
            headers: RequestHeaders::default(),
            expected_checksum: None,
            start_immediately: true,
            mirror_urls: Vec::new(),
            ytdlp_format: None,
            bt_only_files: None,
            auto_threads: None,
        }
    }
}

/// 下载引擎 -> UI 事件流
#[derive(Debug, Clone)]
pub enum EngineEvent {
    TaskAdded(DownloadTask),
    TaskUpdated(DownloadTask),
    TaskRemoved(TaskId),
    /// 每 100ms 聚合广播一次的高频进度快照
    TickSnapshot {
        global_download_bps: u64,
        tasks: Vec<TaskProgressRuntime>,
    },
    /// 单线程连接日志（还原 FlashGet 底部线程握手与窃取日志）
    WorkerLog {
        task_id: TaskId,
        worker_id: u8,
        timestamp: i64,
        level: LogLevel,
        message: String,
    },
}

#[derive(Debug, Clone)]
pub struct TaskProgressRuntime {
    pub task_id: TaskId,
    pub downloaded_size: u64,
    pub total_size: Option<u64>,
    pub speed_bps: u64,
    pub upload_speed_bps: u64,
    pub connected_peers: Option<u32>,
    pub active_threads: Option<u8>,
    pub target_threads: Option<u8>,
    pub eta_seconds: Option<u64>,
    pub segments: Vec<Segment>,
}
