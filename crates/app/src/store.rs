use crate::bridge::BootstrappedEngine;
use crate::views::new_task_modal::NewTaskPrefill;
use chrono::{Local, TimeZone};
use neojet_core::{
    AppPreferences, Category, CategoryId, CreateTaskReq, DownloadTask, Ed2kSyncReport,
    EngineEvent, EngineHandle, LogLevel, PostCompleteAction, Segment, SegmentStatus, Storage,
    TaskId, TaskStatus, UiCommand,
};
use neojet_ipc::{BrowserTakeoverSettings, IpcRuntimeMetrics, save_browser_takeover_settings_file};
use neojet_platform::PlatformController;
use gpui_kit::*;
use std::collections::{HashMap, VecDeque};
use std::path::PathBuf;
use std::sync::Arc;

const MAX_LOGS_PER_TASK: usize = 200;
pub const SPEED_HISTORY_LEN: usize = 28;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SidebarFilter {
    All,
    Active,
    Unfinished,
    Completed,
    Category(CategoryId),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DetailTab {
    Blocks,
    Logs,
    Properties,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum SettingsSection {
    #[default]
    General,
    Download,
    BitTorrent,
    Ed2k,
    Proxy,
    Streaming,
    Browser,
    About,
}

#[derive(Debug, Clone)]
pub struct TaskRuntimeView {
    pub speed_bps: u64,
    pub upload_speed_bps: u64,
    pub connected_peers: Option<u32>,
    pub active_threads: Option<u8>,
    pub target_threads: Option<u8>,
    pub eta_seconds: Option<u64>,
    pub segments: Vec<Segment>,
}

#[derive(Debug, Clone)]
pub struct WorkerLogEntry {
    pub time_str: String,
    pub worker_id: u8,
    pub level: LogLevel,
    pub message: String,
}

pub struct AppStore {
    pub engine: EngineHandle,
    pub storage: Storage,
    pub app_data_dir: PathBuf,
    pub preferences: AppPreferences,
    pub platform: PlatformController,
    pub ipc_metrics: Arc<IpcRuntimeMetrics>,
    pub categories: Vec<Category>,
    pub tasks: Vec<DownloadTask>,
    pub runtimes: HashMap<TaskId, TaskRuntimeView>,
    pub logs: HashMap<TaskId, VecDeque<WorkerLogEntry>>,
    pub global_download_bps: u64,
    pub speed_history: VecDeque<u64>,
    pub global_speed_limit_bps: Option<u64>,
    pub active_filter: SidebarFilter,
    pub selected_task_id: Option<TaskId>,
    pub active_detail_tab: DetailTab,
    pub dropzone_hover_active: bool,
    pub main_window: Option<AnyWindowHandle>,
    pub opening_main_window: bool,
    pub opening_dropzone_window: bool,
    pub pending_prefill: Option<NewTaskPrefill>,
    pub pending_ytdlp_prefill: Option<NewTaskPrefill>,
    pub dropzone_window: Option<AnyWindowHandle>,
    pub show_settings_page: bool,
    pub active_settings_section: SettingsSection,
    pub settings_reload_epoch: u64,
    pub is_quitting: bool,
}

impl AppStore {
    pub fn new(
        boot: BootstrappedEngine,
        platform: PlatformController,
        cx: &mut Context<Self>,
    ) -> Self {
        let mut event_rx = boot.event_rx;
        let selected_task_id = boot.initial_tasks.first().map(|t| t.id);

        cx.spawn(async move |this: WeakEntity<Self>, cx: &mut AsyncApp| {
                    while let Some(ev) = event_rx.recv().await {
                let alive = this
                    .update(cx, |store, cx| {
                        let should_exit = store.apply_engine_event(ev);
                        cx.notify();
                        if should_exit {
                            store.quit_app(cx);
                        }
                    })
                    .is_ok();
                if !alive {
                    break;
                }
            }
        })
        .detach();

        let engine_for_subs = boot.handle.clone();
        cx.spawn(async move |this: WeakEntity<Self>, cx: &mut AsyncApp| {
            let mut first_run = true;
            loop {
                let wait_dur = if first_run {
                    first_run = false;
                    std::time::Duration::from_secs(5)
                } else {
                    std::time::Duration::from_secs(6 * 3600)
                };
                cx.background_executor().timer(wait_dur).await;

                let sync_cfg_opt = this
                    .update(cx, |store, _| {
                        (
                            store
                                .preferences
                                .bt_tracker_subscriptions
                                .iter()
                                .map(|s| s.url.clone())
                                .collect::<Vec<_>>(),
                            store.preferences.ed2k_server_met_url_list(),
                            store.preferences.ed2k_nodes_dat_url_list(),
                        )
                    })
                    .ok();
                let Some((bt_urls, ed2k_met_urls, ed2k_nodes_urls)) = sync_cfg_opt else {
                    break;
                };
                for url in bt_urls {
                    let res = engine_for_subs
                        .fetch_tracker_subscription(url.clone())
                        .await
                        .map_err(|e| e.to_string());
                    let alive = this
                        .update(cx, |store, cx| {
                            store.apply_tracker_subscription_result(&url, res);
                            cx.notify();
                        })
                        .is_ok();
                    if !alive {
                        return;
                    }
                }
                if !ed2k_met_urls.is_empty() || !ed2k_nodes_urls.is_empty() {
                    if let Ok(report) = engine_for_subs
                        .sync_ed2k_sources(ed2k_met_urls, ed2k_nodes_urls)
                        .await
                    {
                        let alive = this
                            .update(cx, |store, cx| {
                                store.apply_ed2k_sync_report(report);
                                cx.notify();
                            })
                            .is_ok();
                        if !alive {
                            return;
                        }
                    }
                }
            }
        })
        .detach();

        let mut speed_history = VecDeque::with_capacity(SPEED_HISTORY_LEN);
        speed_history.resize(SPEED_HISTORY_LEN, 0);

        let initial_speed_limit = boot.preferences.global_speed_limit_bps;

        Self {
            engine: boot.handle,
            storage: boot.storage,
            app_data_dir: boot.app_data_dir,
            preferences: boot.preferences,
            platform,
            ipc_metrics: boot.ipc_metrics,
            categories: boot.categories,
            tasks: boot.initial_tasks,
            runtimes: HashMap::new(),
            logs: HashMap::new(),
            global_download_bps: 0,
            speed_history,
            global_speed_limit_bps: initial_speed_limit,
            active_filter: SidebarFilter::All,
            selected_task_id,
            active_detail_tab: DetailTab::Blocks,
            dropzone_hover_active: false,
            main_window: None,
            opening_main_window: false,
            opening_dropzone_window: false,
            pending_prefill: None,
            pending_ytdlp_prefill: None,
            dropzone_window: None,
            show_settings_page: false,
            active_settings_section: SettingsSection::General,
            settings_reload_epoch: 0,
            is_quitting: false,
        }
    }

    /// 统一优雅退出入口：置位 `is_quitting` 放行窗口关闭拦截并清理托盘与后台引擎
    pub fn quit_app(&mut self, cx: &mut App) {
        if self.is_quitting {
            return;
        }
        self.is_quitting = true;
        self.platform.shutdown();
        let _ = self.engine.send(UiCommand::Shutdown);
        cx.quit();
    }

    /// 应用引擎事件；返回 `true` 表示触发了“全部下载完成后自动退出程序”动作
    pub fn apply_engine_event(&mut self, ev: EngineEvent) -> bool {
        let mut trigger_exit = false;
        match ev {
            EngineEvent::TaskAdded(task) => {
                self.selected_task_id = Some(task.id);
                self.tasks.insert(0, task);
            }
            EngineEvent::TaskUpdated(updated) => {
                let just_completed = updated.status == TaskStatus::Completed
                    && self
                        .tasks
                        .iter()
                        .find(|t| t.id == updated.id)
                        .is_some_and(|old| old.status != TaskStatus::Completed);

                if !matches!(
                    updated.status,
                    TaskStatus::Downloading | TaskStatus::Probing | TaskStatus::Verifying
                ) {
                    if let Some(rt) = self.runtimes.get_mut(&updated.id) {
                        rt.speed_bps = 0;
                        rt.upload_speed_bps = 0;
                        rt.connected_peers = None;
                        rt.active_threads = None;
                        rt.target_threads = None;
                        rt.eta_seconds = None;
                        if updated.status == TaskStatus::Completed {
                            for seg in &mut rt.segments {
                                seg.current_byte = seg.end_byte.saturating_add(1);
                                seg.status = SegmentStatus::Completed;
                            }
                        }
                    }
                }

                let completed_snapshot = updated.clone();
                if let Some(existing) = self.tasks.iter_mut().find(|t| t.id == updated.id) {
                    *existing = updated;
                } else {
                    self.tasks.insert(0, updated);
                }
                self.refresh_tray_tooltip();

                // 检查是否所有队列中的活跃任务均已完成，按用户挂机设置执行完成后动作
                if just_completed && self.count_by_filter(&SidebarFilter::Active) == 0 {
                    match self.preferences.post_complete_action {
                        PostCompleteAction::None => {}
                        PostCompleteAction::OpenDownloadFolder => {
                            reveal_task_in_folder(&completed_snapshot);
                        }
                        PostCompleteAction::ExitApp => {
                            trigger_exit = true;
                        }
                        PostCompleteAction::LockWorkstation => {
                            lock_workstation_os();
                        }
                    }
                }
            }
            EngineEvent::TaskRemoved(id) => {
                self.tasks.retain(|t| t.id != id);
                self.runtimes.remove(&id);
                self.logs.remove(&id);
                if self.selected_task_id == Some(id) {
                    self.selected_task_id = self.tasks.first().map(|t| t.id);
                }
                self.refresh_tray_tooltip();
            }
            EngineEvent::TickSnapshot {
                global_download_bps,
                tasks,
            } => {
                self.global_download_bps = global_download_bps;
                if self.speed_history.len() >= SPEED_HISTORY_LEN {
                    self.speed_history.pop_front();
                }
                self.speed_history.push_back(global_download_bps);

                for snap in tasks {
                    if let Some(task) = self.tasks.iter_mut().find(|t| t.id == snap.task_id) {
                        task.downloaded_size = snap.downloaded_size;
                        if task.total_size.is_none() && snap.total_size.is_some() {
                            task.total_size = snap.total_size;
                        }
                    }
                    self.runtimes.insert(
                        snap.task_id,
                        TaskRuntimeView {
                            speed_bps: snap.speed_bps,
                            upload_speed_bps: snap.upload_speed_bps,
                            connected_peers: snap.connected_peers,
                            active_threads: snap.active_threads,
                            target_threads: snap.target_threads,
                            eta_seconds: snap.eta_seconds,
                            segments: snap.segments,
                        },
                    );
                }
                self.refresh_tray_tooltip();
            }
            EngineEvent::WorkerLog {
                task_id,
                worker_id,
                timestamp,
                level,
                message,
            } => {
                let time_str = Local
                    .timestamp_millis_opt(timestamp)
                    .single()
                    .map(|dt| dt.format("%H:%M:%S%.3f").to_string())
                    .unwrap_or_else(|| "--:--:--".into());

                let queue = self.logs.entry(task_id).or_default();
                if queue.len() >= MAX_LOGS_PER_TASK {
                    queue.pop_front();
                }
                queue.push_back(WorkerLogEntry {
                    time_str,
                    worker_id,
                    level,
                    message,
                });
            }
        }
        trigger_exit
    }

    fn refresh_tray_tooltip(&self) {
        let active_cnt = self.count_by_filter(&SidebarFilter::Active);
        self.ipc_metrics
            .update(active_cnt, self.global_download_bps);
        let tip = if active_cnt > 0 {
            format!(
                "Neojet - 正在下载 {} 个任务 (↓ {}/s)",
                active_cnt,
                format_bytes(self.global_download_bps)
            )
        } else {
            "Neojet - 多线程极速下载器 (空闲)".to_string()
        };
        self.platform.update_tray_tooltip(&tip);
    }

    /// 计算所有当前活跃任务的总体完成百分比（用于悬浮窗头部展示）
    pub fn active_overall_progress(&self) -> Option<f32> {
        let mut total_bytes: u64 = 0;
        let mut dl_bytes: u64 = 0;
        let mut any_active = false;

        for t in &self.tasks {
            if matches!(
                t.status,
                TaskStatus::Queued | TaskStatus::Probing | TaskStatus::Downloading | TaskStatus::Verifying
            ) {
                any_active = true;
                if let Some(tot) = t.total_size {
                    total_bytes = total_bytes.saturating_add(tot);
                    dl_bytes = dl_bytes.saturating_add(t.downloaded_size.min(tot));
                }
            }
        }

        if any_active && total_bytes > 0 {
            Some(((dl_bytes as f64 * 100.0) / (total_bytes as f64)).clamp(0.0, 100.0) as f32)
        } else {
            None
        }
    }

    pub fn filtered_tasks(&self) -> Vec<&DownloadTask> {
        self.tasks
            .iter()
            .filter(|t| match &self.active_filter {
                SidebarFilter::All => true,
                SidebarFilter::Active => matches!(
                    t.status,
                    TaskStatus::Queued
                        | TaskStatus::Probing
                        | TaskStatus::Downloading
                        | TaskStatus::Verifying
                ),
                SidebarFilter::Unfinished => {
                    matches!(t.status, TaskStatus::Paused | TaskStatus::Failed)
                }
                SidebarFilter::Completed => t.status == TaskStatus::Completed,
                SidebarFilter::Category(cat_id) => &t.category_id == cat_id,
            })
            .collect()
    }

    pub fn selected_task(&self) -> Option<&DownloadTask> {
        let id = self.selected_task_id?;
        self.tasks.iter().find(|t| t.id == id)
    }

    pub fn count_by_filter(&self, filter: &SidebarFilter) -> usize {
        self.tasks
            .iter()
            .filter(|t| match filter {
                SidebarFilter::All => true,
                SidebarFilter::Active => matches!(
                    t.status,
                    TaskStatus::Queued
                        | TaskStatus::Probing
                        | TaskStatus::Downloading
                        | TaskStatus::Verifying
                ),
                SidebarFilter::Unfinished => {
                    matches!(t.status, TaskStatus::Paused | TaskStatus::Failed)
                }
                SidebarFilter::Completed => t.status == TaskStatus::Completed,
                SidebarFilter::Category(cat_id) => &t.category_id == cat_id,
            })
            .count()
    }

    pub fn submit_new_task(&self, mut req: CreateTaskReq) {
        if req.auto_threads.is_none() {
            if req.max_threads.is_none() && self.preferences.adaptive_threads {
                req.auto_threads = Some(true);
                req.max_threads = Some(self.preferences.adaptive_max_threads);
            } else {
                req.auto_threads = Some(false);
                if req.max_threads.is_none() {
                    req.max_threads = Some(self.preferences.default_threads_per_task);
                }
            }
        }
        let _ = self.engine.send(UiCommand::CreateTask(req));
    }

    pub fn pause_task(&self, id: TaskId) {
        let _ = self.engine.send(UiCommand::PauseTask(id));
    }

    pub fn resume_task(&self, id: TaskId) {
        let _ = self.engine.send(UiCommand::ResumeTask(id));
    }

    pub fn redownload_task(&self, id: TaskId) {
        let _ = self.engine.send(UiCommand::RedownloadTask(id));
    }

    pub fn copy_task_url(store: &Entity<Self>, url: &str, cx: &mut App) {
        store
            .read(cx)
            .platform
            .ignore_clipboard_url_once(url.to_string());
        cx.write_to_clipboard(ClipboardItem::new_string(url.to_string()));
    }

    pub fn remove_task(&self, id: TaskId, delete_file: bool) {
        let _ = self.engine.send(UiCommand::CancelTask { id, delete_file });
    }

    pub fn update_task_mirrors(&self, id: TaskId, mirror_urls: Vec<String>) {
        let _ = self
            .engine
            .send(UiCommand::UpdateTaskMirrors { id, mirror_urls });
    }

    pub fn pause_all(&self) {
        let _ = self.engine.send(UiCommand::PauseAll);
    }

    pub fn resume_all(&self) {
        let _ = self.engine.send(UiCommand::ResumeAll);
    }

    pub fn open_settings_page(&mut self, section: Option<SettingsSection>) {
        self.show_settings_page = true;
        if let Some(sec) = section {
            self.active_settings_section = sec;
        }
        self.settings_reload_epoch = self.settings_reload_epoch.wrapping_add(1);
    }

    pub fn close_settings_page(&mut self) {
        self.show_settings_page = false;
    }

    pub fn save_browser_takeover_prefs(&self) {
        let cfg = BrowserTakeoverSettings {
            enabled: self.preferences.browser_intercept_enabled,
            auto_start: self.preferences.browser_silent_download,
            min_size_mb: self.preferences.browser_min_size_mb,
            blacklist: self.preferences.browser_blacklist_rules(),
        };
        self.ipc_metrics.update_browser_settings(cfg.clone());
        save_browser_takeover_settings_file(&self.app_data_dir, &cfg);
    }

    pub fn sync_bt_trackers_to_engine(&self) {
        let _ = self
            .engine
            .send(UiCommand::UpdateBtTrackers(self.preferences.effective_bt_trackers()));
    }

    pub fn sync_ed2k_config_to_engine(&self) {
        let _ = self
            .engine
            .send(UiCommand::UpdateEd2kConfig(self.preferences.build_ed2k_runtime_config()));
    }

    pub fn apply_ed2k_sync_report(&mut self, report: Ed2kSyncReport) {
        if !report.met_servers.is_empty() || self.preferences.ed2k_server_met_url_list().is_empty() {
            self.preferences.ed2k_cached_met_servers = report.met_servers;
        }
        if !report.kad_nodes.is_empty() || self.preferences.ed2k_nodes_dat_url_list().is_empty() {
            self.preferences.ed2k_cached_kad_nodes = report.kad_nodes;
        }
        self.preferences.ed2k_last_sync_at = Some(chrono::Utc::now().timestamp_millis());
        let _ = self.storage.save_preferences(&self.preferences);
        self.sync_ed2k_config_to_engine();
    }

    pub fn apply_tracker_subscription_result(
        &mut self,
        url: &str,
        result: Result<Vec<String>, String>,
    ) {
        let Some(sub) = self
            .preferences
            .bt_tracker_subscriptions
            .iter_mut()
            .find(|s| s.url == url)
        else {
            return;
        };

        match result {
            Ok(trackers) => {
                sub.cached_trackers = trackers;
                sub.last_updated_at = Some(chrono::Utc::now().timestamp_millis());
                sub.last_error = None;
            }
            Err(err) => {
                sub.last_error = Some(err);
            }
        }
        let _ = self.storage.save_preferences(&self.preferences);
        self.sync_bt_trackers_to_engine();
    }

    pub fn update_preferences(&mut self, prefs: AppPreferences) {
        let _ = self.storage.save_preferences(&prefs);
        self.platform
            .set_clipboard_enabled(prefs.clipboard_monitoring);
        self.global_speed_limit_bps = prefs.global_speed_limit_bps;
        let _ = self
            .engine
            .send(UiCommand::UpdateMaxConcurrentTasks(prefs.max_concurrent_tasks));
        let _ = self
            .engine
            .send(UiCommand::UpdateDefaultSaveDir(prefs.default_save_dir.clone()));
        let _ = self
            .engine
            .send(UiCommand::UpdateUseServerTime(prefs.use_server_time));
        let _ = self
            .engine
            .send(UiCommand::UpdateGlobalSpeedLimit(prefs.global_speed_limit_bps));
        let _ = self
            .engine
            .send(UiCommand::UpdateDiskCacheMb(prefs.disk_cache_mb));
        let _ = self.engine.send(UiCommand::UpdateAutoP2spConfig {
            enabled: prefs.auto_p2sp_accelerate,
            target_bandwidth_mbps: prefs.target_bandwidth_mbps,
        });
        let _ = self.engine.send(UiCommand::UpdateAdaptiveThreadConfig {
            enabled: prefs.adaptive_threads,
            max_threads: prefs.adaptive_max_threads,
        });
        let _ = self
            .engine
            .send(UiCommand::UpdateProxySettings(prefs.proxy.clone()));
        let _ = self.engine.send(UiCommand::UpdateYtDlpTools {
            ytdlp_path: prefs.ytdlp_path.clone(),
            ffmpeg_path: prefs.ffmpeg_path.clone(),
        });
        let _ = self
            .engine
            .send(UiCommand::UpdateBtTrackers(prefs.effective_bt_trackers()));
        let _ = self
            .engine
            .send(UiCommand::UpdateEd2kConfig(prefs.build_ed2k_runtime_config()));
        self.preferences = prefs;
        self.save_browser_takeover_prefs();
    }

    /// 一键清理所有已完成任务的历史列表记录（保留磁盘上已下载好的文件）
    pub fn clear_completed_records(&self) {
        let completed_ids: Vec<TaskId> = self
            .tasks
            .iter()
            .filter(|t| t.status == TaskStatus::Completed)
            .map(|t| t.id)
            .collect();
        for id in completed_ids {
            self.remove_task(id, false);
        }
    }
}

fn lock_workstation_os() {
    #[cfg(windows)]
    {
        let _ = std::process::Command::new("rundll32.exe")
            .arg("user32.dll,LockWorkStation")
            .spawn();
    }
}

pub fn format_bytes(bytes: u64) -> String {
    const KB: f64 = 1024.0;
    const MB: f64 = KB * 1024.0;
    const GB: f64 = MB * 1024.0;
    let b = bytes as f64;
    if b >= GB {
        format!("{:.2} GB", b / GB)
    } else if b >= MB {
        format!("{:.2} MB", b / MB)
    } else if b >= KB {
        format!("{:.1} KB", b / KB)
    } else {
        format!("{bytes} B")
    }
}

pub fn format_eta(seconds: Option<u64>) -> String {
    match seconds {
        Some(s) if s >= 3600 => format!("{:02}:{:02}:{:02}", s / 3600, (s % 3600) / 60, s % 60),
        Some(s) => format!("{:02}:{:02}", s / 60, s % 60),
        None => "--:--".into(),
    }
}

pub fn status_label(status: TaskStatus) -> &'static str {
    match status {
        TaskStatus::Queued => "排队中",
        TaskStatus::Probing => "连接中",
        TaskStatus::Downloading => "下载中",
        TaskStatus::Paused => "已暂停",
        TaskStatus::Verifying => "校验中",
        TaskStatus::Completed => "已完成",
        TaskStatus::Failed => "失败",
    }
}

pub fn reveal_task_in_folder(task: &DownloadTask) {
    let target = task.target_path();
    if target.is_dir() {
        let _ = open::that(&target);
        return;
    }

    let temp = task.temp_path();
    let file_to_select = if target.exists() {
        Some(target)
    } else if temp.exists() {
        Some(temp)
    } else {
        None
    };

    #[cfg(windows)]
    if let Some(file_path) = file_to_select {
        let _ = std::process::Command::new("explorer.exe")
            .arg(format!("/select,{}", file_path.display()))
            .spawn();
        return;
    }

    let _ = open::that(&task.save_dir);
}
