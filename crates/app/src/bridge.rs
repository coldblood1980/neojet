use anyhow::{anyhow, Context, Result};
use neojet_core::{
    AppPreferences, Category, DownloadManager, DownloadTask, EngineEvent, EngineHandle,
    ManagerConfig, Storage,
};
use neojet_ipc::{
    BrowserTakeoverSettings, DEFAULT_IPC_PORT, IpcRuntimeMetrics, IpcUiEvent,
    save_browser_takeover_settings_file, spawn_ipc_server,
};
use std::path::PathBuf;
use std::sync::{Arc, mpsc as std_mpsc};
use tokio::sync::mpsc::{self, UnboundedReceiver};

pub struct BootstrappedEngine {
    pub handle: EngineHandle,
    pub storage: Storage,
    pub app_data_dir: PathBuf,
    pub preferences: AppPreferences,
    pub event_rx: UnboundedReceiver<EngineEvent>,
    pub ipc_rx: UnboundedReceiver<IpcUiEvent>,
    pub ipc_metrics: Arc<IpcRuntimeMetrics>,
    pub categories: Vec<Category>,
    pub initial_tasks: Vec<DownloadTask>,
}

/// 在独立的后台多线程 Tokio Runtime 中启动 `neojet-core` 下载引擎与 `neojet-ipc` 浏览器接管服务
pub fn launch_background_engine() -> Result<BootstrappedEngine> {
    let app_data_dir = std::env::var_os("NEOJET_DATA_DIR")
        .map(PathBuf::from)
        .unwrap_or_else(|| {
            dirs::data_dir()
                .unwrap_or_else(|| PathBuf::from("."))
                .join("Neojet")
        });
    std::fs::create_dir_all(&app_data_dir)
        .with_context(|| format!("无法创建应用数据目录: {app_data_dir:?}"))?;

    let db_path = app_data_dir.join("neojet.db");
    let storage = Storage::open(&db_path)
        .with_context(|| format!("无法打开 SQLite 数据库: {db_path:?}"))?;

    let categories = storage.list_categories()?;
    let initial_tasks = storage.list_tasks()?;
    let preferences = storage.load_preferences().unwrap_or_default();

    let (ipc_tx, ipc_rx) = mpsc::unbounded_channel();
    let ipc_metrics = IpcRuntimeMetrics::new();
    let browser_settings = BrowserTakeoverSettings {
        enabled: preferences.browser_intercept_enabled,
        auto_start: preferences.browser_silent_download,
        min_size_mb: preferences.browser_min_size_mb,
        blacklist: preferences.browser_blacklist_rules(),
    };
    ipc_metrics.update_browser_settings(browser_settings.clone());
    save_browser_takeover_settings_file(&app_data_dir, &browser_settings);
    let ipc_metrics_for_srv = Arc::clone(&ipc_metrics);

    let (ready_tx, ready_rx) = std_mpsc::sync_channel(1);
    let bt_session_dir = app_data_dir.join("bt_session");
    let bt_extra_trackers_for_cfg = preferences.effective_bt_trackers();
    let ed2k_config_for_cfg = preferences.build_ed2k_runtime_config();
    let dl_dir_for_cfg = preferences.default_save_dir.clone();
    let speed_limit_for_cfg = preferences.global_speed_limit_bps;
    let disk_cache_mb_for_cfg = preferences.disk_cache_mb;
    let auto_p2sp_for_cfg = preferences.auto_p2sp_accelerate;
    let target_bw_mbps_for_cfg = preferences.target_bandwidth_mbps;
    let adaptive_threads_for_cfg = preferences.adaptive_threads;
    let adaptive_max_threads_for_cfg = preferences.adaptive_max_threads;
    let proxy_for_cfg = preferences.proxy.clone();
    let ytdlp_for_cfg = preferences.ytdlp_path.clone();
    let ffmpeg_for_cfg = preferences.ffmpeg_path.clone();
    let use_server_time_for_cfg = preferences.use_server_time;
    let data_dir_for_cfg = app_data_dir.clone();
    let max_conc = preferences.max_concurrent_tasks.max(1);
    let storage_for_mgr = storage.clone();

    std::thread::Builder::new()
        .name("neojet-tokio-engine".into())
        .spawn(move || {
            let rt = match tokio::runtime::Builder::new_multi_thread()
                .worker_threads(4)
                .enable_all()
                .build()
            {
                Ok(rt) => rt,
                Err(e) => {
                    let _ = ready_tx.send(Err(anyhow!("构建 Tokio 运行时失败: {e}")));
                    return;
                }
            };

            rt.block_on(async move {
                if let Err(e) =
                    spawn_ipc_server(DEFAULT_IPC_PORT, ipc_tx, ipc_metrics_for_srv).await
                {
                    tracing::warn!(
                        "绑定本地 IPC 端口 127.0.0.1:{DEFAULT_IPC_PORT} 失败（浏览器自动接管将暂不可用）: {e}"
                    );
                }

                let cfg = ManagerConfig {
                    max_concurrent_tasks: max_conc,
                    global_speed_limit_bps: speed_limit_for_cfg,
                    default_save_dir: Some(dl_dir_for_cfg),
                    bt_session_dir: Some(bt_session_dir),
                    disable_bt_dht: false,
                    bt_extra_trackers: bt_extra_trackers_for_cfg,
                    ed2k_config: Some(ed2k_config_for_cfg),
                    proxy: proxy_for_cfg,
                    ytdlp_path: ytdlp_for_cfg,
                    ffmpeg_path: ffmpeg_for_cfg,
                    app_data_dir: Some(data_dir_for_cfg),
                    use_server_time: use_server_time_for_cfg,
                    disk_cache_mb: disk_cache_mb_for_cfg,
                    auto_p2sp_accelerate: auto_p2sp_for_cfg,
                    target_bandwidth_mbps: target_bw_mbps_for_cfg,
                    p2sp_trigger_delay: std::time::Duration::from_secs(6),
                    adaptive_threads: adaptive_threads_for_cfg,
                    adaptive_max_threads: adaptive_max_threads_for_cfg,
                    adaptive_eval_interval: std::time::Duration::from_millis(2500),
                };

                match DownloadManager::spawn(storage_for_mgr, cfg) {
                    Ok((handle, event_rx)) => {
                        let _ = ready_tx.send(Ok((handle, event_rx)));
                        std::future::pending::<()>().await;
                    }
                    Err(e) => {
                        let _ = ready_tx.send(Err(anyhow!("启动 DownloadManager 失败: {e}")));
                    }
                }
            });
        })
        .context("无法创建后台下载引擎线程")?;

    let (handle, event_rx) = ready_rx
        .recv()
        .map_err(|_| anyhow!("后台下载引擎线程意外退出"))??;

    Ok(BootstrappedEngine {
        handle,
        storage,
        app_data_dir,
        preferences,
        event_rx,
        ipc_rx,
        ipc_metrics,
        categories,
        initial_tasks,
    })
}
