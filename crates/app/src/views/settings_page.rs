use crate::store::{AppStore, SettingsSection};
use crate::window_mgr;
use chrono::{Local, TimeZone};
use gpui_kit::assets::IconName;
use gpui_kit::component::{
    ActiveTheme as _, Disableable as _, Icon, Sizable as _, Theme, ThemeMode,
    button::{Button, ButtonVariants as _},
    h_flex,
    input::{Input, InputState, Textarea, TextareaState},
    scroll::ScrollableElement as _,
    switch::Switch,
    v_flex,
};
use gpui_kit::prelude::FluentBuilder as _;
use gpui_kit::*;
use neojet_core::{
    AppPreferences, AppThemeMode, BtTrackerSubscription, CloseWindowAction, CustomProxyScheme,
    MAX_ADAPTIVE_MAX_THREADS, MAX_DISK_CACHE_MB, MAX_TARGET_BANDWIDTH_MBPS,
    MIN_ADAPTIVE_MAX_THREADS, MIN_DISK_CACHE_MB, PostCompleteAction, ProxyMode, ProxySettings,
    YtDlpEnvStatus, default_ed2k_nodes_dat_urls_text, default_ed2k_server_met_urls_text,
    default_ed2k_servers_text, normalize_multiline_entries, parse_browser_blacklist_multiline,
    parse_custom_trackers_multiline, parse_ed2k_servers_multiline, parse_http_urls_multiline,
    validate_tracker_subscription_url,
};
use std::collections::HashSet;
use std::path::PathBuf;

const NEOJET_VERSION: &str = env!("CARGO_PKG_VERSION");
const NEOJET_GITHUB_URL: &str = "https://github.com/coldblood1980/neojet";

/// 全窗口内嵌式「Neojet 全局设置」页面，集中管理软件全部设置项
pub struct SettingsPage {
    store: Entity<AppStore>,
    loaded_epoch: u64,

    // 表单草稿输入框
    max_conc_input: Entity<InputState>,
    def_threads_input: Entity<InputState>,
    adaptive_max_threads_input: Entity<InputState>,
    def_dir_input: Entity<InputState>,
    speed_limit_kbps_input: Entity<InputState>,
    disk_cache_mb_input: Entity<InputState>,
    target_bw_mbps_input: Entity<InputState>,
    proxy_host_input: Entity<InputState>,
    proxy_port_input: Entity<InputState>,
    proxy_user_input: Entity<InputState>,
    proxy_pwd_input: Entity<InputState>,
    proxy_bypass_input: Entity<InputState>,
    ytdlp_path_input: Entity<InputState>,
    ffmpeg_path_input: Entity<InputState>,
    browser_min_size_input: Entity<InputState>,
    bt_sub_url_input: Entity<InputState>,
    bt_custom_trackers_input: Entity<TextareaState>,
    refreshing_bt_subs: HashSet<String>,
    ed2k_servers_input: Entity<TextareaState>,
    ed2k_server_met_input: Entity<TextareaState>,
    ed2k_nodes_dat_input: Entity<TextareaState>,
    browser_blacklist_input: Entity<TextareaState>,
    syncing_ed2k_sources: bool,

    // 代理表单草稿枚举（点击“保存设置”时校验并应用）
    proxy_mode: ProxyMode,
    proxy_scheme: CustomProxyScheme,

    // 流媒体组件环境探测状态
    ytdlp_env_checked: bool,
    ytdlp_env: YtDlpEnvStatus,
    installing_ytdlp: bool,

    // 页面反馈信息
    feedback_msg: Option<String>,
    error_msg: Option<String>,
}

impl SettingsPage {
    pub fn new(store: Entity<AppStore>, window: &mut Window, cx: &mut Context<Self>) -> Self {
        let current = store.read(cx).preferences.clone();
        let loaded_epoch = store.read(cx).settings_reload_epoch;

        let max_conc_input = cx.new(|cx| {
            InputState::new(window, cx)
                .placeholder("1 ~ 16")
                .default_value(current.max_concurrent_tasks.to_string())
        });
        let def_threads_input = cx.new(|cx| {
            InputState::new(window, cx)
                .placeholder("1 ~ 32")
                .default_value(current.default_threads_per_task.to_string())
        });
        let adaptive_max_threads_input = cx.new(|cx| {
            InputState::new(window, cx)
                .placeholder("4 ~ 32（默认 32）")
                .default_value(current.adaptive_max_threads.to_string())
        });
        let def_dir_input = cx.new(|cx| {
            InputState::new(window, cx)
                .placeholder("默认下载保存目录")
                .default_value(current.default_save_dir.to_string_lossy().into_owned())
        });
        let speed_limit_kbps_input = cx.new(|cx| {
            InputState::new(window, cx)
                .placeholder("留空或填 0 表示不限速")
                .default_value(format_speed_limit_kbps(current.global_speed_limit_bps))
        });
        let disk_cache_mb_input = cx.new(|cx| {
            InputState::new(window, cx)
                .placeholder("4 ~ 512 MB（默认 32）")
                .default_value(current.disk_cache_mb.to_string())
        });
        let target_bw_mbps_input = cx.new(|cx| {
            InputState::new(window, cx)
                .placeholder("0 或留空表示自动学习本机峰值带宽")
                .default_value(if current.target_bandwidth_mbps == 0 {
                    String::new()
                } else {
                    current.target_bandwidth_mbps.to_string()
                })
        });

        let proxy_host_input = cx.new(|cx| {
            InputState::new(window, cx)
                .placeholder("如 127.0.0.1 或 proxy.example.com")
                .default_value(current.proxy.host.clone())
        });
        let proxy_port_input = cx.new(|cx| {
            InputState::new(window, cx)
                .placeholder("7890")
                .default_value(current.proxy.port.to_string())
        });
        let proxy_user_input = cx.new(|cx| {
            InputState::new(window, cx)
                .placeholder("可选：用户名")
                .default_value(current.proxy.username.clone())
        });
        let proxy_pwd_input = cx.new(|cx| {
            let mut s = InputState::new(window, cx)
                .placeholder("可选：密码")
                .default_value(current.proxy.password.clone());
            s.toggle_masked(window, cx);
            s
        });
        let proxy_bypass_input = cx.new(|cx| {
            InputState::new(window, cx)
                .placeholder("如 localhost, 127.0.0.1, ::1, 192.168.0.0/16")
                .default_value(current.proxy.bypass_list.clone())
        });

        let ytdlp_path_input = cx.new(|cx| {
            InputState::new(window, cx)
                .placeholder("留空自动查找（同目录 / 数据目录/bin / PATH）")
                .default_value(
                    current
                        .ytdlp_path
                        .as_ref()
                        .map(|p| p.to_string_lossy().into_owned())
                        .unwrap_or_default(),
                )
        });
        let ffmpeg_path_input = cx.new(|cx| {
            InputState::new(window, cx)
                .placeholder("可选：留空自动查找（用于 1080p/4K 音视频合并）")
                .default_value(
                    current
                        .ffmpeg_path
                        .as_ref()
                        .map(|p| p.to_string_lossy().into_owned())
                        .unwrap_or_default(),
                )
        });
        let browser_min_size_input = cx.new(|cx| {
            InputState::new(window, cx)
                .placeholder("0 ~ 10240（0 表示接管所有大小）")
                .default_value(current.browser_min_size_mb.to_string())
        });
        let bt_sub_url_input = cx.new(|cx| {
            InputState::new(window, cx)
                .placeholder("输入 http(s):// Tracker 订阅列表地址，例如 https://cf.trackerslist.com/best.txt")
        });
        let bt_custom_trackers_input = cx.new(|cx| {
            TextareaState::new(window, cx)
                .rows(6)
                .placeholder(
                    "每行输入一条 Tracker 地址，例如：\nudp://tracker.opentrackr.org:1337/announce\nhttps://tr.abiir.top:443/announce\n# 井号开头为注释行",
                )
                .default_value(current.bt_custom_trackers.clone())
        });
        let ed2k_servers_input = cx.new(|cx| {
            TextareaState::new(window, cx)
                .rows(5)
                .placeholder(
                    "每行输入一条 eD2k 服务器地址，例如：\ned2k://|server|45.82.80.155|5687|/\n145.239.2.134:4661",
                )
                .default_value(current.ed2k_servers.clone())
        });
        let ed2k_server_met_input = cx.new(|cx| {
            TextareaState::new(window, cx)
                .rows(4)
                .placeholder("每行输入一条 server.met 订阅地址，例如：\nhttp://upd.emule-security.org/server.met")
                .default_value(current.ed2k_server_met_urls.clone())
        });
        let ed2k_nodes_dat_input = cx.new(|cx| {
            TextareaState::new(window, cx)
                .rows(4)
                .placeholder("每行输入一条 nodes.dat Kad 节点源地址，例如：\nhttp://upd.emule-security.org/nodes.dat")
                .default_value(current.ed2k_nodes_dat_urls.clone())
        });
        let browser_blacklist_input = cx.new(|cx| {
            TextareaState::new(window, cx)
                .rows(6)
                .placeholder(
                    "每行输入一条网站规则，命中的下载将交回浏览器原生下载，例如：\nexample.com\n*.internal.local\n192.168.1.*\nfiles.site.com/private/\n# 井号开头为注释行",
                )
                .default_value(current.browser_blacklist.clone())
        });

        let weak_self = cx.weak_entity();
        window
            .observe(&store, cx, move |store_ent, window, cx| {
                let epoch = store_ent.read(cx).settings_reload_epoch;
                if let Some(view) = weak_self.upgrade() {
                    view.update(cx, |this, cx| {
                        if this.loaded_epoch != epoch {
                            this.loaded_epoch = epoch;
                            this.reload_inputs_from_store(window, cx);
                            this.feedback_msg = None;
                            this.error_msg = None;
                            this.probe_ytdlp_env(window, cx);
                        }
                        cx.notify();
                    });
                }
            })
            .detach();

        let mut this = Self {
            store,
            loaded_epoch,
            max_conc_input,
            def_threads_input,
            adaptive_max_threads_input,
            def_dir_input,
            speed_limit_kbps_input,
            disk_cache_mb_input,
            target_bw_mbps_input,
            proxy_host_input,
            proxy_port_input,
            proxy_user_input,
            proxy_pwd_input,
            proxy_bypass_input,
            ytdlp_path_input,
            ffmpeg_path_input,
            browser_min_size_input,
            bt_sub_url_input,
            bt_custom_trackers_input,
            refreshing_bt_subs: HashSet::new(),
            ed2k_servers_input,
            ed2k_server_met_input,
            ed2k_nodes_dat_input,
            browser_blacklist_input,
            syncing_ed2k_sources: false,
            proxy_mode: current.proxy.mode,
            proxy_scheme: current.proxy.scheme,
            ytdlp_env_checked: false,
            ytdlp_env: YtDlpEnvStatus::default(),
            installing_ytdlp: false,
            feedback_msg: None,
            error_msg: None,
        };
        this.probe_ytdlp_env(window, cx);
        this
    }

    fn reload_inputs_from_store(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        let p = self.store.read(cx).preferences.clone();
        self.proxy_mode = p.proxy.mode;
        self.proxy_scheme = p.proxy.scheme;

        self.max_conc_input
            .update(cx, |s, cx| s.set_value(p.max_concurrent_tasks.to_string(), window, cx));
        self.def_threads_input
            .update(cx, |s, cx| s.set_value(p.default_threads_per_task.to_string(), window, cx));
        self.adaptive_max_threads_input
            .update(cx, |s, cx| s.set_value(p.adaptive_max_threads.to_string(), window, cx));
        self.def_dir_input.update(cx, |s, cx| {
            s.set_value(p.default_save_dir.to_string_lossy().into_owned(), window, cx)
        });
        self.speed_limit_kbps_input.update(cx, |s, cx| {
            s.set_value(format_speed_limit_kbps(p.global_speed_limit_bps), window, cx)
        });
        self.disk_cache_mb_input
            .update(cx, |s, cx| s.set_value(p.disk_cache_mb.to_string(), window, cx));
        self.target_bw_mbps_input.update(cx, |s, cx| {
            s.set_value(
                if p.target_bandwidth_mbps == 0 {
                    String::new()
                } else {
                    p.target_bandwidth_mbps.to_string()
                },
                window,
                cx,
            )
        });
        self.proxy_host_input
            .update(cx, |s, cx| s.set_value(p.proxy.host.clone(), window, cx));
        self.proxy_port_input
            .update(cx, |s, cx| s.set_value(p.proxy.port.to_string(), window, cx));
        self.proxy_user_input
            .update(cx, |s, cx| s.set_value(p.proxy.username.clone(), window, cx));
        self.proxy_pwd_input
            .update(cx, |s, cx| s.set_value(p.proxy.password.clone(), window, cx));
        self.proxy_bypass_input
            .update(cx, |s, cx| s.set_value(p.proxy.bypass_list.clone(), window, cx));
        self.ytdlp_path_input.update(cx, |s, cx| {
            s.set_value(
                p.ytdlp_path
                    .as_ref()
                    .map(|path| path.to_string_lossy().into_owned())
                    .unwrap_or_default(),
                window,
                cx,
            )
        });
        self.ffmpeg_path_input.update(cx, |s, cx| {
            s.set_value(
                p.ffmpeg_path
                    .as_ref()
                    .map(|path| path.to_string_lossy().into_owned())
                    .unwrap_or_default(),
                window,
                cx,
            )
        });
        self.browser_min_size_input.update(cx, |s, cx| {
            s.set_value(p.browser_min_size_mb.to_string(), window, cx)
        });
        self.bt_sub_url_input
            .update(cx, |s, cx| s.set_value("", window, cx));
        self.bt_custom_trackers_input
            .update(cx, |s, cx| s.set_value(p.bt_custom_trackers.clone(), window, cx));
        self.ed2k_servers_input
            .update(cx, |s, cx| s.set_value(p.ed2k_servers.clone(), window, cx));
        self.ed2k_server_met_input
            .update(cx, |s, cx| s.set_value(p.ed2k_server_met_urls.clone(), window, cx));
        self.ed2k_nodes_dat_input
            .update(cx, |s, cx| s.set_value(p.ed2k_nodes_dat_urls.clone(), window, cx));
        self.browser_blacklist_input
            .update(cx, |s, cx| s.set_value(p.browser_blacklist.clone(), window, cx));
    }

    fn has_unsaved_form_changes(&self, cx: &App) -> bool {
        let p = &self.store.read(cx).preferences;
        let saved_ytdlp = p
            .ytdlp_path
            .as_ref()
            .map(|x| x.to_string_lossy().into_owned())
            .unwrap_or_default();
        let saved_ffmpeg = p
            .ffmpeg_path
            .as_ref()
            .map(|x| x.to_string_lossy().into_owned())
            .unwrap_or_default();

        self.max_conc_input.read(cx).value().trim() != p.max_concurrent_tasks.to_string()
            || self.def_threads_input.read(cx).value().trim()
                != p.default_threads_per_task.to_string()
            || self.adaptive_max_threads_input.read(cx).value().trim()
                != p.adaptive_max_threads.to_string()
            || self.def_dir_input.read(cx).value().trim()
                != p.default_save_dir.to_string_lossy().as_ref()
            || self.speed_limit_kbps_input.read(cx).value().trim()
                != format_speed_limit_kbps(p.global_speed_limit_bps)
            || self.disk_cache_mb_input.read(cx).value().trim() != p.disk_cache_mb.to_string()
            || self.target_bw_mbps_input.read(cx).value().trim()
                != (if p.target_bandwidth_mbps == 0 {
                    String::new()
                } else {
                    p.target_bandwidth_mbps.to_string()
                })
            || self.proxy_mode != p.proxy.mode
            || self.proxy_scheme != p.proxy.scheme
            || self.proxy_host_input.read(cx).value().trim() != p.proxy.host.trim()
            || self.proxy_port_input.read(cx).value().trim() != p.proxy.port.to_string()
            || self.proxy_user_input.read(cx).value().trim() != p.proxy.username.trim()
            || self.proxy_pwd_input.read(cx).value().as_ref() != p.proxy.password.as_str()
            || self.proxy_bypass_input.read(cx).value().trim() != p.proxy.bypass_list.trim()
            || self.ytdlp_path_input.read(cx).value().trim() != saved_ytdlp.trim()
            || self.ffmpeg_path_input.read(cx).value().trim() != saved_ffmpeg.trim()
            || self.browser_min_size_input.read(cx).value().trim()
                != p.browser_min_size_mb.to_string()
            || self.bt_custom_trackers_input.read(cx).value().trim()
                != p.bt_custom_trackers.trim()
            || self.ed2k_servers_input.read(cx).value().trim() != p.ed2k_servers.trim()
            || self.ed2k_server_met_input.read(cx).value().trim() != p.ed2k_server_met_urls.trim()
            || self.ed2k_nodes_dat_input.read(cx).value().trim() != p.ed2k_nodes_dat_urls.trim()
            || self.browser_blacklist_input.read(cx).value().trim() != p.browser_blacklist.trim()
    }

    fn probe_ytdlp_env(&mut self, window: &Window, cx: &mut Context<Self>) {
        let engine = self.store.read(cx).engine.clone();
        let win_handle = window.window_handle();
        cx.spawn(async move |this: WeakEntity<Self>, cx: &mut AsyncApp| {
            let env_res = engine.check_ytdlp_status().await.unwrap_or_default();
            let _ = this.update(cx, |page, cx| {
                page.ytdlp_env_checked = true;
                page.ytdlp_env = env_res;
                cx.notify();
            });
            let _ = cx.update_window(win_handle, |_, window, _| {
                window.refresh();
            });
        })
        .detach();
    }

    fn install_official_ytdlp(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        if self.installing_ytdlp {
            return;
        }
        self.installing_ytdlp = true;
        self.error_msg = None;
        self.feedback_msg = Some("正在通过全局代理下载官方 yt-dlp.exe，请稍候...".into());
        cx.notify();

        let engine = self.store.read(cx).engine.clone();
        let win_handle = window.window_handle();
        cx.spawn(async move |this: WeakEntity<Self>, cx: &mut AsyncApp| {
            let res = engine.install_ytdlp().await;
            let fresh_env = engine.check_ytdlp_status().await.unwrap_or_default();
            let _ = this.update(cx, |page, cx| {
                page.installing_ytdlp = false;
                page.ytdlp_env_checked = true;
                page.ytdlp_env = fresh_env;
                match res {
                    Ok((path, ver)) => {
                        page.error_msg = None;
                        page.feedback_msg = Some(format!(
                            "yt-dlp 安装成功 (v{ver}) -> {}",
                            path.display()
                        ));
                    }
                    Err(e) => {
                        page.feedback_msg = None;
                        page.error_msg = Some(format!(
                            "下载官方 yt-dlp 失败（可检查网络代理设置或手动指定路径）: {e}"
                        ));
                    }
                }
                cx.notify();
            });
            let _ = cx.update_window(win_handle, |_, window, _| {
                window.refresh();
            });
        })
        .detach();
    }

    fn save_all(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        let current = self.store.read(cx).preferences.clone();
        let fallback_proxy = current.proxy.clone();

        let max_conc_raw = self.max_conc_input.read(cx).value().trim().to_string();
        let max_concurrent_tasks = if max_conc_raw.is_empty() {
            current.max_concurrent_tasks
        } else {
            match max_conc_raw.parse::<usize>() {
                Ok(n) => n.clamp(1, 16),
                Err(_) => {
                    self.error_msg = Some("最大同时下载任务数必须是 1 ~ 16 之间的整数".into());
                    self.feedback_msg = None;
                    self.store.update(cx, |s, cx| {
                        s.active_settings_section = SettingsSection::Download;
                        cx.notify();
                    });
                    cx.notify();
                    return;
                }
            }
        };

        let threads_raw = self.def_threads_input.read(cx).value().trim().to_string();
        let default_threads_per_task = if threads_raw.is_empty() {
            current.default_threads_per_task
        } else {
            match threads_raw.parse::<u8>() {
                Ok(n) => n.clamp(1, 32),
                Err(_) => {
                    self.error_msg = Some("新建任务默认线程数必须是 1 ~ 32 之间的整数".into());
                    self.feedback_msg = None;
                    self.store.update(cx, |s, cx| {
                        s.active_settings_section = SettingsSection::Download;
                        cx.notify();
                    });
                    cx.notify();
                    return;
                }
            }
        };

        let adaptive_max_raw = self
            .adaptive_max_threads_input
            .read(cx)
            .value()
            .trim()
            .to_string();
        let adaptive_max_threads = if adaptive_max_raw.is_empty() {
            current.adaptive_max_threads
        } else {
            match adaptive_max_raw.parse::<u8>() {
                Ok(n) if (MIN_ADAPTIVE_MAX_THREADS..=MAX_ADAPTIVE_MAX_THREADS).contains(&n) => n,
                _ => {
                    self.error_msg = Some(format!(
                        "动态扩容最大线程上限必须是 {MIN_ADAPTIVE_MAX_THREADS} ~ {MAX_ADAPTIVE_MAX_THREADS} 之间的整数"
                    ));
                    self.feedback_msg = None;
                    self.store.update(cx, |s, cx| {
                        s.active_settings_section = SettingsSection::Download;
                        cx.notify();
                    });
                    cx.notify();
                    return;
                }
            }
        };

        let dir_str = self.def_dir_input.read(cx).value().trim().to_string();
        let default_save_dir = if dir_str.is_empty() {
            AppPreferences::default().default_save_dir
        } else {
            PathBuf::from(dir_str)
        };

        let speed_raw = self
            .speed_limit_kbps_input
            .read(cx)
            .value()
            .trim()
            .to_string();
        let global_speed_limit_bps = if speed_raw.is_empty() || speed_raw == "0" {
            None
        } else {
            match speed_raw.parse::<u64>().ok().and_then(|kb| kb.checked_mul(1024)) {
                Some(0) => None,
                Some(bps) => Some(bps),
                None => {
                    self.error_msg =
                        Some("全局速度上限必须是有效的非负整数 (单位 KB/s)".into());
                    self.feedback_msg = None;
                    self.store.update(cx, |s, cx| {
                        s.active_settings_section = SettingsSection::Download;
                        cx.notify();
                    });
                    cx.notify();
                    return;
                }
            }
        };

        let cache_raw = self.disk_cache_mb_input.read(cx).value().trim().to_string();
        let disk_cache_mb = if cache_raw.is_empty() {
            current.disk_cache_mb
        } else {
            match cache_raw.parse::<u32>() {
                Ok(n) if (MIN_DISK_CACHE_MB..=MAX_DISK_CACHE_MB).contains(&n) => n,
                _ => {
                    self.error_msg = Some(format!(
                        "磁盘写缓存（内存缓冲区）必须是 {MIN_DISK_CACHE_MB} ~ {MAX_DISK_CACHE_MB} 之间的整数 (MB)"
                    ));
                    self.feedback_msg = None;
                    self.store.update(cx, |s, cx| {
                        s.active_settings_section = SettingsSection::Download;
                        cx.notify();
                    });
                    cx.notify();
                    return;
                }
            }
        };

        let bw_raw = self.target_bw_mbps_input.read(cx).value().trim().to_string();
        let target_bandwidth_mbps = if bw_raw.is_empty() || bw_raw == "0" {
            0
        } else {
            match bw_raw.parse::<u32>() {
                Ok(n) if n <= MAX_TARGET_BANDWIDTH_MBPS => n,
                _ => {
                    self.error_msg = Some(format!(
                        "目标宽带带宽必须是 0 ~ {MAX_TARGET_BANDWIDTH_MBPS} 之间的整数 (Mbps，0 表示自动学习)"
                    ));
                    self.feedback_msg = None;
                    self.store.update(cx, |s, cx| {
                        s.active_settings_section = SettingsSection::Download;
                        cx.notify();
                    });
                    cx.notify();
                    return;
                }
            }
        };

        let mode = self.proxy_mode;
        let raw_scheme = self.proxy_scheme;
        let raw_host = self.proxy_host_input.read(cx).value().to_string();
        let raw_port = self.proxy_port_input.read(cx).value().to_string();
        let username = self.proxy_user_input.read(cx).value().trim().to_string();
        let password = self.proxy_pwd_input.read(cx).value().to_string();
        let bypass_list = self.proxy_bypass_input.read(cx).value().trim().to_string();

        let proxy = match mode {
            ProxyMode::Custom => {
                match ProxySettings::parse_custom_endpoint(raw_scheme, &raw_host, &raw_port) {
                    Ok((scheme, host, port)) => ProxySettings {
                        mode,
                        scheme,
                        host,
                        port,
                        username,
                        password,
                        bypass_list,
                    },
                    Err(msg) => {
                        self.error_msg = Some(msg);
                        self.feedback_msg = None;
                        self.store.update(cx, |s, cx| {
                            s.active_settings_section = SettingsSection::Proxy;
                            cx.notify();
                        });
                        cx.notify();
                        return;
                    }
                }
            }
            ProxyMode::NoProxy | ProxyMode::System => {
                let (scheme, host, port) =
                    ProxySettings::parse_custom_endpoint(raw_scheme, &raw_host, &raw_port)
                        .unwrap_or_else(|_| {
                            (
                                fallback_proxy.scheme,
                                fallback_proxy.host.clone(),
                                fallback_proxy.port,
                            )
                        });
                ProxySettings {
                    mode,
                    scheme,
                    host,
                    port,
                    username,
                    password,
                    bypass_list,
                }
            }
        };

        let ytdlp_str = self.ytdlp_path_input.read(cx).value().trim().to_string();
        let ytdlp_path = (!ytdlp_str.is_empty()).then(|| PathBuf::from(ytdlp_str));
        let ffmpeg_str = self.ffmpeg_path_input.read(cx).value().trim().to_string();
        let ffmpeg_path = (!ffmpeg_str.is_empty()).then(|| PathBuf::from(ffmpeg_str));

        let min_mb_raw = self
            .browser_min_size_input
            .read(cx)
            .value()
            .trim()
            .to_string();
        let browser_min_size_mb = if min_mb_raw.is_empty() || min_mb_raw == "0" {
            0
        } else {
            match min_mb_raw.parse::<u32>() {
                Ok(n) => n.min(10240),
                Err(_) => {
                    self.error_msg = Some("最小接管文件体积必须是 0 ~ 10240 之间的整数 (MB)".into());
                    self.feedback_msg = None;
                    self.store.update(cx, |s, cx| {
                        s.active_settings_section = SettingsSection::Browser;
                        cx.notify();
                    });
                    cx.notify();
                    return;
                }
            }
        };

        let custom_trackers_raw = self.bt_custom_trackers_input.read(cx).value().to_string();
        let bt_custom_trackers = match parse_custom_trackers_multiline(&custom_trackers_raw) {
            Ok(list) => list.join("\n"),
            Err(msg) => {
                self.error_msg = Some(msg);
                self.feedback_msg = None;
                self.store.update(cx, |s, cx| {
                    s.active_settings_section = SettingsSection::BitTorrent;
                    cx.notify();
                });
                cx.notify();
                return;
            }
        };

        let ed2k_servers_raw = self.ed2k_servers_input.read(cx).value().to_string();
        if let Err(msg) = parse_ed2k_servers_multiline(&ed2k_servers_raw) {
            self.error_msg = Some(msg);
            self.feedback_msg = None;
            self.store.update(cx, |s, cx| {
                s.active_settings_section = SettingsSection::Ed2k;
                cx.notify();
            });
            cx.notify();
            return;
        }
        let ed2k_servers = normalize_multiline_entries(&ed2k_servers_raw);

        let ed2k_met_raw = self.ed2k_server_met_input.read(cx).value().to_string();
        let ed2k_server_met_urls = match parse_http_urls_multiline(&ed2k_met_raw, "server.met 源") {
            Ok(list) => list.join("\n"),
            Err(msg) => {
                self.error_msg = Some(msg);
                self.feedback_msg = None;
                self.store.update(cx, |s, cx| {
                    s.active_settings_section = SettingsSection::Ed2k;
                    cx.notify();
                });
                cx.notify();
                return;
            }
        };

        let ed2k_nodes_raw = self.ed2k_nodes_dat_input.read(cx).value().to_string();
        let ed2k_nodes_dat_urls = match parse_http_urls_multiline(&ed2k_nodes_raw, "nodes.dat 源") {
            Ok(list) => list.join("\n"),
            Err(msg) => {
                self.error_msg = Some(msg);
                self.feedback_msg = None;
                self.store.update(cx, |s, cx| {
                    s.active_settings_section = SettingsSection::Ed2k;
                    cx.notify();
                });
                cx.notify();
                return;
            }
        };

        let browser_bl_raw = self.browser_blacklist_input.read(cx).value().to_string();
        let browser_blacklist = match parse_browser_blacklist_multiline(&browser_bl_raw) {
            Ok(list) => list.join("\n"),
            Err(msg) => {
                self.error_msg = Some(msg);
                self.feedback_msg = None;
                self.store.update(cx, |s, cx| {
                    s.active_settings_section = SettingsSection::Browser;
                    cx.notify();
                });
                cx.notify();
                return;
            }
        };

        let new_prefs = AppPreferences {
            max_concurrent_tasks,
            default_threads_per_task,
            default_save_dir,
            post_complete_action: current.post_complete_action,
            proxy,
            ytdlp_path,
            ffmpeg_path,
            theme_mode: current.theme_mode,
            clipboard_monitoring: current.clipboard_monitoring,
            show_dropzone: current.show_dropzone,
            global_speed_limit_bps,
            disk_cache_mb,
            auto_p2sp_accelerate: current.auto_p2sp_accelerate,
            target_bandwidth_mbps,
            adaptive_threads: current.adaptive_threads,
            adaptive_max_threads,
            browser_intercept_enabled: current.browser_intercept_enabled,
            browser_silent_download: current.browser_silent_download,
            browser_min_size_mb,
            use_server_time: current.use_server_time,
            close_remember_choice: current.close_remember_choice,
            close_window_action: current.close_window_action,
            associate_torrent_files: current.associate_torrent_files,
            bt_tracker_subscriptions: current.bt_tracker_subscriptions,
            bt_custom_trackers,
            ed2k_servers,
            ed2k_server_met_urls,
            ed2k_nodes_dat_urls,
            ed2k_cached_met_servers: current.ed2k_cached_met_servers,
            ed2k_cached_kad_nodes: current.ed2k_cached_kad_nodes,
            ed2k_last_sync_at: current.ed2k_last_sync_at,
            browser_blacklist,
        };

        self.store.update(cx, |s, cx| {
            s.update_preferences(new_prefs);
            cx.notify();
        });
        self.reload_inputs_from_store(window, cx);
        self.error_msg = None;
        self.feedback_msg = Some("✓ 全局设置已保存并生效".into());
        self.probe_ytdlp_env(window, cx);
        cx.notify();
    }

    fn reset_defaults(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        if self.store.read(cx).preferences.associate_torrent_files {
            let _ = neojet_platform::sync_torrent_file_association(false);
        }
        let defaults = AppPreferences::default();
        Theme::change(ThemeMode::Light, Some(window), cx);
        window_mgr::set_dropzone_visible(self.store.clone(), defaults.show_dropzone, cx);
        self.store.update(cx, |s, cx| {
            s.update_preferences(defaults);
            cx.notify();
        });
        self.reload_inputs_from_store(window, cx);
        self.error_msg = None;
        self.feedback_msg = Some("已恢复全部默认设置".into());
        self.probe_ytdlp_env(window, cx);
        cx.notify();
    }

    fn render_top_bar(&self, cx: &mut Context<Self>) -> impl IntoElement {
        let border = cx.theme().border;
        let bg = cx.theme().background;
        let muted = cx.theme().muted_foreground;
        let success = cx.theme().success;
        let warning = cx.theme().warning;
        let danger = cx.theme().danger;

        let store_back = self.store.clone();
        let dirty = self.has_unsaved_form_changes(cx);

        let status_el = if let Some(err) = &self.error_msg {
            Some(div().text_xs().text_color(danger).child(err.clone()))
        } else if dirty {
            Some(
                div()
                    .text_xs()
                    .text_color(warning)
                    .child("● 有未保存的输入更改"),
            )
        } else {
            self.feedback_msg
                .as_ref()
                .map(|msg| div().text_xs().text_color(success).child(msg.clone()))
        };

        h_flex()
            .w_full()
            .h(px(46.))
            .px_3()
            .justify_between()
            .items_center()
            .bg(bg)
            .border_b_1()
            .border_color(border)
            .child(
                h_flex()
                    .gap_2()
                    .items_center()
                    .child(
                        Button::new("settings-back-btn")
                            .outline()
                            .small()
                            .icon(Icon::new(IconName::ArrowLeft))
                            .label("返回下载列表")
                            .on_click(move |_, _, cx| {
                                store_back.update(cx, |s, cx| {
                                    s.close_settings_page();
                                    cx.notify();
                                });
                            }),
                    )
                    .child(div().w(px(1.)).h(px(20.)).bg(border))
                    .child(
                        div()
                            .text_sm()
                            .font_weight(FontWeight::SEMIBOLD)
                            .child("Neojet 全局设置"),
                    )
                    .child(
                        div()
                            .text_xs()
                            .text_color(muted)
                            .child("所有参数与开关统一在此管理"),
                    ),
            )
            .child(
                h_flex()
                    .gap_2()
                    .items_center()
                    .when_some(status_el, |this, el| this.child(el))
                    .child(
                        Button::new("settings-reset-btn")
                            .ghost()
                            .small()
                            .icon(Icon::new(IconName::RotateCcw))
                            .label("恢复默认")
                            .on_click(cx.listener(|this, _, window, cx| {
                                this.reset_defaults(window, cx);
                            })),
                    )
                    .child(
                        Button::new("settings-save-btn")
                            .primary()
                            .small()
                            .icon(Icon::new(IconName::Check))
                            .label("保存设置")
                            .on_click(cx.listener(|this, _, window, cx| {
                                this.save_all(window, cx);
                            })),
                    ),
            )
    }

    fn render_nav_rail(&self, cx: &App) -> impl IntoElement {
        let active_sec = self.store.read(cx).active_settings_section;
        let sidebar_bg = cx.theme().sidebar;
        let border = cx.theme().border;
        let muted = cx.theme().muted_foreground;

        let items = [
            (
                SettingsSection::General,
                "settings-nav-general",
                "常规与外观",
                IconName::SlidersHorizontal,
            ),
            (
                SettingsSection::Download,
                "settings-nav-download",
                "下载与限速",
                IconName::Gauge,
            ),
            (
                SettingsSection::BitTorrent,
                "settings-nav-bt",
                "BT 下载设置",
                IconName::Magnet,
            ),
            (
                SettingsSection::Ed2k,
                "settings-nav-ed2k",
                "eD2k 电驴设置",
                IconName::Share2,
            ),
            (
                SettingsSection::Proxy,
                "settings-nav-proxy",
                "网络代理",
                IconName::Globe,
            ),
            (
                SettingsSection::Streaming,
                "settings-nav-streaming",
                "流媒体组件",
                IconName::Video,
            ),
            (
                SettingsSection::Browser,
                "settings-nav-browser",
                "浏览器接管",
                IconName::Network,
            ),
            (
                SettingsSection::About,
                "settings-nav-about",
                "关于",
                IconName::Info,
            ),
        ];

        let mut rail = v_flex()
            .w(px(210.))
            .h_full()
            .p_2()
            .gap_1()
            .bg(sidebar_bg)
            .border_r_1()
            .border_color(border)
            .child(
                div()
                    .px_2()
                    .py_1()
                    .text_xs()
                    .font_weight(FontWeight::SEMIBOLD)
                    .text_color(muted)
                    .child("设置分类"),
            );

        for (sec, id, label, icon_name) in items {
            let is_selected = active_sec == sec;
            let active_bg = cx.theme().list_active;
            let hover_bg = cx.theme().list_hover;
            let fg = if is_selected {
                cx.theme().primary
            } else {
                cx.theme().sidebar_foreground
            };
            let store_nav = self.store.clone();

            rail = rail.child(
                h_flex()
                    .id(id)
                    .w_full()
                    .px(px(10.))
                    .py(px(8.))
                    .gap_2()
                    .rounded(px(6.))
                    .items_center()
                    .cursor_pointer()
                    .when(is_selected, |this| {
                        this.bg(active_bg).font_weight(FontWeight::MEDIUM)
                    })
                    .when(!is_selected, |this| this.hover(|s| s.bg(hover_bg)))
                    .on_click(move |_, _, cx| {
                        store_nav.update(cx, |s, cx| {
                            s.active_settings_section = sec;
                            cx.notify();
                        });
                    })
                    .child(Icon::new(icon_name).text_color(fg))
                    .child(div().text_sm().text_color(fg).child(label)),
            );
        }

        rail
    }

    fn render_general_section(&self, cx: &mut Context<Self>) -> Div {
        let prefs = self.store.read(cx).preferences.clone();
        let border = cx.theme().border;
        let muted = cx.theme().muted_foreground;
        let card_bg = cx.theme().secondary.opacity(0.28);

        let store_theme_light = self.store.clone();
        let store_theme_dark = self.store.clone();
        let store_dz = self.store.clone();
        let store_clip = self.store.clone();

        let appearance_card = section_card(
            "界面外观",
            "主题与悬浮窗状态变更后立即生效并自动持久化",
            border,
            card_bg,
            muted,
        )
        .child(setting_control_row(
            "界面主题",
            "切换经典亮色或现代暗黑视觉风格",
            muted,
            h_flex()
                .gap_2()
                .child({
                    let is_light = prefs.theme_mode == AppThemeMode::Light;
                    let b = Button::new("theme-mode-light")
                        .small()
                        .icon(Icon::new(IconName::Sun))
                        .label(AppThemeMode::Light.label())
                        .on_click(move |_, window, cx| {
                            Theme::change(ThemeMode::Light, Some(window), cx);
                            store_theme_light.update(cx, |s, cx| {
                                s.preferences.theme_mode = AppThemeMode::Light;
                                let _ = s.storage.save_preferences(&s.preferences);
                                cx.notify();
                            });
                        });
                    if is_light { b.primary() } else { b.outline() }
                })
                .child({
                    let is_dark = prefs.theme_mode == AppThemeMode::Dark;
                    let b = Button::new("theme-mode-dark")
                        .small()
                        .icon(Icon::new(IconName::Moon))
                        .label(AppThemeMode::Dark.label())
                        .on_click(move |_, window, cx| {
                            Theme::change(ThemeMode::Dark, Some(window), cx);
                            store_theme_dark.update(cx, |s, cx| {
                                s.preferences.theme_mode = AppThemeMode::Dark;
                                let _ = s.storage.save_preferences(&s.preferences);
                                cx.notify();
                            });
                        });
                    if is_dark { b.primary() } else { b.outline() }
                }),
        ))
        .child(div().w_full().h(px(1.)).bg(border))
        .child(setting_control_row(
            "显示桌面置顶悬浮窗",
            "空闲时显示软件图标，下载时展开实时速度波形，支持拖拽链接添加任务",
            muted,
            Switch::new("sw-show-dropzone")
                .checked(prefs.show_dropzone)
                .on_click(move |checked, _, cx| {
                    window_mgr::set_dropzone_visible(store_dz.clone(), *checked, cx);
                }),
        ));

        let mut post_action_row = h_flex().gap_2().flex_wrap().w_full();
        for (idx, action) in [
            PostCompleteAction::None,
            PostCompleteAction::OpenDownloadFolder,
            PostCompleteAction::ExitApp,
            PostCompleteAction::LockWorkstation,
        ]
        .into_iter()
        .enumerate()
        {
            let store_act = self.store.clone();
            let is_active = prefs.post_complete_action == action;
            let btn = Button::new(("post-action-btn", idx))
                .small()
                .label(action.label())
                .on_click(move |_, _, cx| {
                    store_act.update(cx, |s, cx| {
                        s.preferences.post_complete_action = action;
                        let _ = s.storage.save_preferences(&s.preferences);
                        cx.notify();
                    });
                });
            post_action_row = post_action_row.child(if is_active {
                btn.primary()
            } else {
                btn.outline()
            });
        }

        let store_close_rem = self.store.clone();
        let store_close_min = self.store.clone();
        let store_close_quit = self.store.clone();

        let close_behavior_card = section_card(
            "主窗体关闭行为",
            "控制点击主窗口右上角关闭按钮时的提示与默认行为，切换后立即生效",
            border,
            card_bg,
            muted,
        )
        .child(setting_control_row(
            "记住我的选择，不再询问",
            "开启后点击主窗体关闭按钮将直接执行下方所选动作，不再弹出确认对话框",
            muted,
            Switch::new("sw-close-remember-choice")
                .checked(prefs.close_remember_choice)
                .on_click(move |checked, _, cx| {
                    let val = *checked;
                    store_close_rem.update(cx, |s, cx| {
                        s.preferences.close_remember_choice = val;
                        let _ = s.storage.save_preferences(&s.preferences);
                        cx.notify();
                    });
                }),
        ))
        .child(div().w_full().h(px(1.)).bg(border))
        .child(setting_control_row(
            "关闭按钮执行动作",
            "开启「记住我的选择，不再询问」时点击关闭按钮直接执行的动作",
            muted,
            h_flex()
                .gap_2()
                .child({
                    let is_min = prefs.close_window_action == CloseWindowAction::MinimizeToTray;
                    let b = Button::new("settings-close-act-min")
                        .small()
                        .icon(Icon::new(IconName::WindowMinimize))
                        .label(CloseWindowAction::MinimizeToTray.label())
                        .on_click(move |_, _, cx| {
                            store_close_min.update(cx, |s, cx| {
                                s.preferences.close_window_action =
                                    CloseWindowAction::MinimizeToTray;
                                let _ = s.storage.save_preferences(&s.preferences);
                                cx.notify();
                            });
                        });
                    if is_min { b.primary() } else { b.outline() }
                })
                .child({
                    let is_quit = prefs.close_window_action == CloseWindowAction::ExitApp;
                    let b = Button::new("settings-close-act-quit")
                        .small()
                        .icon(Icon::new(IconName::Power))
                        .label(CloseWindowAction::ExitApp.label())
                        .on_click(move |_, _, cx| {
                            store_close_quit.update(cx, |s, cx| {
                                s.preferences.close_window_action = CloseWindowAction::ExitApp;
                                let _ = s.storage.save_preferences(&s.preferences);
                                cx.notify();
                            });
                        });
                    if is_quit { b.primary() } else { b.outline() }
                }),
        ));

        let automation_card = section_card(
            "剪贴板与挂机自动化",
            "控制剪贴板自动捕获以及全部下载任务结束后的系统行为",
            border,
            card_bg,
            muted,
        )
        .child(setting_control_row(
            "自动监听剪贴板下载链接",
            "复制 HTTP / FTP 文件链接、Magnet 磁力链接或 eD2k 电驴链接时自动弹出新建任务窗口",
            muted,
            Switch::new("sw-clipboard-monitor")
                .checked(prefs.clipboard_monitoring)
                .on_click(move |checked, _, cx| {
                    let val = *checked;
                    store_clip.update(cx, |s, cx| {
                        s.platform.set_clipboard_enabled(val);
                        s.preferences.clipboard_monitoring = val;
                        let _ = s.storage.save_preferences(&s.preferences);
                        cx.notify();
                    });
                }),
        ))
        .child(div().w_full().h(px(1.)).bg(border))
        .child(
            v_flex()
                .gap_2()
                .w_full()
                .child(
                    div()
                        .text_sm()
                        .font_weight(FontWeight::MEDIUM)
                        .child("全部任务下载完成后自动执行"),
                )
                .child(post_action_row),
        );

        v_flex()
            .w_full()
            .max_w(px(720.))
            .gap_4()
            .child(page_header(
                "常规与外观",
                "管理界面主题、悬浮窗、主窗体关闭行为、剪贴板监听与挂机动作",
                muted,
            ))
            .child(appearance_card)
            .child(close_behavior_card)
            .child(automation_card)
    }

    fn render_download_section(&self, cx: &mut Context<Self>) -> Div {
        let border = cx.theme().border;
        let muted = cx.theme().muted_foreground;
        let card_bg = cx.theme().secondary.opacity(0.28);

        let dir_for_picker = self.def_dir_input.clone();
        let current_speed_txt = self.speed_limit_kbps_input.read(cx).value().trim().to_string();
        let current_cache_txt = self.disk_cache_mb_input.read(cx).value().trim().to_string();
        let current_bw_txt = self.target_bw_mbps_input.read(cx).value().trim().to_string();
        let use_server_time = self.store.read(cx).preferences.use_server_time;
        let auto_p2sp = self.store.read(cx).preferences.auto_p2sp_accelerate;
        let adaptive_threads = self.store.read(cx).preferences.adaptive_threads;
        let store_srv_time = self.store.clone();
        let store_p2sp = self.store.clone();
        let store_adaptive = self.store.clone();

        let storage_card = section_card(
            "存储与并发调度",
            "目录与并发参数修改后点击右上角「保存设置」生效；开关项切换后立即生效",
            border,
            card_bg,
            muted,
        )
        .child(
            v_flex()
                .gap_1()
                .w_full()
                .child(div().text_xs().text_color(muted).child("默认下载保存目录"))
                .child(
                    h_flex()
                        .gap_2()
                        .w_full()
                        .child(div().flex_1().child(Input::new(&self.def_dir_input)))
                        .child(
                            Button::new("pick-default-save-dir")
                                .outline()
                                .small()
                                .icon(Icon::new(IconName::Folder))
                                .label("浏览...")
                                .on_click(move |_, window, cx| {
                                    let rx = cx.prompt_for_paths(PathPromptOptions {
                                        files: false,
                                        directories: true,
                                        multiple: false,
                                        prompt: Some("选择默认下载保存目录".into()),
                                    });
                                    let dir_entity = dir_for_picker.clone();
                                    window
                                        .spawn(cx, async move |cx| {
                                            if let Ok(Ok(Some(paths))) = rx.await {
                                                if let Some(p) = paths.first() {
                                                    let path_str =
                                                        p.to_string_lossy().into_owned();
                                                    let _ = cx.update(|window, cx| {
                                                        dir_entity.update(cx, |st, cx| {
                                                            st.set_value(path_str, window, cx);
                                                        });
                                                        window.refresh();
                                                    });
                                                }
                                            }
                                        })
                                        .detach();
                                }),
                        ),
                ),
        )
        .child(
            h_flex()
                .gap_3()
                .w_full()
                .child(div().flex_1().child(field_row(
                    "最大同时下载任务数 (1-16)",
                    Input::new(&self.max_conc_input),
                    muted,
                )))
                .child(div().flex_1().child(field_row(
                    "固定模式默认线程数 (1-32)",
                    Input::new(&self.def_threads_input),
                    muted,
                ))),
        )
        .child(div().w_full().h(px(1.)).bg(border))
        .child(setting_control_row(
            "根据文件大小与带宽动态调整任务线程数",
            "小文件单线程低开销启动；大文件按档位与实时带宽自动扩容，边际收益见顶自动锁定，遇到 HTTP 429/503 或 FTP 421 自动收缩；切换后立即生效",
            muted,
            Switch::new("sw-adaptive-threads")
                .checked(adaptive_threads)
                .on_click(move |checked, _, cx| {
                    let val = *checked;
                    store_adaptive.update(cx, |s, cx| {
                        s.preferences.adaptive_threads = val;
                        let _ = s.storage.save_preferences(&s.preferences);
                        let _ = s.engine.send(neojet_core::UiCommand::UpdateAdaptiveThreadConfig {
                            enabled: val,
                            max_threads: s.preferences.adaptive_max_threads,
                        });
                        cx.notify();
                    });
                }),
        ))
        .child(field_row(
            "动态扩容最大线程上限 (4-32，保存后生效)",
            Input::new(&self.adaptive_max_threads_input),
            muted,
        ))
        .child(div().w_full().h(px(1.)).bg(border))
        .child(setting_control_row(
            "创建文件时使用服务器时间",
            "开启后若服务器返回文件时间（HTTP Last-Modified / FTP MDTM / yt-dlp），将自动同步为本地文件的创建时间与修改时间",
            muted,
            Switch::new("sw-use-server-time")
                .checked(use_server_time)
                .on_click(move |checked, _, cx| {
                    let val = *checked;
                    store_srv_time.update(cx, |s, cx| {
                        s.preferences.use_server_time = val;
                        let _ = s.storage.save_preferences(&s.preferences);
                        let _ = s
                            .engine
                            .send(neojet_core::UiCommand::UpdateUseServerTime(val));
                        cx.notify();
                    });
                }),
        ));

        let presets = [
            ("无限制", ""),
            ("10 MB/s", "10240"),
            ("5 MB/s", "5120"),
            ("2 MB/s", "2048"),
            ("512 KB/s", "512"),
        ];
        let mut preset_row = h_flex().gap_2().flex_wrap().w_full();
        for (idx, (label, kbps_val)) in presets.into_iter().enumerate() {
            let input_ref = self.speed_limit_kbps_input.clone();
            let is_active = (kbps_val.is_empty()
                && (current_speed_txt.is_empty() || current_speed_txt == "0"))
                || (!kbps_val.is_empty() && current_speed_txt == kbps_val);
            let target = kbps_val.to_string();
            let btn = Button::new(("speed-preset-btn", idx))
                .small()
                .label(label)
                .on_click(cx.listener(move |this, _, window, cx| {
                    input_ref.update(cx, |st, cx| {
                        st.set_value(target.clone(), window, cx);
                    });
                    this.error_msg = None;
                    this.feedback_msg = None;
                    cx.notify();
                }));
            preset_row = preset_row.child(if is_active {
                btn.primary()
            } else {
                btn.outline()
            });
        }

        let speed_card = section_card(
            "全局下载速度限制",
            "控制所有活跃任务共享的总下载带宽上限；预设按钮填入输入框后点击「保存设置」生效",
            border,
            card_bg,
            muted,
        )
        .child(
            v_flex()
                .gap_2()
                .w_full()
                .child(div().text_xs().text_color(muted).child("常用档位"))
                .child(preset_row),
        )
        .child(field_row(
            "自定义速度上限 (KB/s，留空或填 0 表示无限制)",
            Input::new(&self.speed_limit_kbps_input),
            muted,
        ));

        let cache_presets = [
            ("16 MB", "16"),
            ("32 MB（推荐）", "32"),
            ("64 MB", "64"),
            ("128 MB", "128"),
            ("256 MB", "256"),
        ];
        let mut cache_preset_row = h_flex().gap_2().flex_wrap().w_full();
        for (idx, (label, mb_val)) in cache_presets.into_iter().enumerate() {
            let input_ref = self.disk_cache_mb_input.clone();
            let is_active = current_cache_txt == mb_val;
            let target = mb_val.to_string();
            let btn = Button::new(("cache-preset-btn", idx))
                .small()
                .label(label)
                .on_click(cx.listener(move |this, _, window, cx| {
                    input_ref.update(cx, |st, cx| {
                        st.set_value(target.clone(), window, cx);
                    });
                    this.error_msg = None;
                    this.feedback_msg = None;
                    cx.notify();
                }));
            cache_preset_row = cache_preset_row.child(if is_active {
                btn.primary()
            } else {
                btn.outline()
            });
        }

        let cache_card = section_card(
            "磁盘写缓存（内存缓冲区）",
            "将高速下载收到的碎片数据先聚合在内存中，攒满大块后异步顺序刷盘；BT 校验时也可直接命中内存减少读盘，显著降低速度跳动与硬盘抖动",
            border,
            card_bg,
            muted,
        )
        .child(
            v_flex()
                .gap_2()
                .w_full()
                .child(div().text_xs().text_color(muted).child("推荐档位"))
                .child(cache_preset_row),
        )
        .child(field_row(
            "自定义内存缓冲区大小 (MB，范围 4 ~ 512；保存后对新启动或恢复的任务生效)",
            Input::new(&self.disk_cache_mb_input),
            muted,
        ));

        let bw_presets = [
            ("自动探测（推荐）", ""),
            ("100 Mbps", "100"),
            ("300 Mbps", "300"),
            ("500 Mbps", "500"),
            ("1000 Mbps", "1000"),
        ];
        let mut bw_preset_row = h_flex().gap_2().flex_wrap().w_full();
        for (idx, (label, bw_val)) in bw_presets.into_iter().enumerate() {
            let input_ref = self.target_bw_mbps_input.clone();
            let is_active = (bw_val.is_empty() && (current_bw_txt.is_empty() || current_bw_txt == "0"))
                || (!bw_val.is_empty() && current_bw_txt == bw_val);
            let target = bw_val.to_string();
            let btn = Button::new(("bw-preset-btn", idx))
                .small()
                .label(label)
                .on_click(cx.listener(move |this, _, window, cx| {
                    input_ref.update(cx, |st, cx| {
                        st.set_value(target.clone(), window, cx);
                    });
                    this.error_msg = None;
                    this.feedback_msg = None;
                    cx.notify();
                }));
            bw_preset_row = bw_preset_row.child(if is_active {
                btn.primary()
            } else {
                btn.outline()
            });
        }

        let p2sp_card = section_card(
            "智能多源与同 Hash 跨协议加速 (P2SP)",
            "当任务连续 6 秒未跑满目标带宽的 50% 时，自动探测 Metalink / 伴随 .torrent / 开源镜像 / eD2k 服务器同文件并经严格字节校验后并发加速（BT 自动激活 BEP-0019 WebSeed）",
            border,
            card_bg,
            muted,
        )
        .child(setting_control_row(
            "未跑满带宽时自动搜索同 Hash / 跨协议源加速",
            "所有新接入源均须通过精确总大小 + 4 KB 重叠字节或 SHA-1 强校验，绝不污染原文件；开关切换立即生效",
            muted,
            Switch::new("sw-auto-p2sp-accel")
                .checked(auto_p2sp)
                .on_click(move |checked, _, cx| {
                    let val = *checked;
                    store_p2sp.update(cx, |s, cx| {
                        s.preferences.auto_p2sp_accelerate = val;
                        let _ = s.storage.save_preferences(&s.preferences);
                        let _ = s.engine.send(neojet_core::UiCommand::UpdateAutoP2spConfig {
                            enabled: val,
                            target_bandwidth_mbps: s.preferences.target_bandwidth_mbps,
                        });
                        cx.notify();
                    });
                }),
        ))
        .child(div().w_full().h(px(1.)).bg(border))
        .child(
            v_flex()
                .gap_2()
                .w_full()
                .child(div().text_xs().text_color(muted).child("宽带带宽基准"))
                .child(bw_preset_row),
        )
        .child(field_row(
            "自定义宽带带宽基准 (Mbps，留空或填 0 表示自动学习历史峰值；点击右上角「保存设置」生效)",
            Input::new(&self.target_bw_mbps_input),
            muted,
        ));

        v_flex()
            .w_full()
            .max_w(px(720.))
            .gap_4()
            .child(page_header("下载与限速", "设置默认保存路径、并发任务/线程调度、内存写缓存、智能跨协议加速及全局限速", muted))
            .child(storage_card)
            .child(p2sp_card)
            .child(cache_card)
            .child(speed_card)
    }

    fn refresh_bt_subscription(
        &mut self,
        sub_url: String,
        window: &Window,
        cx: &mut Context<Self>,
    ) {
        if !self.refreshing_bt_subs.insert(sub_url.clone()) {
            return;
        }
        self.error_msg = None;
        self.feedback_msg = Some("正在拉取并解析 Tracker 订阅列表...".into());
        cx.notify();

        let engine = self.store.read(cx).engine.clone();
        let store = self.store.clone();
        let win_handle = window.window_handle();
        let url_key = sub_url.clone();
        cx.spawn(async move |this: WeakEntity<Self>, cx: &mut AsyncApp| {
            let res = engine
                .fetch_tracker_subscription(sub_url.clone())
                .await
                .map_err(|e| e.to_string());
            let count_opt = res.as_ref().ok().map(|v| v.len());
            let err_opt = res.as_ref().err().cloned();

            let _ = store.update(cx, |s, cx| {
                s.apply_tracker_subscription_result(&sub_url, res);
                cx.notify();
            });
            let _ = this.update(cx, |page, cx| {
                page.refreshing_bt_subs.remove(&url_key);
                if let Some(cnt) = count_opt {
                    page.error_msg = None;
                    page.feedback_msg = Some(format!("✓ Tracker 订阅更新成功，解析到 {cnt} 条有效地址"));
                } else if let Some(err) = err_opt {
                    page.feedback_msg = None;
                    page.error_msg = Some(format!("Tracker 订阅更新失败: {err}"));
                }
                cx.notify();
            });
            let _ = cx.update_window(win_handle, |_, window, _| {
                window.refresh();
            });
        })
        .detach();
    }

    fn refresh_all_bt_subscriptions(&mut self, window: &Window, cx: &mut Context<Self>) {
        let urls: Vec<String> = self
            .store
            .read(cx)
            .preferences
            .bt_tracker_subscriptions
            .iter()
            .map(|s| s.url.clone())
            .collect();
        if urls.is_empty() {
            return;
        }
        for url in urls {
            self.refresh_bt_subscription(url, window, cx);
        }
    }

    fn add_bt_tracker_subscription(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        let raw = self.bt_sub_url_input.read(cx).value().to_string();
        let valid_url = match validate_tracker_subscription_url(&raw) {
            Ok(u) => u,
            Err(msg) => {
                self.feedback_msg = None;
                self.error_msg = Some(msg);
                cx.notify();
                return;
            }
        };

        let exists = self
            .store
            .read(cx)
            .preferences
            .bt_tracker_subscriptions
            .iter()
            .any(|s| s.url.eq_ignore_ascii_case(&valid_url));
        if exists {
            self.feedback_msg = None;
            self.error_msg = Some("该 Tracker 订阅地址已存在，无需重复添加".into());
            cx.notify();
            return;
        }

        self.store.update(cx, |s, cx| {
            s.preferences
                .bt_tracker_subscriptions
                .push(BtTrackerSubscription {
                    url: valid_url.clone(),
                    cached_trackers: Vec::new(),
                    last_updated_at: None,
                    last_error: None,
                });
            let _ = s.storage.save_preferences(&s.preferences);
            cx.notify();
        });
        self.bt_sub_url_input
            .update(cx, |st, cx| st.set_value("", window, cx));
        self.refresh_bt_subscription(valid_url, window, cx);
    }

    fn remove_bt_tracker_subscription(&mut self, url: String, cx: &mut Context<Self>) {
        self.refreshing_bt_subs.remove(&url);
        self.store.update(cx, |s, cx| {
            s.preferences.bt_tracker_subscriptions.retain(|item| item.url != url);
            let _ = s.storage.save_preferences(&s.preferences);
            s.sync_bt_trackers_to_engine();
            cx.notify();
        });
        self.error_msg = None;
        self.feedback_msg = Some("已删除该 Tracker 订阅地址并更新生效列表".into());
        cx.notify();
    }

    fn apply_custom_bt_trackers(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        let raw = self.bt_custom_trackers_input.read(cx).value().to_string();
        let parsed = match parse_custom_trackers_multiline(&raw) {
            Ok(list) => list,
            Err(msg) => {
                self.feedback_msg = None;
                self.error_msg = Some(msg);
                cx.notify();
                return;
            }
        };
        let normalized = parsed.join("\n");
        let count = parsed.len();
        self.store.update(cx, |s, cx| {
            s.preferences.bt_custom_trackers = normalized.clone();
            let _ = s.storage.save_preferences(&s.preferences);
            s.sync_bt_trackers_to_engine();
            cx.notify();
        });
        self.bt_custom_trackers_input
            .update(cx, |st, cx| st.set_value(normalized, window, cx));
        self.error_msg = None;
        self.feedback_msg = Some(format!("✓ 已应用 {count} 条手动 Tracker，将在新建/重启 BT 任务时加速寻址"));
        cx.notify();
    }

    fn render_bt_section(&self, cx: &mut Context<Self>) -> Div {
        let prefs = self.store.read(cx).preferences.clone();
        let border = cx.theme().border;
        let muted = cx.theme().muted_foreground;
        let success = cx.theme().success;
        let warning = cx.theme().warning;
        let danger = cx.theme().danger;
        let card_bg = cx.theme().secondary.opacity(0.28);
        let row_bg = cx.theme().background;

        let assoc_card = section_card(
            "本机种子文件关联",
            "开启后自动将当前用户的 .torrent 文件关联到 Neojet，双击本地种子文件即可唤起下载",
            border,
            card_bg,
            muted,
        )
        .child(setting_control_row(
            "关联本机 .torrent 种子文件",
            "仅写入当前用户注册表（HKCU），无需管理员权限；关闭时自动恢复原有的默认关联",
            muted,
            Switch::new("sw-associate-torrent")
                .checked(prefs.associate_torrent_files)
                .on_click(cx.listener(|this, checked, _, cx| {
                    let enable = *checked;
                    match neojet_platform::sync_torrent_file_association(enable) {
                        Ok(msg) => {
                            this.store.update(cx, |s, cx| {
                                s.preferences.associate_torrent_files = enable;
                                let _ = s.storage.save_preferences(&s.preferences);
                                cx.notify();
                            });
                            this.error_msg = None;
                            this.feedback_msg = Some(msg);
                        }
                        Err(e) => {
                            this.feedback_msg = None;
                            this.error_msg = Some(format!("同步 .torrent 文件关联失败: {e}"));
                        }
                    }
                    cx.notify();
                })),
        ));

        let any_refreshing = !self.refreshing_bt_subs.is_empty();
        let has_subs = !prefs.bt_tracker_subscriptions.is_empty();

        let sub_presets = [
            ("trackerslist 精选", "https://cf.trackerslist.com/best.txt"),
            ("trackerslist 全量", "https://cf.trackerslist.com/all.txt"),
            (
                "GitHub 原始源",
                "https://raw.githubusercontent.com/ngosang/trackerslist/master/trackers_best.txt",
            ),
        ];
        let mut preset_row = h_flex()
            .gap_2()
            .flex_wrap()
            .items_center()
            .w_full()
            .child(div().text_xs().text_color(muted).child("常用订阅源填入:"));
        for (idx, (label, preset_url)) in sub_presets.into_iter().enumerate() {
            let input_ref = self.bt_sub_url_input.clone();
            let target = preset_url.to_string();
            preset_row = preset_row.child(
                Button::new(("bt-sub-preset", idx))
                    .outline()
                    .xsmall()
                    .label(label)
                    .on_click(cx.listener(move |this, _, window, cx| {
                        input_ref.update(cx, |st, cx| {
                            st.set_value(target.clone(), window, cx);
                        });
                        this.error_msg = None;
                        cx.notify();
                    })),
            );
        }

        let mut subs_list = v_flex().gap_2().w_full();
        if prefs.bt_tracker_subscriptions.is_empty() {
            subs_list = subs_list.child(
                div()
                    .w_full()
                    .min_w_0()
                    .whitespace_normal()
                    .p_3()
                    .rounded(px(6.))
                    .bg(row_bg)
                    .border_1()
                    .border_color(border)
                    .text_xs()
                    .text_color(muted)
                    .child("尚未配置 Tracker 订阅地址。添加后 Neojet 会自动拉取并遵循全局代理设置，用于加速 BT 与磁力链接节点发现。"),
            );
        } else {
            for (idx, sub) in prefs.bt_tracker_subscriptions.iter().enumerate() {
                let is_syncing = self.refreshing_bt_subs.contains(&sub.url);
                let cached_count = sub.cached_trackers.len();
                let url_for_refresh = sub.url.clone();
                let url_for_delete = sub.url.clone();

                let (status_color, status_text) = if is_syncing {
                    (warning, "● 正在同步最新 Tracker 列表...".to_string())
                } else if let Some(err) = &sub.last_error {
                    if cached_count > 0 {
                        (warning, format!("● 同步失败（沿用缓存 {cached_count} 条）: {err}"))
                    } else {
                        (danger, format!("● 同步失败: {err}"))
                    }
                } else if let Some(ts_ms) = sub.last_updated_at {
                    let dt_str = Local
                        .timestamp_millis_opt(ts_ms)
                        .single()
                        .map(|dt| dt.format("%Y-%m-%d %H:%M").to_string())
                        .unwrap_or_else(|| "刚刚".into());
                    (
                        success,
                        format!("● 已生效 {cached_count} 条 Tracker · 更新于 {dt_str}"),
                    )
                } else {
                    (muted, "● 等待首次同步".to_string())
                };

                subs_list = subs_list.child(
                    h_flex()
                        .w_full()
                        .p_3()
                        .gap_3()
                        .justify_between()
                        .items_center()
                        .rounded(px(6.))
                        .bg(row_bg)
                        .border_1()
                        .border_color(border)
                        .child(
                            v_flex()
                                .flex_1()
                                .min_w_0()
                                .gap_1()
                                .child(
                                    div()
                                        .w_full()
                                        .min_w_0()
                                        .whitespace_normal()
                                        .text_xs()
                                        .font_weight(FontWeight::MEDIUM)
                                        .child(sub.url.clone()),
                                )
                                .child(
                                    div()
                                        .w_full()
                                        .min_w_0()
                                        .whitespace_normal()
                                        .text_xs()
                                        .text_color(status_color)
                                        .child(status_text),
                                ),
                        )
                        .child(
                            h_flex()
                                .flex_shrink_0()
                                .gap_1()
                                .items_center()
                                .child(
                                    Button::new(("bt-sub-refresh", idx))
                                        .outline()
                                        .xsmall()
                                        .disabled(is_syncing)
                                        .icon(Icon::new(IconName::RefreshCw))
                                        .label("更新")
                                        .on_click(cx.listener(move |this, _, window, cx| {
                                            this.refresh_bt_subscription(
                                                url_for_refresh.clone(),
                                                window,
                                                cx,
                                            );
                                        })),
                                )
                                .child(
                                    Button::new(("bt-sub-delete", idx))
                                        .ghost()
                                        .xsmall()
                                        .icon(Icon::new(IconName::Trash))
                                        .label("删除")
                                        .on_click(cx.listener(move |this, _, _, cx| {
                                            this.remove_bt_tracker_subscription(
                                                url_for_delete.clone(),
                                                cx,
                                            );
                                        })),
                                ),
                        ),
                );
            }
        }

        let sub_card = section_card(
            "Tracker 订阅配置",
            "支持逐行列表及 Aria2 逗号分隔格式，启动后及每 6 小时自动静默更新，拉取时自动遵循「网络代理」设置",
            border,
            card_bg,
            muted,
        )
        .child(
            h_flex()
                .gap_2()
                .w_full()
                .items_center()
                .child(div().flex_1().min_w_0().child(Input::new(&self.bt_sub_url_input)))
                .child(
                    Button::new("bt-sub-add-btn")
                        .primary()
                        .small()
                        .icon(Icon::new(IconName::Plus))
                        .label("添加订阅")
                        .on_click(cx.listener(|this, _, window, cx| {
                            this.add_bt_tracker_subscription(window, cx);
                        })),
                )
                .child(
                    Button::new("bt-sub-refresh-all-btn")
                        .outline()
                        .small()
                        .disabled(!has_subs || any_refreshing)
                        .icon(Icon::new(IconName::RefreshCw))
                        .label("立即更新")
                        .on_click(cx.listener(|this, _, window, cx| {
                            this.refresh_all_bt_subscriptions(window, cx);
                        })),
                ),
        )
        .child(preset_row)
        .child(subs_list);

        let effective_cnt = prefs.effective_bt_trackers().len();
        let sub_cnt = prefs.subscribed_bt_tracker_list().len();
        let custom_cnt = prefs.custom_bt_tracker_list().len();
        let custom_input_clear = self.bt_custom_trackers_input.clone();

        let custom_card = section_card(
            "手动添加 Tracker",
            "在下方文本框中每行填写一条 Tracker 地址（支持 http://、https:// 与显式带端口的 udp://，以 # 开头为注释）",
            border,
            card_bg,
            muted,
        )
        .child(
            div()
                .w_full()
                .child(Textarea::new(&self.bt_custom_trackers_input).h(px(148.))),
        )
        .child(
            h_flex()
                .w_full()
                .gap_3()
                .justify_between()
                .items_center()
                .child(
                    div()
                        .flex_1()
                        .min_w_0()
                        .whitespace_normal()
                        .text_xs()
                        .text_color(muted)
                        .child(format!(
                            "当前全局共生效 {effective_cnt} 条加速 Tracker（订阅 {sub_cnt} 条 + 手动 {custom_cnt} 条，已自动去重）"
                        )),
                )
                .child(
                    h_flex()
                        .flex_shrink_0()
                        .gap_2()
                        .items_center()
                        .child(
                            Button::new("bt-custom-clear-btn")
                                .ghost()
                                .small()
                                .label("清空")
                                .on_click(cx.listener(move |this, _, window, cx| {
                                    custom_input_clear.update(cx, |st, cx| {
                                        st.set_value("", window, cx);
                                    });
                                    this.error_msg = None;
                                    this.feedback_msg = None;
                                    cx.notify();
                                })),
                        )
                        .child(
                            Button::new("bt-custom-apply-btn")
                                .primary()
                                .small()
                                .icon(Icon::new(IconName::Check))
                                .label("应用 Tracker")
                                .on_click(cx.listener(|this, _, window, cx| {
                                    this.apply_custom_bt_trackers(window, cx);
                                })),
                        ),
                ),
        );

        v_flex()
            .w_full()
            .max_w(px(720.))
            .gap_4()
            .child(page_header(
                "BT 下载设置",
                "管理本机 .torrent 种子关联、Tracker 订阅源与自定义加速 Tracker 列表",
                muted,
            ))
            .child(assoc_card)
            .child(sub_card)
            .child(custom_card)
    }

    fn apply_and_sync_ed2k_settings(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        if self.syncing_ed2k_sources {
            return;
        }
        let raw_servers = self.ed2k_servers_input.read(cx).value().to_string();
        if let Err(msg) = parse_ed2k_servers_multiline(&raw_servers) {
            self.feedback_msg = None;
            self.error_msg = Some(msg);
            cx.notify();
            return;
        }
        let norm_servers = normalize_multiline_entries(&raw_servers);

        let raw_met = self.ed2k_server_met_input.read(cx).value().to_string();
        let met_urls = match parse_http_urls_multiline(&raw_met, "server.met 源") {
            Ok(list) => list,
            Err(msg) => {
                self.feedback_msg = None;
                self.error_msg = Some(msg);
                cx.notify();
                return;
            }
        };
        let norm_met = met_urls.join("\n");

        let raw_nodes = self.ed2k_nodes_dat_input.read(cx).value().to_string();
        let nodes_urls = match parse_http_urls_multiline(&raw_nodes, "nodes.dat 源") {
            Ok(list) => list,
            Err(msg) => {
                self.feedback_msg = None;
                self.error_msg = Some(msg);
                cx.notify();
                return;
            }
        };
        let norm_nodes = nodes_urls.join("\n");

        self.store.update(cx, |s, cx| {
            s.preferences.ed2k_servers = norm_servers.clone();
            s.preferences.ed2k_server_met_urls = norm_met.clone();
            s.preferences.ed2k_nodes_dat_urls = norm_nodes.clone();
            if met_urls.is_empty() {
                s.preferences.ed2k_cached_met_servers.clear();
            }
            if nodes_urls.is_empty() {
                s.preferences.ed2k_cached_kad_nodes.clear();
            }
            let _ = s.storage.save_preferences(&s.preferences);
            s.sync_ed2k_config_to_engine();
            cx.notify();
        });
        self.ed2k_servers_input
            .update(cx, |st, cx| st.set_value(norm_servers, window, cx));
        self.ed2k_server_met_input
            .update(cx, |st, cx| st.set_value(norm_met, window, cx));
        self.ed2k_nodes_dat_input
            .update(cx, |st, cx| st.set_value(norm_nodes, window, cx));

        if met_urls.is_empty() && nodes_urls.is_empty() {
            self.error_msg = None;
            self.feedback_msg = Some("✓ 已保存 eD2k 配置".into());
            cx.notify();
            return;
        }

        self.syncing_ed2k_sources = true;
        self.error_msg = None;
        self.feedback_msg = Some("正在拉取并解析 server.met / nodes.dat 源...".into());
        cx.notify();

        let engine = self.store.read(cx).engine.clone();
        let store = self.store.clone();
        let win_handle = window.window_handle();
        cx.spawn(async move |this: WeakEntity<Self>, cx: &mut AsyncApp| {
            let report_res = engine.sync_ed2k_sources(met_urls, nodes_urls).await;
            match report_res {
                Ok(report) => {
                    let met_cnt = report.met_servers.len();
                    let kad_cnt = report.kad_nodes.len();
                    let err_cnt = report.errors.len();
                    let first_err = report.errors.first().cloned();
                    let _ = store.update(cx, |s, cx| {
                        s.apply_ed2k_sync_report(report);
                        cx.notify();
                    });
                    let _ = this.update(cx, |page, cx| {
                        page.syncing_ed2k_sources = false;
                        if err_cnt > 0 && met_cnt == 0 && kad_cnt == 0 {
                            page.feedback_msg = None;
                            page.error_msg = Some(format!(
                                "eD2k 源同步失败: {}",
                                first_err.unwrap_or_default()
                            ));
                        } else if err_cnt > 0 {
                            page.error_msg = None;
                            page.feedback_msg = Some(format!(
                                "✓ 已同步 {met_cnt} 个服务器与 {kad_cnt} 个 Kad 节点（另有 {err_cnt} 个源失败）"
                            ));
                        } else {
                            page.error_msg = None;
                            page.feedback_msg = Some(format!(
                                "✓ eD2k 源同步完成：解析到 {met_cnt} 个服务器与 {kad_cnt} 个 Kad 节点"
                            ));
                        }
                        cx.notify();
                    });
                }
                Err(e) => {
                    let _ = this.update(cx, |page, cx| {
                        page.syncing_ed2k_sources = false;
                        page.feedback_msg = None;
                        page.error_msg = Some(format!("eD2k 源同步失败: {e}"));
                        cx.notify();
                    });
                }
            }
            let _ = cx.update_window(win_handle, |_, window, _| {
                window.refresh();
            });
        })
        .detach();
    }

    fn apply_browser_blacklist(&mut self, window: &mut Window, cx: &mut Context<Self>) {
        let raw = self.browser_blacklist_input.read(cx).value().to_string();
        let parsed = match parse_browser_blacklist_multiline(&raw) {
            Ok(list) => list,
            Err(msg) => {
                self.feedback_msg = None;
                self.error_msg = Some(msg);
                cx.notify();
                return;
            }
        };
        let count = parsed.len();
        let normalized = parsed.join("\n");
        self.store.update(cx, |s, cx| {
            s.preferences.browser_blacklist = normalized.clone();
            let _ = s.storage.save_preferences(&s.preferences);
            s.save_browser_takeover_prefs();
            cx.notify();
        });
        self.browser_blacklist_input
            .update(cx, |st, cx| st.set_value(normalized, window, cx));
        self.error_msg = None;
        self.feedback_msg = Some(format!(
            "✓ 已应用并同步 {count} 条浏览器监听黑名单规则（浏览器端实时生效）"
        ));
        cx.notify();
    }

    fn render_ed2k_section(&self, cx: &mut Context<Self>) -> Div {
        let prefs = self.store.read(cx).preferences.clone();
        let border = cx.theme().border;
        let muted = cx.theme().muted_foreground;
        let success = cx.theme().success;
        let card_bg = cx.theme().secondary.opacity(0.28);

        let direct_cnt = prefs.direct_ed2k_server_list().len();
        let met_cached_cnt = prefs.ed2k_cached_met_servers.len();
        let effective_cnt = prefs.effective_ed2k_servers().len();
        let kad_cnt = prefs.ed2k_cached_kad_nodes.len();
        let sync_time_str = prefs
            .ed2k_last_sync_at
            .and_then(|ms| Local.timestamp_millis_opt(ms).single())
            .map(|dt| format!(" · 上次同步 {}", dt.format("%Y-%m-%d %H:%M")))
            .unwrap_or_default();

        let srv_restore_input = self.ed2k_servers_input.clone();
        let servers_card = section_card(
            "eD2k 服务器地址",
            "每行填写一条（支持 ed2k://|server|IP|端口|/、server://IP:端口 或 IP:端口）；下方已直接预填内置默认服务器，可自由编辑或清空",
            border,
            card_bg,
            muted,
        )
        .child(
            div()
                .w_full()
                .child(Textarea::new(&self.ed2k_servers_input).h(px(124.))),
        )
        .child(
            h_flex()
                .w_full()
                .gap_3()
                .justify_between()
                .items_center()
                .child(
                    div()
                        .flex_1()
                        .min_w_0()
                        .whitespace_normal()
                        .text_xs()
                        .text_color(muted)
                        .child(format!("已配置 {direct_cnt} 个直连服务器（含 server.met 去重共 {effective_cnt} 个生效）")),
                )
                .child(
                    Button::new("ed2k-restore-servers-btn")
                        .outline()
                        .xsmall()
                        .icon(Icon::new(IconName::RotateCcw))
                        .label("恢复内置服务器")
                        .on_click(cx.listener(move |this, _, window, cx| {
                            srv_restore_input.update(cx, |st, cx| {
                                st.set_value(default_ed2k_servers_text(), window, cx);
                            });
                            this.error_msg = None;
                            this.feedback_msg = None;
                            cx.notify();
                        })),
                ),
        );

        let met_restore_input = self.ed2k_server_met_input.clone();
        let met_card = section_card(
            "server.met 服务器列表源",
            "每行填写一条 http(s):// server.met 订阅地址，下方已预填内置源；同步后自动解析并补充可用 eD2k 服务器",
            border,
            card_bg,
            muted,
        )
        .child(
            div()
                .w_full()
                .child(Textarea::new(&self.ed2k_server_met_input).h(px(104.))),
        )
        .child(
            h_flex()
                .w_full()
                .gap_3()
                .justify_between()
                .items_center()
                .child(
                    div()
                        .flex_1()
                        .min_w_0()
                        .whitespace_normal()
                        .text_xs()
                        .text_color(if met_cached_cnt > 0 { success } else { muted })
                        .child(if met_cached_cnt > 0 {
                            format!("● 已从 server.met 缓存 {met_cached_cnt} 个服务器{sync_time_str}")
                        } else {
                            "尚未从 server.met 同步服务器（启动后或点击下方「保存并同步源」自动拉取）".to_string()
                        }),
                )
                .child(
                    Button::new("ed2k-restore-met-btn")
                        .outline()
                        .xsmall()
                        .icon(Icon::new(IconName::RotateCcw))
                        .label("恢复内置 server.met 源")
                        .on_click(cx.listener(move |this, _, window, cx| {
                            met_restore_input.update(cx, |st, cx| {
                                st.set_value(default_ed2k_server_met_urls_text(), window, cx);
                            });
                            this.error_msg = None;
                            this.feedback_msg = None;
                            cx.notify();
                        })),
                ),
        );

        let nodes_restore_input = self.ed2k_nodes_dat_input.clone();
        let nodes_card = section_card(
            "nodes.dat Kad 节点源",
            "每行填写一条 http(s):// nodes.dat 引导文件地址，下方已预填内置源；下载时将自动通过 Kademlia2 UDP 发现更多电驴节点",
            border,
            card_bg,
            muted,
        )
        .child(
            div()
                .w_full()
                .child(Textarea::new(&self.ed2k_nodes_dat_input).h(px(104.))),
        )
        .child(
            h_flex()
                .w_full()
                .gap_3()
                .justify_between()
                .items_center()
                .child(
                    div()
                        .flex_1()
                        .min_w_0()
                        .whitespace_normal()
                        .text_xs()
                        .text_color(if kad_cnt > 0 { success } else { muted })
                        .child(if kad_cnt > 0 {
                            format!("● 已缓存 {kad_cnt} 个 Kad 引导节点{sync_time_str}")
                        } else {
                            "尚未从 nodes.dat 同步 Kad 引导节点（自动兼容 v0/v1/v2/v3 格式）".to_string()
                        }),
                )
                .child(
                    h_flex()
                        .flex_shrink_0()
                        .gap_2()
                        .items_center()
                        .child(
                            Button::new("ed2k-restore-nodes-btn")
                                .outline()
                                .xsmall()
                                .icon(Icon::new(IconName::RotateCcw))
                                .label("恢复内置 nodes.dat 源")
                                .on_click(cx.listener(move |this, _, window, cx| {
                                    nodes_restore_input.update(cx, |st, cx| {
                                        st.set_value(default_ed2k_nodes_dat_urls_text(), window, cx);
                                    });
                                    this.error_msg = None;
                                    this.feedback_msg = None;
                                    cx.notify();
                                })),
                        )
                        .child(
                            Button::new("ed2k-save-and-sync-btn")
                                .primary()
                                .small()
                                .disabled(self.syncing_ed2k_sources)
                                .icon(Icon::new(IconName::RefreshCw))
                                .label(if self.syncing_ed2k_sources {
                                    "同步中..."
                                } else {
                                    "保存并同步源"
                                })
                                .on_click(cx.listener(|this, _, window, cx| {
                                    this.apply_and_sync_ed2k_settings(window, cx);
                                })),
                        ),
                ),
        );

        v_flex()
            .w_full()
            .max_w(px(720.))
            .gap_4()
            .child(page_header(
                "eD2k 电驴设置",
                "配置 eD2k 服务器地址、server.met 源与 Kad nodes.dat 源（均支持每行一条，已预填内置默认数据）",
                muted,
            ))
            .child(servers_card)
            .child(met_card)
            .child(nodes_card)
    }

    fn render_proxy_section(&self, cx: &mut Context<Self>) -> Div {
        let border = cx.theme().border;
        let muted = cx.theme().muted_foreground;
        let card_bg = cx.theme().secondary.opacity(0.28);

        let mut mode_row = h_flex().gap_2().w_full();
        for (idx, mode) in [ProxyMode::NoProxy, ProxyMode::System, ProxyMode::Custom]
            .into_iter()
            .enumerate()
        {
            let is_active = self.proxy_mode == mode;
            let btn = Button::new(("page-proxy-mode", idx))
                .flex_1()
                .small()
                .label(mode.label())
                .on_click(cx.listener(move |this, _, _, cx| {
                    this.proxy_mode = mode;
                    this.error_msg = None;
                    cx.notify();
                }));
            mode_row = mode_row.child(if is_active {
                btn.primary()
            } else {
                btn.outline()
            });
        }

        let mut card = section_card(
            "全局网络代理模式",
            "作用于 HTTP/HTTPS 下载、yt-dlp 解析与官方组件下载；自定义 SOCKS5 同时作用于 BT 节点连接",
            border,
            card_bg,
            muted,
        )
        .child(mode_row);

        match self.proxy_mode {
            ProxyMode::NoProxy => {
                card = card.child(
                    div()
                        .text_xs()
                        .text_color(muted)
                        .child("直连网络下载，忽略 Windows 系统代理与 HTTP_PROXY 环境变量。"),
                );
            }
            ProxyMode::System => {
                card = card.child(
                    div()
                        .text_xs()
                        .text_color(muted)
                        .child("自动跟随 Windows 系统代理（注册表 Internet Settings）及环境变量。"),
                );
            }
            ProxyMode::Custom => {
                let mut scheme_row = h_flex()
                    .gap_2()
                    .items_center()
                    .w_full()
                    .child(div().text_xs().text_color(muted).child("协议类型:"));
                for (idx, scheme) in [
                    CustomProxyScheme::Http,
                    CustomProxyScheme::Https,
                    CustomProxyScheme::Socks5,
                ]
                .into_iter()
                .enumerate()
                {
                    let is_active = self.proxy_scheme == scheme;
                    let btn = Button::new(("page-proxy-scheme", idx))
                        .small()
                        .label(scheme.label())
                        .on_click(cx.listener(move |this, _, _, cx| {
                            this.proxy_scheme = scheme;
                            this.error_msg = None;
                            cx.notify();
                        }));
                    scheme_row = scheme_row.child(if is_active {
                        btn.primary()
                    } else {
                        btn.outline()
                    });
                }

                card = card
                    .child(scheme_row)
                    .child(
                        h_flex()
                            .gap_2()
                            .w_full()
                            .child(div().flex_1().child(field_row(
                                "服务器地址",
                                Input::new(&self.proxy_host_input),
                                muted,
                            )))
                            .child(div().w(px(120.)).child(field_row(
                                "端口",
                                Input::new(&self.proxy_port_input),
                                muted,
                            ))),
                    )
                    .child(
                        h_flex()
                            .gap_2()
                            .w_full()
                            .child(div().flex_1().child(field_row(
                                "用户名（可选）",
                                Input::new(&self.proxy_user_input),
                                muted,
                            )))
                            .child(div().flex_1().child(field_row(
                                "密码（可选）",
                                Input::new(&self.proxy_pwd_input).mask_toggle(),
                                muted,
                            ))),
                    )
                    .child(field_row(
                        "绕过代理地址（可选，逗号/分号分隔）",
                        Input::new(&self.proxy_bypass_input),
                        muted,
                    ));
            }
        }

        v_flex()
            .w_full()
            .max_w(px(720.))
            .gap_4()
            .child(page_header("网络代理", "选择不使用代理、系统代理或自定义 HTTP / HTTPS / SOCKS5 代理", muted))
            .child(card)
    }

    fn render_streaming_section(&self, cx: &mut Context<Self>) -> Div {
        let border = cx.theme().border;
        let muted = cx.theme().muted_foreground;
        let success = cx.theme().success;
        let warning = cx.theme().warning;
        let card_bg = cx.theme().secondary.opacity(0.28);

        let ytdlp_status_el = if !self.ytdlp_env_checked {
            div()
                .w_full()
                .min_w_0()
                .whitespace_normal()
                .text_xs()
                .text_color(muted)
                .child("正在检测本地 yt-dlp 环境...")
        } else if let Some(path) = &self.ytdlp_env.ytdlp_path {
            let ver = self.ytdlp_env.ytdlp_version.as_deref().unwrap_or("已就绪");
            div()
                .w_full()
                .min_w_0()
                .whitespace_normal()
                .text_xs()
                .text_color(success)
                .child(format!("● yt-dlp v{ver}  ({})", path.display()))
        } else {
            div()
                .w_full()
                .min_w_0()
                .whitespace_normal()
                .text_xs()
                .text_color(warning)
                .child("● 未检测到 yt-dlp.exe（可点击下方按钮一键下载官方 Release）")
        };

        let ffmpeg_status_el = if !self.ytdlp_env_checked {
            div()
                .w_full()
                .min_w_0()
                .whitespace_normal()
                .text_xs()
                .text_color(muted)
                .child("正在检测本地 FFmpeg 环境...")
                .into_any_element()
        } else if let Some(path) = &self.ytdlp_env.ffmpeg_path {
            let ver_opt = self.ytdlp_env.ffmpeg_version.as_deref();
            let ver_label = ver_opt
                .map(|v| format!("FFmpeg {v}"))
                .unwrap_or_else(|| "FFmpeg".to_string());
            let warn_hint = ver_opt.and_then(neojet_core::ytdlp_driver::evaluate_ffmpeg_version_hint);
            v_flex()
                .w_full()
                .min_w_0()
                .gap_1()
                .child(
                    div()
                        .w_full()
                        .min_w_0()
                        .whitespace_normal()
                        .text_xs()
                        .text_color(success)
                        .child(format!("● {ver_label} 已就绪  ({})", path.display())),
                )
                .when_some(warn_hint, |this, hint| {
                    this.child(
                        div()
                            .w_full()
                            .min_w_0()
                            .whitespace_normal()
                            .text_xs()
                            .text_color(warning)
                            .child(format!("▲ 版本建议：{hint}")),
                    )
                })
                .into_any_element()
        } else {
            div()
                .w_full()
                .min_w_0()
                .whitespace_normal()
                .text_xs()
                .text_color(warning)
                .child("● 未检测到 FFmpeg（推荐安装 FFmpeg 7.1+ 或 yt-dlp 官方定制版以解锁 1080p/4K 音视频自动合并）")
                .into_any_element()
        };

        let env_card = section_card(
            "组件环境状态与官方自动安装",
            "一键下载官方 yt-dlp.exe 会自动遵循上方「网络代理」中的设置",
            border,
            card_bg,
            muted,
        )
        .child(v_flex().gap_2().w_full().child(ytdlp_status_el).child(ffmpeg_status_el))
        .child(
            h_flex()
                .gap_2()
                .items_center()
                .child(
                    Button::new("settings-reprobe-ytdlp")
                        .outline()
                        .small()
                        .disabled(self.installing_ytdlp)
                        .icon(Icon::new(IconName::RefreshCw))
                        .label("重新检测环境")
                        .on_click(cx.listener(|this, _, window, cx| {
                            this.ytdlp_env_checked = false;
                            this.probe_ytdlp_env(window, cx);
                            cx.notify();
                        })),
                )
                .child(
                    Button::new("settings-install-ytdlp")
                        .primary()
                        .small()
                        .disabled(self.installing_ytdlp)
                        .icon(Icon::new(IconName::Download))
                        .label(if self.installing_ytdlp {
                            "下载中..."
                        } else {
                            "一键下载官方 yt-dlp.exe"
                        })
                        .on_click(cx.listener(|this, _, window, cx| {
                            this.install_official_ytdlp(window, cx);
                        })),
                ),
        );

        let advice_item = |label: &'static str, content: &'static str| {
            div()
                .w_full()
                .min_w_0()
                .whitespace_normal()
                .text_xs()
                .text_color(muted)
                .child(
                    h_flex()
                        .w_full()
                        .min_w_0()
                        .items_start()
                        .gap_1()
                        .child(
                            div()
                                .flex_shrink_0()
                                .font_weight(FontWeight::MEDIUM)
                                .text_color(cx.theme().foreground)
                                .child(label),
                        )
                        .child(div().flex_1().min_w_0().whitespace_normal().child(content)),
                )
        };

        let ffmpeg_advice_card = section_card(
            "FFmpeg 版本与构建选型建议",
            "用于配合 yt-dlp 合并高画质分离音视频流及修复 HLS / DASH 分片时间戳",
            border,
            card_bg,
            muted,
        )
        .child(
            v_flex()
                .w_full()
                .min_w_0()
                .gap_2()
                .child(advice_item(
                    "推荐版本：",
                    "推荐 FFmpeg 7.1（最新稳定版）或 6.1+，最低要求 ≥ 5.1。低于 5.1 的旧版本在处理 Bilibili / YouTube 的 1080p60 / 4K（AV1 / VP9 / Opus）高码率流及 HLS 分片合并时容易出现封装报错或音画不同步。",
                ))
                .child(advice_item(
                    "首选构建包（流媒体优化）：",
                    "yt-dlp/FFmpeg-Builds 官方定制版，Windows 64 位建议选择 ffmpeg-master-latest-win64-gpl.zip 或 ffmpeg-n7.1-latest-win64-gpl-7.1.zip（内置针对 yt-dlp 分片拼接与时间戳修复补丁，静态单文件开箱即用）。",
                ))
                .child(advice_item(
                    "备选构建包（通用稳定版）：",
                    "gyan.dev Windows 官方推荐构建，选择 ffmpeg-release-essentials.zip（或 .7z）静态版（Static）即可，无需下载带多个 DLL 的 shared 版本。",
                ))
                .child(advice_item(
                    "部署位置建议：",
                    "解压压缩包 bin/ 目录下的 ffmpeg.exe（建议将同目录的 ffprobe.exe 一并放入，便于 yt-dlp 精确识别容器/音频元数据），放到 Neojet 程序同目录、应用数据目录 bin/ 下，或在下方手动指定 ffmpeg.exe 路径。",
                )),
        )
        .child(
            h_flex()
                .gap_2()
                .flex_wrap()
                .items_center()
                .child(
                    Button::new("open-ytdlp-ffmpeg-url")
                        .outline()
                        .small()
                        .icon(Icon::new(IconName::ExternalLink))
                        .label("打开 yt-dlp 定制版 FFmpeg 下载页")
                        .on_click(|_, _, _| {
                            let _ =
                                open::that("https://github.com/yt-dlp/FFmpeg-Builds/releases/latest");
                        }),
                )
                .child(
                    Button::new("open-gyan-ffmpeg-url")
                        .outline()
                        .small()
                        .icon(Icon::new(IconName::ExternalLink))
                        .label("打开 gyan.dev 稳定版下载页")
                        .on_click(|_, _, _| {
                            let _ = open::that("https://www.gyan.dev/ffmpeg/builds/");
                        }),
                ),
        );

        let ytdlp_picker = self.ytdlp_path_input.clone();
        let ffmpeg_picker = self.ffmpeg_path_input.clone();

        let paths_card = section_card(
            "自定义工具路径（可选）",
            "留空时自动从程序同目录、数据目录/bin 及系统 PATH 中查找；修改后点击右上角「保存设置」生效",
            border,
            card_bg,
            muted,
        )
        .child(
            v_flex()
                .gap_1()
                .w_full()
                .child(div().text_xs().text_color(muted).child("yt-dlp.exe 路径"))
                .child(
                    h_flex()
                        .gap_2()
                        .w_full()
                        .child(div().flex_1().child(Input::new(&self.ytdlp_path_input)))
                        .child(
                            Button::new("pick-ytdlp-path")
                                .outline()
                                .small()
                                .icon(Icon::new(IconName::FolderOpen))
                                .label("浏览...")
                                .on_click(move |_, window, cx| {
                                    let rx = cx.prompt_for_paths(PathPromptOptions {
                                        files: true,
                                        directories: false,
                                        multiple: false,
                                        prompt: Some("选择 yt-dlp.exe".into()),
                                    });
                                    let target = ytdlp_picker.clone();
                                    window
                                        .spawn(cx, async move |cx| {
                                            if let Ok(Ok(Some(paths))) = rx.await {
                                                if let Some(p) = paths.first() {
                                                    let path_str =
                                                        p.to_string_lossy().into_owned();
                                                    let _ = cx.update(|window, cx| {
                                                        target.update(cx, |st, cx| {
                                                            st.set_value(path_str, window, cx);
                                                        });
                                                        window.refresh();
                                                    });
                                                }
                                            }
                                        })
                                        .detach();
                                }),
                        ),
                ),
        )
        .child(
            v_flex()
                .gap_1()
                .w_full()
                .child(div().text_xs().text_color(muted).child("ffmpeg.exe 路径"))
                .child(
                    h_flex()
                        .gap_2()
                        .w_full()
                        .child(div().flex_1().child(Input::new(&self.ffmpeg_path_input)))
                        .child(
                            Button::new("pick-ffmpeg-path")
                                .outline()
                                .small()
                                .icon(Icon::new(IconName::FolderOpen))
                                .label("浏览...")
                                .on_click(move |_, window, cx| {
                                    let rx = cx.prompt_for_paths(PathPromptOptions {
                                        files: true,
                                        directories: false,
                                        multiple: false,
                                        prompt: Some("选择 ffmpeg.exe".into()),
                                    });
                                    let target = ffmpeg_picker.clone();
                                    window
                                        .spawn(cx, async move |cx| {
                                            if let Ok(Ok(Some(paths))) = rx.await {
                                                if let Some(p) = paths.first() {
                                                    let path_str =
                                                        p.to_string_lossy().into_owned();
                                                    let _ = cx.update(|window, cx| {
                                                        target.update(cx, |st, cx| {
                                                            st.set_value(path_str, window, cx);
                                                        });
                                                        window.refresh();
                                                    });
                                                }
                                            }
                                        })
                                        .detach();
                                }),
                        ),
                ),
        );

        v_flex()
            .w_full()
            .max_w(px(720.))
            .gap_4()
            .child(page_header(
                "流媒体组件 (yt-dlp / FFmpeg)",
                "管理网页音视频解析下载组件环境、一键安装及可执行文件路径",
                muted,
            ))
            .child(env_card)
            .child(ffmpeg_advice_card)
            .child(paths_card)
    }

    fn render_browser_section(&self, cx: &mut Context<Self>) -> Div {
        let prefs = self.store.read(cx).preferences.clone();
        let border = cx.theme().border;
        let muted = cx.theme().muted_foreground;
        let card_bg = cx.theme().secondary.opacity(0.28);

        let store_intercept = self.store.clone();
        let store_silent = self.store.clone();

        let policy_card = section_card(
            "浏览器下载拦截策略",
            "与 Chrome / Edge 扩展自动同步（在线通过本地 IPC，离线写入 browser_settings.json）",
            border,
            card_bg,
            muted,
        )
        .child(setting_control_row(
            "自动接管浏览器下载",
            "开启后拦截浏览器下载并携带 Cookie / Referer 移交 Neojet 多线程下载",
            muted,
            Switch::new("sw-browser-intercept")
                .checked(prefs.browser_intercept_enabled)
                .on_click(move |checked, _, cx| {
                    let val = *checked;
                    store_intercept.update(cx, |s, cx| {
                        s.preferences.browser_intercept_enabled = val;
                        let _ = s.storage.save_preferences(&s.preferences);
                        s.save_browser_takeover_prefs();
                        cx.notify();
                    });
                }),
        ))
        .child(div().w_full().h(px(1.)).bg(border))
        .child(setting_control_row(
            "静默直接下载（免弹窗确认）",
            "接管浏览器下载后直接开始下载，不再弹出「新建下载任务」确认框",
            muted,
            Switch::new("sw-browser-silent")
                .checked(prefs.browser_silent_download)
                .on_click(move |checked, _, cx| {
                    let val = *checked;
                    store_silent.update(cx, |s, cx| {
                        s.preferences.browser_silent_download = val;
                        let _ = s.storage.save_preferences(&s.preferences);
                        s.save_browser_takeover_prefs();
                        cx.notify();
                    });
                }),
        ))
        .child(div().w_full().h(px(1.)).bg(border))
        .child(field_row(
            "最小自动接管文件体积 (MB，填 0 表示接管所有体积；修改后点击右上角「保存设置」)",
            Input::new(&self.browser_min_size_input),
            muted,
        ));

        let blacklist_count = prefs.browser_blacklist_rules().len();
        let bl_clear_input = self.browser_blacklist_input.clone();

        let blacklist_card = section_card(
            "浏览器监听黑名单",
            "每行填写一条网站规则（支持域名、*.子域名、IP 通配、host:port 或 host/path）；命中的站点下载请求将保留给浏览器原生下载",
            border,
            card_bg,
            muted,
        )
        .child(
            div()
                .w_full()
                .child(Textarea::new(&self.browser_blacklist_input).h(px(140.))),
        )
        .child(
            h_flex()
                .w_full()
                .gap_3()
                .justify_between()
                .items_center()
                .child(
                    div()
                        .flex_1()
                        .min_w_0()
                        .whitespace_normal()
                        .text_xs()
                        .text_color(muted)
                        .child(format!(
                            "当前生效 {blacklist_count} 条黑名单规则（同时校验下载直链、跳转后地址与来源网页）"
                        )),
                )
                .child(
                    h_flex()
                        .flex_shrink_0()
                        .gap_2()
                        .items_center()
                        .child(
                            Button::new("browser-bl-clear-btn")
                                .ghost()
                                .small()
                                .label("清空")
                                .on_click(cx.listener(move |this, _, window, cx| {
                                    bl_clear_input.update(cx, |st, cx| {
                                        st.set_value("", window, cx);
                                    });
                                    this.error_msg = None;
                                    this.feedback_msg = None;
                                    cx.notify();
                                })),
                        )
                        .child(
                            Button::new("browser-bl-apply-btn")
                                .primary()
                                .small()
                                .icon(Icon::new(IconName::Check))
                                .label("应用黑名单")
                                .on_click(cx.listener(|this, _, window, cx| {
                                    this.apply_browser_blacklist(window, cx);
                                })),
                        ),
                ),
        );

        let host_card = section_card(
            "Native Messaging 宿主注册表绑定",
            "用于浏览器未检测到客户端时自动冷启动 Neojet 并无缝透传 Cookie / Referer",
            border,
            card_bg,
            muted,
        )
        .child(
            h_flex()
                .w_full()
                .gap_4()
                .justify_between()
                .items_center()
                .child(
                    div()
                        .flex_1()
                        .min_w_0()
                        .whitespace_normal()
                        .text_xs()
                        .text_color(muted)
                        .child("若移动了程序目录，请点击右侧按钮重新绑定注册表路径"),
                )
                .child(
                    div().flex_shrink_0().child(
                        Button::new("settings-reregister-nmh")
                            .outline()
                            .small()
                            .icon(Icon::new(IconName::RefreshCw))
                            .label("重新绑定当前路径到注册表")
                            .on_click(cx.listener(|this, _, _, cx| {
                                match neojet_ipc::register_native_messaging_host_for_sibling() {
                                    Ok(p) => {
                                        this.error_msg = None;
                                        this.feedback_msg =
                                            Some(format!("已绑定成功: {}", p.display()));
                                    }
                                    Err(e) => {
                                        this.feedback_msg = None;
                                        this.error_msg = Some(format!("绑定失败: {e}"));
                                    }
                                }
                                cx.notify();
                            })),
                    ),
                ),
        );

        v_flex()
            .w_full()
            .max_w(px(720.))
            .gap_4()
            .child(page_header(
                "浏览器接管",
                "集中管理 Chrome / Edge 扩展接管策略与 Native Messaging 宿主绑定",
                muted,
            ))
            .child(policy_card)
            .child(blacklist_card)
            .child(host_card)
    }

    fn render_about_section(&self, cx: &mut Context<Self>) -> Div {
        let border = cx.theme().border;
        let muted = cx.theme().muted_foreground;
        let fg = cx.theme().foreground;
        let primary = cx.theme().primary;
        let card_bg = cx.theme().secondary.opacity(0.28);

        let info_card = section_card(
            "软件信息",
            "查看当前客户端版本与核心协议引擎说明",
            border,
            card_bg,
            muted,
        )
        .child(
            h_flex()
                .w_full()
                .gap_3()
                .items_center()
                .child(
                    div()
                        .size(px(40.))
                        .rounded(px(10.))
                        .bg(primary.opacity(0.14))
                        .flex()
                        .items_center()
                        .justify_center()
                        .flex_shrink_0()
                        .child(Icon::new(IconName::Download).text_color(primary)),
                )
                .child(
                    v_flex()
                        .flex_1()
                        .min_w_0()
                        .gap_0p5()
                        .child(
                            div()
                                .text_base()
                                .font_weight(FontWeight::SEMIBOLD)
                                .text_color(fg)
                                .child("Neojet 多线程极速下载器"),
                        )
                        .child(
                            div()
                                .w_full()
                                .min_w_0()
                                .whitespace_normal()
                                .text_xs()
                                .text_color(muted)
                                .child("致敬经典网际快车 (FlashGet) · 基于 Rust + GPUI 构建的原生多协议下载引擎"),
                        ),
                ),
        )
        .child(div().w_full().h(px(1.)).bg(border))
        .child(
            h_flex()
                .w_full()
                .gap_4()
                .justify_between()
                .items_center()
                .child(
                    v_flex()
                        .flex_1()
                        .min_w_0()
                        .gap_0p5()
                        .child(
                            div()
                                .text_xs()
                                .text_color(muted)
                                .child("软件版本"),
                        )
                        .child(
                            div()
                                .text_sm()
                                .font_weight(FontWeight::SEMIBOLD)
                                .text_color(fg)
                                .child(format!("v{NEOJET_VERSION}")),
                        ),
                )
                .child(
                    div().flex_shrink_0().child(
                        Button::new("about-copy-version-btn")
                            .outline()
                            .small()
                            .icon(Icon::new(IconName::Copy))
                            .label("复制版本号")
                            .on_click(cx.listener(|this, _, _, cx| {
                                cx.write_to_clipboard(ClipboardItem::new_string(format!(
                                    "Neojet v{NEOJET_VERSION}"
                                )));
                                this.error_msg = None;
                                this.feedback_msg = Some("✓ 已复制版本号到剪贴板".into());
                                cx.notify();
                            })),
                    ),
                ),
        )
        .child(div().w_full().h(px(1.)).bg(border))
        .child(
            h_flex()
                .w_full()
                .gap_4()
                .items_start()
                .child(
                    v_flex()
                        .w(px(180.))
                        .flex_shrink_0()
                        .gap_0p5()
                        .child(div().text_xs().text_color(muted).child("开源协议"))
                        .child(div().text_xs().text_color(fg).child("MIT License")),
                )
                .child(
                    v_flex()
                        .flex_1()
                        .min_w_0()
                        .gap_0p5()
                        .child(div().text_xs().text_color(muted).child("支持协议"))
                        .child(
                            div()
                                .w_full()
                                .min_w_0()
                                .whitespace_normal()
                                .text_xs()
                                .text_color(fg)
                                .child("HTTP / HTTPS / FTP / FTPS / BT / Magnet / eD2k / yt-dlp (MHT + P2SP)"),
                        ),
                ),
        );

        let github_card = section_card(
            "开源仓库与项目主页",
            "欢迎前往 GitHub 查看更新日志、下载最新版本或提交问题反馈",
            border,
            card_bg,
            muted,
        )
        .child(
            h_flex()
                .w_full()
                .gap_4()
                .justify_between()
                .items_center()
                .child(
                    v_flex()
                        .flex_1()
                        .min_w_0()
                        .gap_0p5()
                        .child(div().text_xs().text_color(muted).child("GitHub 主页"))
                        .child(
                            div()
                                .w_full()
                                .min_w_0()
                                .whitespace_normal()
                                .text_sm()
                                .font_weight(FontWeight::MEDIUM)
                                .text_color(primary)
                                .child(NEOJET_GITHUB_URL),
                        ),
                )
                .child(
                    h_flex()
                        .flex_shrink_0()
                        .gap_2()
                        .items_center()
                        .child(
                            Button::new("about-copy-github-btn")
                                .outline()
                                .small()
                                .icon(Icon::new(IconName::Copy))
                                .label("复制链接")
                                .on_click(cx.listener(|this, _, _, cx| {
                                    this.store
                                        .read(cx)
                                        .platform
                                        .ignore_clipboard_url_once(NEOJET_GITHUB_URL.to_string());
                                    cx.write_to_clipboard(ClipboardItem::new_string(
                                        NEOJET_GITHUB_URL.to_string(),
                                    ));
                                    this.error_msg = None;
                                    this.feedback_msg = Some("✓ 已复制 GitHub 主页地址".into());
                                    cx.notify();
                                })),
                        )
                        .child(
                            Button::new("about-open-github-btn")
                                .primary()
                                .small()
                                .icon(Icon::new(IconName::Globe))
                                .label("访问 GitHub 主页")
                                .on_click(cx.listener(|this, _, _, cx| {
                                    if let Err(e) = open::that(NEOJET_GITHUB_URL) {
                                        this.feedback_msg = None;
                                        this.error_msg = Some(format!("打开浏览器失败: {e}"));
                                    } else {
                                        this.error_msg = None;
                                        this.feedback_msg =
                                            Some("已调用默认浏览器打开 GitHub 主页".into());
                                    }
                                    cx.notify();
                                })),
                        ),
                ),
        );

        v_flex()
            .w_full()
            .max_w(px(720.))
            .gap_4()
            .child(page_header(
                "关于 Neojet",
                "查看当前软件版本信息与开源项目主页",
                muted,
            ))
            .child(info_card)
            .child(github_card)
    }
}

impl Render for SettingsPage {
    fn render(&mut self, _: &mut Window, cx: &mut Context<Self>) -> impl IntoElement {
        let active_sec = self.store.read(cx).active_settings_section;
        let bg = cx.theme().background;

        let content = match active_sec {
            SettingsSection::General => self.render_general_section(cx),
            SettingsSection::Download => self.render_download_section(cx),
            SettingsSection::BitTorrent => self.render_bt_section(cx),
            SettingsSection::Ed2k => self.render_ed2k_section(cx),
            SettingsSection::Proxy => self.render_proxy_section(cx),
            SettingsSection::Streaming => self.render_streaming_section(cx),
            SettingsSection::Browser => self.render_browser_section(cx),
            SettingsSection::About => self.render_about_section(cx),
        };

        v_flex()
            .size_full()
            .bg(bg)
            .child(self.render_top_bar(cx))
            .child(
                h_flex()
                    .flex_1()
                    .w_full()
                    .overflow_hidden()
                    .child(self.render_nav_rail(cx))
                    .child(
                        div()
                            .id("settings-content-scroll")
                            .flex_1()
                            .h_full()
                            .p_6()
                            .overflow_y_scrollbar()
                            .child(content),
                    ),
            )
    }
}

fn format_speed_limit_kbps(bps: Option<u64>) -> String {
    bps.filter(|&b| b > 0)
        .map(|b| (b / 1024).to_string())
        .unwrap_or_default()
}

fn page_header(title: &'static str, desc: &'static str, muted: Hsla) -> Div {
    v_flex()
        .gap_1()
        .w_full()
        .pb_1()
        .child(div().text_lg().font_weight(FontWeight::SEMIBOLD).child(title))
        .child(div().text_xs().text_color(muted).child(desc))
}

fn section_card(
    title: &'static str,
    subtitle: &'static str,
    border: Hsla,
    bg: Hsla,
    muted: Hsla,
) -> Div {
    v_flex()
        .w_full()
        .p_4()
        .gap_3()
        .rounded(px(8.))
        .bg(bg)
        .border_1()
        .border_color(border)
        .child(
            v_flex()
                .w_full()
                .min_w_0()
                .gap_1()
                .child(
                    div()
                        .w_full()
                        .min_w_0()
                        .text_sm()
                        .font_weight(FontWeight::SEMIBOLD)
                        .child(title),
                )
                .child(
                    div()
                        .w_full()
                        .min_w_0()
                        .whitespace_normal()
                        .text_xs()
                        .text_color(muted)
                        .child(subtitle),
                ),
        )
}

fn setting_control_row(
    title: &'static str,
    desc: &'static str,
    muted: Hsla,
    control: impl IntoElement,
) -> Div {
    h_flex()
        .w_full()
        .gap_4()
        .justify_between()
        .items_center()
        .child(
            v_flex()
                .flex_1()
                .min_w_0()
                .gap_1()
                .child(
                    div()
                        .w_full()
                        .min_w_0()
                        .whitespace_normal()
                        .text_sm()
                        .font_weight(FontWeight::MEDIUM)
                        .child(title),
                )
                .child(
                    div()
                        .w_full()
                        .min_w_0()
                        .whitespace_normal()
                        .text_xs()
                        .text_color(muted)
                        .child(desc),
                ),
        )
        .child(div().flex_shrink_0().child(control))
}

fn field_row(label: &'static str, control: impl IntoElement, color: Hsla) -> Div {
    v_flex()
        .gap_1()
        .w_full()
        .child(div().text_xs().text_color(color).child(label))
        .child(control)
}
