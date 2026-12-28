use crate::store::{AppStore, SettingsSection};
use crate::window_mgr;
use gpui_kit::assets::IconName;
use gpui_kit::component::{
    ActiveTheme as _, Disableable as _, Icon, Sizable as _, Theme, ThemeMode,
    button::{Button, ButtonVariants as _},
    h_flex,
    input::{Input, InputState},
    scroll::ScrollableElement as _,
    switch::Switch,
    v_flex,
};
use gpui_kit::prelude::FluentBuilder as _;
use gpui_kit::*;
use neojet_core::{
    AppPreferences, AppThemeMode, CloseWindowAction, CustomProxyScheme, PostCompleteAction,
    ProxyMode, ProxySettings, YtDlpEnvStatus,
};
use std::path::PathBuf;

/// 全窗口内嵌式「Neojet 全局设置」页面，集中管理软件全部设置项
pub struct SettingsPage {
    store: Entity<AppStore>,
    loaded_epoch: u64,

    // 表单草稿输入框
    max_conc_input: Entity<InputState>,
    def_threads_input: Entity<InputState>,
    def_dir_input: Entity<InputState>,
    speed_limit_kbps_input: Entity<InputState>,
    proxy_host_input: Entity<InputState>,
    proxy_port_input: Entity<InputState>,
    proxy_user_input: Entity<InputState>,
    proxy_pwd_input: Entity<InputState>,
    proxy_bypass_input: Entity<InputState>,
    ytdlp_path_input: Entity<InputState>,
    ffmpeg_path_input: Entity<InputState>,
    browser_min_size_input: Entity<InputState>,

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
            def_dir_input,
            speed_limit_kbps_input,
            proxy_host_input,
            proxy_port_input,
            proxy_user_input,
            proxy_pwd_input,
            proxy_bypass_input,
            ytdlp_path_input,
            ffmpeg_path_input,
            browser_min_size_input,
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
        self.def_dir_input.update(cx, |s, cx| {
            s.set_value(p.default_save_dir.to_string_lossy().into_owned(), window, cx)
        });
        self.speed_limit_kbps_input.update(cx, |s, cx| {
            s.set_value(format_speed_limit_kbps(p.global_speed_limit_bps), window, cx)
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
            || self.def_dir_input.read(cx).value().trim()
                != p.default_save_dir.to_string_lossy().as_ref()
            || self.speed_limit_kbps_input.read(cx).value().trim()
                != format_speed_limit_kbps(p.global_speed_limit_bps)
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
            browser_intercept_enabled: current.browser_intercept_enabled,
            browser_silent_download: current.browser_silent_download,
            browser_min_size_mb,
            use_server_time: current.use_server_time,
            close_remember_choice: current.close_remember_choice,
            close_window_action: current.close_window_action,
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
        let use_server_time = self.store.read(cx).preferences.use_server_time;
        let store_srv_time = self.store.clone();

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
                    "新建任务默认线程数 (1-32)",
                    Input::new(&self.def_threads_input),
                    muted,
                ))),
        )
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

        v_flex()
            .w_full()
            .max_w(px(720.))
            .gap_4()
            .child(page_header("下载与限速", "设置默认保存路径、并发任务/线程调度及全局限速", muted))
            .child(storage_card)
            .child(speed_card)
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
        } else if let Some(path) = &self.ytdlp_env.ffmpeg_path {
            div()
                .w_full()
                .min_w_0()
                .whitespace_normal()
                .text_xs()
                .text_color(success)
                .child(format!("● FFmpeg 已就绪  ({})", path.display()))
        } else {
            div()
                .w_full()
                .min_w_0()
                .whitespace_normal()
                .text_xs()
                .text_color(warning)
                .child("● 未检测到 FFmpeg（配置后可解锁 1080p/4K 音视频自动合并）")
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
            .child(host_card)
    }
}

impl Render for SettingsPage {
    fn render(&mut self, _: &mut Window, cx: &mut Context<Self>) -> impl IntoElement {
        let active_sec = self.store.read(cx).active_settings_section;
        let bg = cx.theme().background;

        let content = match active_sec {
            SettingsSection::General => self.render_general_section(cx),
            SettingsSection::Download => self.render_download_section(cx),
            SettingsSection::Proxy => self.render_proxy_section(cx),
            SettingsSection::Streaming => self.render_streaming_section(cx),
            SettingsSection::Browser => self.render_browser_section(cx),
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
