#![cfg_attr(not(debug_assertions), windows_subsystem = "windows")]

mod bridge;
mod store;
mod views;
mod window_mgr;

use crate::bridge::launch_background_engine;
use crate::store::{AppStore, SettingsSection};
use crate::views::new_task_modal::NewTaskPrefill;
use neojet_core::{ProtocolKind, UiCommand};
use neojet_ipc::{
    BrowserTaskPayload, DEFAULT_IPC_PORT, IpcUiEvent, is_supported_task_target,
    post_ipc_open_settings_sync, post_ipc_task_sync, try_notify_existing_instance,
};
use neojet_platform::{PlatformEvent, start_platform_services};
use gpui_kit::*;
use std::path::PathBuf;

fn normalize_cli_target(raw: &str) -> String {
    let trimmed = raw.trim().trim_matches('"');
    let lower = trimmed.to_ascii_lowercase();
    if lower.ends_with(".torrent")
        && !lower.starts_with("http://")
        && !lower.starts_with("https://")
        && !lower.starts_with("file://")
    {
        let p = PathBuf::from(trimmed);
        let abs = if p.is_absolute() {
            p
        } else {
            std::env::current_dir()
                .map(|cwd| cwd.join(&p))
                .unwrap_or(p)
        };
        let resolved = std::fs::canonicalize(&abs).unwrap_or(abs);
        return resolved
            .to_string_lossy()
            .trim_start_matches(r"\\?\")
            .to_string();
    }
    trimmed.to_string()
}

fn parse_startup_payload() -> Option<BrowserTaskPayload> {
    let args: Vec<String> = std::env::args().skip(1).collect();
    let mut i = 0;
    while i < args.len() {
        if args[i] == "--task-file" {
            if let Some(path_str) = args.get(i + 1) {
                let path = PathBuf::from(path_str);
                if let Ok(bytes) = std::fs::read(&path) {
                    let _ = std::fs::remove_file(&path);
                    if let Ok(payload) = serde_json::from_slice::<BrowserTaskPayload>(&bytes) {
                        return Some(payload);
                    }
                }
            }
            i += 2;
            continue;
        }
        let normalized = normalize_cli_target(&args[i]);
        if is_supported_task_target(&normalized) {
            return Some(BrowserTaskPayload {
                url: normalized,
                auto_start: false,
                ..Default::default()
            });
        }
        i += 1;
    }
    None
}

fn main() {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info")),
        )
        .init();

    let startup_open_settings = std::env::args().skip(1).any(|a| a == "--open-settings");
    let startup_payload = parse_startup_payload();

    // 单实例检查：若已有 Neojet 正在运行，直接通过本地 IPC 唤醒它并移交完整任务载荷或打开设置页
    if startup_open_settings && post_ipc_open_settings_sync(DEFAULT_IPC_PORT) {
        tracing::info!("已通知运行中的 Neojet 实例打开全局设置页面。");
        return;
    } else if let Some(ref payload) = startup_payload {
        if post_ipc_task_sync(DEFAULT_IPC_PORT, payload) {
            tracing::info!("已将启动任务移交运行中的 Neojet 实例。");
            return;
        }
    } else if try_notify_existing_instance(DEFAULT_IPC_PORT, None) {
        tracing::info!("检测到已有 Neojet 实例正在运行，已唤醒主实例。");
        return;
    }

    // 幂等注册 Chrome / Edge Native Messaging Host
    if let Ok(manifest_path) = neojet_ipc::register_native_messaging_host_for_sibling() {
        tracing::info!("已同步浏览器 Native Messaging 宿主配置: {}", manifest_path.display());
    }

    let mut boot = match launch_background_engine() {
        Ok(b) => b,
        Err(err) => {
            eprintln!("Neojet 下载引擎初始化失败: {err:#}");
            std::process::exit(1);
        }
    };

    if boot.preferences.associate_torrent_files {
        if let Err(e) = neojet_platform::sync_torrent_file_association(true) {
            tracing::warn!("同步 .torrent 文件关联失败: {e}");
        }
    }

    let (dummy_tx, dummy_rx) = tokio::sync::mpsc::unbounded_channel();
    drop(dummy_tx);
    let mut ipc_rx = std::mem::replace(&mut boot.ipc_rx, dummy_rx);

    let (platform_ctrl, mut platform_rx) =
        start_platform_services(boot.preferences.clipboard_monitoring);
    let initial_theme_dark = boot.preferences.theme_mode.is_dark();
    let engine_for_quit = boot.handle.clone();
    let platform_for_quit = platform_ctrl.clone();

    gpui_kit::application()
        .with_assets(gpui_kit::assets::AllAssets)
        .run(move |cx| {
            gpui_kit::init(cx);
            let init_mode = if initial_theme_dark {
                gpui_kit::component::ThemeMode::Dark
            } else {
                gpui_kit::component::ThemeMode::Light
            };
            gpui_kit::component::Theme::change(init_mode, None, cx);

            cx.on_app_quit(move |_| {
                let engine = engine_for_quit.clone();
                let platform = platform_for_quit.clone();
                async move {
                    platform.shutdown();
                    let _ = engine.send(UiCommand::Shutdown);
                }
            })
            .detach();

            let store = cx.new(|cx| AppStore::new(boot, platform_ctrl, cx));

            if startup_open_settings {
                store.update(cx, |s, _| {
                    s.open_settings_page(Some(SettingsSection::Browser));
                });
                window_mgr::ensure_main_window_visible(store.clone(), cx);
            } else if let Some(payload) = startup_payload.clone() {
                let is_bt = ProtocolKind::detect(&payload.url) == ProtocolKind::BitTorrent;
                if payload.ytdlp_extract {
                    window_mgr::show_main_and_open_ytdlp(
                        store.clone(),
                        NewTaskPrefill::from(payload),
                        cx,
                    );
                } else if !is_bt
                    && (payload.auto_start || store.read(cx).preferences.browser_silent_download)
                {
                    store
                        .read(cx)
                        .submit_new_task(payload.into_create_task_req());
                    window_mgr::ensure_main_window_visible(store.clone(), cx);
                } else {
                    window_mgr::show_main_and_open_new_task(
                        store.clone(),
                        NewTaskPrefill::from(payload),
                        cx,
                    );
                }
            } else {
                window_mgr::ensure_main_window_visible(store.clone(), cx);
            }
            if store.read(cx).preferences.show_dropzone {
                window_mgr::open_dropzone_window(store.clone(), cx);
            }

            // 1. 订阅原生平台层事件流
            let store_for_platform = store.clone();
            cx.spawn(async move |cx| {
                while let Some(ev) = platform_rx.recv().await {
                    let should_quit = matches!(ev, PlatformEvent::QuitApp);
                    cx.update(|cx| match ev {
                        PlatformEvent::ShowMainWindow => {
                            window_mgr::ensure_main_window_visible(
                                store_for_platform.clone(),
                                cx,
                            );
                        }
                        PlatformEvent::ToggleDropZone => {
                            window_mgr::toggle_dropzone_window(store_for_platform.clone(), cx);
                        }
                        PlatformEvent::OpenNewTaskModal(maybe_url) => {
                            window_mgr::show_main_and_open_new_task(
                                store_for_platform.clone(),
                                NewTaskPrefill::from_url_opt(maybe_url),
                                cx,
                            );
                        }
                        PlatformEvent::StartAllTasks => {
                            store_for_platform.read(cx).resume_all();
                        }
                        PlatformEvent::PauseAllTasks => {
                            store_for_platform.read(cx).pause_all();
                        }
                        PlatformEvent::DropZoneHoverChanged(hovering) => {
                            store_for_platform.update(cx, |s, cx| {
                                s.dropzone_hover_active = hovering;
                                cx.notify();
                            });
                        }
                        PlatformEvent::OpenSettings => {
                            window_mgr::show_main_and_open_settings(
                                store_for_platform.clone(),
                                None,
                                cx,
                            );
                        }
                        PlatformEvent::QuitApp => {
                            store_for_platform.update(cx, |s, cx| {
                                s.quit_app(cx);
                            });
                        }
                    });

                    if should_quit {
                        break;
                    }
                }
            })
            .detach();

            // 2. 订阅浏览器扩展与单实例唤醒 IPC 事件流
            let store_for_ipc = store;
            cx.spawn(async move |cx| {
                while let Some(ipc_ev) = ipc_rx.recv().await {
                    cx.update(|cx| match ipc_ev {
                        IpcUiEvent::FocusMainWindow => {
                            window_mgr::ensure_main_window_visible(store_for_ipc.clone(), cx);
                        }
                        IpcUiEvent::OpenSettings => {
                            window_mgr::show_main_and_open_settings(
                                store_for_ipc.clone(),
                                Some(SettingsSection::Browser),
                                cx,
                            );
                        }
                        IpcUiEvent::BrowserTaskReceived(payload) => {
                            let is_bt =
                                ProtocolKind::detect(&payload.url) == ProtocolKind::BitTorrent;
                            let silent_dl = !is_bt
                                && (payload.auto_start
                                    || store_for_ipc.read(cx).preferences.browser_silent_download);
                            if payload.ytdlp_extract {
                                window_mgr::show_main_and_open_ytdlp(
                                    store_for_ipc.clone(),
                                    NewTaskPrefill::from(payload),
                                    cx,
                                );
                            } else if silent_dl {
                                store_for_ipc.update(cx, |s, cx| {
                                    s.close_settings_page();
                                    cx.notify();
                                });
                                store_for_ipc
                                    .read(cx)
                                    .submit_new_task(payload.into_create_task_req());
                                window_mgr::ensure_main_window_visible(store_for_ipc.clone(), cx);
                            } else {
                                window_mgr::show_main_and_open_new_task(
                                    store_for_ipc.clone(),
                                    NewTaskPrefill::from(payload),
                                    cx,
                                );
                            }
                        }
                    });
                }
            })
            .detach();
        });
}
