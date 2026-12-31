use crate::store::{AppStore, SettingsSection, SidebarFilter};
use crate::views::{
    bt_select_modal::open_bt_select_dialog,
    drop_zone::DropZoneView,
    main_window::MainWindow,
    new_task_modal::{NewTaskPrefill, open_new_task_dialog},
    ytdlp_modal::open_ytdlp_dialog,
};
use neojet_core::{CloseWindowAction, ProtocolKind};
use neojet_platform::win_dropzone::{
    bring_window_to_front, extract_hwnd, hide_window_to_tray, invalidate_dropzone_window,
};
use gpui_kit::assets::IconName;
use gpui_kit::component::{
    ActiveTheme as _, Icon, Sizable as _, WindowExt as _,
    button::{Button, ButtonVariants as _},
    checkbox::Checkbox,
    dialog::{DialogClose, DialogFooter},
    h_flex, v_flex,
};
use gpui_kit::*;
use std::cell::Cell;
use std::rc::Rc;

pub const DROPZONE_IDLE_WIDTH: f32 = 60.0;
pub const DROPZONE_IDLE_HEIGHT: f32 = 60.0;
pub const DROPZONE_ACTIVE_WIDTH: f32 = 116.0;
pub const DROPZONE_ACTIVE_HEIGHT: f32 = 82.0;

/// 打开或激活主窗口（单通道防重入；若挂有 `pending_prefill` 则在窗口就绪或激活时立即弹出新建任务框并强制重绘）
pub fn ensure_main_window_visible(store: Entity<AppStore>, cx: &mut App) {
    let existing = store.read(cx).main_window;
    if let Some(handle) = existing {
        let store_for_win = store.clone();
        let alive = handle
            .update(cx, move |_, window, cx| {
                if let Some(hwnd) = extract_hwnd(window) {
                    bring_window_to_front(hwnd);
                }
                window.activate_window();

                let (maybe_prefill, maybe_ytdlp, show_settings) = store_for_win.update(cx, |s, _| {
                    (
                        s.pending_prefill.take(),
                        s.pending_ytdlp_prefill.take(),
                        s.show_settings_page,
                    )
                });
                if let Some(yt_prefill) = maybe_ytdlp {
                    if window.has_active_dialog(cx) {
                        window.close_all_dialogs(cx);
                    }
                    open_ytdlp_dialog(store_for_win, Some(yt_prefill), window, cx);
                } else if let Some(prefill) = maybe_prefill {
                    if window.has_active_dialog(cx) {
                        window.close_all_dialogs(cx);
                    }
                    if prefill
                        .url
                        .as_deref()
                        .is_some_and(|u| ProtocolKind::detect(u) == ProtocolKind::BitTorrent)
                    {
                        open_bt_select_dialog(store_for_win, prefill, window, cx);
                    } else {
                        open_new_task_dialog(store_for_win, prefill, window, cx);
                    }
                } else if show_settings && window.has_active_dialog(cx) {
                    window.close_all_dialogs(cx);
                }
                window.refresh();
            })
            .is_ok();
        if alive {
            return;
        }
        store.update(cx, |s, _| {
            s.main_window = None;
        });
    }

    if store.read(cx).opening_main_window {
        return;
    }

    store.update(cx, |s, _| {
        s.opening_main_window = true;
    });

    let bounds = Bounds::centered(None, size(px(1140.), px(720.)), cx);
    let options = WindowOptions {
        window_bounds: Some(WindowBounds::Windowed(bounds)),
        titlebar: Some(TitlebarOptions {
            title: Some("Neojet - 多线程极速下载器".into()),
            ..Default::default()
        }),
        window_min_size: Some(size(px(820.), px(520.))),
        ..Default::default()
    };

    let store_for_build = store.clone();
    let open_task = gpui_kit::open_window(options, cx, move |window, cx| {
        install_main_window_close_handler(store_for_build.clone(), window, cx);
        cx.new(|cx| MainWindow::new(store_for_build, window, cx))
    });

    cx.spawn(async move |cx| {
        match open_task.await {
            Ok((win_handle, _)) => {
                let (maybe_prefill, maybe_ytdlp) = store.update(cx, |s, cx| {
                    s.main_window = Some(win_handle);
                    s.opening_main_window = false;
                    cx.notify();
                    (s.pending_prefill.take(), s.pending_ytdlp_prefill.take())
                });

                cx.update(|cx| {
                    let store_for_dlg = store.clone();
                    let _ = win_handle.update(cx, move |_, window, cx| {
                        if let Some(hwnd) = extract_hwnd(window) {
                            bring_window_to_front(hwnd);
                        }
                        window.activate_window();
                        if let Some(yt_prefill) = maybe_ytdlp {
                            open_ytdlp_dialog(store_for_dlg, Some(yt_prefill), window, cx);
                        } else if let Some(prefill) = maybe_prefill {
                            if prefill.url.as_deref().is_some_and(|u| {
                                ProtocolKind::detect(u) == ProtocolKind::BitTorrent
                            }) {
                                open_bt_select_dialog(store_for_dlg, prefill, window, cx);
                            } else {
                                open_new_task_dialog(store_for_dlg, prefill, window, cx);
                            }
                        }
                        window.refresh();
                    });
                });
            }
            Err(_) => {
                let _ = store.update(cx, |s, _| {
                    s.opening_main_window = false;
                });
            }
        }
    })
    .detach();
}

/// 登记待弹出的新建下载任务载荷，并立即唤醒（或冷启动创建）主窗口弹出对话框
pub fn show_main_and_open_new_task(
    store: Entity<AppStore>,
    prefill: NewTaskPrefill,
    cx: &mut App,
) {
    store.update(cx, |s, cx| {
        s.show_settings_page = false;
        s.pending_prefill = Some(prefill);
        cx.notify();
    });
    ensure_main_window_visible(store, cx);
}

/// 登记待解析的网页视频载荷，并立即唤醒（或冷启动创建）主窗口打开 yt-dlp 解析对话框
pub fn show_main_and_open_ytdlp(
    store: Entity<AppStore>,
    prefill: NewTaskPrefill,
    cx: &mut App,
) {
    store.update(cx, |s, cx| {
        s.show_settings_page = false;
        s.pending_ytdlp_prefill = Some(prefill);
        cx.notify();
    });
    ensure_main_window_visible(store, cx);
}

/// 唤醒（或创建）主窗口并直接切换到全局设置页面
pub fn show_main_and_open_settings(
    store: Entity<AppStore>,
    section: Option<SettingsSection>,
    cx: &mut App,
) {
    store.update(cx, |s, cx| {
        s.open_settings_page(section);
        cx.notify();
    });
    ensure_main_window_visible(store, cx);
}

/// 显式设置悬浮窗显隐状态并持久化至全局设置
pub fn set_dropzone_visible(store: Entity<AppStore>, visible: bool, cx: &mut App) {
    let existing = store.update(cx, |s, cx| {
        s.preferences.show_dropzone = visible;
        let _ = s.storage.save_preferences(&s.preferences);
        cx.notify();
        s.dropzone_window
    });

    if !visible {
        if let Some(handle) = existing {
            let _ = handle.update(cx, |_, window, _| {
                window.remove_window();
            });
        }
        store.update(cx, |s, cx| {
            s.dropzone_window = None;
            s.opening_dropzone_window = false;
            cx.notify();
        });
        return;
    }

    if existing.is_none() && !store.read(cx).opening_dropzone_window {
        open_dropzone_window(store, cx);
    }
}

/// 切换桌面全局置顶悬浮窗 (Drop Zone) 的显示与隐藏
pub fn toggle_dropzone_window(store: Entity<AppStore>, cx: &mut App) {
    let s = store.read(cx);
    let next = s.dropzone_window.is_none() && !s.opening_dropzone_window;
    set_dropzone_visible(store, next, cx);
}

/// 在主显示器右上角区域创建全局置顶无边框透明悬浮窗
pub fn open_dropzone_window(store: Entity<AppStore>, cx: &mut App) {
    {
        let s = store.read(cx);
        if s.dropzone_window.is_some() || s.opening_dropzone_window {
            return;
        }
    }
    store.update(cx, |s, _| {
        s.opening_dropzone_window = true;
    });

    let has_active = store.read(cx).count_by_filter(&SidebarFilter::Active) > 0;
    let win_size = if has_active {
        size(px(DROPZONE_ACTIVE_WIDTH), px(DROPZONE_ACTIVE_HEIGHT))
    } else {
        size(px(DROPZONE_IDLE_WIDTH), px(DROPZONE_IDLE_HEIGHT))
    };
    let default_origin = cx
        .primary_display()
        .map(|disp| {
            let b = disp.bounds();
            point(
                b.origin.x + b.size.width - px(DROPZONE_ACTIVE_WIDTH) - px(48.),
                b.origin.y + px(88.),
            )
        })
        .unwrap_or_else(|| point(px(960.), px(96.)));

    let options = WindowOptions {
        window_bounds: Some(WindowBounds::Windowed(Bounds::new(default_origin, win_size))),
        titlebar: None,
        focus: false,
        show: true,
        kind: WindowKind::PopUp,
        is_movable: true,
        is_resizable: false,
        is_minimizable: false,
        window_min_size: Some(size(px(32.), px(32.))),
        window_background: WindowBackgroundAppearance::Transparent,
        ..Default::default()
    };

    let store_for_view = store.clone();
    let open_task = cx.open_window(options, move |window, cx| {
        cx.new(|cx| DropZoneView::new(store_for_view, window, cx))
    });
    cx.spawn(async move |cx| {
        match open_task.await {
            Ok(win_handle) => {
                let any_handle: AnyWindowHandle = win_handle.into();
                let _ = store.update(cx, |s, cx| {
                    s.opening_dropzone_window = false;
                    s.dropzone_window = Some(any_handle);
                    cx.notify();
                });
                let maybe_hwnd = cx.update(|cx| {
                    win_handle
                        .update(cx, |view, window, cx| {
                            view.schedule_geometry_sync(window, cx);
                            window.refresh();
                            extract_hwnd(window)
                        })
                        .ok()
                        .flatten()
                });
                if let Some(hwnd) = maybe_hwnd {
                    invalidate_dropzone_window(hwnd);
                }
            }
            Err(_) => {
                let _ = store.update(cx, |s, _| {
                    s.opening_dropzone_window = false;
                });
            }
        }
    })
    .detach();
}

struct ClosePromptGuard(Rc<Cell<bool>>);

impl Drop for ClosePromptGuard {
    fn drop(&mut self) {
        self.0.set(false);
    }
}

fn install_main_window_close_handler(
    store: Entity<AppStore>,
    window: &mut Window,
    cx: &App,
) {
    let prompt_open = Rc::new(Cell::new(false));
    window.on_window_should_close(cx, move |window, cx| {
        let (is_quitting, remember, action) = {
            let s = store.read(cx);
            (
                s.is_quitting,
                s.preferences.close_remember_choice,
                s.preferences.close_window_action,
            )
        };
        if is_quitting {
            return true;
        }
        if remember {
            match action {
                CloseWindowAction::MinimizeToTray => {
                    minimize_main_window_to_tray(window, cx);
                    return false;
                }
                CloseWindowAction::ExitApp => {
                    window.close_all_dialogs(cx);
                    store.update(cx, |s, cx| {
                        s.quit_app(cx);
                    });
                    return true;
                }
            }
        }
        if !prompt_open.get() {
            open_close_confirm_dialog(store.clone(), prompt_open.clone(), window, cx);
            window.refresh();
        }
        false
    });
}

fn minimize_main_window_to_tray(window: &mut Window, cx: &mut App) {
    window.close_all_dialogs(cx);
    if let Some(hwnd) = extract_hwnd(window) {
        hide_window_to_tray(hwnd);
    } else {
        window.minimize_window();
    }
}

fn persist_close_choice(store: &Entity<AppStore>, action: CloseWindowAction, cx: &mut App) {
    store.update(cx, |s, cx| {
        s.preferences.close_remember_choice = true;
        s.preferences.close_window_action = action;
        let _ = s.storage.save_preferences(&s.preferences);
        cx.notify();
    });
}

fn open_close_confirm_dialog(
    store: Entity<AppStore>,
    prompt_open: Rc<Cell<bool>>,
    window: &mut Window,
    cx: &mut App,
) {
    prompt_open.set(true);
    let guard = Rc::new(ClosePromptGuard(prompt_open.clone()));
    let remember_flag = Rc::new(Cell::new(false));

    window.open_dialog(cx, move |dialog, _, cx| {
        let _guard = guard.clone();
        let active_count = store.read(cx).count_by_filter(&SidebarFilter::Active);
        let detail_text = if active_count > 0 {
            format!(
                "当前仍有 {active_count} 个任务正在下载：最小化到托盘可在后台继续高速下载；退出程序将自动保存当前断点进度。"
            )
        } else {
            "最小化到系统托盘后仍可继续监听剪贴板与浏览器下载请求，点击右下角托盘图标或桌面悬浮窗即可随时恢复主窗口。"
                .to_string()
        };

        let fg = cx.theme().foreground;
        let muted = cx.theme().muted_foreground;
        let warning = cx.theme().warning;

        let store_min = store.clone();
        let store_quit = store.clone();
        let store_ok = store.clone();
        let prompt_for_min = prompt_open.clone();
        let prompt_for_quit = prompt_open.clone();
        let prompt_for_ok = prompt_open.clone();
        let remember_for_cb = remember_flag.clone();
        let remember_for_min = remember_flag.clone();
        let remember_for_quit = remember_flag.clone();
        let remember_for_ok = remember_flag.clone();

        let body = v_flex()
            .w_full()
            .gap_3()
            .child(
                h_flex()
                    .w_full()
                    .gap_2()
                    .items_start()
                    .child(Icon::new(IconName::Info).small().text_color(warning))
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
                                    .text_color(fg)
                                    .child("点击关闭按钮后，您希望将 Neojet 最小化到系统托盘还是退出程序？"),
                            )
                            .child(
                                div()
                                    .w_full()
                                    .min_w_0()
                                    .whitespace_normal()
                                    .text_xs()
                                    .text_color(muted)
                                    .child(detail_text),
                            ),
                    ),
            )
            .child(
                h_flex()
                    .w_full()
                    .pt_1()
                    .gap_2()
                    .items_center()
                    .child(
                        Checkbox::new("close-dlg-remember")
                            .small()
                            .label("记住我的选择，不再询问")
                            .checked(remember_flag.get())
                            .on_click(move |checked, window, _| {
                                remember_for_cb.set(*checked);
                                window.refresh();
                            }),
                    )
                    .child(
                        div()
                            .text_xs()
                            .text_color(muted)
                            .child("（可在全局设置中更改）"),
                    ),
            );

        let footer = DialogFooter::new()
            .child(DialogClose::new().trigger(|btn| btn.small().label("取消")))
            .child(
                Button::new("close-dlg-minimize")
                    .primary()
                    .small()
                    .icon(Icon::new(IconName::WindowMinimize))
                    .label("最小化到托盘")
                    .on_click(move |_, window, cx| {
                        prompt_for_min.set(false);
                        if remember_for_min.get() {
                            persist_close_choice(&store_min, CloseWindowAction::MinimizeToTray, cx);
                        }
                        minimize_main_window_to_tray(window, cx);
                    }),
            )
            .child(
                Button::new("close-dlg-quit")
                    .danger()
                    .small()
                    .icon(Icon::new(IconName::Power))
                    .label("退出程序")
                    .on_click(move |_, window, cx| {
                        prompt_for_quit.set(false);
                        if remember_for_quit.get() {
                            persist_close_choice(&store_quit, CloseWindowAction::ExitApp, cx);
                        }
                        window.close_all_dialogs(cx);
                        store_quit.update(cx, |s, cx| {
                            s.quit_app(cx);
                        });
                    }),
            );

        dialog
            .title("关闭主窗口")
            .w(px(450.))
            .centered()
            .on_ok(move |_, window, cx| {
                prompt_for_ok.set(false);
                if remember_for_ok.get() {
                    persist_close_choice(&store_ok, CloseWindowAction::MinimizeToTray, cx);
                }
                minimize_main_window_to_tray(window, cx);
                false
            })
            .child(body)
            .footer(footer)
    });
}
