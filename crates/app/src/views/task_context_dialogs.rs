use crate::store::{AppStore, format_bytes};
use neojet_core::{DownloadTask, ProtocolKind, TaskUpdateCheckResult, TaskUpdateStatus};
use gpui_kit::assets::IconName;
use gpui_kit::component::{
    ActiveTheme as _, Disableable as _, Icon, Sizable as _, WindowExt as _,
    button::{Button, ButtonVariants as _},
    dialog::{DialogClose, DialogFooter},
    h_flex,
    input::{Input, InputState},
    progress::Progress,
    v_flex,
};
use gpui_kit::prelude::FluentBuilder as _;
use gpui_kit::*;
use std::cell::{Cell, RefCell};
use std::rc::Rc;

/// 打开「重命名任务及本地文件」对话框
pub fn open_rename_task_dialog(
    store: Entity<AppStore>,
    task: DownloadTask,
    window: &mut Window,
    cx: &mut App,
) {
    let task_id = task.id;
    let original_name = task.file_name.clone();
    let save_dir_str = task.save_dir.to_string_lossy().into_owned();

    let name_input = cx.new(|cx| {
        InputState::new(window, cx)
            .placeholder("请输入新文件名（含扩展名）")
            .default_value(original_name.clone())
    });

    let err_msg: Rc<RefCell<Option<String>>> = Rc::new(RefCell::new(None));
    let submitting: Rc<Cell<bool>> = Rc::new(Cell::new(false));

    window.open_dialog(cx, move |dialog, _, cx| {
        let store_s = store.clone();
        let input_s = name_input.clone();
        let err_s = err_msg.clone();
        let busy_s = submitting.clone();
        let orig_s = original_name.clone();

        let submit_fn: Rc<dyn Fn(&mut Window, &mut App) -> bool> =
            Rc::new(move |window: &mut Window, cx: &mut App| -> bool {
                if busy_s.get() {
                    return false;
                }
                let raw = input_s.read(cx).value().to_string();
                let clean = raw.trim().to_string();
                if clean.is_empty() {
                    *err_s.borrow_mut() = Some("文件名不能为空".into());
                    window.refresh();
                    return false;
                }
                if clean == orig_s {
                    window.close_dialog(cx);
                    return false;
                }

                busy_s.set(true);
                *err_s.borrow_mut() = None;
                let engine = store_s.read(cx).engine.clone();
                let win_handle = window.window_handle();
                let err_cb = err_s.clone();
                let busy_cb = busy_s.clone();

                cx.spawn(async move |cx| {
                    let res = engine.rename_task(task_id, clean).await;
                    let _ = cx.update_window(win_handle, |_, window, cx| {
                        busy_cb.set(false);
                        match res {
                            Ok(_) => {
                                window.close_dialog(cx);
                            }
                            Err(e) => {
                                *err_cb.borrow_mut() = Some(e.to_string());
                                window.refresh();
                            }
                        }
                    });
                })
                .detach();

                false
            });

        let submit_btn = submit_fn.clone();
        let submit_ok = submit_fn;
        let is_busy = submitting.get();
        let current_err = err_msg.borrow().clone();

        let muted = cx.theme().muted_foreground;
        let danger = cx.theme().danger;

        let mut body = v_flex()
            .gap_3()
            .w_full()
            .child(
                v_flex()
                    .gap_1()
                    .w_full()
                    .child(div().text_xs().text_color(muted).child("所在目录"))
                    .child(
                        div()
                            .text_xs()
                            .text_color(cx.theme().foreground)
                            .overflow_hidden()
                            .child(save_dir_str.clone()),
                    ),
            )
            .child(
                v_flex()
                    .gap_1()
                    .w_full()
                    .child(div().text_xs().text_color(muted).child("新文件名"))
                    .child(Input::new(&name_input)),
            );

        if let Some(err) = current_err {
            body = body.child(div().text_xs().text_color(danger).child(err));
        }

        let footer = DialogFooter::new()
            .child(DialogClose::new().trigger(|btn| btn.small().label("取消")))
            .child(
                Button::new("confirm-rename-task")
                    .primary()
                    .small()
                    .disabled(is_busy)
                    .icon(Icon::new(IconName::Pencil))
                    .label(if is_busy { "重命名中..." } else { "确认重命名" })
                    .on_click(move |_, window, cx| {
                        submit_btn(window, cx);
                    }),
            );

        dialog
            .title("重命名文件")
            .w(px(460.))
            .centered()
            .on_ok(move |_, window, cx| submit_ok(window, cx))
            .child(body)
            .footer(footer)
    });
}

enum CheckUpdateState {
    Checking,
    Ready(TaskUpdateCheckResult),
    Failed(String),
}

/// 打开「检查文件更新」对话框，连接服务器比对 ETag / Last-Modified / 文件大小
pub fn open_check_update_dialog(
    store: Entity<AppStore>,
    task: DownloadTask,
    window: &mut Window,
    cx: &mut App,
) {
    let task_id = task.id;
    let state = Rc::new(RefCell::new(CheckUpdateState::Checking));

    let spawn_check = Rc::new({
        let store = store.clone();
        let state = state.clone();
        move |window: &mut Window, cx: &mut App| {
            *state.borrow_mut() = CheckUpdateState::Checking;
            let engine = store.read(cx).engine.clone();
            let win_handle = window.window_handle();
            let state_cb = state.clone();
            cx.spawn(async move |cx| {
                let res = engine.check_task_update(task_id).await;
                let _ = cx.update_window(win_handle, |_, window, _| {
                    *state_cb.borrow_mut() = match res {
                        Ok(info) => CheckUpdateState::Ready(info),
                        Err(e) => CheckUpdateState::Failed(e.to_string()),
                    };
                    window.refresh();
                });
            })
            .detach();
            window.refresh();
        }
    });

    spawn_check(window, cx);

    let local_size = task
        .total_size
        .or_else(|| (task.downloaded_size > 0).then_some(task.downloaded_size));
    let local_lm = task.last_modified.clone();
    let local_etag = task.etag.clone();
    let file_name = task.file_name.clone();
    let protocol = task.protocol;

    window.open_dialog(cx, move |dialog, _, cx| {
        let fg = cx.theme().foreground;
        let muted = cx.theme().muted_foreground;
        let border = cx.theme().border;
        let card_bg = cx.theme().muted.opacity(0.35);

        let mut body = v_flex().gap_3().w_full().child(
            div()
                .text_sm()
                .font_weight(FontWeight::MEDIUM)
                .text_color(fg)
                .overflow_hidden()
                .child(file_name.clone()),
        );

        let mut footer =
            DialogFooter::new().child(DialogClose::new().trigger(|btn| btn.small().label("关闭")));

        match &*state.borrow() {
            CheckUpdateState::Checking => {
                body = body.child(
                    v_flex()
                        .w_full()
                        .p_3()
                        .gap_2()
                        .rounded(px(6.))
                        .border_1()
                        .border_color(border)
                        .bg(card_bg)
                        .child(
                            div()
                                .text_xs()
                                .text_color(muted)
                                .child("正在连接服务器检查远程文件版本信息..."),
                        )
                        .child(
                            Progress::new("check-update-progress")
                                .small()
                                .value(45.0)
                                .loading(true),
                        ),
                );
            }
            CheckUpdateState::Failed(err_msg) => {
                let danger = cx.theme().danger;
                body = body.child(
                    h_flex()
                        .w_full()
                        .p_3()
                        .gap_2()
                        .items_start()
                        .rounded(px(6.))
                        .border_1()
                        .border_color(danger.opacity(0.4))
                        .bg(danger.opacity(0.08))
                        .child(Icon::new(IconName::Info).small().text_color(danger))
                        .child(
                            div()
                                .flex_1()
                                .text_xs()
                                .text_color(danger)
                                .child(format!("检查更新失败：{err_msg}")),
                        ),
                );

                let retry_fn = spawn_check.clone();
                footer = footer.child(
                    Button::new("check-update-retry")
                        .outline()
                        .small()
                        .icon(Icon::new(IconName::RefreshCw))
                        .label("重试")
                        .on_click(move |_, window, cx| {
                            retry_fn(window, cx);
                        }),
                );
            }
            CheckUpdateState::Ready(res) => {
                let (accent, icon_name, badge_title) = match res.status {
                    TaskUpdateStatus::Updated => (
                        cx.theme().warning,
                        IconName::RefreshCw,
                        "发现远程文件更新",
                    ),
                    TaskUpdateStatus::UpToDate => (
                        cx.theme().success,
                        IconName::CircleCheck,
                        "已是最新版本",
                    ),
                    TaskUpdateStatus::Indeterminate => (
                        cx.theme().info,
                        IconName::Info,
                        "无法自动判断",
                    ),
                    TaskUpdateStatus::NotApplicable => (
                        cx.theme().info,
                        IconName::Info,
                        "不适用元数据检查",
                    ),
                };

                body = body.child(
                    h_flex()
                        .w_full()
                        .p_3()
                        .gap_2()
                        .items_start()
                        .rounded(px(6.))
                        .border_1()
                        .border_color(accent.opacity(0.4))
                        .bg(accent.opacity(0.09))
                        .child(Icon::new(icon_name).small().text_color(accent))
                        .child(
                            v_flex()
                                .flex_1()
                                .gap_1()
                                .child(
                                    div()
                                        .text_xs()
                                        .font_weight(FontWeight::SEMIBOLD)
                                        .text_color(accent)
                                        .child(badge_title),
                                )
                                .child(div().text_xs().text_color(fg).child(res.summary.clone())),
                        ),
                );

                if matches!(protocol, ProtocolKind::Http | ProtocolKind::Ftp) {
                    let fmt_size = |v: Option<u64>| v.map(format_bytes).unwrap_or_else(|| "未知".into());
                    let fmt_opt = |v: Option<&str>| {
                        v.filter(|s| !s.trim().is_empty())
                            .map(ToOwned::to_owned)
                            .unwrap_or_else(|| "--".into())
                    };

                    body = body.child(
                        v_flex()
                            .w_full()
                            .p_3()
                            .gap_2()
                            .rounded(px(6.))
                            .border_1()
                            .border_color(border)
                            .bg(card_bg)
                            .child(compare_row(
                                "文件大小",
                                fmt_size(local_size),
                                fmt_size(res.remote_size),
                                muted,
                                fg,
                            ))
                            .child(compare_row(
                                "服务器时间",
                                fmt_opt(local_lm.as_deref()),
                                fmt_opt(res.remote_last_modified.as_deref()),
                                muted,
                                fg,
                            ))
                            .when(protocol == ProtocolKind::Http, |this| {
                                this.child(compare_row(
                                    "ETag",
                                    fmt_opt(local_etag.as_deref()),
                                    fmt_opt(res.remote_etag.as_deref()),
                                    muted,
                                    fg,
                                ))
                            }),
                    );
                }

                if res.status == TaskUpdateStatus::Updated {
                    let s = store.clone();
                    footer = footer.child(
                        Button::new("check-update-redownload")
                            .primary()
                            .small()
                            .icon(Icon::new(IconName::RotateCcw))
                            .label("立即重新下载")
                            .on_click(move |_, window, cx| {
                                s.read(cx).redownload_task(task_id);
                                window.close_dialog(cx);
                            }),
                    );
                } else if res.status == TaskUpdateStatus::Indeterminate {
                    let s = store.clone();
                    footer = footer.child(
                        Button::new("check-update-force-redownload")
                            .outline()
                            .small()
                            .icon(Icon::new(IconName::RotateCcw))
                            .label("仍然重新下载")
                            .on_click(move |_, window, cx| {
                                s.read(cx).redownload_task(task_id);
                                window.close_dialog(cx);
                            }),
                    );
                }
            }
        }

        dialog
            .title("检查文件更新")
            .w(px(500.))
            .centered()
            .child(body)
            .footer(footer)
    });
}

fn compare_row(
    label: &'static str,
    local_val: String,
    remote_val: String,
    muted: Hsla,
    fg: Hsla,
) -> Div {
    let diff = local_val != remote_val;
    v_flex()
        .gap_0p5()
        .w_full()
        .child(div().text_xs().text_color(muted).child(label))
        .child(
            h_flex()
                .gap_2()
                .w_full()
                .text_xs()
                .child(
                    div()
                        .flex_1()
                        .overflow_hidden()
                        .text_color(muted)
                        .child(format!("本地：{local_val}")),
                )
                .child(
                    div()
                        .flex_1()
                        .overflow_hidden()
                        .font_weight(if diff {
                            FontWeight::SEMIBOLD
                        } else {
                            FontWeight::NORMAL
                        })
                        .text_color(fg)
                        .child(format!("服务器：{remote_val}")),
                ),
        )
}
