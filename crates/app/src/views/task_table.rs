use crate::store::{
    AppStore, format_bytes, format_eta, reveal_task_in_folder, status_label,
};
use crate::views::new_task_modal::{NewTaskPrefill, open_new_task_dialog};
use crate::views::task_context_dialogs::{open_check_update_dialog, open_rename_task_dialog};
use neojet_core::{ProtocolKind, TaskStatus};
use gpui_kit::assets::IconName;
use gpui_kit::component::{
    ActiveTheme as _, Icon, Sizable as _,
    button::{Button, ButtonVariants as _},
    h_flex,
    menu::{ContextMenuExt as _, PopupMenuItem},
    progress::Progress,
    scroll::ScrollableElement as _,
    v_flex,
};
use gpui_kit::prelude::FluentBuilder as _;
use gpui_kit::*;

pub fn render_task_table(store_entity: &Entity<AppStore>, cx: &App) -> impl IntoElement {
    let store = store_entity.read(cx);
    let selected_id = store.selected_task_id;
    let tasks: Vec<_> = store.filtered_tasks().into_iter().cloned().collect();

    let border = cx.theme().border;
    let head_bg = cx.theme().list_head;
    let muted = cx.theme().muted_foreground;
    let bg = cx.theme().background;

    let header = h_flex()
        .w_full()
        .h(px(34.))
        .px_3()
        .items_center()
        .bg(head_bg)
        .border_b_1()
        .border_color(border)
        .text_xs()
        .font_weight(FontWeight::SEMIBOLD)
        .text_color(muted)
        .child(div().w(px(76.)).child("状态"))
        .child(div().flex_1().min_w(px(160.)).child("文件名"))
        .child(div().w(px(138.)).child("已下载 / 大小"))
        .child(div().w(px(160.)).pr_3().child("进度"))
        .child(div().w(px(100.)).child("速度"))
        .child(div().w(px(74.)).child("剩余时间"))
        .child(div().w(px(106.)).child("快捷操作"));

    if tasks.is_empty() {
        let store_for_btn = store_entity.clone();
        return v_flex()
            .size_full()
            .bg(bg)
            .child(header)
            .child(
                v_flex()
                    .flex_1()
                    .w_full()
                    .items_center()
                    .justify_center()
                    .gap_3()
                    .child(
                        Icon::new(IconName::Download)
                            .large()
                            .text_color(muted),
                    )
                    .child(
                        div()
                            .text_sm()
                            .text_color(muted)
                            .child("当前列表暂无下载任务"),
                    )
                    .child(
                        Button::new("empty-new-task")
                            .primary()
                            .small()
                            .icon(Icon::new(IconName::Plus))
                            .label("新建下载任务")
                            .on_click(move |_, window, cx| {
                                open_new_task_dialog(
                                    store_for_btn.clone(),
                                    NewTaskPrefill::default(),
                                    window,
                                    cx,
                                );
                            }),
                    ),
            )
            .into_any_element();
    }

    let mut rows = v_flex().id("task-table-rows").w_full().flex_1();

    for (row_ix, task) in tasks.into_iter().enumerate() {
        let rt = store.runtimes.get(&task.id);
        let speed_bps = rt.map(|r| r.speed_bps).unwrap_or(0);
        let eta = rt.and_then(|r| r.eta_seconds);
        let is_selected = selected_id == Some(task.id);

        let pct: f32 = match task.total_size {
            Some(total) if total > 0 => {
                ((task.downloaded_size as f64 * 100.0) / (total as f64)).clamp(0.0, 100.0) as f32
            }
            _ if task.status == TaskStatus::Completed => 100.0,
            _ => 0.0,
        };

        let size_str = match task.total_size {
            Some(total) => format!("{} / {}", format_bytes(task.downloaded_size), format_bytes(total)),
            None => format!("{} / 未知", format_bytes(task.downloaded_size)),
        };

        let is_live_speed = matches!(task.status, TaskStatus::Downloading | TaskStatus::Probing);
        let completed_avg_bps = (task.status == TaskStatus::Completed)
            .then(|| task.average_speed_bps())
            .flatten();

        let speed_str = if is_live_speed {
            if matches!(task.protocol, ProtocolKind::BitTorrent | ProtocolKind::Ed2k) {
                if let Some(peers) = rt.and_then(|r| r.connected_peers).filter(|&p| p > 0) {
                    format!("{}/s ({peers}P)", format_bytes(speed_bps))
                } else {
                    format!("{}/s", format_bytes(speed_bps))
                }
            } else {
                format!("{}/s", format_bytes(speed_bps))
            }
        } else if let Some(avg_bps) = completed_avg_bps {
            format!("{}/s", format_bytes(avg_bps))
        } else {
            "--".into()
        };

        let speed_color = if is_live_speed && speed_bps > 0 {
            cx.theme().primary
        } else if completed_avg_bps.is_some() {
            cx.theme().foreground
        } else {
            muted
        };

        let proto_tag: Option<(&'static str, Hsla, Hsla)> = match task.protocol {
            ProtocolKind::BitTorrent => {
                Some(("BT", cx.theme().primary, cx.theme().primary.opacity(0.16)))
            }
            ProtocolKind::Ed2k => {
                Some(("eD2k", cx.theme().success, cx.theme().success.opacity(0.16)))
            }
            ProtocolKind::YtDlp => {
                Some(("yt-dlp", cx.theme().warning, cx.theme().warning.opacity(0.18)))
            }
            ProtocolKind::Ftp if !task.mirror_urls.is_empty() => {
                Some(("FTP+MHT", cx.theme().info, cx.theme().info.opacity(0.16)))
            }
            ProtocolKind::Ftp => Some(("FTP", cx.theme().info, cx.theme().info.opacity(0.16))),
            ProtocolKind::Http if !task.mirror_urls.is_empty() => {
                Some(("MHT", cx.theme().success, cx.theme().success.opacity(0.16)))
            }
            ProtocolKind::Http => None,
        };

        let eta_str = if task.status == TaskStatus::Downloading {
            format_eta(eta)
        } else {
            "--:--".into()
        };

        let (badge_fg, badge_bg) = status_colors(task.status, cx);
        let active_row_bg = cx.theme().list_active;
        let even_row_bg = cx.theme().list_even;
        let hover_row_bg = cx.theme().list_hover;
        let fg = cx.theme().foreground;

        let task_id = task.id;
        let store_for_select = store_entity.clone();
        let store_for_rclick = store_entity.clone();
        let store_for_menu = store_entity.clone();
        let store_for_toggle = store_entity.clone();
        let store_for_del = store_entity.clone();
        let task_for_folder = task.clone();

        let is_running = matches!(
            task.status,
            TaskStatus::Queued | TaskStatus::Probing | TaskStatus::Downloading | TaskStatus::Verifying
        );
        let can_resume = matches!(task.status, TaskStatus::Paused | TaskStatus::Failed);

        let action_buttons = h_flex()
            .w(px(106.))
            .gap_1()
            .items_center()
            .when(is_running, |this| {
                this.child(
                    Button::new(SharedString::from(format!("pause-{task_id}")))
                        .ghost()
                        .xsmall()
                        .icon(Icon::new(IconName::Pause))
                        .tooltip("暂停任务")
                        .on_click(move |_, _, cx| {
                            store_for_toggle.read(cx).pause_task(task_id);
                        }),
                )
            })
            .when(can_resume, |this| {
                let s = store_entity.clone();
                this.child(
                    Button::new(SharedString::from(format!("resume-{task_id}")))
                        .ghost()
                        .xsmall()
                        .icon(Icon::new(IconName::Play))
                        .tooltip("继续下载")
                        .on_click(move |_, _, cx| {
                            s.read(cx).resume_task(task_id);
                        }),
                )
            })
            .child(
                Button::new(SharedString::from(format!("folder-{task_id}")))
                    .ghost()
                    .xsmall()
                    .icon(Icon::new(IconName::FolderOpen))
                    .tooltip("打开所在文件夹")
                    .on_click(move |_, _, _| {
                        reveal_task_in_folder(&task_for_folder);
                    }),
            )
            .child(
                Button::new(SharedString::from(format!("del-{task_id}")))
                    .ghost()
                    .xsmall()
                    .icon(Icon::new(IconName::Trash))
                    .tooltip("删除（仅删除下载记录，不删除磁盘文件）")
                    .on_click(move |_, _, cx| {
                        store_for_del.read(cx).remove_task(task_id, false);
                    }),
            );

        let row = h_flex()
            .id(SharedString::from(format!("task-row-{task_id}")))
            .w_full()
            .h(px(42.))
            .px_3()
            .items_center()
            .border_b_1()
            .border_color(border)
            .cursor_pointer()
            .when(is_selected, |this| this.bg(active_row_bg))
            .when(!is_selected && row_ix % 2 == 1, |this| this.bg(even_row_bg))
            .when(!is_selected, |this| this.hover(|s| s.bg(hover_row_bg)))
            .on_click(move |_, _, cx| {
                store_for_select.update(cx, |s, cx| {
                    s.selected_task_id = Some(task_id);
                    cx.notify();
                });
            })
            .on_mouse_down(MouseButton::Right, move |_, _, cx| {
                store_for_rclick.update(cx, |s, cx| {
                    if s.selected_task_id != Some(task_id) {
                        s.selected_task_id = Some(task_id);
                        cx.notify();
                    }
                });
            })
            .child(
                div().w(px(76.)).child(
                    div()
                        .px(px(7.))
                        .py(px(2.))
                        .rounded(px(4.))
                        .bg(badge_bg)
                        .text_xs()
                        .text_color(badge_fg)
                        .w(px(58.))
                        .child(status_label(task.status)),
                ),
            )
            .child(
                h_flex()
                    .flex_1()
                    .min_w(px(160.))
                    .pr_2()
                    .gap_1()
                    .items_center()
                    .overflow_hidden()
                    .when_some(proto_tag, |this, (tag, tfg, tbg)| {
                        this.child(
                            div()
                                .px(px(5.))
                                .py(px(1.))
                                .rounded(px(3.))
                                .bg(tbg)
                                .text_xs()
                                .font_weight(FontWeight::SEMIBOLD)
                                .text_color(tfg)
                                .child(tag),
                        )
                    })
                    .child(
                        div()
                            .flex_1()
                            .overflow_hidden()
                            .text_sm()
                            .text_color(fg)
                            .child(task.file_name.clone()),
                    ),
            )
            .child(
                div()
                    .w(px(138.))
                    .text_xs()
                    .text_color(muted)
                    .child(size_str),
            )
            .child(
                h_flex()
                    .w(px(160.))
                    .pr_3()
                    .gap_2()
                    .items_center()
                    .child(
                        div().flex_1().child(
                            Progress::new(SharedString::from(format!("prog-{task_id}")))
                                .small()
                                .value(pct)
                                .loading(task.status == TaskStatus::Probing),
                        ),
                    )
                    .child(
                        div()
                            .w(px(42.))
                            .text_xs()
                            .text_color(muted)
                            .child(format!("{pct:.1}%")),
                    ),
            )
            .child(
                div()
                    .w(px(100.))
                    .text_xs()
                    .font_weight(FontWeight::MEDIUM)
                    .text_color(speed_color)
                    .child(speed_str),
            )
            .child(
                div()
                    .w(px(74.))
                    .text_xs()
                    .text_color(muted)
                    .child(eta_str),
            )
            .child(action_buttons)
            .context_menu(move |menu, _window, cx| {
                store_for_menu.update(cx, |s, cx| {
                    if s.selected_task_id != Some(task_id) {
                        s.selected_task_id = Some(task_id);
                        cx.notify();
                    }
                });
                let Some(current_task) = store_for_menu
                    .read(cx)
                    .tasks
                    .iter()
                    .find(|t| t.id == task_id)
                    .cloned()
                else {
                    return menu;
                };

                let menu = menu.min_w(px(168.));
                let url_for_copy = current_task.url.clone();
                let task_for_open = current_task.clone();
                let s_del = store_for_menu.clone();
                let s_del_hard = store_for_menu.clone();
                let s_copy = store_for_menu.clone();

                if current_task.status == TaskStatus::Completed {
                    let s_redl = store_for_menu.clone();
                    let s_upd = store_for_menu.clone();
                    let s_ren = store_for_menu.clone();
                    let task_for_upd = current_task.clone();
                    let task_for_ren = current_task;

                    menu.item(
                        PopupMenuItem::new("打开文件夹")
                            .icon(Icon::new(IconName::FolderOpen))
                            .on_click(move |_, _, _| {
                                reveal_task_in_folder(&task_for_open);
                            }),
                    )
                    .item(
                        PopupMenuItem::new("重新下载")
                            .icon(Icon::new(IconName::RotateCcw))
                            .on_click(move |_, _, cx| {
                                s_redl.read(cx).redownload_task(task_id);
                            }),
                    )
                    .item(
                        PopupMenuItem::new("检查更新")
                            .icon(Icon::new(IconName::RefreshCw))
                            .on_click(move |_, window, cx| {
                                open_check_update_dialog(
                                    s_upd.clone(),
                                    task_for_upd.clone(),
                                    window,
                                    cx,
                                );
                            }),
                    )
                    .item(
                        PopupMenuItem::new("重命名")
                            .icon(Icon::new(IconName::Pencil))
                            .on_click(move |_, window, cx| {
                                open_rename_task_dialog(
                                    s_ren.clone(),
                                    task_for_ren.clone(),
                                    window,
                                    cx,
                                );
                            }),
                    )
                    .separator()
                    .item(
                        PopupMenuItem::new("删除")
                            .icon(Icon::new(IconName::Trash))
                            .on_click(move |_, _, cx| {
                                s_del.read(cx).remove_task(task_id, false);
                            }),
                    )
                    .item(
                        PopupMenuItem::new("彻底删除")
                            .icon(Icon::new(IconName::Trash))
                            .danger()
                            .on_click(move |_, _, cx| {
                                s_del_hard.read(cx).remove_task(task_id, true);
                            }),
                    )
                    .separator()
                    .item(
                        PopupMenuItem::new("复制下载链接")
                            .icon(Icon::new(IconName::Copy))
                            .on_click(move |_, _, cx| {
                                AppStore::copy_task_url(&s_copy, &url_for_copy, cx);
                            }),
                    )
                } else {
                    let s_toggle = store_for_menu.clone();
                    let is_paused_or_failed =
                        matches!(current_task.status, TaskStatus::Paused | TaskStatus::Failed);

                    menu.item(if is_paused_or_failed {
                        PopupMenuItem::new("开始")
                            .icon(Icon::new(IconName::Play))
                            .on_click(move |_, _, cx| {
                                s_toggle.read(cx).resume_task(task_id);
                            })
                    } else {
                        PopupMenuItem::new("暂停")
                            .icon(Icon::new(IconName::Pause))
                            .on_click(move |_, _, cx| {
                                s_toggle.read(cx).pause_task(task_id);
                            })
                    })
                    .item(
                        PopupMenuItem::new("打开文件夹")
                            .icon(Icon::new(IconName::FolderOpen))
                            .on_click(move |_, _, _| {
                                reveal_task_in_folder(&task_for_open);
                            }),
                    )
                    .separator()
                    .item(
                        PopupMenuItem::new("删除")
                            .icon(Icon::new(IconName::Trash))
                            .on_click(move |_, _, cx| {
                                s_del.read(cx).remove_task(task_id, false);
                            }),
                    )
                    .item(
                        PopupMenuItem::new("彻底删除")
                            .icon(Icon::new(IconName::Trash))
                            .danger()
                            .on_click(move |_, _, cx| {
                                s_del_hard.read(cx).remove_task(task_id, true);
                            }),
                    )
                    .separator()
                    .item(
                        PopupMenuItem::new("复制下载链接")
                            .icon(Icon::new(IconName::Copy))
                            .on_click(move |_, _, cx| {
                                AppStore::copy_task_url(&s_copy, &url_for_copy, cx);
                            }),
                    )
                }
            });

        rows = rows.child(row);
    }

    v_flex()
        .size_full()
        .bg(bg)
        .child(header)
        .child(rows.overflow_y_scrollbar())
        .into_any_element()
}

fn status_colors(status: TaskStatus, cx: &App) -> (Hsla, Hsla) {
    match status {
        TaskStatus::Downloading | TaskStatus::Probing => {
            (cx.theme().info, cx.theme().info.opacity(0.16))
        }
        TaskStatus::Completed => (cx.theme().success, cx.theme().success.opacity(0.16)),
        TaskStatus::Paused | TaskStatus::Queued => {
            (cx.theme().warning, cx.theme().warning.opacity(0.16))
        }
        TaskStatus::Verifying => (cx.theme().primary, cx.theme().primary.opacity(0.16)),
        TaskStatus::Failed => (cx.theme().danger, cx.theme().danger.opacity(0.16)),
    }
}
