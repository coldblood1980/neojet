use crate::store::{
    AppStore, DetailTab, TaskRuntimeView, WorkerLogEntry, format_bytes, reveal_task_in_folder,
    status_label,
};
use crate::views::new_task_modal::parse_mirror_list;
use neojet_core::{
    DownloadTask, LogLevel, ProtocolKind, Segment, SegmentStatus, TaskId, TaskStatus,
};
use gpui_kit::assets::IconName;
use gpui_kit::component::{
    ActiveTheme as _, Icon, Sizable as _, WindowExt as _,
    button::{Button, ButtonVariants as _},
    dialog::{DialogClose, DialogFooter},
    h_flex,
    input::{Input, InputState},
    scroll::ScrollableElement as _,
    v_flex,
};
use gpui_kit::prelude::FluentBuilder as _;
use gpui_kit::*;
use std::rc::Rc;

const BLOCK_GRID_CELLS: usize = 240;

pub fn render_detail_panel(store_entity: &Entity<AppStore>, cx: &App) -> impl IntoElement {
    let store = store_entity.read(cx);
    let active_tab = store.active_detail_tab;
    let selected_task = store.selected_task().cloned();

    let border = cx.theme().border;
    let tab_bar_bg = cx.theme().list_head;
    let bg = cx.theme().background;
    let muted = cx.theme().muted_foreground;

    let tabs = [
        ("tab-blocks", "区块进度图", DetailTab::Blocks),
        ("tab-logs", "线程 / P2P 日志", DetailTab::Logs),
        ("tab-props", "任务属性与镜像", DetailTab::Properties),
    ];

    let mut tab_bar = h_flex()
        .w_full()
        .h(px(34.))
        .px_3()
        .gap_2()
        .items_center()
        .justify_between()
        .bg(tab_bar_bg)
        .border_t_1()
        .border_b_1()
        .border_color(border);

    let mut tab_buttons = h_flex().gap_1().items_center();
    for (id, title, tab) in tabs {
        let is_active = active_tab == tab;
        let s = store_entity.clone();
        tab_buttons = tab_buttons.child(
            Button::new(id)
                .xsmall()
                .when(is_active, |b| b.primary())
                .when(!is_active, |b| b.ghost())
                .label(title)
                .on_click(move |_, _, cx| {
                    s.update(cx, |st, cx| {
                        st.active_detail_tab = tab;
                        cx.notify();
                    });
                }),
        );
    }

    let summary_text = selected_task
        .as_ref()
        .map(|t| format!("[{}] {}", t.protocol.label(), t.file_name))
        .unwrap_or_else(|| "未选中任务".into());

    tab_bar = tab_bar.child(tab_buttons).child(
        div()
            .text_xs()
            .text_color(muted)
            .overflow_hidden()
            .child(summary_text),
    );

    let Some(task) = selected_task else {
        return v_flex()
            .size_full()
            .bg(bg)
            .child(tab_bar)
            .child(
                v_flex()
                    .flex_1()
                    .items_center()
                    .justify_center()
                    .text_xs()
                    .text_color(muted)
                    .child("在上方列表单击任意任务，即可查看实时分块区块图、线程/P2P 握手日志与多镜像源配置"),
            )
            .into_any_element();
    };

    let rt_opt = store.runtimes.get(&task.id).cloned();
    let segments = rt_opt
        .as_ref()
        .map(|r| r.segments.clone())
        .unwrap_or_default();

    let logs: Vec<WorkerLogEntry> = store
        .logs
        .get(&task.id)
        .map(|q| q.iter().cloned().collect())
        .unwrap_or_default();

    let content = match active_tab {
        DetailTab::Blocks => {
            render_blocks_tab(&task, &segments, rt_opt.as_ref(), cx).into_any_element()
        }
        DetailTab::Logs => render_logs_tab(&logs, cx).into_any_element(),
        DetailTab::Properties => {
            render_properties_tab(&task, rt_opt.as_ref(), store_entity.clone(), cx)
                .into_any_element()
        }
    };

    v_flex()
        .size_full()
        .bg(bg)
        .child(tab_bar)
        .child(content)
        .into_any_element()
}

/// 还原经典 FlashGet 240 格区块进度图：支持 HTTP/FTP 分片动态窃取与 BT Piece 位图散点点亮
fn render_blocks_tab(
    task: &DownloadTask,
    segments: &[Segment],
    rt: Option<&TaskRuntimeView>,
    cx: &App,
) -> impl IntoElement {
    let empty_color = cx.theme().secondary;
    let done_color = cx.theme().primary;
    let active_head_color = cx.theme().success;
    let muted = cx.theme().muted_foreground;

    // 0 = 未下载, 1 = 已完成, 2 = 活跃写入区块/线程头
    let mut cell_states = vec![0u8; BLOCK_GRID_CELLS];

    if task.status == TaskStatus::Completed {
        cell_states.fill(1);
    } else if let Some(total) = task.total_size.filter(|&t| t > 0) {
        if !segments.is_empty() {
            let span = (total as f64 / BLOCK_GRID_CELLS as f64).max(1.0);
            for seg in segments {
                if seg.current_byte > seg.start_byte {
                    let c_start =
                        ((seg.start_byte as f64 / span).floor() as usize).min(BLOCK_GRID_CELLS - 1);
                    let c_end = (((seg.current_byte - 1) as f64 / span).floor() as usize)
                        .min(BLOCK_GRID_CELLS - 1);
                    for slot in &mut cell_states[c_start..=c_end] {
                        if *slot == 0 {
                            *slot = 1;
                        }
                    }
                }
                if seg.status == SegmentStatus::Active && seg.current_byte <= seg.end_byte {
                    let head = ((seg.current_byte as f64 / span).floor() as usize)
                        .min(BLOCK_GRID_CELLS - 1);
                    cell_states[head] = 2;
                }
            }
        } else if task.downloaded_size > 0 {
            let filled = ((task.downloaded_size as f64 / total as f64) * BLOCK_GRID_CELLS as f64)
                .floor() as usize;
            for slot in cell_states.iter_mut().take(filled.min(BLOCK_GRID_CELLS)) {
                *slot = 1;
            }
        }
    }

    let active_workers = segments
        .iter()
        .filter(|s| s.status == SegmentStatus::Active)
        .count();

    let stats_line = match task.protocol {
        ProtocolKind::BitTorrent => {
            let peers = rt.and_then(|r| r.connected_peers).unwrap_or(0);
            let up_bps = rt.map(|r| r.upload_speed_bps).unwrap_or(0);
            format!(
                "引擎: BitTorrent (librqbit) | 活跃节点: {} Peers | 上传: {}/s | 区块桶: {}",
                peers,
                format_bytes(up_bps),
                segments.len()
            )
        }
        ProtocolKind::Ed2k => {
            let peers = rt.and_then(|r| r.connected_peers).unwrap_or(0);
            format!(
                "引擎: eD2k 电驴 | 活跃节点: {} Peers | 分片数: {} | MD4 分块校验: 已启用",
                peers,
                segments.len()
            )
        }
        ProtocolKind::Ftp => {
            let mirror_count = 1 + task.mirror_urls.len();
            format!(
                "引擎: FTP{} | REST 断点: {} | 分片数: {} | 活跃连接: {} / {}",
                if mirror_count > 1 {
                    format!(" + MHT ({mirror_count} 源)")
                } else {
                    String::new()
                },
                if task.accept_ranges { "支持 (350 REST)" } else { "单流模式" },
                segments.len(),
                active_workers,
                task.max_threads
            )
        }
        ProtocolKind::YtDlp => {
            format!(
                "引擎: yt-dlp 子进程托管 | 并发分片: {} | 支持断点续传与 FFmpeg 自动合并",
                task.max_threads
            )
        }
        ProtocolKind::Http => {
            let mirror_count = 1 + task.mirror_urls.len();
            format!(
                "引擎: HTTP{} | 分段支持: {} | 分片数: {} | 活跃连接: {} / {}",
                if mirror_count > 1 {
                    format!(" + MHT ({mirror_count} 源)")
                } else {
                    String::new()
                },
                if task.accept_ranges { "支持 (206 Range)" } else { "单流模式" },
                segments.len(),
                active_workers,
                task.max_threads
            )
        }
    };

    let legend = h_flex()
        .w_full()
        .justify_between()
        .items_center()
        .text_xs()
        .text_color(muted)
        .child(
            h_flex()
                .gap_4()
                .items_center()
                .child(legend_dot("已下载区块", done_color, muted))
                .child(legend_dot("活跃写入点", active_head_color, muted))
                .child(legend_dot("未下载区块", empty_color, muted)),
        )
        .child(div().child(stats_line));

    let mut grid = div().flex().flex_wrap().gap(px(3.)).w_full();
    for state in cell_states {
        let color = match state {
            2 => active_head_color,
            1 => done_color,
            _ => empty_color,
        };
        grid = grid.child(div().w(px(11.)).h(px(11.)).rounded(px(2.)).bg(color));
    }

    v_flex()
        .id("detail-blocks-scroll")
        .flex_1()
        .w_full()
        .p_3()
        .gap_3()
        .child(legend)
        .child(grid)
        .overflow_y_scrollbar()
}

fn legend_dot(label: &'static str, color: Hsla, text_color: Hsla) -> Div {
    h_flex()
        .gap_1()
        .items_center()
        .child(div().w(px(10.)).h(px(10.)).rounded(px(2.)).bg(color))
        .child(div().text_xs().text_color(text_color).child(label))
}

fn render_logs_tab(logs: &[WorkerLogEntry], cx: &App) -> impl IntoElement {
    let muted = cx.theme().muted_foreground;
    let fg = cx.theme().foreground;
    let warn_color = cx.theme().warning;
    let err_color = cx.theme().danger;
    let primary = cx.theme().primary;

    let mut container = v_flex()
        .id("detail-logs-scroll")
        .flex_1()
        .w_full()
        .p_3()
        .gap_1();

    if logs.is_empty() {
        container = container.child(
            div()
                .text_xs()
                .text_color(muted)
                .child("尚无传输日志（开始下载后将实时显示 HTTP/FTP 分片窃取、MHT 镜像源漂移或 BT Peer/DHT 握手记录）"),
        );
    } else {
        for entry in logs.iter().rev() {
            let msg_color = match entry.level {
                LogLevel::Info => fg,
                LogLevel::Warn => warn_color,
                LogLevel::Error => err_color,
            };
            let tag = if entry.worker_id == 0 {
                "[引擎调度]".to_string()
            } else {
                format!("[线程 #{:02}]", entry.worker_id)
            };
            container = container.child(
                h_flex()
                    .gap_2()
                    .text_xs()
                    .child(div().text_color(muted).child(format!("[{}]", entry.time_str)))
                    .child(
                        div()
                            .text_color(primary)
                            .font_weight(FontWeight::MEDIUM)
                            .child(tag),
                    )
                    .child(div().text_color(msg_color).child(entry.message.clone())),
            );
        }
    }

    container.overflow_y_scrollbar()
}

fn render_properties_tab(
    task: &DownloadTask,
    rt: Option<&TaskRuntimeView>,
    store_entity: Entity<AppStore>,
    cx: &App,
) -> impl IntoElement {
    let muted = cx.theme().muted_foreground;
    let fg = cx.theme().foreground;
    let danger = cx.theme().danger;

    let url_to_copy = task.url.clone();
    let task_for_open = task.clone();
    let task_id = task.id;
    let existing_mirrors = task.mirror_urls.clone();
    let store_for_del_rec = store_entity.clone();
    let store_for_del_disk = store_entity.clone();
    let store_for_mirrors = store_entity.clone();

    let proto_desc = if !matches!(task.protocol, ProtocolKind::BitTorrent | ProtocolKind::Ed2k)
        && !task.mirror_urls.is_empty()
    {
        format!(
            "{} + MHT 多镜像加速 (共 {} 个源)",
            task.protocol.label(),
            1 + task.mirror_urls.len()
        )
    } else {
        task.protocol.label().to_string()
    };

    let mirrors_summary = if task.mirror_urls.is_empty() {
        "未配置额外镜像源（可点击下方“管理多镜像源”随时挂载 HTTP/FTP 镜像）".to_string()
    } else {
        task.mirror_urls.join("  |  ")
    };

    let mut props = v_flex()
        .id("detail-props-scroll")
        .flex_1()
        .w_full()
        .p_3()
        .gap_1()
        .text_xs()
        .child(prop_row("任务状态:", status_label(task.status).into(), muted, fg))
        .child(prop_row("传输协议:", proto_desc, muted, fg))
        .child(prop_row("主下载源:", task.url.clone(), muted, fg));

    if task.protocol == ProtocolKind::BitTorrent {
        let peers = rt.and_then(|r| r.connected_peers).unwrap_or(0);
        let selected_files_txt = match &task.bt_only_files {
            None => "全部文件".to_string(),
            Some(list) => format!("已选择 {} 个文件", list.len()),
        };
        props = props
            .child(prop_row(
                "InfoHash:",
                task.bt_info_hash.clone().unwrap_or_else(|| "元数据解析中...".into()),
                muted,
                fg,
            ))
            .child(prop_row("已选文件:", selected_files_txt, muted, fg))
            .child(prop_row(
                "P2P 统计:",
                format!(
                    "活跃连接 {} Peers | 累计做种上传 {}",
                    peers,
                    format_bytes(task.uploaded_size)
                ),
                muted,
                fg,
            ));
    } else if task.protocol == ProtocolKind::Ed2k {
        let peers = rt.and_then(|r| r.connected_peers).unwrap_or(0);
        props = props
            .child(prop_row(
                "MD4 文件哈希:",
                task.bt_info_hash.clone().unwrap_or_else(|| "--".into()),
                muted,
                fg,
            ))
            .child(prop_row(
                "P2P 活跃节点:",
                format!("活跃连接 {peers} Peers（支持 eD2k 服务器、直连节点与 WebSeed 混合加速）"),
                muted,
                fg,
            ));
    } else {
        props = props.child(prop_row(
            "重定向直链:",
            task.final_url.clone().unwrap_or_else(|| "--".into()),
            muted,
            fg,
        ));
    }

    props = props
        .child(prop_row("镜像 / Tracker:", mirrors_summary, muted, fg))
        .child(prop_row(
            "本地路径:",
            task.target_path().to_string_lossy().into_owned(),
            muted,
            fg,
        ))
        .child(prop_row(
            "文件大小:",
            format!(
                "{} (已下载 {} 字节)",
                task.total_size.map(format_bytes).unwrap_or_else(|| "未知".into()),
                task.downloaded_size
            ),
            muted,
            fg,
        ));

    if matches!(
        task.protocol,
        ProtocolKind::Http | ProtocolKind::Ftp | ProtocolKind::Ed2k
    ) {
        let threads_desc = if task.auto_threads {
            if let (Some(active), Some(target)) = (
                rt.and_then(|r| r.active_threads),
                rt.and_then(|r| r.target_threads),
            ) {
                format!(
                    "动态智能调度 (当前活跃 {active} / 目标 {target} / 上限 {} 线程)",
                    task.max_threads
                )
            } else {
                format!("动态智能调度 (上限 {} 线程)", task.max_threads)
            }
        } else {
            format!("固定 {} 线程", task.max_threads)
        };
        props = props.child(prop_row("并发线程:", threads_desc, muted, fg));
    }

    if task.status == TaskStatus::Completed {
        if let Some(avg_bps) = task.average_speed_bps() {
            props = props.child(prop_row(
                "平均速度:",
                format!("{}/s", format_bytes(avg_bps)),
                muted,
                fg,
            ));
        }
    }

    if task.protocol == ProtocolKind::Http {
        props = props.child(prop_row(
            "ETag / 校验标:",
            task.etag.clone().unwrap_or_else(|| "--".into()),
            muted,
            fg,
        ));
    }

    if matches!(task.protocol, ProtocolKind::Http | ProtocolKind::Ftp)
        || task.last_modified.is_some()
    {
        props = props.child(prop_row(
            "服务器文件时间:",
            task.last_modified.clone().unwrap_or_else(|| "--".into()),
            muted,
            fg,
        ));
    }

    if let Some(err) = &task.error_message {
        props = props.child(prop_row("最近错误:", err.clone(), muted, danger));
    }

    props = props.child(
        h_flex()
            .mt_2()
            .gap_2()
            .child(
                Button::new("prop-edit-mirrors")
                    .outline()
                    .small()
                    .icon(Icon::new(IconName::Globe))
                    .label("管理多镜像源 (MHT)")
                    .on_click(move |_, window, cx| {
                        open_edit_mirrors_dialog(
                            store_for_mirrors.clone(),
                            task_id,
                            existing_mirrors.clone(),
                            window,
                            cx,
                        );
                    }),
            )
            .child(
                Button::new("prop-copy-url")
                    .small()
                    .label("复制下载链接")
                    .on_click(move |_, _, cx| {
                        store_entity
                            .read(cx)
                            .platform
                            .ignore_clipboard_url_once(url_to_copy.clone());
                        cx.write_to_clipboard(ClipboardItem::new_string(url_to_copy.clone()));
                    }),
            )
            .child(
                Button::new("prop-open-dir")
                    .small()
                    .icon(Icon::new(IconName::FolderOpen))
                    .label("在资源管理器中定位")
                    .on_click(move |_, _, _| {
                        reveal_task_in_folder(&task_for_open);
                    }),
            )
            .child(
                Button::new("prop-delete-record-only")
                    .outline()
                    .small()
                    .icon(Icon::new(IconName::Trash))
                    .label("删除（仅删除记录）")
                    .on_click(move |_, _, cx| {
                        store_for_del_rec.read(cx).remove_task(task_id, false);
                    }),
            )
            .child(
                Button::new("prop-delete-with-file")
                    .danger()
                    .small()
                    .icon(Icon::new(IconName::Trash))
                    .label("彻底删除（含磁盘文件）")
                    .on_click(move |_, _, cx| {
                        store_for_del_disk.read(cx).remove_task(task_id, true);
                    }),
            ),
    );

    props.overflow_y_scrollbar()
}

fn open_edit_mirrors_dialog(
    store: Entity<AppStore>,
    task_id: TaskId,
    current_mirrors: Vec<String>,
    window: &mut Window,
    cx: &mut App,
) {
    let initial_text = current_mirrors.join(", ");
    let mirrors_input = cx.new(|cx| {
        InputState::new(window, cx)
            .placeholder("HTTP/FTP 镜像、BT Tracker、eD2k 服务器 (ed2k://|server|...|/) 或 ip:port 节点，逗号或空格分隔")
            .default_value(initial_text)
    });

    window.open_dialog(cx, move |dialog, _, cx| {
        let store_s = store.clone();
        let input_s = mirrors_input.clone();

        let save_fn = Rc::new(move |cx: &mut App| -> bool {
            let parsed = parse_mirror_list(input_s.read(cx).value().as_ref());
            store_s.read(cx).update_task_mirrors(task_id, parsed);
            true
        });
        let save_btn = save_fn.clone();
        let save_ok = save_fn;

        let muted = cx.theme().muted_foreground;

        let body = v_flex()
            .gap_2()
            .w_full()
            .child(
                div()
                    .text_xs()
                    .text_color(muted)
                    .child("支持将 HTTP/HTTPS 与 FTP/FTPS 镜像混合挂载到同一任务；暂停后继续下载即可启用新镜像池并发拉取："),
            )
            .child(Input::new(&mirrors_input));

        let footer = DialogFooter::new()
            .child(DialogClose::new().trigger(|b| b.small().label("取消")))
            .child(
                Button::new("save-mirrors-btn")
                    .primary()
                    .small()
                    .label("保存镜像列表")
                    .on_click(move |_, window, cx| {
                        if save_btn(cx) {
                            window.close_dialog(cx);
                        }
                    }),
            );

        dialog
            .title("配置多镜像源 (MHT 超线程加速)")
            .w(px(540.))
            .centered()
            .on_ok(move |_, _, cx| save_ok(cx))
            .child(body)
            .footer(footer)
    });
}

fn prop_row(key: &'static str, val: String, key_color: Hsla, val_color: Hsla) -> Div {
    h_flex()
        .gap_2()
        .w_full()
        .child(div().w(px(95.)).text_color(key_color).child(key))
        .child(div().flex_1().overflow_hidden().text_color(val_color).child(val))
}
