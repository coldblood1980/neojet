use crate::store::{AppStore, format_bytes};
use crate::views::new_task_modal::NewTaskPrefill;
use gpui_kit::assets::IconName;
use gpui_kit::component::{
    ActiveTheme as _, Disableable as _, Icon, Sizable as _, WindowExt as _,
    button::{Button, ButtonVariants as _},
    checkbox::Checkbox,
    dialog::{DialogClose, DialogFooter},
    h_flex,
    input::{Input, InputState},
    scroll::ScrollableElement as _,
    v_flex,
};
use gpui_kit::prelude::FluentBuilder as _;
use gpui_kit::*;
use neojet_core::bt_driver::{extract_provisional_bt_name, sanitize_bt_folder_name};
use neojet_core::{
    BtTorrentFileEntry, BtTorrentPreview, CancelToken, CreateTaskReq, RequestHeaders,
};
use std::cell::RefCell;
use std::collections::HashSet;
use std::path::PathBuf;
use std::rc::Rc;

const MAX_INITIAL_VISIBLE_FILES: usize = 400;

const VIDEO_EXTS: &[&str] = &[
    "mp4", "mkv", "avi", "mov", "wmv", "flv", "webm", "ts", "m4v", "rmvb", "mpg", "mpeg",
];
const AUDIO_EXTS: &[&str] = &[
    "mp3", "flac", "wav", "aac", "ogg", "m4a", "ape", "wma", "opus",
];
const ARCHIVE_EXTS: &[&str] = &[
    "zip", "7z", "rar", "tar", "gz", "xz", "bz2", "zst", "iso", "dmg",
];

struct BtProbeDropGuard(RefCell<CancelToken>);

impl BtProbeDropGuard {
    fn new(token: CancelToken) -> Self {
        Self(RefCell::new(token))
    }

    fn replace(&self, next: CancelToken) -> CancelToken {
        let mut g = self.0.borrow_mut();
        let prev = std::mem::replace(&mut *g, next);
        prev.cancel();
        g.clone()
    }

    fn cancel(&self) {
        self.0.borrow().cancel();
    }
}

impl Drop for BtProbeDropGuard {
    fn drop(&mut self) {
        self.0.borrow().cancel();
    }
}

struct BtSelectDialogState {
    source_url: String,
    headers: RequestHeaders,
    mirror_urls: Vec<String>,
    loading: bool,
    error: Option<String>,
    preview: Option<BtTorrentPreview>,
    selected_indices: HashSet<usize>,
    last_auto_name: String,
    show_all_files: bool,
    probe_generation: u64,
}

fn is_magnet_or_infohash(raw: &str) -> bool {
    let t = raw.trim();
    let lower = t.to_ascii_lowercase();
    lower.starts_with("magnet:")
        || (t.len() == 40 && t.bytes().all(|b| b.is_ascii_hexdigit()))
}

fn file_icon_for_path(rel_path: &str) -> IconName {
    let ext = rel_path
        .rsplit('.')
        .next()
        .unwrap_or("")
        .to_ascii_lowercase();
    if VIDEO_EXTS.contains(&ext.as_str()) {
        IconName::Video
    } else if AUDIO_EXTS.contains(&ext.as_str()) {
        IconName::Music
    } else if ARCHIVE_EXTS.contains(&ext.as_str()) {
        IconName::Package
    } else {
        IconName::FileText
    }
}

fn matches_ext(rel_path: &str, exts: &[&str]) -> bool {
    let ext = rel_path
        .rsplit('.')
        .next()
        .unwrap_or("")
        .to_ascii_lowercase();
    exts.contains(&ext.as_str())
}

fn spawn_bt_inspect(
    store: Entity<AppStore>,
    state: Rc<RefCell<BtSelectDialogState>>,
    probe_guard: Rc<BtProbeDropGuard>,
    name_input: Entity<InputState>,
    win_handle: AnyWindowHandle,
    cx: &mut App,
) {
    let (target, headers, mirrors, gen) = {
        let mut st = state.borrow_mut();
        st.loading = true;
        st.error = None;
        st.preview = None;
        st.selected_indices.clear();
        st.show_all_files = false;
        st.probe_generation = st.probe_generation.wrapping_add(1);
        (
            st.source_url.clone(),
            st.headers.clone(),
            st.mirror_urls.clone(),
            st.probe_generation,
        )
    };

    let token = probe_guard.replace(CancelToken::new());
    let engine = store.read(cx).engine.clone();

    cx.spawn(async move |cx| {
        let res = engine
            .inspect_bt_target(target, headers, mirrors, token)
            .await;

        let _ = cx.update_window(win_handle, |_, window, cx| {
            let mut st = state.borrow_mut();
            if st.probe_generation != gen {
                return;
            }
            st.loading = false;
            match res {
                Ok(preview) => {
                    let all_indices: HashSet<usize> =
                        preview.files.iter().map(|f| f.index).collect();
                    let suggested = preview.suggested_name.clone();
                    let should_update_name = {
                        let current = name_input.read(cx).value().trim().to_string();
                        current.is_empty() || current == st.last_auto_name
                    };
                    if should_update_name && !suggested.is_empty() {
                        st.last_auto_name = suggested.clone();
                        drop(st);
                        name_input.update(cx, |input, cx| {
                            input.set_value(suggested, window, cx);
                        });
                        let mut st2 = state.borrow_mut();
                        st2.selected_indices = all_indices;
                        st2.preview = Some(preview);
                    } else {
                        st.selected_indices = all_indices;
                        st.preview = Some(preview);
                    }
                }
                Err(neojet_core::CoreError::Cancelled) => {}
                Err(err) => {
                    st.error = Some(err.to_string());
                }
            }
            window.refresh();
        });
    })
    .detach();
}

/// 打开「添加 BT / 磁力任务 — 选择文件」对话框：
/// - 本地 `.torrent` 秒级离线解析文件列表；
/// - 远程 `http(s)://.../.torrent` 通过全局代理与请求头拉取解析；
/// - `magnet:` / 40 位 InfoHash 通过 DHT + Tracker 异步解析 BEP-0009 元数据（支持取消或一键后台直接下载全部文件）；
/// - 下载内容统一保存在 `<父目录>\<任务名称>\` 子文件夹下，并持久化所选文件列表 `bt_only_files`。
pub fn open_bt_select_dialog(
    store: Entity<AppStore>,
    prefill: NewTaskPrefill,
    window: &mut Window,
    cx: &mut App,
) {
    let source_url = prefill.url.unwrap_or_default().trim().to_string();
    let prefs = store.read(cx).preferences.clone();
    let default_dir = prefill
        .save_dir
        .unwrap_or(prefs.default_save_dir)
        .to_string_lossy()
        .into_owned();

    let initial_name = prefill
        .file_name
        .filter(|s| !s.trim().is_empty())
        .map(|s| sanitize_bt_folder_name(&s))
        .unwrap_or_else(|| sanitize_bt_folder_name(&extract_provisional_bt_name(&source_url)));

    let headers = RequestHeaders {
        user_agent: prefill.user_agent.filter(|s| !s.trim().is_empty()),
        referer: prefill.referer.filter(|s| !s.trim().is_empty()),
        cookie: prefill.cookie.filter(|s| !s.trim().is_empty()),
        ..Default::default()
    };

    let name_input = cx.new(|cx| {
        InputState::new(window, cx)
            .placeholder("任务名称（将以此名称创建保存子文件夹）")
            .default_value(initial_name.clone())
    });

    let dir_input = cx.new(|cx| {
        InputState::new(window, cx)
            .placeholder("保存父目录")
            .default_value(default_dir)
    });

    let filter_input = cx.new(|cx| {
        InputState::new(window, cx).placeholder("按文件名或扩展名筛选...")
    });

    let state = Rc::new(RefCell::new(BtSelectDialogState {
        source_url: source_url.clone(),
        headers,
        mirror_urls: prefill.mirror_urls,
        loading: true,
        error: None,
        preview: None,
        selected_indices: HashSet::new(),
        last_auto_name: initial_name,
        show_all_files: false,
        probe_generation: 0,
    }));
    let probe_guard = Rc::new(BtProbeDropGuard::new(CancelToken::new()));

    if !source_url.is_empty() {
        spawn_bt_inspect(
            store.clone(),
            state.clone(),
            probe_guard.clone(),
            name_input.clone(),
            window.window_handle(),
            cx,
        );
    } else {
        let mut st = state.borrow_mut();
        st.loading = false;
        st.error = Some("未提供有效的种子文件或磁力链接".into());
    }

    let local_err: Rc<RefCell<Option<String>>> = Rc::new(RefCell::new(None));

    window.open_dialog(cx, move |dialog, _window, cx| {
        let _guard_keepalive = probe_guard.clone();
        let muted = cx.theme().muted_foreground;
        let fg = cx.theme().foreground;
        let border = cx.theme().border;
        let primary = cx.theme().primary;
        let danger = cx.theme().danger;
        let warning = cx.theme().warning;
        let card_bg = cx.theme().secondary.opacity(0.45);
        let row_hover = cx.theme().secondary.opacity(0.65);

        let (src_url, loading, load_err, preview, selected_set, show_all) = {
            let st = state.borrow();
            (
                st.source_url.clone(),
                st.loading,
                st.error.clone(),
                st.preview.clone(),
                st.selected_indices.clone(),
                st.show_all_files,
            )
        };
        let is_magnet = is_magnet_or_infohash(&src_url);

        let raw_name_val = name_input.read(cx).value().to_string();
        let clean_folder_name = sanitize_bt_folder_name(if raw_name_val.trim().is_empty() {
            "bt_task"
        } else {
            raw_name_val.trim()
        });
        let raw_dir_val = dir_input.read(cx).value().trim().to_string();
        let target_folder_preview = if raw_dir_val.is_empty() {
            PathBuf::from(&clean_folder_name)
        } else {
            PathBuf::from(&raw_dir_val).join(&clean_folder_name)
        };
        let target_dir_exists = target_folder_preview.is_dir();

        let keyword = filter_input
            .read(cx)
            .value()
            .trim()
            .to_ascii_lowercase();

        let (total_files, total_bytes, selected_bytes, selected_count, visible_entries): (
            usize,
            u64,
            u64,
            usize,
            Vec<BtTorrentFileEntry>,
        ) = if let Some(ref p) = preview {
            let sel_bytes: u64 = p
                .files
                .iter()
                .filter(|f| selected_set.contains(&f.index))
                .map(|f| f.size)
                .fold(0u64, u64::saturating_add);
            let sel_count = p
                .files
                .iter()
                .filter(|f| selected_set.contains(&f.index))
                .count();
            let filtered: Vec<BtTorrentFileEntry> = p
                .files
                .iter()
                .filter(|f| {
                    keyword.is_empty() || f.relative_path.to_ascii_lowercase().contains(&keyword)
                })
                .cloned()
                .collect();
            (p.files.len(), p.total_size, sel_bytes, sel_count, filtered)
        } else {
            (0, 0, 0, 0, Vec::new())
        };

        let store_for_pick_torrent = store.clone();
        let state_for_pick_torrent = state.clone();
        let guard_for_pick_torrent = probe_guard.clone();
        let name_for_pick_torrent = name_input.clone();
        let err_for_pick_torrent = local_err.clone();

        let source_row = v_flex()
            .gap_1()
            .w_full()
            .child(
                h_flex()
                    .w_full()
                    .justify_between()
                    .items_center()
                    .child(div().text_xs().text_color(muted).child("BT 种子 / 磁力源"))
                    .child(
                        Button::new("bt-sel-change-torrent")
                            .outline()
                            .xsmall()
                            .icon(Icon::new(IconName::FolderOpen))
                            .label("更换 .torrent...")
                            .on_click(move |_, window, cx| {
                                let rx = cx.prompt_for_paths(PathPromptOptions {
                                    files: true,
                                    directories: false,
                                    multiple: false,
                                    prompt: Some("选择 .torrent 种子文件".into()),
                                });
                                let st_rc = state_for_pick_torrent.clone();
                                let store_c = store_for_pick_torrent.clone();
                                let guard_c = guard_for_pick_torrent.clone();
                                let name_c = name_for_pick_torrent.clone();
                                let err_c = err_for_pick_torrent.clone();
                                let wh = window.window_handle();
                                window
                                    .spawn(cx, async move |cx| {
                                        if let Ok(Ok(Some(paths))) = rx.await {
                                            if let Some(p) = paths.first() {
                                                let path_str = p.to_string_lossy().into_owned();
                                                let _ = cx.update(|window, cx| {
                                                    *err_c.borrow_mut() = None;
                                                    {
                                                        let mut st = st_rc.borrow_mut();
                                                        st.source_url = path_str.clone();
                                                        let provisional = sanitize_bt_folder_name(
                                                            &extract_provisional_bt_name(&path_str),
                                                        );
                                                        st.last_auto_name = provisional.clone();
                                                        drop(st);
                                                        name_c.update(cx, |inp, cx| {
                                                            inp.set_value(provisional, window, cx);
                                                        });
                                                    }
                                                    spawn_bt_inspect(
                                                        store_c,
                                                        st_rc,
                                                        guard_c,
                                                        name_c,
                                                        wh,
                                                        cx,
                                                    );
                                                    window.refresh();
                                                });
                                            }
                                        }
                                    })
                                    .detach();
                            }),
                    ),
            )
            .child(
                div()
                    .w_full()
                    .px_2p5()
                    .py_1p5()
                    .rounded(px(6.))
                    .bg(card_bg)
                    .border_1()
                    .border_color(border)
                    .text_xs()
                    .text_color(fg)
                    .overflow_hidden()
                    .whitespace_nowrap()
                    .child(if src_url.is_empty() {
                        "未选择种子文件".to_string()
                    } else {
                        src_url.clone()
                    }),
            );

        let dir_for_picker = dir_input.clone();
        let dir_row = v_flex()
            .gap_1()
            .w_full()
            .child(
                div()
                    .text_xs()
                    .text_color(muted)
                    .child("保存到父目录（将在其下自动创建以任务名命名的文件夹）"),
            )
            .child(
                h_flex()
                    .gap_2()
                    .w_full()
                    .child(div().flex_1().child(Input::new(&dir_input)))
                    .child(
                        Button::new("bt-sel-pick-dir")
                            .outline()
                            .small()
                            .icon(Icon::new(IconName::Folder))
                            .label("浏览")
                            .on_click(move |_, window, cx| {
                                let rx = cx.prompt_for_paths(PathPromptOptions {
                                    files: false,
                                    directories: true,
                                    multiple: false,
                                    prompt: Some("选择 BT 下载父目录".into()),
                                });
                                let dir_ent = dir_for_picker.clone();
                                window
                                    .spawn(cx, async move |cx| {
                                        if let Ok(Ok(Some(paths))) = rx.await {
                                            if let Some(p) = paths.first() {
                                                let path_str = p.to_string_lossy().into_owned();
                                                let _ = cx.update(|window, cx| {
                                                    dir_ent.update(cx, |inp, cx| {
                                                        inp.set_value(path_str, window, cx);
                                                    });
                                                    window.refresh();
                                                });
                                            }
                                        }
                                    })
                                    .detach();
                            }),
                    ),
            )
            .child(
                h_flex()
                    .gap_2()
                    .items_center()
                    .text_xs()
                    .text_color(if target_dir_exists { warning } else { muted })
                    .child(
                        div()
                            .overflow_hidden()
                            .whitespace_nowrap()
                            .child(format!(
                                "最终保存路径: {}{}",
                                target_folder_preview.display(),
                                std::path::MAIN_SEPARATOR
                            )),
                    )
                    .when(target_dir_exists, |d| {
                        d.child(div().flex_shrink_0().child("（目录已存在，将自动校验续传）"))
                    }),
            );

        // 中部文件选择区域
        let files_section: AnyElement = if loading {
            v_flex()
                .w_full()
                .h(px(230.))
                .items_center()
                .justify_center()
                .gap_2()
                .rounded(px(6.))
                .bg(card_bg)
                .border_1()
                .border_color(border)
                .child(Icon::new(IconName::Magnet).text_color(primary))
                .child(
                    div()
                        .text_sm()
                        .font_weight(FontWeight::MEDIUM)
                        .text_color(fg)
                        .child(if is_magnet {
                            "正在通过 DHT 与加速 Tracker 解析磁力链接文件列表..."
                        } else {
                            "正在解析种子文件列表..."
                        }),
                )
                .when(is_magnet, |d| {
                    d.child(
                        div()
                            .text_xs()
                            .text_color(muted)
                            .child("若冷门磁力解析较慢，也可直接点击下方「后台下载全部文件」先加入队列"),
                    )
                })
                .into_any_element()
        } else if let Some(err_msg) = load_err {
            let store_retry = store.clone();
            let state_retry = state.clone();
            let guard_retry = probe_guard.clone();
            let name_retry = name_input.clone();
            v_flex()
                .w_full()
                .h(px(230.))
                .px_4()
                .items_center()
                .justify_center()
                .gap_2()
                .rounded(px(6.))
                .bg(card_bg)
                .border_1()
                .border_color(danger.opacity(0.45))
                .child(Icon::new(IconName::Info).text_color(danger))
                .child(
                    div()
                        .text_xs()
                        .text_color(danger)
                        .whitespace_normal()
                        .child(format!("解析文件列表失败: {err_msg}")),
                )
                .child(
                    Button::new("bt-sel-retry")
                        .outline()
                        .small()
                        .icon(Icon::new(IconName::RefreshCw))
                        .label("重试解析")
                        .on_click(move |_, window, cx| {
                            spawn_bt_inspect(
                                store_retry.clone(),
                                state_retry.clone(),
                                guard_retry.clone(),
                                name_retry.clone(),
                                window.window_handle(),
                                cx,
                            );
                            window.refresh();
                        }),
                )
                .into_any_element()
        } else if let Some(ref p) = preview {
            let st_all = state.clone();
            let st_none = state.clone();
            let st_inv = state.clone();
            let st_vid = state.clone();
            let st_aud = state.clone();
            let all_files_clone_all = p.files.clone();
            let all_files_clone_inv = p.files.clone();
            let all_files_clone_vid = p.files.clone();
            let all_files_clone_aud = p.files.clone();
            let err_clr_1 = local_err.clone();
            let err_clr_2 = local_err.clone();
            let err_clr_3 = local_err.clone();
            let err_clr_4 = local_err.clone();

            let toolbar = h_flex()
                .w_full()
                .justify_between()
                .items_center()
                .gap_2()
                .child(
                    h_flex()
                        .gap_1()
                        .items_center()
                        .child(
                            Button::new("bt-sel-all")
                                .outline()
                                .xsmall()
                                .label("全选")
                                .on_click(move |_, window, _| {
                                    *err_clr_1.borrow_mut() = None;
                                    let mut s = st_all.borrow_mut();
                                    s.selected_indices =
                                        all_files_clone_all.iter().map(|f| f.index).collect();
                                    window.refresh();
                                }),
                        )
                        .child(
                            Button::new("bt-sel-none")
                                .outline()
                                .xsmall()
                                .label("全不选")
                                .on_click(move |_, window, _| {
                                    st_none.borrow_mut().selected_indices.clear();
                                    window.refresh();
                                }),
                        )
                        .child(
                            Button::new("bt-sel-invert")
                                .outline()
                                .xsmall()
                                .label("反选")
                                .on_click(move |_, window, _| {
                                    *err_clr_2.borrow_mut() = None;
                                    let mut s = st_inv.borrow_mut();
                                    let mut next = HashSet::new();
                                    for f in &all_files_clone_inv {
                                        if !s.selected_indices.contains(&f.index) {
                                            next.insert(f.index);
                                        }
                                    }
                                    s.selected_indices = next;
                                    window.refresh();
                                }),
                        )
                        .child(
                            Button::new("bt-sel-video")
                                .outline()
                                .xsmall()
                                .label("仅视频")
                                .on_click(move |_, window, _| {
                                    *err_clr_3.borrow_mut() = None;
                                    let mut s = st_vid.borrow_mut();
                                    s.selected_indices = all_files_clone_vid
                                        .iter()
                                        .filter(|f| matches_ext(&f.relative_path, VIDEO_EXTS))
                                        .map(|f| f.index)
                                        .collect();
                                    window.refresh();
                                }),
                        )
                        .child(
                            Button::new("bt-sel-audio")
                                .outline()
                                .xsmall()
                                .label("仅音频")
                                .on_click(move |_, window, _| {
                                    *err_clr_4.borrow_mut() = None;
                                    let mut s = st_aud.borrow_mut();
                                    s.selected_indices = all_files_clone_aud
                                        .iter()
                                        .filter(|f| matches_ext(&f.relative_path, AUDIO_EXTS))
                                        .map(|f| f.index)
                                        .collect();
                                    window.refresh();
                                }),
                        ),
                )
                .child(
                    div()
                        .text_xs()
                        .text_color(if selected_count == 0 { danger } else { muted })
                        .child(format!(
                            "已选 {selected_count} / {total_files} 个（{} / {}）",
                            format_bytes(selected_bytes),
                            format_bytes(total_bytes)
                        )),
                );

            let truncated_count = if !show_all && visible_entries.len() > MAX_INITIAL_VISIBLE_FILES {
                visible_entries.len() - MAX_INITIAL_VISIBLE_FILES
            } else {
                0
            };
            let display_slice = if truncated_count > 0 {
                &visible_entries[..MAX_INITIAL_VISIBLE_FILES]
            } else {
                &visible_entries[..]
            };

            let mut list_body = v_flex()
                .id("bt-sel-files-scroll")
                .w_full()
                .h(px(230.))
                .rounded(px(6.))
                .border_1()
                .border_color(border)
                .bg(cx.theme().background);

            if display_slice.is_empty() {
                list_body = list_body.child(
                    div()
                        .w_full()
                        .py_8()
                        .text_center()
                        .text_xs()
                        .text_color(muted)
                        .child("没有匹配当前筛选条件的文件"),
                );
            } else {
                for (row_pos, entry) in display_slice.iter().enumerate() {
                    let is_checked = selected_set.contains(&entry.index);
                    let idx = entry.index;
                    let st_toggle_cb = state.clone();
                    let err_clr_cb = local_err.clone();
                    let size_txt = format_bytes(entry.size);
                    let icon_name = file_icon_for_path(&entry.relative_path);

                    let row = Checkbox::new(("bt-file-cb", idx))
                        .small()
                        .w_full()
                        .px_2p5()
                        .py_1p5()
                        .rounded(px(0.))
                        .items_center()
                        .cursor_pointer()
                        .when(row_pos > 0, |d| d.border_t_1().border_color(border.opacity(0.45)))
                        .hover(move |s| s.bg(row_hover))
                        .checked(is_checked)
                        .on_click(move |checked, window, _| {
                            *err_clr_cb.borrow_mut() = None;
                            let mut s = st_toggle_cb.borrow_mut();
                            if *checked {
                                s.selected_indices.insert(idx);
                            } else {
                                s.selected_indices.remove(&idx);
                            }
                            window.refresh();
                        })
                        .child(
                            h_flex()
                                .w_full()
                                .min_w_0()
                                .gap_2()
                                .items_center()
                                .justify_between()
                                .child(
                                    h_flex()
                                        .flex_1()
                                        .min_w_0()
                                        .gap_2()
                                        .items_center()
                                        .child(Icon::new(icon_name).xsmall().text_color(muted))
                                        .child(
                                            div()
                                                .flex_1()
                                                .min_w_0()
                                                .overflow_hidden()
                                                .whitespace_nowrap()
                                                .text_xs()
                                                .text_color(if is_checked { fg } else { muted })
                                                .child(entry.relative_path.clone()),
                                        ),
                                )
                                .child(
                                    div()
                                        .flex_shrink_0()
                                        .text_xs()
                                        .text_color(muted)
                                        .child(size_txt),
                                ),
                        );

                    list_body = list_body.child(row);
                }

                if truncated_count > 0 {
                    let st_expand = state.clone();
                    let total_matching = visible_entries.len();
                    list_body = list_body.child(
                        h_flex()
                            .w_full()
                            .py_2()
                            .justify_center()
                            .border_t_1()
                            .border_color(border.opacity(0.45))
                            .child(
                                Button::new("bt-sel-expand-all")
                                    .ghost()
                                    .xsmall()
                                    .label(format!(
                                        "展开剩余 {truncated_count} 个文件（共 {total_matching} 个）"
                                    ))
                                    .on_click(move |_, window, _| {
                                        st_expand.borrow_mut().show_all_files = true;
                                        window.refresh();
                                    }),
                            ),
                    );
                }
            }

            v_flex()
                .w_full()
                .gap_2()
                .child(toolbar)
                .when(p.files.len() > 8, |d| d.child(Input::new(&filter_input)))
                .child(list_body.overflow_y_scrollbar())
                .into_any_element()
        } else {
            div().into_any_element()
        };

        let store_for_submit = store.clone();
        let state_for_submit = state.clone();
        let guard_for_submit = probe_guard.clone();
        let name_for_submit = name_input.clone();
        let dir_for_submit = dir_input.clone();
        let err_for_submit = local_err.clone();

        let submit_selected = Rc::new(move |window: &mut Window, cx: &mut App| -> bool {
            let (url, headers, mut mirrors, preview_opt, selected_set, is_loading) = {
                let s = state_for_submit.borrow();
                (
                    s.source_url.clone(),
                    s.headers.clone(),
                    s.mirror_urls.clone(),
                    s.preview.clone(),
                    s.selected_indices.clone(),
                    s.loading,
                )
            };
            if is_loading || preview_opt.is_none() {
                *err_for_submit.borrow_mut() = Some("请等待种子文件列表解析完成".into());
                window.refresh();
                return false;
            }
            let preview = preview_opt.unwrap();
            let mut chosen: Vec<usize> = preview
                .files
                .iter()
                .filter(|f| selected_set.contains(&f.index))
                .map(|f| f.index)
                .collect();
            if chosen.is_empty() {
                *err_for_submit.borrow_mut() = Some("请至少勾选一个要下载的文件".into());
                window.refresh();
                return false;
            }
            chosen.sort_unstable();
            chosen.dedup();

            let raw_name = name_for_submit.read(cx).value().trim().to_string();
            let folder_name = sanitize_bt_folder_name(if raw_name.is_empty() {
                &preview.suggested_name
            } else {
                &raw_name
            });
            let dir_str = dir_for_submit.read(cx).value().trim().to_string();
            let save_dir = (!dir_str.is_empty()).then(|| PathBuf::from(dir_str));

            for peer in preview.seen_peers {
                if !mirrors.contains(&peer) {
                    mirrors.push(peer);
                }
            }

            let bt_only_files = if chosen.len() == preview.files.len() {
                None
            } else {
                Some(chosen)
            };

            let mut req = CreateTaskReq::new(url);
            req.file_name = Some(folder_name);
            req.save_dir = save_dir;
            req.headers = headers;
            req.mirror_urls = mirrors;
            req.bt_only_files = bt_only_files;
            req.start_immediately = true;

            guard_for_submit.cancel();
            store_for_submit.read(cx).submit_new_task(req);
            true
        });

        let submit_for_btn = submit_selected.clone();
        let submit_for_ok = submit_selected;

        let store_for_bg = store.clone();
        let state_for_bg = state.clone();
        let guard_for_bg = probe_guard.clone();
        let name_for_bg = name_input.clone();
        let dir_for_bg = dir_input.clone();

        let guard_for_cancel = probe_guard.clone();
        let guard_for_close = probe_guard.clone();

        let inline_err = local_err.borrow().clone();

        let mut body = v_flex()
            .gap_3()
            .w_full()
            .child(source_row)
            .child(
                v_flex()
                    .gap_1()
                    .w_full()
                    .child(
                        div()
                            .text_xs()
                            .text_color(muted)
                            .child("任务名称（保存子文件夹名） *"),
                    )
                    .child(Input::new(&name_input)),
            )
            .child(dir_row)
            .child(files_section);

        if let Some(msg) = inline_err {
            body = body.child(div().text_xs().text_color(danger).child(msg));
        }

        let mut footer =
            DialogFooter::new().child(DialogClose::new().trigger(|btn| btn.small().label("取消")));

        if is_magnet && (loading || preview.is_none()) {
            footer = footer.child(
                Button::new("bt-sel-bg-all")
                    .outline()
                    .small()
                    .icon(Icon::new(IconName::Download))
                    .label("后台下载全部文件")
                    .on_click(move |_, window, cx| {
                        let (url, headers, mirrors) = {
                            let s = state_for_bg.borrow();
                            (s.source_url.clone(), s.headers.clone(), s.mirror_urls.clone())
                        };
                        let raw_name = name_for_bg.read(cx).value().trim().to_string();
                        let fallback_name = extract_provisional_bt_name(&url);
                        let folder_name = sanitize_bt_folder_name(if raw_name.is_empty() {
                            &fallback_name
                        } else {
                            &raw_name
                        });
                        let dir_str = dir_for_bg.read(cx).value().trim().to_string();
                        let save_dir = (!dir_str.is_empty()).then(|| PathBuf::from(dir_str));

                        let mut req = CreateTaskReq::new(url);
                        req.file_name = Some(folder_name);
                        req.save_dir = save_dir;
                        req.headers = headers;
                        req.mirror_urls = mirrors;
                        req.bt_only_files = None;
                        req.start_immediately = true;

                        guard_for_bg.cancel();
                        store_for_bg.read(cx).submit_new_task(req);
                        window.close_dialog(cx);
                    }),
            );
        }

        let can_start = !loading && preview.is_some() && selected_count > 0;
        footer = footer.child(
            Button::new("bt-sel-start")
                .primary()
                .small()
                .disabled(!can_start)
                .icon(Icon::new(IconName::Download))
                .label(if selected_count > 0 && selected_count < total_files {
                    format!("开始下载（已选 {selected_count} 个）")
                } else {
                    "开始下载".to_string()
                })
                .on_click(move |_, window, cx| {
                    if submit_for_btn(window, cx) {
                        window.close_dialog(cx);
                    }
                }),
        );

        let title = if let Some(ref p) = preview {
            let short_hash: String = p.info_hash.chars().take(10).collect();
            format!("选择 BT 下载文件（{short_hash}...）")
        } else {
            "选择 BT 下载文件".to_string()
        };

        dialog
            .title(title)
            .w(px(660.))
            .centered()
            .on_ok(move |_, window, cx| submit_for_ok(window, cx))
            .on_cancel(move |_, _, _| {
                guard_for_cancel.cancel();
                true
            })
            .on_close(move |_, _, _| {
                guard_for_close.cancel();
            })
            .child(body)
            .footer(footer)
    });
}
