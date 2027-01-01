use crate::store::AppStore;
use crate::views::bt_select_modal::open_bt_select_dialog;
use neojet_core::{CreateTaskReq, ProtocolKind, RequestHeaders};
use neojet_ipc::{BrowserTaskPayload, is_supported_task_target};
use gpui_kit::assets::IconName;
use gpui_kit::component::{
    ActiveTheme as _, Icon, Sizable as _, WindowExt as _,
    button::{Button, ButtonVariants as _},
    dialog::{DialogClose, DialogFooter},
    h_flex,
    input::{Input, InputState},
    v_flex,
};
use gpui_kit::*;
use std::cell::Cell;
use std::path::PathBuf;
use std::rc::Rc;

/// 新建任务弹窗的预填充参数（支持剪贴板单 URL、悬浮球拖入 URL / `.torrent` 或浏览器扩展附带完整 Cookie/Referer）
#[derive(Debug, Clone, Default)]
pub struct NewTaskPrefill {
    pub url: Option<String>,
    pub file_name: Option<String>,
    pub save_dir: Option<PathBuf>,
    pub referer: Option<String>,
    pub cookie: Option<String>,
    pub user_agent: Option<String>,
    pub mirror_urls: Vec<String>,
}

impl NewTaskPrefill {
    pub fn from_url_opt(url: Option<String>) -> Self {
        Self {
            url,
            ..Default::default()
        }
    }
}

impl From<BrowserTaskPayload> for NewTaskPrefill {
    fn from(p: BrowserTaskPayload) -> Self {
        Self {
            url: Some(p.url),
            file_name: p.file_name,
            save_dir: None,
            referer: p.referer,
            cookie: p.cookie,
            user_agent: p.user_agent,
            mirror_urls: p.mirror_urls,
        }
    }
}

pub fn parse_mirror_list(raw: &str) -> Vec<String> {
    raw.split(|c: char| c == ',' || c == ';' || c.is_whitespace())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(ToOwned::to_owned)
        .collect()
}

/// 打开经典的「新建下载任务」对话框（全面支持 HTTP/HTTPS、FTP/FTPS、Magnet 磁力、本地 `.torrent` 种子与 MHT 多镜像源）
pub fn open_new_task_dialog(
    store: Entity<AppStore>,
    prefill: NewTaskPrefill,
    window: &mut Window,
    cx: &mut App,
) {
    let prefs = store.read(cx).preferences.clone();
    let default_dir = prefs.default_save_dir.to_string_lossy().into_owned();
    let adaptive_enabled = prefs.adaptive_threads;
    let default_threads = if adaptive_enabled {
        String::new()
    } else {
        prefs.default_threads_per_task.to_string()
    };

    let initial_url = prefill.url.unwrap_or_else(|| {
        cx.read_from_clipboard()
            .and_then(|item| item.text())
            .map(|s| s.trim().to_string())
            .filter(|s| is_supported_task_target(s))
            .unwrap_or_default()
    });

    let initial_filename = prefill.file_name.unwrap_or_default();
    let initial_referer = prefill.referer.unwrap_or_default();
    let initial_cookie = prefill.cookie.unwrap_or_default();
    let initial_mirrors = prefill.mirror_urls.join(", ");
    let inherited_ua = prefill.user_agent;

    let url_input = cx.new(|cx| {
        InputState::new(window, cx)
            .placeholder("支持 http(s)://、ftp(s)://、magnet:?xt=...、ed2k://|file|...|/ 或本地 .torrent 路径")
            .default_value(initial_url)
    });

    let mirrors_input = cx.new(|cx| {
        InputState::new(window, cx)
            .placeholder("可选：多镜像源 URL (HTTP/FTP 混合条带加速) 或 BT 额外 Tracker，多个用逗号/空格分隔")
            .default_value(initial_mirrors)
    });

    let filename_input = cx.new(|cx| {
        InputState::new(window, cx)
            .placeholder("留空则根据响应头 / URL / 种子元数据自动解析")
            .default_value(initial_filename)
    });

    let dir_input = cx.new(|cx| {
        InputState::new(window, cx)
            .placeholder("保存目录")
            .default_value(default_dir)
    });

    let threads_input = cx.new(|cx| {
        let placeholder = if adaptive_enabled { "自动" } else { "1 ~ 32" };
        InputState::new(window, cx)
            .placeholder(placeholder)
            .default_value(default_threads)
    });

    let referer_input = cx.new(|cx| {
        InputState::new(window, cx)
            .placeholder("可选：来源页 Referer（用于 HTTP 防盗链资源）")
            .default_value(initial_referer)
    });

    let cookie_input = cx.new(|cx| {
        InputState::new(window, cx)
            .placeholder("可选：Cookie（用于需要登录态的 HTTP 直链）")
            .default_value(initial_cookie)
    });

    let error_hint: Rc<std::cell::RefCell<Option<String>>> =
        Rc::new(std::cell::RefCell::new(None));
    let initial_focus = Cell::new(true);

    window.open_dialog(cx, move |dialog, window, cx| {
        if initial_focus.replace(false) {
            url_input.focus_handle(cx).focus(window, cx);
        }

        let current_err = error_hint.borrow().clone();

        let store_for_submit = store.clone();
        let url_for_submit = url_input.clone();
        let mirrors_for_submit = mirrors_input.clone();
        let filename_for_submit = filename_input.clone();
        let dir_for_submit = dir_input.clone();
        let threads_for_submit = threads_input.clone();
        let referer_for_submit = referer_input.clone();
        let cookie_for_submit = cookie_input.clone();
        let ua_for_submit = inherited_ua.clone();
        let err_for_submit = error_hint.clone();

        #[derive(Clone, Copy, PartialEq, Eq)]
        enum SubmitOutcome {
            StayOpen,
            CloseNow,
            SwitchedToBtDialog,
        }

        let submit_handler = Rc::new(move |window: &mut Window, cx: &mut App| -> SubmitOutcome {
            let raw_url = url_for_submit.read(cx).value().trim().to_string();
            if !is_supported_task_target(&raw_url) {
                *err_for_submit.borrow_mut() = Some(
                    "请输入有效的 http(s)://、ftp(s)://、magnet:? 链接，或选择本地 .torrent 种子文件"
                        .into(),
                );
                window.refresh();
                return SubmitOutcome::StayOpen;
            }

            if raw_url.to_ascii_lowercase().ends_with(".torrent")
                && !raw_url.to_ascii_lowercase().starts_with("http://")
                && !raw_url.to_ascii_lowercase().starts_with("https://")
                && !raw_url.to_ascii_lowercase().starts_with("file://")
                && !std::path::Path::new(&raw_url).exists()
            {
                *err_for_submit.borrow_mut() =
                    Some(format!("未找到本地种子文件: {raw_url}"));
                window.refresh();
                return SubmitOutcome::StayOpen;
            }

            let mirror_urls = parse_mirror_list(mirrors_for_submit.read(cx).value().as_ref());

            let file_name = {
                let v = filename_for_submit.read(cx).value().trim().to_string();
                if v.is_empty() { None } else { Some(v) }
            };

            let save_dir = {
                let v = dir_for_submit.read(cx).value().trim().to_string();
                if v.is_empty() {
                    None
                } else {
                    Some(PathBuf::from(v))
                }
            };

            let referer = {
                let v = referer_for_submit.read(cx).value().trim().to_string();
                if v.is_empty() { None } else { Some(v) }
            };

            let cookie = {
                let v = cookie_for_submit.read(cx).value().trim().to_string();
                if v.is_empty() { None } else { Some(v) }
            };

            if ProtocolKind::detect(&raw_url) == ProtocolKind::BitTorrent {
                let bt_prefill = NewTaskPrefill {
                    url: Some(raw_url),
                    file_name,
                    save_dir,
                    referer,
                    cookie,
                    user_agent: ua_for_submit.clone().filter(|s| !s.trim().is_empty()),
                    mirror_urls,
                };
                window.close_dialog(cx);
                open_bt_select_dialog(store_for_submit.clone(), bt_prefill, window, cx);
                return SubmitOutcome::SwitchedToBtDialog;
            }

            let raw_threads = threads_for_submit.read(cx).value().trim().to_string();
            let (auto_threads_override, max_threads_override) =
                if raw_threads.is_empty()
                    || raw_threads.eq_ignore_ascii_case("auto")
                    || raw_threads == "自动"
                {
                    (None, None)
                } else {
                    match raw_threads.parse::<u8>() {
                        Ok(n) if (1..=32).contains(&n) => (Some(false), Some(n)),
                        _ => {
                            *err_for_submit.borrow_mut() = Some(
                                "并发线程数请输入 1 ~ 32 之间的整数，或留空自动动态调整".into(),
                            );
                            window.refresh();
                            return SubmitOutcome::StayOpen;
                        }
                    }
                };

            let mut req = CreateTaskReq::new(raw_url);
            req.file_name = file_name;
            req.save_dir = save_dir;
            req.auto_threads = auto_threads_override;
            req.max_threads = max_threads_override;
            req.mirror_urls = mirror_urls;
            req.headers = RequestHeaders {
                user_agent: ua_for_submit.clone().filter(|s| !s.trim().is_empty()),
                referer,
                cookie,
                ..Default::default()
            };

            store_for_submit.read(cx).submit_new_task(req);
            SubmitOutcome::CloseNow
        });

        let submit_for_btn = submit_handler.clone();
        let submit_for_ok = submit_handler;

        let store_for_picker = store.clone();
        let dir_for_picker_handoff = dir_input.clone();
        let mirrors_for_picker = mirrors_input.clone();
        let referer_for_picker = referer_input.clone();
        let cookie_for_picker = cookie_input.clone();
        let ua_for_picker = inherited_ua.clone();
        let err_for_picker = error_hint.clone();
        let dir_for_picker = dir_input.clone();

        let muted = cx.theme().muted_foreground;
        let danger = cx.theme().danger;

        let url_header = h_flex()
            .w_full()
            .justify_between()
            .items_center()
            .child(
                div()
                    .text_xs()
                    .text_color(muted)
                    .child("下载链接 (HTTP / FTP / Magnet) 或 BT 种子 *"),
            )
            .child(
                Button::new("pick-torrent-file")
                    .outline()
                    .xsmall()
                    .icon(Icon::new(IconName::FolderOpen))
                    .label("选择 .torrent 种子...")
                    .on_click(move |_, window, cx| {
                        let rx = cx.prompt_for_paths(PathPromptOptions {
                            files: true,
                            directories: false,
                            multiple: false,
                            prompt: Some("选择 .torrent 种子文件".into()),
                        });
                        let store_entity = store_for_picker.clone();
                        let dir_ent = dir_for_picker_handoff.clone();
                        let mirrors_ent = mirrors_for_picker.clone();
                        let referer_ent = referer_for_picker.clone();
                        let cookie_ent = cookie_for_picker.clone();
                        let ua_opt = ua_for_picker.clone();
                        let err_cell = err_for_picker.clone();
                        window
                            .spawn(cx, async move |cx| {
                                if let Ok(Ok(Some(paths))) = rx.await {
                                    if let Some(p) = paths.first() {
                                        let path_str = p.to_string_lossy().into_owned();
                                        let _ = cx.update(|window, cx| {
                                            *err_cell.borrow_mut() = None;
                                            let dir_v = dir_ent.read(cx).value().trim().to_string();
                                            let mirrors_v = parse_mirror_list(
                                                mirrors_ent.read(cx).value().as_ref(),
                                            );
                                            let ref_v =
                                                referer_ent.read(cx).value().trim().to_string();
                                            let ck_v =
                                                cookie_ent.read(cx).value().trim().to_string();
                                            let bt_prefill = NewTaskPrefill {
                                                url: Some(path_str),
                                                file_name: None,
                                                save_dir: (!dir_v.is_empty())
                                                    .then(|| PathBuf::from(dir_v)),
                                                referer: (!ref_v.is_empty()).then_some(ref_v),
                                                cookie: (!ck_v.is_empty()).then_some(ck_v),
                                                user_agent: ua_opt
                                                    .clone()
                                                    .filter(|s| !s.trim().is_empty()),
                                                mirror_urls: mirrors_v,
                                            };
                                            window.close_dialog(cx);
                                            open_bt_select_dialog(store_entity, bt_prefill, window, cx);
                                            window.refresh();
                                        });
                                    }
                                }
                            })
                            .detach();
                    }),
            );

        let dir_row = v_flex()
            .gap_1()
            .w_full()
            .child(div().text_xs().text_color(muted).child("保存到目录"))
            .child(
                h_flex()
                    .gap_2()
                    .w_full()
                    .child(div().flex_1().child(Input::new(&dir_input)))
                    .child(
                        Button::new("pick-save-dir")
                            .outline()
                            .small()
                            .icon(Icon::new(IconName::Folder))
                            .label("浏览")
                            .on_click(move |_, window, cx| {
                                let rx = cx.prompt_for_paths(PathPromptOptions {
                                    files: false,
                                    directories: true,
                                    multiple: false,
                                    prompt: Some("选择下载保存目录".into()),
                                });
                                let dir_entity = dir_for_picker.clone();
                                window
                                    .spawn(cx, async move |cx| {
                                        if let Ok(Ok(Some(paths))) = rx.await {
                                            if let Some(p) = paths.first() {
                                                let path_str = p.to_string_lossy().into_owned();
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
            );

        let mut body = v_flex()
            .gap_3()
            .w_full()
            .child(v_flex().gap_1().w_full().child(url_header).child(Input::new(&url_input)))
            .child(field_row(
                "多镜像源 (MHT 多服务器混合加速 / 额外 Tracker，可选)",
                Input::new(&mirrors_input),
                muted,
            ))
            .child(
                h_flex()
                    .gap_3()
                    .w_full()
                    .child(
                        div()
                            .flex_1()
                            .child(field_row("重命名文件 (HTTP/FTP)", Input::new(&filename_input), muted)),
                    )
                    .child(
                        div()
                            .w(px(136.))
                            .child(field_row("并发线程 (留空自动)", Input::new(&threads_input), muted)),
                    ),
            )
            .child(dir_row)
            .child(field_row("Referer (防盗链可选)", Input::new(&referer_input), muted))
            .child(field_row("Cookie (登录态可选)", Input::new(&cookie_input), muted));

        if let Some(err_msg) = current_err {
            body = body.child(div().text_xs().text_color(danger).child(err_msg));
        }

        let footer = DialogFooter::new()
            .child(DialogClose::new().trigger(|btn| btn.small().label("取消")))
            .child(
                Button::new("confirm-new-download")
                    .primary()
                    .small()
                    .icon(Icon::new(IconName::Download))
                    .label("立即下载")
                    .on_click(move |_, window, cx| {
                        if matches!(submit_for_btn(window, cx), SubmitOutcome::CloseNow) {
                            window.close_dialog(cx);
                        }
                    }),
            );

        dialog
            .title("新建下载任务")
            .w(px(580.))
            .centered()
            .on_ok(move |_, window, cx| {
                matches!(submit_for_ok(window, cx), SubmitOutcome::CloseNow)
            })
            .child(body)
            .footer(footer)
    });
}

fn field_row(label: &'static str, control: impl IntoElement, label_color: Hsla) -> Div {
    v_flex()
        .gap_1()
        .w_full()
        .child(div().text_xs().text_color(label_color).child(label))
        .child(control)
}
