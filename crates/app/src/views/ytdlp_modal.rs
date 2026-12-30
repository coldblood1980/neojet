use crate::store::{AppStore, SettingsSection, format_bytes, format_eta};
use crate::views::new_task_modal::NewTaskPrefill;
use neojet_core::{CreateTaskReq, RequestHeaders, YtDlpEnvStatus, YtDlpMediaInfo};
use neojet_ipc::is_supported_task_target;
use gpui_kit::assets::IconName;
use gpui_kit::component::{
    ActiveTheme as _, Disableable as _, Icon, Sizable as _, WindowExt as _,
    button::{Button, ButtonVariants as _},
    dialog::{DialogClose, DialogFooter},
    h_flex,
    input::{Input, InputState},
    scroll::ScrollableElement as _,
    v_flex,
};
use gpui_kit::*;
use std::cell::RefCell;
use std::rc::Rc;

#[derive(Default)]
struct YtDlpDialogState {
    env_checked: bool,
    env: YtDlpEnvStatus,
    parsing: bool,
    auto_parsed_once: bool,
    status_msg: Option<(String, bool)>,
    media_info: Option<YtDlpMediaInfo>,
}

/// 打开「yt-dlp 网页视频解析与下载」面板
/// - 自动探测本地 `yt-dlp.exe` 与 `ffmpeg.exe`，缺失时引导前往「全局设置 -> 流媒体组件」一键下载或配置路径
/// - 支持从浏览器右键 / 扩展弹窗带入网页 URL 与登录态 Cookie 并自动开始解析
pub fn open_ytdlp_dialog(
    store: Entity<AppStore>,
    prefill: Option<NewTaskPrefill>,
    window: &mut Window,
    cx: &mut App,
) {
    let initial_url = prefill
        .as_ref()
        .and_then(|p| p.url.clone())
        .or_else(|| {
            cx.read_from_clipboard()
                .and_then(|item| item.text())
                .map(|s| s.trim().to_string())
                .filter(|s| {
                    let l = s.to_ascii_lowercase();
                    (l.starts_with("http://") || l.starts_with("https://"))
                        && is_supported_task_target(s)
                })
        })
        .unwrap_or_default();
    let initial_cookie = prefill
        .as_ref()
        .and_then(|p| p.cookie.clone())
        .unwrap_or_default();
    let initial_referer = prefill.as_ref().and_then(|p| p.referer.clone());
    let initial_ua = prefill.as_ref().and_then(|p| p.user_agent.clone());
    let auto_parse_url = prefill.as_ref().and_then(|p| p.url.clone());

    let url_input = cx.new(|cx| {
        InputState::new(window, cx)
            .placeholder("粘贴 YouTube / B站 / X / TikTok / Vimeo / Twitch 等 1000+ 站点视频链接")
            .default_value(initial_url)
    });
    let cookie_input = cx.new(|cx| {
        InputState::new(window, cx)
            .placeholder("可选：Cookie（由浏览器扩展自动带入，或手动粘贴用于会员/登录视频）")
            .default_value(initial_cookie)
    });

    let state = Rc::new(RefCell::new(YtDlpDialogState::default()));

    // 打开弹窗时异步探测本地 yt-dlp 与 FFmpeg 环境；若来自浏览器扩展且 yt-dlp 就绪则自动触发解析
    {
        let win_handle = window.window_handle();
        let engine = store.read(cx).engine.clone();
        let state_env = state.clone();
        let cookie_for_auto = cookie_input.clone();
        let auto_url_opt = auto_parse_url;
        let auto_ref_opt = initial_referer.clone();
        let auto_ua_opt = initial_ua.clone();

        cx.spawn(async move |cx| {
            let env_res = engine.check_ytdlp_status().await.unwrap_or_default();
            let ytdlp_ready = env_res.ytdlp_path.is_some();
            let mut should_auto_parse = false;
            let _ = cx.update_window(win_handle, |_, window, _| {
                let mut st = state_env.borrow_mut();
                st.env_checked = true;
                st.env = env_res;
                if ytdlp_ready && auto_url_opt.is_some() && !st.auto_parsed_once {
                    st.auto_parsed_once = true;
                    st.parsing = true;
                    st.status_msg = Some(("正在通过 yt-dlp 解析网页视频信息...".into(), false));
                    should_auto_parse = true;
                }
                window.refresh();
            });

            if should_auto_parse {
                if let Some(target_url) = auto_url_opt {
                    let cookie_val = cx
                        .update_window(win_handle, |_, _, cx| {
                            cookie_for_auto.read(cx).value().trim().to_string()
                        })
                        .unwrap_or_default();
                    let headers = RequestHeaders {
                        cookie: (!cookie_val.is_empty()).then_some(cookie_val),
                        referer: auto_ref_opt.or_else(|| Some(target_url.clone())),
                        user_agent: auto_ua_opt,
                        ..Default::default()
                    };
                    let info_res = engine.extract_ytdlp_info(target_url, headers).await;
                    let _ = cx.update_window(win_handle, |_, window, _| {
                        let mut st = state_env.borrow_mut();
                        st.parsing = false;
                        match info_res {
                            Ok(info) => {
                                st.status_msg = Some((
                                    format!("解析成功，共发现 {} 个可选画质档位", info.options.len()),
                                    false,
                                ));
                                st.media_info = Some(info);
                            }
                            Err(e) => {
                                st.status_msg = Some((format!("解析失败: {e}"), true));
                            }
                        }
                        window.refresh();
                    });
                }
            }
        })
        .detach();
    }

    let referer_base = initial_referer;
    let ua_base = initial_ua;

    window.open_dialog(cx, move |dialog, window, cx| {
        let win_handle = window.window_handle();
        let muted = cx.theme().muted_foreground;
        let border = cx.theme().border;
        let success = cx.theme().success;
        let danger = cx.theme().danger;
        let warning = cx.theme().warning;
        let card_bg = cx.theme().secondary.opacity(0.45);

        let (env_checked, env, parsing, status_msg, media_info) = {
            let s = state.borrow();
            (
                s.env_checked,
                s.env.clone(),
                s.parsing,
                s.status_msg.clone(),
                s.media_info.clone(),
            )
        };

        let ytdlp_ready = env.ytdlp_path.is_some();
        let store_for_goto_ytdlp = store.clone();
        let store_for_goto_ffmpeg = store.clone();

        let store_for_parse = store.clone();
        let url_for_parse = url_input.clone();
        let cookie_for_parse = cookie_input.clone();
        let state_for_parse = state.clone();
        let ref_for_parse = referer_base.clone();
        let ua_for_parse = ua_base.clone();

        let parse_handler = move |window: &mut Window, cx: &mut App| {
            let target_url = url_for_parse.read(cx).value().trim().to_string();
            let lower = target_url.to_ascii_lowercase();
            if (!lower.starts_with("http://") && !lower.starts_with("https://"))
                || !is_supported_task_target(&target_url)
            {
                state_for_parse.borrow_mut().status_msg =
                    Some(("请输入有效的 http:// 或 https:// 网页视频链接".into(), true));
                window.refresh();
                return;
            }
            let cookie_val = cookie_for_parse.read(cx).value().trim().to_string();
            let headers = RequestHeaders {
                cookie: (!cookie_val.is_empty()).then_some(cookie_val),
                referer: ref_for_parse.clone().or_else(|| Some(target_url.clone())),
                user_agent: ua_for_parse.clone(),
                ..Default::default()
            };

            {
                let mut st = state_for_parse.borrow_mut();
                st.parsing = true;
                st.status_msg = Some(("正在调用 yt-dlp 解析视频元数据与清晰度...".into(), false));
            }
            window.refresh();

            let engine = store_for_parse.read(cx).engine.clone();
            let state_done = state_for_parse.clone();
            cx.spawn(async move |cx| {
                let res = engine.extract_ytdlp_info(target_url, headers).await;
                let _ = cx.update_window(win_handle, |_, window, _| {
                    let mut st = state_done.borrow_mut();
                    st.parsing = false;
                    match res {
                        Ok(info) => {
                            st.status_msg = Some((
                                format!("解析成功，共发现 {} 个可选画质档位", info.options.len()),
                                false,
                            ));
                            st.media_info = Some(info);
                        }
                        Err(e) => {
                            st.status_msg = Some((format!("解析失败: {e}"), true));
                        }
                    }
                    window.refresh();
                });
            })
            .detach();
        };

        let store_for_quick = store.clone();
        let url_for_quick = url_input.clone();
        let cookie_for_quick = cookie_input.clone();
        let state_for_quick = state.clone();
        let ref_for_quick = referer_base.clone();
        let ua_for_quick = ua_base.clone();
        let has_ffmpeg = env.ffmpeg_path.is_some();

        let quick_download_handler = move |window: &mut Window, cx: &mut App| {
            let target_url = url_for_quick.read(cx).value().trim().to_string();
            let lower = target_url.to_ascii_lowercase();
            if (!lower.starts_with("http://") && !lower.starts_with("https://"))
                || !is_supported_task_target(&target_url)
            {
                state_for_quick.borrow_mut().status_msg =
                    Some(("请输入有效的 http:// 或 https:// 网页视频链接".into(), true));
                window.refresh();
                return;
            }
            let cookie_val = cookie_for_quick.read(cx).value().trim().to_string();
            let mut req = CreateTaskReq::new(target_url.clone());
            req.ytdlp_format = Some(if has_ffmpeg {
                "bv*+ba/b".into()
            } else {
                "b".into()
            });
            req.headers = RequestHeaders {
                cookie: (!cookie_val.is_empty()).then_some(cookie_val),
                referer: ref_for_quick.clone().or(Some(target_url)),
                user_agent: ua_for_quick.clone(),
                ..Default::default()
            };
            req.start_immediately = true;
            store_for_quick.read(cx).submit_new_task(req);
            window.close_dialog(cx);
        };

        // 环境状态栏
        let env_bar = if !env_checked {
            h_flex()
                .w_full()
                .p_2()
                .rounded(px(6.))
                .bg(card_bg)
                .border_1()
                .border_color(border)
                .text_xs()
                .text_color(muted)
                .child("正在检测本地 yt-dlp 与 FFmpeg 环境...")
        } else if ytdlp_ready {
            let ver = env.ytdlp_version.as_deref().unwrap_or("已就绪");
            let ff_missing = env.ffmpeg_path.is_none();
            let ff_hint = env
                .ffmpeg_version
                .as_deref()
                .and_then(neojet_core::ytdlp_driver::evaluate_ffmpeg_version_hint);
            let ff_txt = if ff_missing {
                "FFmpeg: 未检测到（当前使用单文件直出，推荐 FFmpeg 7.1+）".to_string()
            } else if let Some(ff_ver) = env.ffmpeg_version.as_deref() {
                if ff_hint.is_some() {
                    format!("FFmpeg {ff_ver}（版本偏旧，建议升级至 7.1+）")
                } else {
                    format!("FFmpeg {ff_ver}（支持 1080p/4K 音视频合并）")
                }
            } else {
                "FFmpeg: 已检测到（支持 1080p/4K 音视频合并）".to_string()
            };
            let ff_warn = ff_missing || ff_hint.is_some();
            let mut bar = h_flex()
                .w_full()
                .p_2()
                .gap_2()
                .justify_between()
                .items_center()
                .rounded(px(6.))
                .bg(card_bg)
                .border_1()
                .border_color(border)
                .child(
                    div()
                        .text_xs()
                        .text_color(success)
                        .child(format!("● yt-dlp v{ver}")),
                )
                .child(
                    h_flex()
                        .gap_2()
                        .items_center()
                        .child(
                            div()
                                .text_xs()
                                .text_color(if ff_warn { warning } else { muted })
                                .child(ff_txt),
                        ),
                );
            if ff_warn {
                bar = bar.child(
                    Button::new("goto-ffmpeg-settings")
                        .outline()
                        .xsmall()
                        .icon(Icon::new(IconName::Settings))
                        .label("配置 FFmpeg")
                        .on_click(move |_, window, cx| {
                            window.close_dialog(cx);
                            store_for_goto_ffmpeg.update(cx, |s, cx| {
                                s.open_settings_page(Some(SettingsSection::Streaming));
                                cx.notify();
                            });
                        }),
                );
            }
            bar
        } else {
            h_flex()
                .w_full()
                .p_2()
                .gap_2()
                .justify_between()
                .items_center()
                .rounded(px(6.))
                .bg(cx.theme().warning.opacity(0.12))
                .border_1()
                .border_color(warning.opacity(0.5))
                .child(
                    div()
                        .text_xs()
                        .text_color(warning)
                        .child("尚未检测到 yt-dlp.exe，请先在全局设置中一键下载或指定路径"),
                )
                .child(
                    Button::new("goto-ytdlp-settings")
                        .primary()
                        .xsmall()
                        .icon(Icon::new(IconName::Settings))
                        .label("前往全局设置")
                        .on_click(move |_, window, cx| {
                            window.close_dialog(cx);
                            store_for_goto_ytdlp.update(cx, |s, cx| {
                                s.open_settings_page(Some(SettingsSection::Streaming));
                                cx.notify();
                            });
                        }),
                )
        };

        // 画质列表区域
        let mut results_box = v_flex()
            .id("ytdlp-formats-list")
            .w_full()
            .h(px(230.))
            .overflow_y_scrollbar()
            .gap_2()
            .p_2()
            .rounded(px(6.))
            .border_1()
            .border_color(border);

        if let Some(info) = media_info {
            let mut meta_parts = Vec::new();
            if let Some(up) = info.uploader.as_deref() {
                meta_parts.push(up.to_string());
            }
            if info.is_live {
                meta_parts.push("直播流".to_string());
            } else if let Some(dur) = info.duration_secs.filter(|&d| d > 0.0) {
                meta_parts.push(format!("时长 {}", format_eta(Some(dur.round() as u64))));
            }
            results_box = results_box.child(
                v_flex()
                    .w_full()
                    .pb_2()
                    .gap_1()
                    .border_b_1()
                    .border_color(border)
                    .child(
                        div()
                            .text_sm()
                            .font_weight(FontWeight::SEMIBOLD)
                            .child(info.title.clone()),
                    )
                    .child(
                        div()
                            .text_xs()
                            .text_color(muted)
                            .child(meta_parts.join("  ·  ")),
                    ),
            );

            for (idx, opt) in info.options.into_iter().enumerate() {
                let store_dl = store.clone();
                let cookie_dl = cookie_input.clone();
                let state_dl = state.clone();
                let target_url = info.webpage_url.clone();
                let raw_title = info.title.clone();
                let ref_dl = referer_base.clone();
                let ua_dl = ua_base.clone();
                let opt_c = opt.clone();

                let badge_txt = if opt.is_audio_only {
                    "AUDIO"
                } else if opt.id_label == "best" {
                    "BEST"
                } else {
                    "VIDEO"
                };
                let (badge_fg, badge_bg) = if opt.is_audio_only {
                    (success, success.opacity(0.18))
                } else if opt.id_label == "best" {
                    (warning, warning.opacity(0.18))
                } else {
                    (cx.theme().primary, cx.theme().primary.opacity(0.16))
                };

                let size_txt = opt
                    .estimated_size
                    .map(|s| format!("约 {}", format_bytes(s)))
                    .unwrap_or_else(|| format!(".{}", opt.suggested_ext));

                let row = h_flex()
                    .w_full()
                    .p_2()
                    .gap_2()
                    .items_center()
                    .justify_between()
                    .rounded(px(6.))
                    .bg(card_bg)
                    .border_1()
                    .border_color(border)
                    .child(
                        h_flex()
                            .flex_1()
                            .min_w(px(0.))
                            .gap_2()
                            .items_center()
                            .child(
                                div()
                                    .px(px(5.))
                                    .py(px(1.))
                                    .rounded(px(4.))
                                    .bg(badge_bg)
                                    .text_xs()
                                    .font_weight(FontWeight::SEMIBOLD)
                                    .text_color(badge_fg)
                                    .child(badge_txt),
                            )
                            .child(
                                div()
                                    .text_xs()
                                    .font_weight(FontWeight::MEDIUM)
                                    .child(opt.display_label.clone()),
                            )
                            .child(div().text_xs().text_color(muted).child(size_txt)),
                    )
                    .child(
                        Button::new(("ytdlp-dl-opt", idx))
                            .primary()
                            .xsmall()
                            .icon(Icon::new(IconName::Download))
                            .label("立即下载")
                            .on_click(move |_, window, cx| {
                                let cookie_val = cookie_dl.read(cx).value().trim().to_string();
                                let clean_title: String = raw_title
                                    .chars()
                                    .map(|c| {
                                        if matches!(c, '<' | '>' | ':' | '"' | '/' | '\\' | '|' | '?' | '*') {
                                            '_'
                                        } else {
                                            c
                                        }
                                    })
                                    .collect::<String>()
                                    .trim()
                                    .chars()
                                    .take(86)
                                    .collect();
                                let fname = if opt_c.id_label == "best" || opt_c.is_audio_only {
                                    format!("{clean_title}.{}", opt_c.suggested_ext)
                                } else {
                                    format!("{clean_title}_{}.{}", opt_c.id_label, opt_c.suggested_ext)
                                };

                                let mut req = CreateTaskReq::new(target_url.clone());
                                req.file_name = Some(fname.clone());
                                req.ytdlp_format = Some(opt_c.format_selector.clone());
                                req.headers = RequestHeaders {
                                    cookie: (!cookie_val.is_empty()).then_some(cookie_val),
                                    referer: ref_dl.clone().or_else(|| Some(target_url.clone())),
                                    user_agent: ua_dl.clone(),
                                    ..Default::default()
                                };
                                req.start_immediately = true;
                                store_dl.read(cx).submit_new_task(req);
                                state_dl.borrow_mut().status_msg =
                                    Some((format!("已加入 yt-dlp 下载队列: {fname}"), false));
                                window.refresh();
                            }),
                    );

                results_box = results_box.child(row);
            }
        } else {
            results_box = results_box.child(
                v_flex()
                    .flex_1()
                    .w_full()
                    .h_full()
                    .items_center()
                    .justify_center()
                    .gap_1()
                    .child(
                        div()
                            .text_xs()
                            .text_color(muted)
                            .child("支持 YouTube、Bilibili、X/Twitter、TikTok、Vimeo、Twitch 等 1000+ 站点"),
                    )
                    .child(
                        div()
                            .text_xs()
                            .text_color(muted)
                            .child("输入视频网页地址并点击「解析视频」，或从浏览器右键/插件一键发送"),
                    ),
            );
        }

        let mut body = v_flex()
            .gap_3()
            .w_full()
            .child(env_bar)
            .child(
                h_flex()
                    .gap_2()
                    .w_full()
                    .items_center()
                    .child(div().flex_1().child(Input::new(&url_input)))
                    .child(
                        Button::new("ytdlp-parse-btn")
                            .primary()
                            .small()
                            .disabled(parsing || !ytdlp_ready)
                            .icon(Icon::new(IconName::Video))
                            .label(if parsing { "解析中..." } else { "解析视频" })
                            .on_click(move |_, window, cx| {
                                parse_handler(window, cx);
                            }),
                    )
                    .child(
                        Button::new("ytdlp-quick-dl-btn")
                            .outline()
                            .small()
                            .disabled(parsing || !ytdlp_ready)
                            .label("直接最佳画质下载")
                            .on_click(move |_, window, cx| {
                                quick_download_handler(window, cx);
                            }),
                    ),
            )
            .child(
                v_flex()
                    .gap_1()
                    .w_full()
                    .child(
                        div()
                            .text_xs()
                            .text_color(muted)
                            .child("可选 Cookie（浏览器扩展调用时自动附带当前站点登录态）"),
                    )
                    .child(Input::new(&cookie_input)),
            )
            .child(results_box);

        if let Some((msg, is_err)) = status_msg {
            body = body.child(
                div()
                    .text_xs()
                    .text_color(if is_err { danger } else { success })
                    .child(msg),
            );
        }

        dialog
            .title("网页视频解析与下载 (yt-dlp)")
            .w(px(680.))
            .centered()
            .child(body)
            .footer(
                DialogFooter::new()
                    .child(DialogClose::new().trigger(|btn| btn.small().label("关闭"))),
            )
    });
}
