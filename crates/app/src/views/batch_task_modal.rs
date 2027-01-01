use crate::store::AppStore;
use neojet_core::{CreateTaskReq, RequestHeaders, WildcardStarSpec, expand_batch_urls};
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
use std::cell::{Cell, RefCell};
use std::path::PathBuf;
use std::rc::Rc;

/// 打开经典 FlashGet「新建批量下载任务」对话框，支持 `(*)` 通配符序列与 `[01..99]` / `[a..z]` 区间实时预览
pub fn open_batch_task_dialog(store: Entity<AppStore>, window: &mut Window, cx: &mut App) {
    let prefs = store.read(cx).preferences.clone();
    let default_dir = prefs.default_save_dir.to_string_lossy().into_owned();
    let adaptive_enabled = prefs.adaptive_threads;
    let default_threads = if adaptive_enabled {
        String::new()
    } else {
        prefs.default_threads_per_task.to_string()
    };

    let pattern_input = cx.new(|cx| {
        InputState::new(window, cx)
            .placeholder("示例: https://example.com/vol_[01..10].zip 或 https://.../img_(*).jpg")
    });
    let start_input = cx.new(|cx| InputState::new(window, cx).default_value("1"));
    let end_input = cx.new(|cx| InputState::new(window, cx).default_value("10"));
    let pad_input = cx.new(|cx| InputState::new(window, cx).default_value("2"));
    let dir_input = cx.new(|cx| InputState::new(window, cx).default_value(default_dir));
    let threads_input = cx.new(|cx| {
        let placeholder = if adaptive_enabled { "自动" } else { "1 ~ 32" };
        InputState::new(window, cx)
            .placeholder(placeholder)
            .default_value(default_threads)
    });
    let referer_input = cx.new(|cx| {
        InputState::new(window, cx).placeholder("可选：统一防盗链 Referer")
    });

    let err_hint: Rc<RefCell<Option<String>>> = Rc::new(RefCell::new(None));
    let initial_focus = Cell::new(true);

    window.open_dialog(cx, move |dialog, window, cx| {
        if initial_focus.replace(false) {
            pattern_input.focus_handle(cx).focus(window, cx);
        }

        let raw_pattern = pattern_input.read(cx).value().trim().to_string();
        let start_val = start_input
            .read(cx)
            .value()
            .trim()
            .parse::<u32>()
            .unwrap_or(1);
        let end_val = end_input
            .read(cx)
            .value()
            .trim()
            .parse::<u32>()
            .unwrap_or(10);
        let pad_val = pad_input
            .read(cx)
            .value()
            .trim()
            .parse::<usize>()
            .unwrap_or(2)
            .clamp(1, 10);

        let preview_result = if raw_pattern.is_empty() {
            None
        } else {
            Some(expand_batch_urls(
                &raw_pattern,
                Some(WildcardStarSpec {
                    start: start_val,
                    end: end_val,
                    pad_width: pad_val,
                }),
            ))
        };

        let store_for_submit = store.clone();
        let pattern_s = pattern_input.clone();
        let start_s = start_input.clone();
        let end_s = end_input.clone();
        let pad_s = pad_input.clone();
        let dir_s = dir_input.clone();
        let threads_s = threads_input.clone();
        let referer_s = referer_input.clone();
        let err_s = err_hint.clone();

        let submit_fn = Rc::new(move |window: &mut Window, cx: &mut App| -> bool {
            let pat = pattern_s.read(cx).value().trim().to_string();
            let st = start_s.read(cx).value().trim().parse::<u32>().unwrap_or(1);
            let ed = end_s.read(cx).value().trim().parse::<u32>().unwrap_or(10);
            let pw = pad_s
                .read(cx)
                .value()
                .trim()
                .parse::<usize>()
                .unwrap_or(2)
                .clamp(1, 10);

            let urls = match expand_batch_urls(
                &pat,
                Some(WildcardStarSpec {
                    start: st,
                    end: ed,
                    pad_width: pw,
                }),
            ) {
                Ok(list) => list,
                Err(e) => {
                    *err_s.borrow_mut() = Some(e.to_string());
                    window.refresh();
                    return false;
                }
            };

            let save_dir = {
                let v = dir_s.read(cx).value().trim().to_string();
                if v.is_empty() {
                    None
                } else {
                    Some(PathBuf::from(v))
                }
            };
            let raw_threads = threads_s.read(cx).value().trim().to_string();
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
                            *err_s.borrow_mut() = Some(
                                "单任务线程数请输入 1 ~ 32 之间的整数，或留空自动动态调整".into(),
                            );
                            window.refresh();
                            return false;
                        }
                    }
                };
            let referer = {
                let v = referer_s.read(cx).value().trim().to_string();
                if v.is_empty() { None } else { Some(v) }
            };

            let store_ref = store_for_submit.read(cx);
            for u in urls {
                let mut req = CreateTaskReq::new(u);
                req.save_dir = save_dir.clone();
                req.auto_threads = auto_threads_override;
                req.max_threads = max_threads_override;
                req.headers = RequestHeaders {
                    referer: referer.clone(),
                    ..Default::default()
                };
                store_ref.submit_new_task(req);
            }
            true
        });

        let submit_for_btn = submit_fn.clone();
        let submit_for_ok = submit_fn;

        let muted = cx.theme().muted_foreground;
        let primary = cx.theme().primary;
        let danger = cx.theme().danger;
        let box_bg = cx.theme().secondary;
        let border = cx.theme().border;

        let preview_box = match preview_result {
            None => div()
                .p_2()
                .rounded(px(6.))
                .bg(box_bg)
                .border_1()
                .border_color(border)
                .text_xs()
                .text_color(muted)
                .child("支持两种通配符：① 使用 (*) 搭配下方起止编号；② 直接写区间如 [001..020] 或 [a..f]"),
            Some(Ok(list)) => {
                let first = list.first().cloned().unwrap_or_default();
                let last = list.last().cloned().unwrap_or_default();
                v_flex()
                    .p_2()
                    .gap_1()
                    .rounded(px(6.))
                    .bg(box_bg)
                    .border_1()
                    .border_color(border)
                    .text_xs()
                    .child(
                        div()
                            .font_weight(FontWeight::SEMIBOLD)
                            .text_color(primary)
                            .child(format!("实时预览：共将生成 {} 个排队下载任务", list.len())),
                    )
                    .child(div().text_color(muted).overflow_hidden().child(format!("首条: {first}")))
                    .child(div().text_color(muted).overflow_hidden().child(format!("末条: {last}")))
            }
            Some(Err(e)) => div()
                .p_2()
                .rounded(px(6.))
                .bg(box_bg)
                .border_1()
                .border_color(border)
                .text_xs()
                .text_color(danger)
                .child(e.to_string()),
        };

        let mut body = v_flex()
            .gap_3()
            .w_full()
            .child(field_col("批量链接模板 (含 (*) 或 [01..20]) *", Input::new(&pattern_input), muted))
            .child(
                h_flex()
                    .gap_3()
                    .w_full()
                    .child(div().flex_1().child(field_col("(*) 起始数字", Input::new(&start_input), muted)))
                    .child(div().flex_1().child(field_col("(*) 结束数字", Input::new(&end_input), muted)))
                    .child(div().flex_1().child(field_col("(*) 补零宽度", Input::new(&pad_input), muted))),
            )
            .child(preview_box)
            .child(
                h_flex()
                    .gap_3()
                    .w_full()
                    .child(div().flex_1().child(field_col("保存到目录", Input::new(&dir_input), muted)))
                    .child(
                        div()
                            .w(px(136.))
                            .child(field_col("单任务线程 (留空自动)", Input::new(&threads_input), muted)),
                    ),
            )
            .child(field_col("统一 Referer (可选)", Input::new(&referer_input), muted));

        if let Some(err_txt) = err_hint.borrow().clone() {
            body = body.child(div().text_xs().text_color(danger).child(err_txt));
        }

        let footer = DialogFooter::new()
            .child(DialogClose::new().trigger(|btn| btn.small().label("取消")))
            .child(
                Button::new("confirm-batch-download")
                    .primary()
                    .small()
                    .icon(Icon::new(IconName::Download))
                    .label("批量创建并下载")
                    .on_click(move |_, window, cx| {
                        if submit_for_btn(window, cx) {
                            window.close_dialog(cx);
                        }
                    }),
            );

        dialog
            .title("新建通配符批量任务")
            .w(px(560.))
            .centered()
            .on_ok(move |_, window, cx| submit_for_ok(window, cx))
            .child(body)
            .footer(footer)
    });
}

fn field_col(label: &'static str, control: impl IntoElement, color: Hsla) -> Div {
    v_flex()
        .gap_1()
        .w_full()
        .child(div().text_xs().text_color(color).child(label))
        .child(control)
}
