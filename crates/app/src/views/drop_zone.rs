use crate::store::{AppStore, SidebarFilter, format_bytes};
use crate::window_mgr::{
    self, DROPZONE_ACTIVE_HEIGHT, DROPZONE_ACTIVE_WIDTH, DROPZONE_IDLE_HEIGHT, DROPZONE_IDLE_WIDTH,
};
use neojet_platform::win_dropzone::{
    WindowDragTracker, configure_dropzone_window, extract_hwnd, invalidate_dropzone_window,
    resize_dropzone_window,
};
use gpui_kit::assets::IconName;
use gpui_kit::component::{ActiveTheme as _, Icon, h_flex, v_flex};
use gpui_kit::prelude::FluentBuilder as _;
use gpui_kit::*;
use std::sync::Arc;

const APP_ICO_BYTES: &[u8] = include_bytes!("../../assets/neojet.ico");
const PNG_SIGNATURE: &[u8; 8] = b"\x89PNG\r\n\x1a\n";

/// 从嵌入的 `neojet.ico` 中提取分辨率最大的 PNG 图像帧字节流
fn extract_largest_png_from_ico(ico: &[u8]) -> Vec<u8> {
    if ico.len() < 6 {
        return Vec::new();
    }
    let count = u16::from_le_bytes([ico[4], ico[5]]) as usize;
    let mut best: &[u8] = &[];

    for i in 0..count {
        let base = 6 + i * 16;
        if base + 16 > ico.len() {
            break;
        }
        let data_size = u32::from_le_bytes([
            ico[base + 8],
            ico[base + 9],
            ico[base + 10],
            ico[base + 11],
        ]) as usize;
        let data_offset = u32::from_le_bytes([
            ico[base + 12],
            ico[base + 13],
            ico[base + 14],
            ico[base + 15],
        ]) as usize;
        let Some(end) = data_offset.checked_add(data_size) else {
            continue;
        };
        if end > ico.len() {
            continue;
        }
        let slice = &ico[data_offset..end];
        if slice.len() >= PNG_SIGNATURE.len()
            && &slice[..PNG_SIGNATURE.len()] == PNG_SIGNATURE
            && slice.len() > best.len()
        {
            best = slice;
        }
    }

    best.to_vec()
}

/// 致敬经典 FlashGet 的桌面全局置顶雷达悬浮窗 (Drop Zone)
/// - 空闲无下载任务时紧凑显示 Neojet 软件图标 (60x60)
/// - 有活跃下载任务时自动展开为实时速度动态波形雷达窗 (116x82)
/// - 支持左键任意拖动位置、双击唤醒主窗口、右键弹出与系统托盘图标完全一致的快捷菜单
/// - 支持直接从 Chrome / Edge / Firefox 拖拽超链接或 `.torrent` 文件到悬浮窗触发下载
pub struct DropZoneView {
    store: Entity<AppStore>,
    app_icon: Arc<RenderImage>,
    hwnd_configured: bool,
    cached_hwnd: isize,
    applied_phys_size: Option<(i32, i32)>,
    drag_tracker: WindowDragTracker,
}

impl DropZoneView {
    pub fn new(store: Entity<AppStore>, window: &mut Window, cx: &mut Context<Self>) -> Self {
        let png_bytes = extract_largest_png_from_ico(APP_ICO_BYTES);
        let app_icon = Image::from_bytes(ImageFormat::Png, png_bytes)
            .to_image_data(cx.svg_renderer())
            .expect("embedded neojet.ico contains valid PNG frame");

        let cached_hwnd = extract_hwnd(window).unwrap_or(0);

        let weak_self = cx.weak_entity();
        window
            .observe(&store, cx, move |_, window, cx| {
                if let Some(view) = weak_self.upgrade() {
                    view.update(cx, |this, cx| {
                        this.schedule_geometry_sync(window, cx);
                        cx.notify();
                    });
                }
            })
            .detach();

        let mut this = Self {
            store,
            app_icon,
            hwnd_configured: false,
            cached_hwnd,
            applied_phys_size: None,
            drag_tracker: WindowDragTracker::default(),
        };
        this.schedule_geometry_sync(window, cx);
        this
    }

    fn desired_phys_size(&self, window: &Window, cx: &App) -> (i32, i32) {
        let is_active_mode = self.store.read(cx).count_by_filter(&SidebarFilter::Active) > 0;
        let (target_w, target_h) = if is_active_mode {
            (DROPZONE_ACTIVE_WIDTH, DROPZONE_ACTIVE_HEIGHT)
        } else {
            (DROPZONE_IDLE_WIDTH, DROPZONE_IDLE_HEIGHT)
        };
        let scale = window.scale_factor();
        (
            (target_w * scale).round() as i32,
            (target_h * scale).round() as i32,
        )
    }

    /// 在 `AppCell` 未被借用时异步同步 Win32 悬浮窗扩展样式与目标客户区物理像素尺寸
    pub fn schedule_geometry_sync(&mut self, window: &Window, cx: &mut Context<Self>) {
        if self.cached_hwnd == 0 {
            if let Some(hwnd) = extract_hwnd(window) {
                self.cached_hwnd = hwnd;
            }
        }
        let hwnd = self.cached_hwnd;
        if hwnd == 0 {
            return;
        }

        let desired = self.desired_phys_size(window, cx);
        let need_cfg = !self.hwnd_configured;
        let need_resize = self.applied_phys_size != Some(desired);
        if !need_cfg && !need_resize {
            return;
        }

        self.hwnd_configured = true;
        self.applied_phys_size = Some(desired);
        let tx = self.store.read(cx).platform.event_sender();
        let win_handle = window.window_handle();

        cx.spawn(async move |_, cx| {
            // 此处 AppCell 未被借用，SetWindowPos 同步触发的 WM_SIZE 能正常回调 GPUI on_resize 更新 viewport_size
            if need_cfg {
                configure_dropzone_window(hwnd, tx);
            }
            if need_resize {
                resize_dropzone_window(hwnd, desired.0, desired.1);
            }
            invalidate_dropzone_window(hwnd);
            let _ = cx.update_window(win_handle, |_, window, _| {
                window.refresh();
            });
        })
        .detach();
    }
}

impl Render for DropZoneView {
    fn render(&mut self, window: &mut Window, cx: &mut Context<Self>) -> impl IntoElement {
        self.schedule_geometry_sync(window, cx);

        let font_family = cx.theme().font_family.clone();
        let store_ref = self.store.read(cx);
        let is_drop_hover = store_ref.dropzone_hover_active;
        let speed_bps = store_ref.global_download_bps;
        let active_count = store_ref.count_by_filter(&SidebarFilter::Active);
        let overall_pct = store_ref.active_overall_progress();
        let history: Vec<u64> = store_ref.speed_history.iter().copied().collect();

        let is_active_mode = active_count > 0;

        let hwnd = self.cached_hwnd;
        let store_for_dblclick = self.store.clone();
        let store_for_rclick = self.store.clone();

        if !is_active_mode {
            let bg_color = if is_drop_hover {
                hsla(0.42, 0.78, 0.18, 0.96)
            } else {
                hsla(0.57, 0.52, 0.12, 0.86)
            };
            let border_color = if is_drop_hover {
                hsla(0.40, 0.92, 0.56, 1.0)
            } else {
                hsla(0.54, 0.65, 0.48, 0.65)
            };

            return div()
                .id("neojet-dropzone-root")
                .size_full()
                .font_family(font_family)
                .flex()
                .items_center()
                .justify_center()
                .bg(bg_color)
                .border_2()
                .border_color(border_color)
                .rounded(px(14.))
                .cursor_pointer()
                .when(!is_drop_hover, |d| {
                    d.hover(|s| s.border_color(hsla(0.53, 0.90, 0.64, 0.95)))
                })
                .on_mouse_down(
                    MouseButton::Left,
                    cx.listener(move |this, ev: &MouseDownEvent, _, cx| {
                        if ev.click_count >= 2 {
                            this.drag_tracker.end();
                            window_mgr::ensure_main_window_visible(store_for_dblclick.clone(), cx);
                        } else {
                            this.drag_tracker.begin(hwnd);
                        }
                    }),
                )
                .on_mouse_move(cx.listener(move |this, ev: &MouseMoveEvent, _, _| {
                    if ev.pressed_button == Some(MouseButton::Left) {
                        this.drag_tracker.update(hwnd);
                    }
                }))
                .on_mouse_up(
                    MouseButton::Left,
                    cx.listener(|this, _, _, _| {
                        this.drag_tracker.end();
                    }),
                )
                .on_mouse_up(MouseButton::Right, move |_, _, cx| {
                    store_for_rclick.read(cx).platform.show_context_menu();
                })
                .child(if is_drop_hover {
                    div()
                        .text_xs()
                        .font_weight(FontWeight::BOLD)
                        .text_color(gpui_kit::white())
                        .child("↓ 释放")
                        .into_any_element()
                } else {
                    img(self.app_icon.clone())
                        .w(px(44.))
                        .h(px(44.))
                        .into_any_element()
                })
                .into_any_element();
        }

        // 活跃下载模式：经典深海雷达墨绿/深蓝配色与 28 段实时速度波形图
        let bg_color = if is_drop_hover {
            hsla(0.42, 0.72, 0.16, 0.98)
        } else {
            hsla(0.57, 0.55, 0.11, 0.96)
        };
        let border_color = if is_drop_hover {
            hsla(0.40, 0.90, 0.55, 1.0)
        } else {
            hsla(0.53, 0.85, 0.48, 0.9)
        };
        let grid_bg = hsla(0.56, 0.50, 0.07, 0.95);
        let bar_color = hsla(0.41, 0.88, 0.52, 0.95);
        let bar_idle_color = hsla(0.55, 0.30, 0.22, 0.6);
        let title_fg = hsla(0.53, 0.90, 0.78, 1.0);
        let speed_fg = if speed_bps > 0 {
            hsla(0.41, 0.92, 0.68, 1.0)
        } else {
            hsla(0.55, 0.25, 0.62, 1.0)
        };

        let header_text = match overall_pct {
            Some(pct) => format!("↓ {pct:.0}% ({active_count})"),
            None => format!("下载中 ({active_count})"),
        };

        let footer_text = if is_drop_hover {
            "松手立即下载".to_string()
        } else if speed_bps > 0 {
            format!("{}/s", format_bytes(speed_bps))
        } else {
            "正在连接...".to_string()
        };

        let peak = history.iter().copied().max().unwrap_or(0).max(64 * 1024);
        let mut waveform = h_flex()
            .w_full()
            .h(px(30.))
            .px(px(4.))
            .py(px(2.))
            .gap(px(1.))
            .items_end()
            .rounded(px(4.))
            .bg(grid_bg)
            .border_1()
            .border_color(hsla(0.55, 0.40, 0.20, 0.8));

        if is_drop_hover {
            waveform = h_flex()
                .w_full()
                .h(px(30.))
                .items_center()
                .justify_center()
                .rounded(px(4.))
                .bg(hsla(0.41, 0.80, 0.20, 0.9))
                .border_1()
                .border_color(bar_color)
                .child(
                    div()
                        .text_xs()
                        .font_weight(FontWeight::BOLD)
                        .text_color(gpui_kit::white())
                        .child("↓ 释放添加任务"),
                );
        } else {
            for sample in history {
                let ratio = (sample as f64 / peak as f64).clamp(0.0, 1.0);
                let h_px = if sample == 0 {
                    2.0
                } else {
                    (3.0 + ratio * 23.0) as f32
                };
                waveform = waveform.child(
                    div()
                        .flex_1()
                        .h(px(h_px))
                        .rounded(px(1.))
                        .bg(if sample > 0 { bar_color } else { bar_idle_color }),
                );
            }
        }

        let store_for_close = self.store.clone();

        v_flex()
            .id("neojet-dropzone-root")
            .size_full()
            .font_family(font_family)
            .p(px(6.))
            .justify_between()
            .bg(bg_color)
            .border_2()
            .border_color(border_color)
            .rounded(px(8.))
            .cursor_pointer()
            .on_mouse_down(
                MouseButton::Left,
                cx.listener(move |this, ev: &MouseDownEvent, _, cx| {
                    if ev.click_count >= 2 {
                        this.drag_tracker.end();
                        window_mgr::ensure_main_window_visible(store_for_dblclick.clone(), cx);
                    } else {
                        this.drag_tracker.begin(hwnd);
                    }
                }),
            )
            .on_mouse_move(cx.listener(move |this, ev: &MouseMoveEvent, _, _| {
                if ev.pressed_button == Some(MouseButton::Left) {
                    this.drag_tracker.update(hwnd);
                }
            }))
            .on_mouse_up(
                MouseButton::Left,
                cx.listener(|this, _, _, _| {
                    this.drag_tracker.end();
                }),
            )
            .on_mouse_up(MouseButton::Right, move |_, _, cx| {
                store_for_rclick.read(cx).platform.show_context_menu();
            })
            .child(
                h_flex()
                    .w_full()
                    .justify_between()
                    .items_center()
                    .child(
                        h_flex()
                            .gap_1()
                            .items_center()
                            .child(Icon::new(IconName::Download).text_color(title_fg))
                            .child(
                                div()
                                    .text_xs()
                                    .font_weight(FontWeight::SEMIBOLD)
                                    .text_color(title_fg)
                                    .child(header_text),
                            ),
                    )
                    .child(
                        div()
                            .id("dropzone-hide-btn")
                            .px(px(3.))
                            .rounded(px(3.))
                            .text_xs()
                            .text_color(hsla(0.55, 0.25, 0.65, 0.9))
                            .hover(|s| {
                                s.bg(hsla(0.0, 0.70, 0.45, 0.85))
                                    .text_color(gpui_kit::white())
                            })
                            .on_mouse_down(MouseButton::Left, |_, _, cx| {
                                cx.stop_propagation();
                            })
                            .on_click(move |_, window, cx| {
                                store_for_close.update(cx, |s, cx| {
                                    s.dropzone_window = None;
                                    s.opening_dropzone_window = false;
                                    s.preferences.show_dropzone = false;
                                    let _ = s.storage.save_preferences(&s.preferences);
                                    cx.notify();
                                });
                                window.remove_window();
                            })
                            .child("×"),
                    ),
            )
            .child(waveform)
            .child(
                div()
                    .w_full()
                    .text_xs()
                    .when(speed_bps > 0 || is_drop_hover, |d| {
                        d.font_weight(FontWeight::SEMIBOLD)
                    })
                    .text_color(speed_fg)
                    .child(footer_text),
            )
            .into_any_element()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[core::prelude::v1::test]
    fn test_extract_largest_png_from_ico() {
        let png = extract_largest_png_from_ico(APP_ICO_BYTES);
        assert_eq!(png.len(), 6486);
        assert!(png.starts_with(PNG_SIGNATURE));
    }
}
