use crate::store::{AppStore, SidebarFilter, format_bytes};
use crate::views::{
    batch_task_modal::open_batch_task_dialog,
    detail_panel::render_detail_panel,
    new_task_modal::{NewTaskPrefill, open_new_task_dialog},
    settings_page::SettingsPage,
    sidebar::render_sidebar,
    task_table::render_task_table,
    ytdlp_modal::open_ytdlp_dialog,
};
use neojet_core::TaskStatus;
use gpui_kit::assets::IconName;
use gpui_kit::component::{
    ActiveTheme as _, Disableable as _, Icon, Sizable as _,
    button::{Button, ButtonVariants as _},
    h_flex,
    resizable::{h_resizable, resizable_panel, v_resizable},
    v_flex,
};
use gpui_kit::*;

pub struct MainWindow {
    store: Entity<AppStore>,
    settings_view: Entity<SettingsPage>,
}

impl MainWindow {
    pub fn new(store: Entity<AppStore>, window: &mut Window, cx: &mut Context<Self>) -> Self {
        cx.observe(&store, |_, _, cx| {
            cx.notify();
        })
        .detach();

        let store_for_settings = store.clone();
        let settings_view = cx.new(|cx| SettingsPage::new(store_for_settings, window, cx));

        Self {
            store,
            settings_view,
        }
    }

    fn render_toolbar(&self, cx: &mut Context<Self>) -> impl IntoElement {
        let store_ref = self.store.read(cx);
        let selected = store_ref.selected_task().cloned();

        let can_start_selected = selected
            .as_ref()
            .is_some_and(|t| matches!(t.status, TaskStatus::Paused | TaskStatus::Failed));
        let can_pause_selected = selected.as_ref().is_some_and(|t| {
            matches!(
                t.status,
                TaskStatus::Queued
                    | TaskStatus::Probing
                    | TaskStatus::Downloading
                    | TaskStatus::Verifying
            )
        });
        let has_selected = selected.is_some();
        let has_completed = store_ref.count_by_filter(&SidebarFilter::Completed) > 0;

        let border = cx.theme().border;
        let toolbar_bg = cx.theme().background;

        let store_new = self.store.clone();
        let store_batch = self.store.clone();
        let store_ytdlp = self.store.clone();
        let store_start = self.store.clone();
        let store_pause = self.store.clone();
        let store_del = self.store.clone();
        let store_start_all = self.store.clone();
        let store_pause_all = self.store.clone();
        let store_clear_done = self.store.clone();
        let store_settings = self.store.clone();

        let selected_id = selected.as_ref().map(|t| t.id);

        h_flex()
            .w_full()
            .h(px(46.))
            .px_3()
            .justify_between()
            .items_center()
            .bg(toolbar_bg)
            .border_b_1()
            .border_color(border)
            .child(
                h_flex()
                    .gap_1()
                    .items_center()
                    .child(
                        Button::new("tb-new")
                            .primary()
                            .small()
                            .icon(Icon::new(IconName::Plus))
                            .label("新建下载")
                            .on_click(move |_, window, cx| {
                                open_new_task_dialog(
                                    store_new.clone(),
                                    NewTaskPrefill::default(),
                                    window,
                                    cx,
                                );
                            }),
                    )
                    .child(
                        Button::new("tb-batch")
                            .outline()
                            .small()
                            .label("批量")
                            .tooltip("新建通配符批量下载任务 ((*), [01..99])")
                            .on_click(move |_, window, cx| {
                                open_batch_task_dialog(store_batch.clone(), window, cx);
                            }),
                    )
                    .child(
                        Button::new("tb-ytdlp")
                            .outline()
                            .small()
                            .icon(Icon::new(IconName::Video))
                            .label("视频解析 (yt-dlp)")
                            .tooltip("使用 yt-dlp 解析 YouTube / B站 / X / TikTok 等 1000+ 站点音视频与画质")
                            .on_click(move |_, window, cx| {
                                open_ytdlp_dialog(store_ytdlp.clone(), None, window, cx);
                            }),
                    )
                    .child(toolbar_divider(border))
                    .child(
                        Button::new("tb-start")
                            .ghost()
                            .small()
                            .disabled(!can_start_selected)
                            .icon(Icon::new(IconName::Play))
                            .label("开始")
                            .on_click(move |_, _, cx| {
                                if let Some(id) = selected_id {
                                    store_start.read(cx).resume_task(id);
                                }
                            }),
                    )
                    .child(
                        Button::new("tb-pause")
                            .ghost()
                            .small()
                            .disabled(!can_pause_selected)
                            .icon(Icon::new(IconName::Pause))
                            .label("暂停")
                            .on_click(move |_, _, cx| {
                                if let Some(id) = selected_id {
                                    store_pause.read(cx).pause_task(id);
                                }
                            }),
                    )
                    .child(
                        Button::new("tb-delete")
                            .ghost()
                            .small()
                            .disabled(!has_selected)
                            .icon(Icon::new(IconName::Trash))
                            .label("删除")
                            .tooltip("仅删除下载记录，不删除磁盘文件")
                            .on_click(move |_, _, cx| {
                                if let Some(id) = selected_id {
                                    store_del.read(cx).remove_task(id, false);
                                }
                            }),
                    )
                    .child(toolbar_divider(border))
                    .child(
                        Button::new("tb-start-all")
                            .ghost()
                            .small()
                            .icon(Icon::new(IconName::RefreshCw))
                            .label("全部开始")
                            .on_click(move |_, _, cx| {
                                store_start_all.read(cx).resume_all();
                            }),
                    )
                    .child(
                        Button::new("tb-pause-all")
                            .ghost()
                            .small()
                            .icon(Icon::new(IconName::Pause))
                            .label("全部暂停")
                            .on_click(move |_, _, cx| {
                                store_pause_all.read(cx).pause_all();
                            }),
                    )
                    .child(
                        Button::new("tb-clear-done")
                            .ghost()
                            .small()
                            .disabled(!has_completed)
                            .label("清理已完成")
                            .tooltip("从列表中清除已完成任务记录（保留本地文件）")
                            .on_click(move |_, _, cx| {
                                store_clear_done.read(cx).clear_completed_records();
                            }),
                    ),
            )
            .child(
                h_flex()
                    .gap_2()
                    .items_center()
                    .child(
                        Button::new("tb-settings")
                            .outline()
                            .small()
                            .icon(Icon::new(IconName::Settings))
                            .label("全局设置")
                            .tooltip("打开 Neojet 全局设置页面")
                            .on_click(move |_, _, cx| {
                                store_settings.update(cx, |s, cx| {
                                    s.open_settings_page(None);
                                    cx.notify();
                                });
                            }),
                    ),
            )
    }

    fn render_status_bar(&self, cx: &App) -> impl IntoElement {
        let store = self.store.read(cx);
        let active_count = store.count_by_filter(&SidebarFilter::Active);
        let completed_count = store.count_by_filter(&SidebarFilter::Completed);
        let total_count = store.tasks.len();

        let limit_txt = match store.global_speed_limit_bps {
            None => "无限制".to_string(),
            Some(bps) => format!("{}/s", format_bytes(bps)),
        };

        let speed_txt = format!("↓ {}/s", format_bytes(store.global_download_bps));
        let border = cx.theme().border;
        let bar_bg = cx.theme().sidebar;
        let muted = cx.theme().muted_foreground;
        let primary = cx.theme().primary;

        h_flex()
            .w_full()
            .h(px(28.))
            .px_3()
            .justify_between()
            .items_center()
            .bg(bar_bg)
            .border_t_1()
            .border_color(border)
            .text_xs()
            .text_color(muted)
            .child(div().child(format!(
                "总任务: {total_count}  |  正在下载: {active_count}  |  已完成: {completed_count}"
            )))
            .child(
                h_flex()
                    .gap_4()
                    .items_center()
                    .child(div().child(format!("速度上限: {limit_txt}")))
                    .child(
                        div()
                            .font_weight(FontWeight::SEMIBOLD)
                            .text_color(primary)
                            .child(format!("全局总速度: {speed_txt}")),
                    ),
            )
    }
}

impl Render for MainWindow {
    fn render(&mut self, _: &mut Window, cx: &mut Context<Self>) -> impl IntoElement {
        let show_settings = self.store.read(cx).show_settings_page;
        let status_bar = self.render_status_bar(cx);

        if show_settings {
            return v_flex()
                .size_full()
                .bg(cx.theme().background)
                .text_color(cx.theme().foreground)
                .child(
                    div()
                        .flex_1()
                        .w_full()
                        .overflow_hidden()
                        .child(self.settings_view.clone()),
                )
                .child(status_bar)
                .into_any_element();
        }

        let toolbar = self.render_toolbar(cx);
        let sidebar = render_sidebar(&self.store, cx);
        let task_table = render_task_table(&self.store, cx);
        let detail_panel = render_detail_panel(&self.store, cx);

        let right_split = v_resizable("neojet-right-v-split")
            .child(resizable_panel().child(task_table))
            .child(
                resizable_panel()
                    .size(px(235.))
                    .size_range(px(140.)..px(520.))
                    .fixed()
                    .child(detail_panel),
            );

        let main_split = h_resizable("neojet-main-h-split")
            .child(
                resizable_panel()
                    .size(px(210.))
                    .size_range(px(160.)..px(340.))
                    .fixed()
                    .child(sidebar),
            )
            .child(resizable_panel().child(right_split));

        v_flex()
            .size_full()
            .bg(cx.theme().background)
            .text_color(cx.theme().foreground)
            .child(toolbar)
            .child(div().flex_1().w_full().overflow_hidden().child(main_split))
            .child(status_bar)
            .into_any_element()
    }
}

fn toolbar_divider(color: Hsla) -> Div {
    div().mx_1().w(px(1.)).h(px(20.)).bg(color)
}
