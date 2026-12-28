use crate::store::{AppStore, SidebarFilter};
use gpui_kit::assets::IconName;
use gpui_kit::component::{
    ActiveTheme as _, Icon,
    h_flex,
    scroll::ScrollableElement as _,
    v_flex,
};
use gpui_kit::prelude::FluentBuilder as _;
use gpui_kit::*;

pub fn render_sidebar(store_entity: &Entity<AppStore>, cx: &App) -> impl IntoElement {
    let store = store_entity.read(cx);
    let active_filter = store.active_filter.clone();

    let status_items = vec![
        ("nav-all", "全部任务", IconName::FolderOpen, SidebarFilter::All),
        ("nav-active", "正在下载", IconName::Download, SidebarFilter::Active),
        ("nav-paused", "未完成 / 暂停", IconName::Clock, SidebarFilter::Unfinished),
        ("nav-done", "已完成", IconName::CircleCheck, SidebarFilter::Completed),
    ];

    let category_items: Vec<(String, String, IconName, SidebarFilter, usize)> = store
        .categories
        .iter()
        .map(|cat| {
            let filter = SidebarFilter::Category(cat.id.clone());
            let count = store.count_by_filter(&filter);
            let icon = match cat.id.as_str() {
                "software" => IconName::Package,
                "video" => IconName::Video,
                "music" => IconName::Music,
                "document" => IconName::FileText,
                "bt" => IconName::Globe,
                _ => IconName::Folder,
            };
            (
                format!("cat-{}", cat.id),
                cat.name.clone(),
                icon,
                filter,
                count,
            )
        })
        .collect();

    let sidebar_bg = cx.theme().sidebar;
    let border_color = cx.theme().border;
    let muted = cx.theme().muted_foreground;

    let mut list = v_flex()
        .id("sidebar-scroll")
        .size_full()
        .p_2()
        .gap_1()
        .bg(sidebar_bg)
        .border_r_1()
        .border_color(border_color)
        .child(
            div()
                .px_2()
                .py_1()
                .text_xs()
                .font_weight(FontWeight::SEMIBOLD)
                .text_color(muted)
                .child("任务状态"),
        );

    for (elem_id, label, icon_name, filter) in status_items {
        let count = store.count_by_filter(&filter);
        let is_selected = active_filter == filter;
        list = list.child(render_nav_item(
            elem_id,
            label.into(),
            icon_name,
            count,
            is_selected,
            filter,
            store_entity.clone(),
            cx,
        ));
    }

    list = list.child(
        div()
            .mt_3()
            .px_2()
            .py_1()
            .text_xs()
            .font_weight(FontWeight::SEMIBOLD)
            .text_color(muted)
            .child("分类目录"),
    );

    for (elem_id, name, icon_name, filter, count) in category_items {
        let is_selected = active_filter == filter;
        list = list.child(render_nav_item(
            SharedString::from(elem_id),
            SharedString::from(name),
            icon_name,
            count,
            is_selected,
            filter,
            store_entity.clone(),
            cx,
        ));
    }

    list.overflow_y_scrollbar()
}

#[allow(clippy::too_many_arguments)]
fn render_nav_item(
    id: impl Into<ElementId>,
    label: SharedString,
    icon_name: IconName,
    count: usize,
    is_selected: bool,
    target_filter: SidebarFilter,
    store_entity: Entity<AppStore>,
    cx: &App,
) -> impl IntoElement {
    let active_bg = cx.theme().list_active;
    let hover_bg = cx.theme().list_hover;
    let fg = if is_selected {
        cx.theme().primary
    } else {
        cx.theme().sidebar_foreground
    };
    let badge_bg = cx.theme().secondary;
    let muted = cx.theme().muted_foreground;

    h_flex()
        .id(id)
        .w_full()
        .px(px(10.))
        .py(px(6.))
        .rounded(px(6.))
        .items_center()
        .justify_between()
        .cursor_pointer()
        .when(is_selected, |this| {
            this.bg(active_bg).font_weight(FontWeight::MEDIUM)
        })
        .when(!is_selected, |this| this.hover(|s| s.bg(hover_bg)))
        .on_click(move |_, _, cx| {
            let filter = target_filter.clone();
            store_entity.update(cx, |store, cx| {
                store.active_filter = filter;
                cx.notify();
            });
        })
        .child(
            h_flex()
                .gap_2()
                .items_center()
                .text_sm()
                .text_color(fg)
                .child(Icon::new(icon_name).text_color(fg))
                .child(label),
        )
        .child(
            div()
                .px(px(6.))
                .py(px(2.))
                .rounded(px(99.))
                .bg(badge_bg)
                .text_xs()
                .text_color(muted)
                .child(format!("{count}")),
        )
}
