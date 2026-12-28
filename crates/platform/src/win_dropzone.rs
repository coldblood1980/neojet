use crate::PlatformEvent;
use raw_window_handle::{HasWindowHandle, RawWindowHandle};
use tokio::sync::mpsc::UnboundedSender;

/// 从任意实现了 `HasWindowHandle` 的 GPUI `Window` 提取底层 Win32 `HWND` 数值
pub fn extract_hwnd(window: &impl HasWindowHandle) -> Option<isize> {
    let handle = window.window_handle().ok()?;
    match handle.as_raw() {
        RawWindowHandle::Win32(win32) => Some(win32.hwnd.get()),
        _ => None,
    }
}

/// 记录悬浮窗按下与拖动过程中的物理屏幕坐标，实现零抖动跟手拖动且不吞双击事件
#[derive(Debug, Default, Clone, Copy)]
pub struct WindowDragTracker {
    dragging: bool,
    moved: bool,
    start_cursor_x: i32,
    start_cursor_y: i32,
    start_win_x: i32,
    start_win_y: i32,
}

#[cfg(not(windows))]
impl WindowDragTracker {
    pub fn begin(&mut self, _hwnd_raw: isize) {}
    pub fn update(&mut self, _hwnd_raw: isize) -> bool {
        false
    }
    pub fn end(&mut self) -> bool {
        false
    }
}

/// 根据当前窗口外框尺寸、客户区尺寸与目标客户区物理像素尺寸，计算包含非客户区边框的目标外框尺寸
pub fn compute_outer_window_size(
    cur_win_w: i32,
    cur_win_h: i32,
    cur_client_w: i32,
    cur_client_h: i32,
    target_client_w: i32,
    target_client_h: i32,
) -> (i32, i32) {
    let border_w = (cur_win_w - cur_client_w).max(0);
    let border_h = (cur_win_h - cur_client_h).max(0);
    (target_client_w + border_w, target_client_h + border_h)
}

#[cfg(not(windows))]
pub fn configure_dropzone_window(_hwnd_raw: isize, _event_tx: UnboundedSender<PlatformEvent>) {}

#[cfg(not(windows))]
pub fn bring_window_to_front(_hwnd_raw: isize) {}

#[cfg(not(windows))]
pub fn hide_window_to_tray(_hwnd_raw: isize) {}

#[cfg(not(windows))]
pub fn resize_dropzone_window(_hwnd_raw: isize, _client_width_phys: i32, _client_height_phys: i32) {}

#[cfg(not(windows))]
pub fn invalidate_dropzone_window(_hwnd_raw: isize) {}

#[cfg(windows)]
mod win_impl {
    use super::*;
    use crate::extract_droppable_url;
    use std::cell::Cell;
    use windows::Win32::{
        Foundation::{HANDLE, HGLOBAL, HWND, POINT, POINTL, RECT, S_OK},
        Graphics::Gdi::{
            GetMonitorInfoW, InvalidateRect, MONITOR_DEFAULTTONEAREST, MONITORINFO,
            MonitorFromWindow,
        },
        System::{
            Com::{DVASPECT_CONTENT, FORMATETC, IDataObject, TYMED_HGLOBAL},
            DataExchange::RegisterClipboardFormatW,
            Memory::{GlobalLock, GlobalUnlock},
            Ole::{
                CF_HDROP, CF_UNICODETEXT, DROPEFFECT, DROPEFFECT_COPY, DROPEFFECT_LINK,
                DROPEFFECT_NONE, IDropTarget, IDropTarget_Impl, RegisterDragDrop, ReleaseStgMedium,
                RevokeDragDrop,
            },
            SystemServices::MODIFIERKEYS_FLAGS,
        },
        UI::{
            Shell::{DragQueryFileW, HDROP},
            WindowsAndMessaging::{
            BringWindowToTop, GWL_EXSTYLE, GetClientRect, GetCursorPos, GetWindowLongPtrW,
            GetWindowRect, HWND_NOTOPMOST, HWND_TOPMOST, IsIconic, SW_HIDE, SW_RESTORE, SW_SHOW,
            SWP_FRAMECHANGED, SWP_NOACTIVATE, SWP_NOMOVE, SWP_NOSIZE, SWP_SHOWWINDOW,
            SetForegroundWindow, SetWindowLongPtrW, SetWindowPos, ShowWindow, WS_EX_APPWINDOW,
            WS_EX_TOOLWINDOW, WS_EX_TOPMOST,
            },
        },
    };
    use windows_core::{implement, w};

    impl WindowDragTracker {
        pub fn begin(&mut self, hwnd_raw: isize) {
            if hwnd_raw == 0 {
                return;
            }
            unsafe {
                let hwnd = HWND(hwnd_raw as *mut _);
                let mut pt = POINT::default();
                let mut rect = RECT::default();
                if GetCursorPos(&mut pt).is_ok() && GetWindowRect(hwnd, &mut rect).is_ok() {
                    self.dragging = true;
                    self.moved = false;
                    self.start_cursor_x = pt.x;
                    self.start_cursor_y = pt.y;
                    self.start_win_x = rect.left;
                    self.start_win_y = rect.top;
                }
            }
        }

        /// 根据最新物理鼠标位置移动悬浮窗；返回本次拖拽是否已发生有效位移
        pub fn update(&mut self, hwnd_raw: isize) -> bool {
            if !self.dragging || hwnd_raw == 0 {
                return false;
            }
            unsafe {
                let mut pt = POINT::default();
                if GetCursorPos(&mut pt).is_err() {
                    return self.moved;
                }
                let dx = pt.x - self.start_cursor_x;
                let dy = pt.y - self.start_cursor_y;
                if !self.moved && dx.abs() < 3 && dy.abs() < 3 {
                    return false;
                }
                self.moved = true;
                let hwnd = HWND(hwnd_raw as *mut _);
                let _ = SetWindowPos(
                    hwnd,
                    Some(HWND_TOPMOST),
                    self.start_win_x + dx,
                    self.start_win_y + dy,
                    0,
                    0,
                    SWP_NOSIZE | SWP_NOACTIVATE,
                );
            }
            true
        }

        /// 结束拖拽并返回刚才这次按下是否属于拖动（若为 true 则不触发单击事件）
        pub fn end(&mut self) -> bool {
            let was_moved = self.moved;
            self.dragging = false;
            self.moved = false;
            was_moved
        }
    }

    pub fn bring_window_to_front(hwnd_raw: isize) {
        if hwnd_raw == 0 {
            return;
        }
        unsafe {
            let hwnd = HWND(hwnd_raw as *mut _);
            if IsIconic(hwnd).as_bool() {
                let _ = ShowWindow(hwnd, SW_RESTORE);
            } else {
                let _ = ShowWindow(hwnd, SW_SHOW);
            }
            // 先临时提升为 TOPMOST 再恢复 NOTOPMOST，突破 Windows 10/11 前台进程锁以确保浮在浏览器最上方
            let _ = SetWindowPos(
                hwnd,
                Some(HWND_TOPMOST),
                0,
                0,
                0,
                0,
                SWP_NOMOVE | SWP_NOSIZE | SWP_SHOWWINDOW,
            );
            let _ = SetWindowPos(
                hwnd,
                Some(HWND_NOTOPMOST),
                0,
                0,
                0,
                0,
                SWP_NOMOVE | SWP_NOSIZE | SWP_SHOWWINDOW,
            );
            let _ = BringWindowToTop(hwnd);
            let _ = SetForegroundWindow(hwnd);
        }
    }

    /// 隐藏主窗体及其任务栏按钮，使其退入系统托盘后台继续运行
    pub fn hide_window_to_tray(hwnd_raw: isize) {
        if hwnd_raw == 0 {
            return;
        }
        unsafe {
            let hwnd = HWND(hwnd_raw as *mut _);
            let _ = ShowWindow(hwnd, SW_HIDE);
        }
    }

    /// 标记悬浮窗整个客户区需要重绘，确保 Win32 + DirectComposition 完整呈现首帧
    pub fn invalidate_dropzone_window(hwnd_raw: isize) {
        if hwnd_raw == 0 {
            return;
        }
        unsafe {
            let hwnd = HWND(hwnd_raw as *mut _);
            let _ = InvalidateRect(Some(hwnd), None, false);
        }
    }

    /// 按目标客户区物理像素尺寸调整悬浮窗外框（补偿非客户区边框）并保持全局置顶，自动钳制在当前显示器工作区内
    pub fn resize_dropzone_window(
        hwnd_raw: isize,
        client_width_phys: i32,
        client_height_phys: i32,
    ) {
        if hwnd_raw == 0 || client_width_phys <= 0 || client_height_phys <= 0 {
            return;
        }
        unsafe {
            let hwnd = HWND(hwnd_raw as *mut _);
            let mut win_rect = RECT::default();
            let mut client_rect = RECT::default();
            if GetWindowRect(hwnd, &mut win_rect).is_err()
                || GetClientRect(hwnd, &mut client_rect).is_err()
            {
                return;
            }

            let cur_win_w = win_rect.right - win_rect.left;
            let cur_win_h = win_rect.bottom - win_rect.top;
            let cur_client_w = client_rect.right - client_rect.left;
            let cur_client_h = client_rect.bottom - client_rect.top;
            let (target_win_w, target_win_h) = compute_outer_window_size(
                cur_win_w,
                cur_win_h,
                cur_client_w,
                cur_client_h,
                client_width_phys,
                client_height_phys,
            );

            let mut new_x = win_rect.left;
            let mut new_y = win_rect.top;

            let hmon = MonitorFromWindow(hwnd, MONITOR_DEFAULTTONEAREST);
            let mut mi = MONITORINFO {
                cbSize: std::mem::size_of::<MONITORINFO>() as u32,
                ..Default::default()
            };
            if GetMonitorInfoW(hmon, &mut mi).as_bool() {
                new_x = new_x
                    .min(mi.rcWork.right - target_win_w)
                    .max(mi.rcWork.left);
                new_y = new_y
                    .min(mi.rcWork.bottom - target_win_h)
                    .max(mi.rcWork.top);
            }

            if cur_client_w == client_width_phys
                && cur_client_h == client_height_phys
                && new_x == win_rect.left
                && new_y == win_rect.top
            {
                return;
            }

            let _ = SetWindowPos(
                hwnd,
                Some(HWND_TOPMOST),
                new_x,
                new_y,
                target_win_w,
                target_win_h,
                SWP_NOACTIVATE | SWP_SHOWWINDOW,
            );
            let _ = InvalidateRect(Some(hwnd), None, false);
        }
    }

    /// 将悬浮窗强制设为全局置顶 + 隐藏任务栏按钮，并挂载支持浏览器超链接拖入的 OLE IDropTarget
    pub fn configure_dropzone_window(hwnd_raw: isize, event_tx: UnboundedSender<PlatformEvent>) {
        if hwnd_raw == 0 {
            return;
        }
        unsafe {
            let hwnd = HWND(hwnd_raw as *mut _);
            let ex_style = GetWindowLongPtrW(hwnd, GWL_EXSTYLE);
            let target_ex = (ex_style & !(WS_EX_APPWINDOW.0 as isize))
                | (WS_EX_TOPMOST.0 as isize)
                | (WS_EX_TOOLWINDOW.0 as isize);
            let _ = SetWindowLongPtrW(hwnd, GWL_EXSTYLE, target_ex);
            let _ = SetWindowPos(
                hwnd,
                Some(HWND_TOPMOST),
                0,
                0,
                0,
                0,
                SWP_NOMOVE | SWP_NOSIZE | SWP_NOACTIVATE | SWP_FRAMECHANGED,
            );

            // 替换 GPUI 默认仅支持 CF_HDROP 本地文件的拖放处理器，支持从浏览器直接拖入超链接
            let _ = RevokeDragDrop(hwnd);
            let url_fmt = RegisterClipboardFormatW(w!("UniformResourceLocatorW")) as u16;
            let drop_handler: IDropTarget = UrlDropTarget {
                event_tx,
                url_format_w: url_fmt,
                accepted_current: Cell::new(false),
            }
            .into();
            let _ = RegisterDragDrop(hwnd, &drop_handler);
            let _ = InvalidateRect(Some(hwnd), None, false);
        }
    }

    #[implement(IDropTarget)]
    struct UrlDropTarget {
        event_tx: UnboundedSender<PlatformEvent>,
        url_format_w: u16,
        accepted_current: Cell<bool>,
    }

    impl UrlDropTarget {
        unsafe fn extract_url_from_data_object(&self, data_obj: &IDataObject) -> Option<String> {
            // 1. 优先读取 CF_UNICODETEXT（Chrome / Edge / Firefox 拖拽 http/ftp/magnet 超链接或文本）
            if let Some(text) = unsafe { read_global_wstring(data_obj, CF_UNICODETEXT.0) } {
                if let Some(url) = extract_droppable_url(&text) {
                    return Some(url);
                }
            }
            // 2. 备选读取 UniformResourceLocatorW
            if self.url_format_w != 0 {
                if let Some(text) = unsafe { read_global_wstring(data_obj, self.url_format_w) } {
                    if let Some(url) = extract_droppable_url(&text) {
                        return Some(url);
                    }
                }
            }
            // 3. 支持从资源管理器直接拖入本地 .torrent 种子文件 (CF_HDROP)
            if let Some(torrent_path) = unsafe { read_dropped_torrent_file(data_obj) } {
                return Some(torrent_path);
            }
            None
        }
    }

    unsafe fn read_dropped_torrent_file(data_obj: &IDataObject) -> Option<String> {
        let fmt = FORMATETC {
            cfFormat: CF_HDROP.0,
            ptd: std::ptr::null_mut(),
            dwAspect: DVASPECT_CONTENT.0,
            lindex: -1,
            tymed: TYMED_HGLOBAL.0 as u32,
        };
        unsafe {
            if data_obj.QueryGetData(&fmt) != S_OK {
                return None;
            }
            let mut medium = data_obj.GetData(&fmt).ok()?;
            let hdrop = HDROP(medium.u.hGlobal.0);
            let mut out = None;
            if !hdrop.0.is_null() {
                let count = DragQueryFileW(hdrop, 0xFFFF_FFFF, None);
                if count > 0 {
                    let needed = DragQueryFileW(hdrop, 0, None);
                    if needed > 0 && needed < 32768 {
                        let mut buf = vec![0u16; (needed + 1) as usize];
                        let copied = DragQueryFileW(hdrop, 0, Some(&mut buf));
                        if copied > 0 {
                            let path_str = String::from_utf16_lossy(&buf[..copied as usize]);
                            if path_str.to_ascii_lowercase().ends_with(".torrent") {
                                out = Some(path_str);
                            }
                        }
                    }
                }
            }
            ReleaseStgMedium(&mut medium);
            out
        }
    }

    unsafe fn read_global_wstring(data_obj: &IDataObject, cf_format: u16) -> Option<String> {
        let fmt = FORMATETC {
            cfFormat: cf_format,
            ptd: std::ptr::null_mut(),
            dwAspect: DVASPECT_CONTENT.0,
            lindex: -1,
            tymed: TYMED_HGLOBAL.0 as u32,
        };
        unsafe {
            if data_obj.QueryGetData(&fmt) != S_OK {
                return None;
            }
            let mut medium = data_obj.GetData(&fmt).ok()?;
            let hglobal = HGLOBAL(medium.u.hGlobal.0);
            let mut out = None;
            if !HANDLE(hglobal.0).is_invalid() && !hglobal.0.is_null() {
                let ptr = GlobalLock(hglobal) as *const u16;
                if !ptr.is_null() {
                    let mut len = 0usize;
                    while len < 16384 && *ptr.add(len) != 0 {
                        len += 1;
                    }
                    let slice = std::slice::from_raw_parts(ptr, len);
                    out = Some(String::from_utf16_lossy(slice));
                    let _ = GlobalUnlock(hglobal);
                }
            }
            ReleaseStgMedium(&mut medium);
            out
        }
    }

    #[allow(non_snake_case)]
    impl IDropTarget_Impl for UrlDropTarget_Impl {
        fn DragEnter(
            &self,
            pdataobj: windows_core::Ref<IDataObject>,
            _grfkeystate: MODIFIERKEYS_FLAGS,
            _pt: &POINTL,
            pdweffect: *mut DROPEFFECT,
        ) -> windows_core::Result<()> {
            let idata = pdataobj.ok()?;
            let has_url = unsafe { self.extract_url_from_data_object(idata).is_some() };
            self.accepted_current.set(has_url);
            unsafe {
                *pdweffect = if has_url {
                    let _ = self
                        .event_tx
                        .send(PlatformEvent::DropZoneHoverChanged(true));
                    DROPEFFECT_LINK | DROPEFFECT_COPY
                } else {
                    DROPEFFECT_NONE
                };
            }
            Ok(())
        }

        fn DragOver(
            &self,
            _grfkeystate: MODIFIERKEYS_FLAGS,
            _pt: &POINTL,
            pdweffect: *mut DROPEFFECT,
        ) -> windows_core::Result<()> {
            unsafe {
                *pdweffect = if self.accepted_current.get() {
                    DROPEFFECT_LINK | DROPEFFECT_COPY
                } else {
                    DROPEFFECT_NONE
                };
            }
            Ok(())
        }

        fn DragLeave(&self) -> windows_core::Result<()> {
            if self.accepted_current.replace(false) {
                let _ = self
                    .event_tx
                    .send(PlatformEvent::DropZoneHoverChanged(false));
            }
            Ok(())
        }

        fn Drop(
            &self,
            pdataobj: windows_core::Ref<IDataObject>,
            _grfkeystate: MODIFIERKEYS_FLAGS,
            _pt: &POINTL,
            pdweffect: *mut DROPEFFECT,
        ) -> windows_core::Result<()> {
            self.accepted_current.set(false);
            let _ = self
                .event_tx
                .send(PlatformEvent::DropZoneHoverChanged(false));

            let idata = pdataobj.ok()?;
            if let Some(url) = unsafe { self.extract_url_from_data_object(idata) } {
                unsafe {
                    *pdweffect = DROPEFFECT_LINK;
                }
                let _ = self
                    .event_tx
                    .send(PlatformEvent::OpenNewTaskModal(Some(url)));
            } else {
                unsafe {
                    *pdweffect = DROPEFFECT_NONE;
                }
            }
            Ok(())
        }
    }
}

#[cfg(windows)]
pub use win_impl::{
    bring_window_to_front, configure_dropzone_window, hide_window_to_tray,
    invalidate_dropzone_window, resize_dropzone_window,
};

#[cfg(test)]
mod tests {
    use super::compute_outer_window_size;

    #[test]
    fn test_compute_outer_window_size_100pct_dpi() {
        assert_eq!(compute_outer_window_size(76, 68, 60, 60, 60, 60), (76, 68));
        assert_eq!(compute_outer_window_size(76, 68, 60, 60, 116, 82), (132, 90));
    }

    #[test]
    fn test_compute_outer_window_size_150pct_dpi() {
        // 150% DPI 下 60x60 逻辑像素对应 90x90 物理客户区，外框通常包含约 22x11 非客户区边框
        assert_eq!(compute_outer_window_size(112, 101, 90, 90, 90, 90), (112, 101));
        assert_eq!(
            compute_outer_window_size(112, 101, 90, 90, 174, 123),
            (196, 134)
        );
    }

    #[test]
    fn test_compute_outer_window_size_zero_border() {
        assert_eq!(compute_outer_window_size(60, 60, 60, 60, 60, 60), (60, 60));
        assert_eq!(compute_outer_window_size(60, 60, 60, 60, 116, 82), (116, 82));
    }
}
