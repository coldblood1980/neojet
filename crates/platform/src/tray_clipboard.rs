use crate::{PlatformEvent, sniff_downloadable_url};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use tokio::sync::mpsc::UnboundedSender;

#[cfg(not(windows))]
pub fn spawn_tray_and_clipboard_thread(
    _event_tx: UnboundedSender<PlatformEvent>,
    _clipboard_enabled: Arc<AtomicBool>,
    _last_ignored_url: Arc<Mutex<Option<String>>>,
) -> isize {
    0
}

#[cfg(not(windows))]
pub fn post_tooltip_update(_hwnd: isize, _tooltip: &str) {}

#[cfg(not(windows))]
pub fn post_show_context_menu(_hwnd: isize) {}

#[cfg(not(windows))]
pub fn post_shutdown(_hwnd: isize) {}

#[cfg(windows)]
mod win_impl {
    use super::*;
    use std::cell::RefCell;
    use std::sync::mpsc as std_mpsc;
    use windows::Win32::{
        Foundation::{HGLOBAL, HWND, LPARAM, LRESULT, POINT, WPARAM},
        Graphics::Gdi::{
            BI_RGB, BITMAPINFO, BITMAPINFOHEADER, CreateBitmap, CreateDIBSection, DIB_RGB_COLORS,
            DeleteObject, HDC, HGDIOBJ,
        },
        System::{
            DataExchange::{
                AddClipboardFormatListener, CloseClipboard, GetClipboardData, OpenClipboard,
                RemoveClipboardFormatListener,
            },
            LibraryLoader::GetModuleHandleW,
            Memory::{GlobalLock, GlobalUnlock},
            Ole::CF_UNICODETEXT,
        },
        UI::{
            Shell::{
                 NIF_ICON, NIF_MESSAGE, NIF_TIP, NIM_ADD, NIM_DELETE, NIM_MODIFY,
                NOTIFYICONDATAW, Shell_NotifyIconW,
            },
            WindowsAndMessaging::{
                AppendMenuW, CreateIconIndirect, CreatePopupMenu, CreateWindowExW, DefWindowProcW,
                DestroyIcon, DestroyMenu, DestroyWindow, DispatchMessageW, GetCursorPos,
                GetMessageW, HICON, ICONINFO, MF_SEPARATOR, MF_STRING,
                MSG, PostMessageW, PostQuitMessage, RegisterClassW, SetForegroundWindow,
                TPM_BOTTOMALIGN, TPM_LEFTALIGN, TPM_NONOTIFY, TPM_RETURNCMD, TPM_RIGHTBUTTON,
                TPM_TOPALIGN, TrackPopupMenu, TranslateMessage, WM_CLIPBOARDUPDATE, WM_CLOSE,
                WM_DESTROY, WM_LBUTTONDBLCLK, WM_LBUTTONUP, WM_NULL, WM_RBUTTONUP, WM_USER,
                WNDCLASSW, WS_EX_TOOLWINDOW, WS_POPUP,
            },
        },
    };
    use windows_core::{PCWSTR, w};

    const WM_TRAYICON: u32 = WM_USER + 101;
    const WM_UPDATE_TOOLTIP: u32 = WM_USER + 102;
    const WM_SHOW_CONTEXT_MENU: u32 = WM_USER + 103;
    const TRAY_ICON_ID: u32 = 1;

    const CMD_SHOW_MAIN: usize = 1001;
    const CMD_TOGGLE_DROPZONE: usize = 1002;
    const CMD_NEW_TASK: usize = 1003;
    const CMD_START_ALL: usize = 1004;
    const CMD_PAUSE_ALL: usize = 1005;
    const CMD_OPEN_SETTINGS: usize = 1006;
    const CMD_QUIT: usize = 1007;

    struct ThreadContext {
        event_tx: UnboundedSender<PlatformEvent>,
        clipboard_enabled: Arc<AtomicBool>,
        last_ignored_url: Arc<Mutex<Option<String>>>,
        last_seen_url: String,
    }

    thread_local! {
        static CTX: RefCell<Option<ThreadContext>> = const { RefCell::new(None) };
    }

    static SHARED_TOOLTIP: std::sync::LazyLock<Mutex<String>> =
        std::sync::LazyLock::new(|| Mutex::new("Neojet - 多线程极速下载器".into()));

    pub fn spawn_tray_and_clipboard_thread(
        event_tx: UnboundedSender<PlatformEvent>,
        clipboard_enabled: Arc<AtomicBool>,
        last_ignored_url: Arc<Mutex<Option<String>>>,
    ) -> isize {
        let (hwnd_tx, hwnd_rx) = std_mpsc::sync_channel::<isize>(1);

        let _ = std::thread::Builder::new()
            .name("neojet-win32-tray".into())
            .spawn(move || unsafe {
                let hinstance = GetModuleHandleW(None).unwrap_or_default();
                let class_name = w!("NeojetTrayMessageWindow");

                let wc = WNDCLASSW {
                    lpfnWndProc: Some(tray_wnd_proc),
                    hInstance: hinstance.into(),
                    lpszClassName: class_name,
                    ..Default::default()
                };
                let _ = RegisterClassW(&wc);

                let hwnd = CreateWindowExW(
                    WS_EX_TOOLWINDOW,
                    class_name,
                    w!("NeojetTrayHost"),
                    WS_POPUP,
                    0,
                    0,
                    0,
                    0,
                    None,
                    None,
                    Some(hinstance.into()),
                    None,
                )
                .unwrap_or_default();

                if hwnd.is_invalid() {
                    let _ = hwnd_tx.send(0);
                    return;
                }

                let hicon = create_neojet_tray_icon();
                let initial_clip = read_clipboard_unicode_text().unwrap_or_default();
                let initial_seen = sniff_downloadable_url(&initial_clip).unwrap_or_default();

                CTX.with(|cell| {
                    *cell.borrow_mut() = Some(ThreadContext {
                        event_tx,
                        clipboard_enabled,
                        last_ignored_url,
                        last_seen_url: initial_seen,
                    });
                });

                let _ = AddClipboardFormatListener(hwnd);
                add_tray_icon(hwnd, hicon, "Neojet - 多线程极速下载器");

                let _ = hwnd_tx.send(hwnd.0 as isize);

                let mut msg = MSG::default();
                while GetMessageW(&mut msg, None, 0, 0).as_bool() {
                    let _ = TranslateMessage(&msg);
                    DispatchMessageW(&msg);
                }

                remove_tray_icon(hwnd);
                let _ = RemoveClipboardFormatListener(hwnd);
                if !hicon.is_invalid() {
                    let _ = DestroyIcon(hicon);
                }
            });

        hwnd_rx.recv().unwrap_or(0)
    }

    pub fn post_tooltip_update(hwnd_raw: isize, tooltip: &str) {
        if hwnd_raw == 0 {
            return;
        }
        if let Ok(mut guard) = SHARED_TOOLTIP.lock() {
            if guard.as_str() == tooltip {
                return;
            }
            *guard = tooltip.to_string();
        }
        unsafe {
            let hwnd = HWND(hwnd_raw as *mut _);
            let _ = PostMessageW(Some(hwnd), WM_UPDATE_TOOLTIP, WPARAM(0), LPARAM(0));
        }
    }

    pub fn post_show_context_menu(hwnd_raw: isize) {
        if hwnd_raw == 0 {
            return;
        }
        unsafe {
            let hwnd = HWND(hwnd_raw as *mut _);
            let _ = PostMessageW(Some(hwnd), WM_SHOW_CONTEXT_MENU, WPARAM(0), LPARAM(0));
        }
    }

    pub fn post_shutdown(hwnd_raw: isize) {
        if hwnd_raw == 0 {
            return;
        }
        unsafe {
            let hwnd = HWND(hwnd_raw as *mut _);
            let _ = PostMessageW(Some(hwnd), WM_CLOSE, WPARAM(0), LPARAM(0));
        }
    }

    unsafe extern "system" fn tray_wnd_proc(
        hwnd: HWND,
        msg: u32,
        wparam: WPARAM,
        lparam: LPARAM,
    ) -> LRESULT {
        match msg {
            WM_CLIPBOARDUPDATE => {
                handle_clipboard_changed();
                LRESULT(0)
            }
            WM_TRAYICON => {
                let mouse_msg = (lparam.0 & 0xFFFF) as u32;
                match mouse_msg {
                    WM_LBUTTONUP | WM_LBUTTONDBLCLK => {
                        send_event(PlatformEvent::ShowMainWindow);
                    }
                    WM_RBUTTONUP => {
                        unsafe { show_tray_context_menu(hwnd, true) };
                    }
                    _ => {}
                }
                LRESULT(0)
            }
            WM_SHOW_CONTEXT_MENU => {
                unsafe { show_tray_context_menu(hwnd, false) };
                LRESULT(0)
            }
            WM_UPDATE_TOOLTIP => {
                if let Ok(guard) = SHARED_TOOLTIP.lock() {
                    unsafe { update_tray_tip(hwnd, &guard) };
                }
                LRESULT(0)
            }
            WM_CLOSE => {
                unsafe {
                    let _ = DestroyWindow(hwnd);
                }
                LRESULT(0)
            }
            WM_DESTROY => {
                unsafe { PostQuitMessage(0) };
                LRESULT(0)
            }
            _ => unsafe { DefWindowProcW(hwnd, msg, wparam, lparam) },
        }
    }

    fn send_event(ev: PlatformEvent) {
        CTX.with(|cell| {
            if let Some(ctx) = cell.borrow().as_ref() {
                let _ = ctx.event_tx.send(ev);
            }
        });
    }

    fn handle_clipboard_changed() {
        let Some(text) = (unsafe { read_clipboard_unicode_text() }) else {
            return;
        };
        let Some(url) = sniff_downloadable_url(&text) else {
            return;
        };

        CTX.with(|cell| {
            let mut borrow = cell.borrow_mut();
            let Some(ctx) = borrow.as_mut() else {
                return;
            };
            if !ctx.clipboard_enabled.load(Ordering::Relaxed) {
                return;
            }
            if let Ok(mut ignored) = ctx.last_ignored_url.lock() {
                if ignored.as_deref() == Some(url.as_str()) {
                    *ignored = None;
                    ctx.last_seen_url = url;
                    return;
                }
            }
            if ctx.last_seen_url == url {
                return;
            }
            ctx.last_seen_url = url.clone();
            let _ = ctx
                .event_tx
                .send(PlatformEvent::OpenNewTaskModal(Some(url)));
        });
    }

    unsafe fn show_tray_context_menu(hwnd: HWND, bottom_align: bool) {
        let Ok(menu) = (unsafe { CreatePopupMenu() }) else {
            return;
        };

        unsafe {
            let _ = AppendMenuW(menu, MF_STRING, CMD_SHOW_MAIN, w!("显示主窗口"));
            let _ = AppendMenuW(menu, MF_STRING, CMD_TOGGLE_DROPZONE, w!("显示 / 隐藏悬浮窗"));
            let _ = AppendMenuW(menu, MF_STRING, CMD_NEW_TASK, w!("新建下载任务..."));
            let _ = AppendMenuW(menu, MF_SEPARATOR, 0, PCWSTR::null());
            let _ = AppendMenuW(menu, MF_STRING, CMD_START_ALL, w!("全部开始"));
            let _ = AppendMenuW(menu, MF_STRING, CMD_PAUSE_ALL, w!("全部暂停"));
            let _ = AppendMenuW(menu, MF_STRING, CMD_OPEN_SETTINGS, w!("全局设置..."));
            let _ = AppendMenuW(menu, MF_SEPARATOR, 0, PCWSTR::null());
            let _ = AppendMenuW(menu, MF_STRING, CMD_QUIT, w!("退出 Neojet"));

            let mut pt = POINT::default();
            let _ = GetCursorPos(&mut pt);
            let _ = SetForegroundWindow(hwnd);

            let v_align = if bottom_align {
                TPM_BOTTOMALIGN
            } else {
                TPM_TOPALIGN
            };
            let cmd = TrackPopupMenu(
                menu,
                TPM_RETURNCMD | TPM_NONOTIFY | TPM_RIGHTBUTTON | TPM_LEFTALIGN | v_align,
                pt.x,
                pt.y,
                None,
                hwnd,
                None,
            );
            let _ = PostMessageW(Some(hwnd), WM_NULL, WPARAM(0), LPARAM(0));
            let _ = DestroyMenu(menu);

            match cmd.0 as usize {
                CMD_SHOW_MAIN => send_event(PlatformEvent::ShowMainWindow),
                CMD_TOGGLE_DROPZONE => send_event(PlatformEvent::ToggleDropZone),
                CMD_NEW_TASK => send_event(PlatformEvent::OpenNewTaskModal(None)),
                CMD_START_ALL => send_event(PlatformEvent::StartAllTasks),
                CMD_PAUSE_ALL => send_event(PlatformEvent::PauseAllTasks),
                CMD_OPEN_SETTINGS => send_event(PlatformEvent::OpenSettings),
                CMD_QUIT => send_event(PlatformEvent::QuitApp),
                _ => {}
            }
        }
    }

    unsafe fn read_clipboard_unicode_text() -> Option<String> {
        unsafe {
            if OpenClipboard(None).is_err() {
                return None;
            }
            let mut result = None;
            if let Ok(handle) = GetClipboardData(CF_UNICODETEXT.0 as u32) {
                let hglobal = HGLOBAL(handle.0);
                let ptr = GlobalLock(hglobal) as *const u16;
                if !ptr.is_null() {
                    let mut len = 0usize;
                    while len < 16384 && *ptr.add(len) != 0 {
                        len += 1;
                    }
                    let slice = std::slice::from_raw_parts(ptr, len);
                    result = Some(String::from_utf16_lossy(slice));
                    let _ = GlobalUnlock(hglobal);
                }
            }
            let _ = CloseClipboard();
            result
        }
    }

    fn fill_tip_buffer(buf: &mut [u16; 128], tip: &str) {
        buf.fill(0);
        for (i, ch) in tip.encode_utf16().take(127).enumerate() {
            buf[i] = ch;
        }
    }

    unsafe fn add_tray_icon(hwnd: HWND, hicon: HICON, tip: &str) {
        let mut nid = NOTIFYICONDATAW {
            cbSize: std::mem::size_of::<NOTIFYICONDATAW>() as u32,
            hWnd: hwnd,
            uID: TRAY_ICON_ID,
            uFlags: NIF_MESSAGE | NIF_ICON | NIF_TIP,
            uCallbackMessage: WM_TRAYICON,
            hIcon: hicon,
            ..Default::default()
        };
        fill_tip_buffer(&mut nid.szTip, tip);
        unsafe {
            let _ = Shell_NotifyIconW(NIM_ADD, &nid);
        }
    }

    unsafe fn update_tray_tip(hwnd: HWND, tip: &str) {
        let mut nid = NOTIFYICONDATAW {
            cbSize: std::mem::size_of::<NOTIFYICONDATAW>() as u32,
            hWnd: hwnd,
            uID: TRAY_ICON_ID,
            uFlags: NIF_TIP,
            ..Default::default()
        };
        fill_tip_buffer(&mut nid.szTip, tip);
        unsafe {
            let _ = Shell_NotifyIconW(NIM_MODIFY, &nid);
        }
    }

    unsafe fn remove_tray_icon(hwnd: HWND) {
        let nid = NOTIFYICONDATAW {
            cbSize: std::mem::size_of::<NOTIFYICONDATAW>() as u32,
            hWnd: hwnd,
            uID: TRAY_ICON_ID,
            ..Default::default()
        };
        unsafe {
            let _ = Shell_NotifyIconW(NIM_DELETE, &nid);
        }
    }

    /// 在内存中直接生成 32x32 32-bit ARGB 托盘图标（深海蓝圆角方块 + 亮青绿下载箭头）
    unsafe fn create_neojet_tray_icon() -> HICON {
        const SIZE: i32 = 32;
        let bmi = BITMAPINFO {
            bmiHeader: BITMAPINFOHEADER {
                biSize: std::mem::size_of::<BITMAPINFOHEADER>() as u32,
                biWidth: SIZE,
                biHeight: -SIZE, // top-down DIB
                biPlanes: 1,
                biBitCount: 32,
                biCompression: BI_RGB.0,
                ..Default::default()
            },
            ..Default::default()
        };

        let mut bits_ptr: *mut core::ffi::c_void = std::ptr::null_mut();
        let Ok(hbm_color) = (unsafe {
            CreateDIBSection(
                Some(HDC::default()),
                &bmi,
                DIB_RGB_COLORS,
                &mut bits_ptr,
                None,
                0,
            )
        }) else {
            return HICON::default();
        };

        if !bits_ptr.is_null() {
            let pixels =
                unsafe { std::slice::from_raw_parts_mut(bits_ptr as *mut u32, (SIZE * SIZE) as usize) };
            for y in 0..SIZE {
                for x in 0..SIZE {
                    let idx = (y * SIZE + x) as usize;
                    // 圆角矩形裁剪
                    let dx = (x - 15).abs();
                    let dy = (y - 15).abs();
                    if dx > 14 || dy > 14 || (dx > 11 && dy > 11 && (dx - 11) * (dx - 11) + (dy - 11) * (dy - 11) > 9) {
                        pixels[idx] = 0x0000_0000;
                        continue;
                    }

                    // 内部绘制亮青白色经典向下箭头 + 底座横线
                    let in_shaft = (13..=18).contains(&x) && (6..=16).contains(&y);
                    let in_head = (15..=22).contains(&y) && (x - 15).abs() <= (22 - y) + 1;
                    let in_bar = (9..=22).contains(&x) && (24..=26).contains(&y);

                    if in_shaft || in_head {
                        pixels[idx] = 0xFFFF_FFFF; // 纯白箭头
                    } else if in_bar {
                        pixels[idx] = 0xFF38_BDF8; // 亮天蓝底座
                    } else {
                        // 经典深蓝渐变底色 (ARGB: 0xFF0F4C81 -> 0xFF0284C7)
                        let b = (175 + y * 2).min(245) as u32;
                        let g = (85 + y * 2).min(165) as u32;
                        let r = 18u32;
                        pixels[idx] = (0xFF << 24) | (r << 16) | (g << 8) | b;
                    }
                }
            }
        }

        let mask_bytes = [0u8; ((SIZE * SIZE) / 8) as usize];
        let hbm_mask = unsafe { CreateBitmap(SIZE, SIZE, 1, 1, Some(mask_bytes.as_ptr() as *const _)) };

        let icon_info = ICONINFO {
            fIcon: true.into(),
            xHotspot: 0,
            yHotspot: 0,
            hbmMask: hbm_mask,
            hbmColor: hbm_color,
        };

        let hicon = unsafe { CreateIconIndirect(&icon_info).unwrap_or_default() };
        unsafe {
            let _ = DeleteObject(HGDIOBJ(hbm_color.0));
            if !hbm_mask.is_invalid() {
                let _ = DeleteObject(HGDIOBJ(hbm_mask.0));
            }
        }
        hicon
    }
}

#[cfg(windows)]
pub use win_impl::{
    post_show_context_menu, post_shutdown, post_tooltip_update, spawn_tray_and_clipboard_thread,
};
