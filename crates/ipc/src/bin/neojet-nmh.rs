//! Chrome / Edge Native Messaging Host (`com.neojet.downloader`)
//! 作用：
//! 1. 通过操作系统标准管道与浏览器扩展直接通信，彻底绕过系统代理 (Clash/VPN)、防火墙与 CORS 限制；
//! 2. 当 `neojet-app.exe` 已运行时通过本地 IPC 秒传任务；
//! 3. 当 `neojet-app.exe` 未运行时，将完整任务（含 URL / Cookie / Referer / FileName）写入临时 JSON 并通过 `--task-file` 冷启动客户端直接加载，零端口等待、100% 必达。

#![cfg_attr(not(debug_assertions), windows_subsystem = "console")]

use neojet_ipc::{
    BrowserTakeoverSettings, BrowserTaskPayload, DEFAULT_IPC_PORT,
    load_browser_takeover_settings_file, post_ipc_focus_sync, post_ipc_open_settings_sync,
    post_ipc_task_sync, query_ipc_status_sync, register_native_messaging_host_for_current_exe,
};
use serde::{Deserialize, Serialize};
use std::io::{Read, Write};
use std::path::PathBuf;
use std::process::{Command, Stdio};
use std::time::{SystemTime, UNIX_EPOCH};

#[derive(Debug, Deserialize)]
#[serde(tag = "action", rename_all = "snake_case")]
enum NativeInMessage {
    Status,
    Focus,
    OpenSettings,
    Download { payload: BrowserTaskPayload },
    RegisterSelf {
        #[serde(default)]
        extra_extension_id: Option<String>,
    },
}

#[derive(Debug, Serialize)]
struct NativeOutMessage {
    ok: bool,
    online: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    launched: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    active_tasks: Option<usize>,
    #[serde(skip_serializing_if = "Option::is_none")]
    global_speed_bps: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    version: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    browser_settings: Option<BrowserTakeoverSettings>,
    #[serde(skip_serializing_if = "Option::is_none")]
    error: Option<String>,
}

fn main() {
    let args: Vec<String> = std::env::args().skip(1).collect();
    if args.first().is_some_and(|a| a == "--register") {
        let extra_id = args.get(1).map(String::as_str);
        match register_native_messaging_host_for_current_exe(extra_id) {
            Ok(manifest_path) => {
                println!("Native Messaging Host 已注册: {}", manifest_path.display());
                return;
            }
            Err(e) => {
                eprintln!("注册失败: {e}");
                std::process::exit(1);
            }
        }
    }

    let mut stdin = std::io::stdin().lock();
    let mut stdout = std::io::stdout().lock();

    while let Some(req_bytes) = read_native_frame(&mut stdin) {
        let raw_preview = String::from_utf8_lossy(&req_bytes);
        append_nmh_log(&format!("RECV: {raw_preview}"));

        let reply = match serde_json::from_slice::<NativeInMessage>(&req_bytes) {
            Ok(msg) => handle_message(msg),
            Err(e) => NativeOutMessage {
                ok: false,
                online: false,
                launched: None,
                active_tasks: None,
                global_speed_bps: None,
                version: None,
                browser_settings: None,
                error: Some(format!("invalid_message: {e}")),
            },
        };

        append_nmh_log(&format!(
            "SEND: ok={}, online={}, launched={:?}, err={:?}",
            reply.ok, reply.online, reply.launched, reply.error
        ));

        if write_native_frame(&mut stdout, &reply).is_err() {
            break;
        }
    }
}

fn handle_message(msg: NativeInMessage) -> NativeOutMessage {
    match msg {
        NativeInMessage::Status => match query_ipc_status_sync(DEFAULT_IPC_PORT) {
            Some(st) => NativeOutMessage {
                ok: true,
                online: true,
                launched: None,
                active_tasks: Some(st.active_tasks),
                global_speed_bps: Some(st.global_speed_bps),
                version: Some(st.version),
                browser_settings: Some(st.browser_settings),
                error: None,
            },
            None => NativeOutMessage {
                ok: true,
                online: false,
                launched: None,
                active_tasks: None,
                global_speed_bps: None,
                version: None,
                browser_settings: Some(load_browser_takeover_settings_file()),
                error: None,
            },
        },
        NativeInMessage::Focus => {
            if post_ipc_focus_sync(DEFAULT_IPC_PORT) {
                return NativeOutMessage {
                    ok: true,
                    online: true,
                    launched: Some(false),
                    active_tasks: None,
                    global_speed_bps: None,
                    version: None,
                    browser_settings: None,
                    error: None,
                };
            }

            match spawn_client_detached(&[]) {
                Ok(()) => NativeOutMessage {
                    ok: true,
                    online: true,
                    launched: Some(true),
                    active_tasks: None,
                    global_speed_bps: None,
                    version: None,
                    browser_settings: None,
                    error: None,
                },
                Err(err) => NativeOutMessage {
                    ok: false,
                    online: false,
                    launched: Some(false),
                    active_tasks: None,
                    global_speed_bps: None,
                    version: None,
                    browser_settings: None,
                    error: Some(err),
                },
            }
        }
        NativeInMessage::OpenSettings => {
            if post_ipc_open_settings_sync(DEFAULT_IPC_PORT) {
                return NativeOutMessage {
                    ok: true,
                    online: true,
                    launched: Some(false),
                    active_tasks: None,
                    global_speed_bps: None,
                    version: None,
                    browser_settings: None,
                    error: None,
                };
            }

            match spawn_client_detached(&["--open-settings"]) {
                Ok(()) => NativeOutMessage {
                    ok: true,
                    online: true,
                    launched: Some(true),
                    active_tasks: None,
                    global_speed_bps: None,
                    version: None,
                    browser_settings: None,
                    error: None,
                },
                Err(err) => NativeOutMessage {
                    ok: false,
                    online: false,
                    launched: Some(false),
                    active_tasks: None,
                    global_speed_bps: None,
                    version: None,
                    browser_settings: None,
                    error: Some(err),
                },
            }
        }
        NativeInMessage::Download { payload } => {
            // 1. 若客户端已在后台运行，直接通过本地 IPC 投递任务并前置弹窗
            if post_ipc_task_sync(DEFAULT_IPC_PORT, &payload) {
                return NativeOutMessage {
                    ok: true,
                    online: true,
                    launched: Some(false),
                    active_tasks: None,
                    global_speed_bps: None,
                    version: None,
                    browser_settings: None,
                    error: None,
                };
            }

            // 2. 客户端尚未运行：将完整载荷（含 Cookie/Referer）写入临时 JSON 文件并通过 `--task-file` 冷启动客户端
            let task_file = match write_pending_task_file(&payload) {
                Ok(p) => p,
                Err(err) => {
                    return NativeOutMessage {
                        ok: false,
                        online: false,
                        launched: Some(false),
                        active_tasks: None,
                        global_speed_bps: None,
                        version: None,
                        browser_settings: None,
                        error: Some(err),
                    };
                }
            };

            let arg_path = task_file.to_string_lossy().into_owned();
            match spawn_client_detached(&["--task-file", &arg_path]) {
                Ok(()) => NativeOutMessage {
                    ok: true,
                    online: true,
                    launched: Some(true),
                    active_tasks: None,
                    global_speed_bps: None,
                    version: None,
                    browser_settings: None,
                    error: None,
                },
                Err(err) => NativeOutMessage {
                    ok: false,
                    online: false,
                    launched: Some(false),
                    active_tasks: None,
                    global_speed_bps: None,
                    version: None,
                    browser_settings: None,
                    error: Some(err),
                },
            }
        }
        NativeInMessage::RegisterSelf { extra_extension_id } => {
            match register_native_messaging_host_for_current_exe(extra_extension_id.as_deref()) {
                Ok(_) => NativeOutMessage {
                    ok: true,
                    online: true,
                    launched: None,
                    active_tasks: None,
                    global_speed_bps: None,
                    version: None,
                    browser_settings: None,
                    error: None,
                },
                Err(e) => NativeOutMessage {
                    ok: false,
                    online: false,
                    launched: None,
                    active_tasks: None,
                    global_speed_bps: None,
                    version: None,
                    browser_settings: None,
                    error: Some(e.to_string()),
                },
            }
        }
    }
}

fn write_pending_task_file(payload: &BrowserTaskPayload) -> Result<PathBuf, String> {
    let base_dir = std::env::var_os("NEOJET_DATA_DIR")
        .map(PathBuf::from)
        .unwrap_or_else(|| std::env::temp_dir().join("Neojet"));
    std::fs::create_dir_all(&base_dir)
        .map_err(|e| format!("创建临时任务目录失败: {e}"))?;

    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or(0);
    let file_path = base_dir.join(format!("browser_task_{nanos}.json"));
    let json = serde_json::to_vec(payload).map_err(|e| format!("序列化任务失败: {e}"))?;
    std::fs::write(&file_path, json).map_err(|e| format!("写入临时任务文件失败: {e}"))?;
    Ok(file_path)
}

fn locate_client_exe() -> Result<PathBuf, String> {
    let self_exe = std::env::current_exe().map_err(|e| format!("无法获取当前路径: {e}"))?;
    let dir = self_exe
        .parent()
        .ok_or_else(|| "无法解析父目录".to_string())?;
    let app_name = if cfg!(windows) {
        "neojet-app.exe"
    } else {
        "neojet-app"
    };
    let candidate = dir.join(app_name);
    if candidate.exists() {
        Ok(candidate)
    } else {
        Err(format!("未找到客户端主程序: {}", candidate.display()))
    }
}

fn spawn_client_detached(extra_args: &[&str]) -> Result<(), String> {
    let app_exe = locate_client_exe()?;
    let mut cmd = Command::new(&app_exe);
    cmd.args(extra_args)
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null());

    #[cfg(windows)]
    {
        use std::os::windows::process::CommandExt;
        const DETACHED_PROCESS: u32 = 0x0000_0008;
        const CREATE_NEW_PROCESS_GROUP: u32 = 0x0000_0200;
        cmd.creation_flags(DETACHED_PROCESS | CREATE_NEW_PROCESS_GROUP);
    }

    cmd.spawn()
        .map(|_| ())
        .map_err(|e| format!("拉起客户端进程失败 ({}): {e}", app_exe.display()))
}

fn append_nmh_log(line: &str) {
    if std::env::var_os("NEOJET_NMH_LOG").is_none() {
        return;
    }
    let log_dir = neojet_ipc::resolve_app_data_dir();
    let _ = std::fs::create_dir_all(&log_dir);
    let log_path = log_dir.join("neojet-nmh.log");
    if let Ok(mut f) = std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(log_path)
    {
        let _ = writeln!(f, "{line}");
    }
}

fn read_native_frame(reader: &mut impl Read) -> Option<Vec<u8>> {
    let mut len_buf = [0u8; 4];
    if reader.read_exact(&mut len_buf).is_err() {
        return None;
    }
    let len = u32::from_le_bytes(len_buf) as usize;
    if len == 0 || len > 2 * 1024 * 1024 {
        return None;
    }
    let mut body = vec![0u8; len];
    if reader.read_exact(&mut body).is_err() {
        return None;
    }
    Some(body)
}

fn write_native_frame(writer: &mut impl Write, msg: &NativeOutMessage) -> std::io::Result<()> {
    let bytes = serde_json::to_vec(msg)?;
    let len = (bytes.len() as u32).to_le_bytes();
    writer.write_all(&len)?;
    writer.write_all(&bytes)?;
    writer.flush()
}
