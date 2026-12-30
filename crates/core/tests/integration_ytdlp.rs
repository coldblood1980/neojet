use neojet_core::{
    CreateTaskReq, DownloadManager, EngineEvent, ManagerConfig, ProtocolKind, RequestHeaders,
    Storage, TaskStatus, UiCommand,
};
use std::path::PathBuf;
use tempfile::TempDir;

#[cfg(windows)]
fn create_mock_ytdlp_cmd(dir: &std::path::Path, out_file: &std::path::Path) -> PathBuf {
    let script_path = dir.join("mock-yt-dlp.cmd");
    let out_str = out_file.to_string_lossy();
    let script = format!(
        r#"@echo off
setlocal
set "MODE=download"
:parse_loop
if "%~1"=="" goto run_mode
if "%~1"=="--version" (
    echo 2026.12.01
    exit /b 0
)
if "%~1"=="--dump-single-json" (
    set "MODE=dump"
    shift
    goto parse_loop
)
shift
goto parse_loop
:run_mode
if "%MODE%"=="dump" (
    echo {{"webpage_url":"https://video.example.com/watch?v=42","title":"Mock yt-dlp Video","uploader":"Neojet Test","duration":120,"is_live":false,"formats":[{{"format_id":"140","ext":"m4a","vcodec":"none","acodec":"mp4a.40.2","abr":128,"filesize":200000}},{{"format_id":"137","ext":"mp4","vcodec":"avc1","acodec":"none","height":1080,"fps":60,"tbr":4000,"filesize":800000}},{{"format_id":"22","ext":"mp4","vcodec":"avc1","acodec":"mp4a","height":720,"fps":30,"tbr":2000,"filesize":400000}}]}}
    exit /b 0
)
echo NEOJET_PROG^|512^|1024^|NA^|1024^|1^|1^|2
echo NEOJET_MOCK_VIDEO_PAYLOAD_CONTENT>"{out_str}"
echo NEOJET_PROG^|1024^|1024^|NA^|2048^|0^|2^|2
echo NEOJET_FINAL_PATH^|{out_str}
exit /b 0
"#
    );
    std::fs::write(&script_path, script).expect("write mock yt-dlp cmd");
    script_path
}

#[cfg(windows)]
fn create_mock_ffmpeg_cmd(dir: &std::path::Path) -> PathBuf {
    let script_path = dir.join("mock-ffmpeg.cmd");
    let script = "@echo off\nif not \"%~1\"==\"-version\" exit /b 0\necho ffmpeg version 7.1-full_build-www.gyan.dev Copyright (c) 2000-2024 the FFmpeg developers\nexit /b 0\n";
    std::fs::write(&script_path, script).expect("write mock ffmpeg cmd");
    script_path
}

#[cfg(windows)]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_ytdlp_env_extract_and_download_lifecycle() {
    let temp = TempDir::new().expect("temp dir");
    let save_dir = temp.path().join("downloads");
    let expected_out = save_dir.join("mock_output.mp4");
    let mock_bin = create_mock_ytdlp_cmd(temp.path(), &expected_out);
    let mock_ffmpeg = create_mock_ffmpeg_cmd(temp.path());
    let storage = Storage::open(temp.path().join("ytdlp.db")).expect("open db");

    let (engine, mut events) = DownloadManager::spawn(
        storage,
        ManagerConfig {
            max_concurrent_tasks: 2,
            default_save_dir: Some(save_dir.clone()),
            ytdlp_path: Some(mock_bin),
            ffmpeg_path: Some(mock_ffmpeg),
            app_data_dir: Some(temp.path().to_path_buf()),
            disable_bt_dht: true,
            ..Default::default()
        },
    )
    .expect("spawn manager");

    // 1. 环境探测
    let env = engine.check_ytdlp_status().await.expect("check ytdlp env");
    assert!(env.ytdlp_path.is_some());
    assert_eq!(env.ytdlp_version.as_deref(), Some("2026.12.01"));
    assert!(env.ffmpeg_path.is_some());
    assert_eq!(
        env.ffmpeg_version.as_deref(),
        Some("7.1-full_build-www.gyan.dev")
    );

    // 2. 网页解析
    let info = engine
        .extract_ytdlp_info(
            "https://video.example.com/watch?v=42".into(),
            RequestHeaders {
                cookie: Some("SESSDATA=abc123".into()),
                ..Default::default()
            },
        )
        .await
        .expect("extract info");
    assert_eq!(info.title, "Mock yt-dlp Video");
    assert_eq!(info.uploader.as_deref(), Some("Neojet Test"));
    assert!(info.options.len() >= 2);
    assert_eq!(info.options[0].id_label, "best");

    // 3. 发起 yt-dlp 下载任务并验证完成状态与输出文件
    let mut req = CreateTaskReq::new("https://video.example.com/watch?v=42");
    req.file_name = Some("mock_output.mp4".into());
    req.save_dir = Some(save_dir.clone());
    req.ytdlp_format = Some("b".into());
    req.headers.cookie = Some("SESSDATA=abc123".into());

    let created = engine.create_task(req).await.expect("create ytdlp task");
    assert_eq!(created.protocol, ProtocolKind::YtDlp);
    assert_eq!(created.category_id, "video");

    let mut finished = None;
    while let Some(ev) = events.recv().await {
        if let EngineEvent::TaskUpdated(t) = ev {
            if t.id == created.id && matches!(t.status, TaskStatus::Completed | TaskStatus::Failed)
            {
                finished = Some(t);
                break;
            }
        }
    }

    let done = finished.expect("ytdlp task finished");
    assert_eq!(
        done.status,
        TaskStatus::Completed,
        "yt-dlp 下载应成功完成，错误: {:?}",
        done.error_message
    );
    let content = std::fs::read_to_string(done.target_path()).expect("read output mp4");
    assert!(content.contains("NEOJET_MOCK_VIDEO_PAYLOAD_CONTENT"));

    let _ = engine.send(UiCommand::Shutdown);
}
