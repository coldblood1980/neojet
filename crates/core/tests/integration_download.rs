use neojet_core::{
    ChecksumAlgo, CreateTaskReq, CustomProxyScheme, DownloadManager, EngineEvent, ManagerConfig,
    ProxyMode, ProxySettings, Storage, TaskStatus, TaskUpdateStatus, UiCommand,
};
use sha2::{Digest, Sha256};
use std::net::SocketAddr;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tempfile::TempDir;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

/// 启动一个本地支持 HTTP Range 的测试服务器。
/// 当 `slow_first_range` 为 true 时，对起始字节为 0 且长度超过 1MB 的连接故意加延迟，
/// 以稳定触发空闲下载线程对该慢分片的“动态对半窃取 (Work-Stealing)”。
async fn spawn_mock_range_server(payload: Arc<Vec<u8>>, slow_first_range: bool) -> SocketAddr {
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind mock server");
    let addr = listener.local_addr().expect("local addr");

    tokio::spawn(async move {
        while let Ok((mut socket, _)) = listener.accept().await {
            let data = Arc::clone(&payload);
            tokio::spawn(async move {
                let mut buf = vec![0u8; 4096];
                let Ok(n) = socket.read(&mut buf).await else {
                    return;
                };
                if n == 0 {
                    return;
                }
                let req_text = String::from_utf8_lossy(&buf[..n]);
                let total = data.len();

                let mut range_bounds: Option<(usize, usize)> = None;
                for line in req_text.lines() {
                    if let Some(rest) = line
                        .strip_prefix("Range: bytes=")
                        .or_else(|| line.strip_prefix("range: bytes="))
                    {
                        if let Some((s, e)) = rest.trim().split_once('-') {
                            let start = s.parse::<usize>().unwrap_or(0);
                            let end = if e.is_empty() {
                                total.saturating_sub(1)
                            } else {
                                e.parse::<usize>()
                                    .unwrap_or(total.saturating_sub(1))
                                    .min(total.saturating_sub(1))
                            };
                            if start <= end && start < total {
                                range_bounds = Some((start, end));
                            }
                        }
                    }
                }

                if let Some((start, end)) = range_bounds {
                    let slice = &data[start..=end];
                    let header = format!(
                        "HTTP/1.1 206 Partial Content\r\n\
                         Accept-Ranges: bytes\r\n\
                         ETag: \"neojet-test-v1\"\r\n\
                         Last-Modified: Wed, 21 Oct 2015 07:28:00 GMT\r\n\
                         Content-Disposition: attachment; filename=\"classic_setup.exe\"\r\n\
                         Content-Range: bytes {start}-{end}/{total}\r\n\
                         Content-Length: {}\r\n\
                         Connection: close\r\n\r\n",
                        slice.len()
                    );
                    if socket.write_all(header.as_bytes()).await.is_err() {
                        return;
                    }

                    let is_slow_victim = slow_first_range && start == 0 && slice.len() > 64 * 1024;
                    for chunk in slice.chunks(64 * 1024) {
                        if is_slow_victim {
                            tokio::time::sleep(Duration::from_millis(25)).await;
                        }
                        if socket.write_all(chunk).await.is_err() {
                            return;
                        }
                    }
                } else {
                    let header = format!(
                        "HTTP/1.1 200 OK\r\n\
                         Accept-Ranges: bytes\r\n\
                         ETag: \"neojet-test-v1\"\r\n\
                         Last-Modified: Wed, 21 Oct 2015 07:28:00 GMT\r\n\
                         Content-Length: {total}\r\n\
                         Connection: close\r\n\r\n"
                    );
                    let _ = socket.write_all(header.as_bytes()).await;
                    let _ = socket.write_all(&data).await;
                }
            });
        }
    });

    addr
}

fn generate_test_payload(size: usize) -> (Arc<Vec<u8>>, String) {
    let mut data = Vec::with_capacity(size);
    for i in 0..size {
        data.push(((i * 31 + 17) % 251) as u8);
    }
    let mut hasher = Sha256::new();
    hasher.update(&data);
    let sha256_hex = hex::encode(hasher.finalize());
    (Arc::new(data), sha256_hex)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_multithread_download_with_work_stealing_and_sha256() {
    // 8 MB 测试负载：4 线程初始每片 2 MB (>= 2 * MIN_SPLIT_SIZE 1 MB)，第 1 分片慢速必然触发空闲线程动态对半窃取
    let (payload, sha256_hex) = generate_test_payload(8 * 1024 * 1024);
    let addr = spawn_mock_range_server(Arc::clone(&payload), true).await;

    let temp_dir = TempDir::new().expect("temp dir");
    let db_path = temp_dir.path().join("test.db");
    let save_dir = temp_dir.path().join("downloads");

    let storage = Storage::open(&db_path).expect("open storage");
    let (engine, mut events) = DownloadManager::spawn(
        storage,
        ManagerConfig {
            max_concurrent_tasks: 2,
            global_speed_limit_bps: None,
            default_save_dir: Some(save_dir.clone()),
            ..Default::default()
        },
    )
    .expect("spawn manager");

    let mut req = CreateTaskReq::new(format!("http://{addr}/download/bin"));
    req.save_dir = Some(save_dir);
    req.max_threads = Some(4);
    req.expected_checksum = Some((ChecksumAlgo::Sha256, sha256_hex));

    let created = engine.create_task(req).await.expect("create task");
    let mut stole_work = false;
    let mut final_task = None;

    while let Some(ev) = events.recv().await {
        match ev {
            EngineEvent::WorkerLog { message, .. } => {
                if message.contains("动态窃取分片") {
                    stole_work = true;
                }
            }
            EngineEvent::TaskUpdated(t) if t.id == created.id => {
                if t.status == TaskStatus::Completed || t.status == TaskStatus::Failed {
                    final_task = Some(t);
                    break;
                }
            }
            _ => {}
        }
    }

    let completed = final_task.expect("task finished");
    assert_eq!(
        completed.status,
        TaskStatus::Completed,
        "任务应成功完成，错误信息: {:?}",
        completed.error_message
    );
    // 验证 Content-Disposition 自动重命名与软件分类匹配
    assert_eq!(completed.file_name, "classic_setup.exe");
    assert_eq!(completed.category_id, "software");
    assert!(stole_work, "慢速分片应当触发空闲线程的动态对半窃取");
    assert!(completed.elapsed_ms > 0, "完成任务应记录活跃传输耗时");
    assert!(
        completed.average_speed_bps().is_some_and(|bps| bps > 0),
        "完成任务应可计算正的平均速度"
    );

    let saved_bytes = std::fs::read(completed.target_path()).expect("read target file");
    assert_eq!(saved_bytes, *payload);

    let _ = engine.send(UiCommand::Shutdown);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_pause_persist_and_resume_across_restart() {
    let (payload, sha256_hex) = generate_test_payload(2_621_440); // 2.5 MB
    let addr = spawn_mock_range_server(Arc::clone(&payload), true).await;

    let temp_dir = TempDir::new().expect("temp dir");
    let db_path = temp_dir.path().join("resume.db");
    let save_dir = temp_dir.path().join("downloads");

    let task_id = {
        let storage = Storage::open(&db_path).expect("open storage 1");
        let (engine, mut events) = DownloadManager::spawn(
            storage,
            ManagerConfig {
                max_concurrent_tasks: 1,
                global_speed_limit_bps: Some(1_200_000), // 限速约 1.2 MB/s 以便在下载中途精确暂停
                default_save_dir: Some(save_dir.clone()),
                ..Default::default()
            },
        )
        .expect("spawn manager 1");

        let mut req = CreateTaskReq::new(format!("http://{addr}/archive.bin"));
        req.save_dir = Some(save_dir.clone());
        req.max_threads = Some(2);
        req.expected_checksum = Some((ChecksumAlgo::Sha256, sha256_hex));

        let task = engine.create_task(req).await.expect("create task");
        let mut paused_requested = false;

        while let Some(ev) = events.recv().await {
            match ev {
                EngineEvent::TickSnapshot { tasks, .. } if !paused_requested => {
                    if let Some(snap) = tasks.iter().find(|s| s.task_id == task.id) {
                        if snap.downloaded_size >= 512 * 1024 {
                            paused_requested = true;
                            engine.send(UiCommand::PauseTask(task.id)).unwrap();
                        }
                    }
                }
                EngineEvent::TaskUpdated(t)
                    if t.id == task.id && t.status == TaskStatus::Paused =>
                {
                    assert!(t.downloaded_size >= 512 * 1024);
                    break;
                }
                _ => {}
            }
        }

        let _ = engine.send(UiCommand::Shutdown);
        task.id
    };

    // 模拟重启客户端：重新打开同一个 SQLite 数据库并恢复下载
    let storage2 = Storage::open(&db_path).expect("open storage 2");
    let saved_segs = storage2.load_segments(task_id).expect("load segments");
    assert!(!saved_segs.is_empty(), "SQLite 应已持久化分片断点记录");
    let paused_task = storage2
        .get_task(task_id)
        .expect("get task")
        .expect("task exists");
    assert!(paused_task.elapsed_ms > 0, "暂停入库时应已保存前段传输耗时");

    let (engine2, mut events2) = DownloadManager::spawn(storage2, ManagerConfig::default())
        .expect("spawn manager 2");
    engine2.send(UiCommand::ResumeTask(task_id)).unwrap();

    let mut resumed_done = None;
    while let Some(ev) = events2.recv().await {
        if let EngineEvent::TaskUpdated(t) = ev {
            if t.id == task_id
                && (t.status == TaskStatus::Completed || t.status == TaskStatus::Failed)
            {
                resumed_done = Some(t);
                break;
            }
        }
    }

    let final_task = resumed_done.expect("resumed task finished");
    assert_eq!(
        final_task.status,
        TaskStatus::Completed,
        "断点续传应通过 SHA256 校验完成，错误: {:?}",
        final_task.error_message
    );
    assert!(final_task.elapsed_ms >= paused_task.elapsed_ms);
    assert!(final_task.average_speed_bps().is_some_and(|bps| bps > 0));
    let final_bytes = std::fs::read(final_task.target_path()).expect("read resumed file");
    assert_eq!(final_bytes, *payload);

    let _ = engine2.send(UiCommand::Shutdown);
}

/// 启动本地模拟 HTTP 正向代理服务器，统计命中次数并将绝对 URL 请求转发至源站
async fn spawn_mock_http_proxy() -> (SocketAddr, Arc<AtomicUsize>) {
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind mock proxy");
    let addr = listener.local_addr().expect("proxy addr");
    let hits = Arc::new(AtomicUsize::new(0));
    let hits_srv = Arc::clone(&hits);

    tokio::spawn(async move {
        while let Ok((mut client_sock, _)) = listener.accept().await {
            let hits_c = Arc::clone(&hits_srv);
            tokio::spawn(async move {
                let mut buf = vec![0u8; 8192];
                let Ok(n) = client_sock.read(&mut buf).await else {
                    return;
                };
                if n == 0 {
                    return;
                }
                let req_text = String::from_utf8_lossy(&buf[..n]);
                let mut lines = req_text.lines();
                let Some(first_line) = lines.next() else {
                    return;
                };
                let mut parts = first_line.split_whitespace();
                let (Some(method), Some(abs_url), Some(version)) =
                    (parts.next(), parts.next(), parts.next())
                else {
                    return;
                };
                let Ok(parsed) = url::Url::parse(abs_url) else {
                    return;
                };
                let (Some(host), Some(port)) = (parsed.host_str(), parsed.port_or_known_default())
                else {
                    return;
                };

                hits_c.fetch_add(1, Ordering::SeqCst);

                let Ok(mut upstream) = TcpStream::connect((host, port)).await else {
                    let _ = client_sock
                        .write_all(b"HTTP/1.1 502 Bad Gateway\r\nContent-Length: 0\r\n\r\n")
                        .await;
                    return;
                };

                let path_q = match parsed.query() {
                    Some(q) => format!("{}?{q}", parsed.path()),
                    None => parsed.path().to_string(),
                };
                let mut forward = format!("{method} {path_q} {version}\r\n");
                for line in lines {
                    if line.is_empty() {
                        break;
                    }
                    if line.to_ascii_lowercase().starts_with("proxy-connection:") {
                        continue;
                    }
                    forward.push_str(line);
                    forward.push_str("\r\n");
                }
                forward.push_str("\r\n");

                if upstream.write_all(forward.as_bytes()).await.is_err() {
                    return;
                }
                let _ = tokio::io::copy(&mut upstream, &mut client_sock).await;
            });
        }
    });

    (addr, hits)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_custom_http_proxy_and_runtime_switch_to_no_proxy() {
    let (payload, sha256_hex) = generate_test_payload(1024 * 1024); // 1 MB
    let origin_addr = spawn_mock_range_server(Arc::clone(&payload), false).await;
    let (proxy_addr, proxy_hits) = spawn_mock_http_proxy().await;

    let temp_dir = TempDir::new().expect("temp dir");
    let db_path = temp_dir.path().join("proxy.db");
    let save_dir = temp_dir.path().join("downloads");
    let storage = Storage::open(&db_path).expect("open storage");

    let custom_proxy = ProxySettings {
        mode: ProxyMode::Custom,
        scheme: CustomProxyScheme::Http,
        host: "127.0.0.1".into(),
        port: proxy_addr.port(),
        username: String::new(),
        password: String::new(),
        bypass_list: String::new(),
    };

    let (engine, mut events) = DownloadManager::spawn(
        storage,
        ManagerConfig {
            max_concurrent_tasks: 2,
            default_save_dir: Some(save_dir.clone()),
            proxy: custom_proxy,
            ..Default::default()
        },
    )
    .expect("spawn manager with custom proxy");

    // 任务 1：自定义 HTTP 代理模式，应经过本地模拟代理服务器
    let mut req1 = CreateTaskReq::new(format!("http://{origin_addr}/proxied_1.bin"));
    req1.save_dir = Some(save_dir.clone());
    req1.max_threads = Some(2);
    req1.expected_checksum = Some((ChecksumAlgo::Sha256, sha256_hex.clone()));

    let task1 = engine.create_task(req1).await.expect("create task 1");
    while let Some(ev) = events.recv().await {
        if let EngineEvent::TaskUpdated(t) = ev {
            if t.id == task1.id && matches!(t.status, TaskStatus::Completed | TaskStatus::Failed) {
                assert_eq!(t.status, TaskStatus::Completed, "err: {:?}", t.error_message);
                assert_eq!(std::fs::read(t.target_path()).expect("read task 1"), *payload);
                break;
            }
        }
    }
    assert!(
        proxy_hits.load(Ordering::SeqCst) > 0,
        "自定义代理模式下应经过本地 HTTP 代理服务器"
    );

    // 热切换为「不使用代理」模式，无需重启
    engine
        .send(UiCommand::UpdateProxySettings(ProxySettings::no_proxy()))
        .expect("send UpdateProxySettings");
    tokio::time::sleep(Duration::from_millis(80)).await;
    proxy_hits.store(0, Ordering::SeqCst);

    // 任务 2：直连模式，不应再命中代理服务器
    let mut req2 = CreateTaskReq::new(format!("http://{origin_addr}/direct_2.bin"));
    req2.save_dir = Some(save_dir);
    req2.max_threads = Some(2);
    req2.expected_checksum = Some((ChecksumAlgo::Sha256, sha256_hex));

    let task2 = engine.create_task(req2).await.expect("create task 2");
    while let Some(ev) = events.recv().await {
        if let EngineEvent::TaskUpdated(t) = ev {
            if t.id == task2.id && matches!(t.status, TaskStatus::Completed | TaskStatus::Failed) {
                assert_eq!(t.status, TaskStatus::Completed, "err: {:?}", t.error_message);
                assert_eq!(std::fs::read(t.target_path()).expect("read task 2"), *payload);
                break;
            }
        }
    }
    assert_eq!(
        proxy_hits.load(Ordering::SeqCst),
        0,
        "热切换为不使用代理后不应再经过代理服务器"
    );

    let _ = engine.send(UiCommand::Shutdown);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_use_server_time_applies_and_toggles_cleanly() {
    let (payload, sha256_hex) = generate_test_payload(128 * 1024);
    let addr = spawn_mock_range_server(Arc::clone(&payload), false).await;

    let temp_dir = TempDir::new().expect("temp dir");
    let save_dir = temp_dir.path().join("downloads");
    let storage = Storage::open(temp_dir.path().join("srvtime.db")).expect("open storage");

    let (engine, mut events) = DownloadManager::spawn(
        storage,
        ManagerConfig {
            max_concurrent_tasks: 2,
            default_save_dir: Some(save_dir.clone()),
            use_server_time: true,
            ..Default::default()
        },
    )
    .expect("spawn manager");

    // 1. 开启服务器时间时，本地文件创建与修改时间应同步为 2015-10-21T07:28:00Z
    let expected_time = std::time::UNIX_EPOCH + Duration::from_secs(1_445_412_480);
    let mut req1 = CreateTaskReq::new(format!("http://{addr}/srvtime_on.bin"));
    req1.file_name = Some("srvtime_on.bin".into());
    req1.save_dir = Some(save_dir.clone());
    req1.max_threads = Some(1);
    req1.expected_checksum = Some((ChecksumAlgo::Sha256, sha256_hex.clone()));

    let task1 = engine.create_task(req1).await.expect("create task 1");
    let mut done1 = None;
    while let Some(ev) = events.recv().await {
        if let EngineEvent::TaskUpdated(t) = ev {
            if t.id == task1.id && matches!(t.status, TaskStatus::Completed | TaskStatus::Failed) {
                done1 = Some(t);
                break;
            }
        }
    }
    let done1 = done1.expect("task 1 finished");
    assert_eq!(done1.status, TaskStatus::Completed, "err: {:?}", done1.error_message);
    assert_eq!(
        done1.last_modified.as_deref(),
        Some("Wed, 21 Oct 2015 07:28:00 GMT")
    );

    let meta1 = std::fs::metadata(done1.target_path()).expect("meta 1");
    let mod1 = meta1.modified().expect("modified 1");
    let mod_diff = mod1
        .duration_since(expected_time)
        .or_else(|_| expected_time.duration_since(mod1))
        .expect("mod diff");
    assert!(mod_diff <= Duration::from_secs(2), "mod_diff={mod_diff:?}");

    #[cfg(windows)]
    {
        let crt1 = meta1.created().expect("created 1");
        let crt_diff = crt1
            .duration_since(expected_time)
            .or_else(|_| expected_time.duration_since(crt1))
            .expect("crt diff");
        assert!(crt_diff <= Duration::from_secs(2), "crt_diff={crt_diff:?}");
    }

    // 2. 热关闭开关后，新下载文件应使用当前本地时间
    engine
        .send(UiCommand::UpdateUseServerTime(false))
        .expect("disable use_server_time");
    tokio::time::sleep(Duration::from_millis(50)).await;

    let mut req2 = CreateTaskReq::new(format!("http://{addr}/srvtime_off.bin"));
    req2.file_name = Some("srvtime_off.bin".into());
    req2.save_dir = Some(save_dir);
    req2.max_threads = Some(1);
    req2.expected_checksum = Some((ChecksumAlgo::Sha256, sha256_hex));

    let task2 = engine.create_task(req2).await.expect("create task 2");
    let mut done2 = None;
    while let Some(ev) = events.recv().await {
        if let EngineEvent::TaskUpdated(t) = ev {
            if t.id == task2.id && matches!(t.status, TaskStatus::Completed | TaskStatus::Failed) {
                done2 = Some(t);
                break;
            }
        }
    }
    let done2 = done2.expect("task 2 finished");
    assert_eq!(done2.status, TaskStatus::Completed, "err: {:?}", done2.error_message);

    let meta2 = std::fs::metadata(done2.target_path()).expect("meta 2");
    let threshold = std::time::UNIX_EPOCH + Duration::from_secs(1_700_000_000);
    assert!(
        meta2.modified().expect("modified 2") > threshold,
        "关闭服务器时间后修改时间应为当前时间"
    );
    #[cfg(windows)]
    assert!(
        meta2.created().expect("created 2") > threshold,
        "关闭服务器时间后创建时间应为当前时间"
    );

    let _ = engine.send(UiCommand::Shutdown);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_completed_task_rename_check_update_and_redownload() {
    let v1_data: Arc<Vec<u8>> = Arc::new((0..(128 * 1024)).map(|i| (i % 251) as u8).collect());
    let v2_data: Arc<Vec<u8>> = Arc::new((0..(192 * 1024)).map(|i| ((i * 7 + 3) % 251) as u8).collect());
    let use_v2 = Arc::new(std::sync::atomic::AtomicBool::new(false));

    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind versioned server");
    let addr = listener.local_addr().expect("local addr");

    let v1_srv = Arc::clone(&v1_data);
    let v2_srv = Arc::clone(&v2_data);
    let flag_srv = Arc::clone(&use_v2);
    tokio::spawn(async move {
        while let Ok((mut socket, _)) = listener.accept().await {
            let v1 = Arc::clone(&v1_srv);
            let v2 = Arc::clone(&v2_srv);
            let flag = Arc::clone(&flag_srv);
            tokio::spawn(async move {
                let mut buf = vec![0u8; 4096];
                let Ok(n) = socket.read(&mut buf).await else {
                    return;
                };
                if n == 0 {
                    return;
                }
                let is_v2 = flag.load(Ordering::SeqCst);
                let data = if is_v2 { &v2 } else { &v1 };
                let etag = if is_v2 { "\"ver-2\"" } else { "\"ver-1\"" };
                let lm = if is_v2 {
                    "Thu, 22 Oct 2015 08:30:00 GMT"
                } else {
                    "Wed, 21 Oct 2015 07:28:00 GMT"
                };
                let req_text = String::from_utf8_lossy(&buf[..n]);
                let is_head = req_text.starts_with("HEAD ");
                let total = data.len();

                let mut range_bounds: Option<(usize, usize)> = None;
                for line in req_text.lines() {
                    if let Some(rest) = line
                        .strip_prefix("Range: bytes=")
                        .or_else(|| line.strip_prefix("range: bytes="))
                    {
                        if let Some((s, e)) = rest.trim().split_once('-') {
                            let start = s.parse::<usize>().unwrap_or(0);
                            let end = if e.is_empty() {
                                total.saturating_sub(1)
                            } else {
                                e.parse::<usize>()
                                    .unwrap_or(total.saturating_sub(1))
                                    .min(total.saturating_sub(1))
                            };
                            if start <= end && start < total {
                                range_bounds = Some((start, end));
                            }
                        }
                    }
                }

                if let Some((start, end)) = range_bounds {
                    let slice = &data[start..=end];
                    let header = format!(
                        "HTTP/1.1 206 Partial Content\r\n\
                         Accept-Ranges: bytes\r\n\
                         ETag: {etag}\r\n\
                         Last-Modified: {lm}\r\n\
                         Content-Disposition: attachment; filename=\"orig_setup.exe\"\r\n\
                         Content-Range: bytes {start}-{end}/{total}\r\n\
                         Content-Length: {}\r\n\
                         Connection: close\r\n\r\n",
                        slice.len()
                    );
                    let _ = socket.write_all(header.as_bytes()).await;
                    if !is_head {
                        let _ = socket.write_all(slice).await;
                    }
                } else {
                    let header = format!(
                        "HTTP/1.1 200 OK\r\n\
                         Accept-Ranges: bytes\r\n\
                         ETag: {etag}\r\n\
                         Last-Modified: {lm}\r\n\
                         Content-Disposition: attachment; filename=\"orig_setup.exe\"\r\n\
                         Content-Length: {total}\r\n\
                         Connection: close\r\n\r\n"
                    );
                    let _ = socket.write_all(header.as_bytes()).await;
                    if !is_head {
                        let _ = socket.write_all(data).await;
                    }
                }
            });
        }
    });

    let temp_dir = TempDir::new().expect("temp dir");
    let db_path = temp_dir.path().join("ctx_menu.db");
    let save_dir = temp_dir.path().join("downloads");
    let storage = Storage::open(&db_path).expect("open storage");

    let (engine, mut events) = DownloadManager::spawn(
        storage,
        ManagerConfig {
            max_concurrent_tasks: 2,
            default_save_dir: Some(save_dir.clone()),
            ..Default::default()
        },
    )
    .expect("spawn manager");

    let mut req = CreateTaskReq::new(format!("http://{addr}/setup"));
    req.save_dir = Some(save_dir.clone());
    req.max_threads = Some(2);
    let task = engine.create_task(req).await.expect("create task");

    let mut completed = None;
    while let Some(ev) = events.recv().await {
        if let EngineEvent::TaskUpdated(t) = ev {
            if t.id == task.id && matches!(t.status, TaskStatus::Completed | TaskStatus::Failed) {
                completed = Some(t);
                break;
            }
        }
    }
    let completed = completed.expect("initial download completed");
    assert_eq!(completed.status, TaskStatus::Completed);
    assert_eq!(completed.file_name, "orig_setup.exe");

    // 1. 服务端未变更时检查更新应为 UpToDate
    let chk1 = engine.check_task_update(task.id).await.expect("check update 1");
    assert_eq!(chk1.status, TaskUpdateStatus::UpToDate);

    // 2. 重命名校验：非法字符、同名冲突与成功重命名
    assert!(engine.rename_task(task.id, "bad/name.exe".into()).await.is_err());
    std::fs::write(save_dir.join("conflict.exe"), b"existing").expect("write conflict file");
    assert!(engine.rename_task(task.id, "conflict.exe".into()).await.is_err());

    let renamed = engine
        .rename_task(task.id, "renamed_installer.exe".into())
        .await
        .expect("rename task");
    assert_eq!(renamed.file_name, "renamed_installer.exe");
    assert!(!save_dir.join("orig_setup.exe").exists());
    assert_eq!(
        std::fs::read(save_dir.join("renamed_installer.exe")).expect("read renamed"),
        *v1_data
    );

    // 3. 切换服务端到 v2 后，检查更新应检测到 Updated
    use_v2.store(true, Ordering::SeqCst);
    let chk2 = engine.check_task_update(task.id).await.expect("check update 2");
    assert_eq!(chk2.status, TaskUpdateStatus::Updated);
    assert_eq!(chk2.remote_etag.as_deref(), Some("\"ver-2\""));
    assert_eq!(chk2.remote_size, Some(v2_data.len() as u64));

    // 4. 重新下载应保留重命名后的文件名，并拉取 v2 内容
    // 先等待状态重新进入 Queued/Probing/Downloading（跳过此前 rename 产生的 Completed 事件）
    engine
        .send(UiCommand::RedownloadTask(task.id))
        .expect("send redownload");

    let mut restarted = false;
    let mut redownloaded = None;
    while let Some(ev) = events.recv().await {
        if let EngineEvent::TaskUpdated(t) = ev {
            if t.id != task.id {
                continue;
            }
            if matches!(
                t.status,
                TaskStatus::Queued | TaskStatus::Probing | TaskStatus::Downloading
            ) {
                restarted = true;
            } else if restarted && matches!(t.status, TaskStatus::Completed | TaskStatus::Failed) {
                redownloaded = Some(t);
                break;
            }
        }
    }
    let redownloaded = redownloaded.expect("redownload completed");
    assert_eq!(redownloaded.status, TaskStatus::Completed);
    assert_eq!(redownloaded.file_name, "renamed_installer.exe");
    assert_eq!(redownloaded.etag.as_deref(), Some("\"ver-2\""));
    assert_eq!(
        std::fs::read(save_dir.join("renamed_installer.exe")).expect("read v2"),
        *v2_data
    );

    let _ = engine.send(UiCommand::Shutdown);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_delete_record_only_vs_permanent_delete_with_disk_files() {
    let (payload, _) = generate_test_payload(2 * 1024 * 1024);
    let fast_addr = spawn_mock_range_server(Arc::clone(&payload), false).await;
    let slow_addr = spawn_mock_range_server(Arc::clone(&payload), true).await;

    let temp_dir = TempDir::new().expect("temp dir");
    let db_path = temp_dir.path().join("delete_modes.db");
    let save_dir = temp_dir.path().join("downloads");
    let storage = Storage::open(&db_path).expect("open storage");

    let (engine, mut events) = DownloadManager::spawn(
        storage.clone(),
        ManagerConfig {
            max_concurrent_tasks: 2,
            default_save_dir: Some(save_dir.clone()),
            ..Default::default()
        },
    )
    .expect("spawn manager");

    // 场景 1：已完成任务执行「删除」(delete_file: false) —— 仅删记录，保留磁盘文件
    let mut req1 = CreateTaskReq::new(format!("http://{fast_addr}/keep_completed.bin"));
    req1.file_name = Some("keep_completed.bin".into());
    req1.save_dir = Some(save_dir.clone());
    req1.max_threads = Some(2);
    let t1 = engine.create_task(req1).await.expect("create t1");
    let mut t1_done = None;
    while let Some(ev) = events.recv().await {
        if let EngineEvent::TaskUpdated(t) = ev {
            if t.id == t1.id && t.status == TaskStatus::Completed {
                t1_done = Some(t);
                break;
            }
        }
    }
    let t1_done = t1_done.expect("t1 completed");
    let t1_path = t1_done.target_path();
    assert!(t1_path.exists());

    engine
        .send(UiCommand::CancelTask {
            id: t1.id,
            delete_file: false,
        })
        .expect("delete t1 record");
    while let Some(ev) = events.recv().await {
        if matches!(ev, EngineEvent::TaskRemoved(id) if id == t1.id) {
            break;
        }
    }
    assert!(
        engine
            .list_tasks()
            .await
            .expect("list")
            .iter()
            .all(|t| t.id != t1.id),
        "任务记录应已删除"
    );
    assert_eq!(
        std::fs::read(&t1_path).expect("t1 disk file should remain"),
        *payload,
        "删除功能不应删除已完成磁盘文件"
    );

    // 场景 2：未完成暂停任务执行「删除」(delete_file: false) —— 删除记录与分片表，保留 .fg! 临时文件
    let mut req2 = CreateTaskReq::new(format!("http://{slow_addr}/keep_paused.bin"));
    req2.file_name = Some("keep_paused.bin".into());
    req2.save_dir = Some(save_dir.clone());
    req2.max_threads = Some(1);
    let t2 = engine.create_task(req2).await.expect("create t2");
    while let Some(ev) = events.recv().await {
        if let EngineEvent::TaskUpdated(t) = ev {
            if t.id == t2.id && t.status == TaskStatus::Downloading {
                break;
            }
        }
    }
    engine.send(UiCommand::PauseTask(t2.id)).expect("pause t2");
    let mut t2_paused = None;
    while let Some(ev) = events.recv().await {
        if let EngineEvent::TaskUpdated(t) = ev {
            if t.id == t2.id && t.status == TaskStatus::Paused {
                t2_paused = Some(t);
                break;
            }
        }
    }
    let t2_temp = t2_paused.expect("t2 paused").temp_path();
    assert!(t2_temp.exists(), "暂停后 .fg! 文件应存在");

    engine
        .send(UiCommand::CancelTask {
            id: t2.id,
            delete_file: false,
        })
        .expect("delete t2 record");
    while let Some(ev) = events.recv().await {
        if matches!(ev, EngineEvent::TaskRemoved(id) if id == t2.id) {
            break;
        }
    }
    assert!(storage.load_segments(t2.id).expect("load segs").is_empty());
    assert!(t2_temp.exists(), "删除未完成任务记录后不应删除 .fg! 磁盘文件");

    // 场景 3：已完成任务执行「彻底删除」(delete_file: true) —— 同时删除记录与磁盘文件
    let mut req3 = CreateTaskReq::new(format!("http://{fast_addr}/purge_completed.bin"));
    req3.file_name = Some("purge_completed.bin".into());
    req3.save_dir = Some(save_dir.clone());
    req3.max_threads = Some(2);
    let t3 = engine.create_task(req3).await.expect("create t3");
    let mut t3_done = None;
    while let Some(ev) = events.recv().await {
        if let EngineEvent::TaskUpdated(t) = ev {
            if t.id == t3.id && t.status == TaskStatus::Completed {
                t3_done = Some(t);
                break;
            }
        }
    }
    let t3_path = t3_done.expect("t3 completed").target_path();
    assert!(t3_path.exists());

    engine
        .send(UiCommand::CancelTask {
            id: t3.id,
            delete_file: true,
        })
        .expect("purge t3");
    while let Some(ev) = events.recv().await {
        if matches!(ev, EngineEvent::TaskRemoved(id) if id == t3.id) {
            break;
        }
    }
    assert!(!t3_path.exists(), "彻底删除应删除已完成磁盘文件");

    // 场景 4：下载中的未完成任务执行「彻底删除」(delete_file: true) —— 取消传输并删除记录与 .fg! 文件
    let mut req4 = CreateTaskReq::new(format!("http://{slow_addr}/purge_active.bin"));
    req4.file_name = Some("purge_active.bin".into());
    req4.save_dir = Some(save_dir.clone());
    req4.max_threads = Some(1);
    let t4 = engine.create_task(req4).await.expect("create t4");
    let mut t4_dl = None;
    while let Some(ev) = events.recv().await {
        if let EngineEvent::TaskUpdated(t) = ev {
            if t.id == t4.id && t.status == TaskStatus::Downloading {
                t4_dl = Some(t);
                break;
            }
        }
    }
    let t4_temp = t4_dl.expect("t4 downloading").temp_path();
    assert!(t4_temp.exists(), "下载中 .fg! 文件应存在");

    engine
        .send(UiCommand::CancelTask {
            id: t4.id,
            delete_file: true,
        })
        .expect("purge active t4");
    while let Some(ev) = events.recv().await {
        if matches!(ev, EngineEvent::TaskRemoved(id) if id == t4.id) {
            break;
        }
    }
    // 给 Windows 短暂句柄释放重试窗口最多 500ms
    let deadline = tokio::time::Instant::now() + Duration::from_millis(500);
    while t4_temp.exists() && tokio::time::Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    assert!(!t4_temp.exists(), "彻底删除进行中任务应删除 .fg! 磁盘文件");

    let _ = engine.send(UiCommand::Shutdown);
}
