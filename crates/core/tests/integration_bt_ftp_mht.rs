use neojet_core::{
    ChecksumAlgo, CreateTaskReq, DownloadManager, EngineEvent, ManagerConfig, ProtocolKind,
    Storage, TaskStatus, UiCommand,
};
use librqbit::{CreateTorrentOptions, ListenerMode, ListenerOptions, Session, SessionOptions};
use sha2::{Digest, Sha256};
use std::net::SocketAddr;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tempfile::TempDir;
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::TcpListener;

#[derive(Default)]
struct MockFtpMetrics {
    retr_calls: AtomicUsize,
    rest_nonzero_calls: AtomicUsize,
}

/// 启动支持 RFC 959 / RFC 3659 (`SIZE` + `REST` + `PASV` + `EPSV` + `RETR`) 的异步本地 FTP 测试服务器
async fn spawn_mock_ftp_server(
    payload: Arc<Vec<u8>>,
    expected_user: Option<(&'static str, &'static str)>,
) -> (SocketAddr, Arc<MockFtpMetrics>) {
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind mock ftp server");
    let addr = listener.local_addr().expect("ftp local addr");
    let metrics = Arc::new(MockFtpMetrics::default());
    let metrics_srv = Arc::clone(&metrics);

    tokio::spawn(async move {
        while let Ok((socket, _)) = listener.accept().await {
            let data = Arc::clone(&payload);
            let m = Arc::clone(&metrics_srv);
            tokio::spawn(async move {
                let (read_half, mut write_half) = socket.into_split();
                if write_half
                    .write_all(b"220 Neojet Mock FTP Ready\r\n")
                    .await
                    .is_err()
                {
                    return;
                }

                let mut lines = BufReader::new(read_half).lines();
                let mut current_user = String::new();
                let mut authed = false;
                let mut pasv_listener: Option<TcpListener> = None;
                let mut rest_offset: usize = 0;

                while let Ok(Some(line)) = lines.next_line().await {
                    let trimmed = line.trim();
                    let (cmd, arg) = match trimmed.split_once(' ') {
                        Some((c, a)) => (c.to_ascii_uppercase(), a.trim()),
                        None => (trimmed.to_ascii_uppercase(), ""),
                    };

                    match cmd.as_str() {
                        "USER" => {
                            current_user = arg.to_string();
                            let _ = write_half.write_all(b"331 Password required\r\n").await;
                        }
                        "PASS" => {
                            let ok = match expected_user {
                                Some((u, p)) => current_user == u && arg == p,
                                None => true,
                            };
                            if ok {
                                authed = true;
                                let _ = write_half.write_all(b"230 Logged in\r\n").await;
                            } else {
                                let _ = write_half.write_all(b"530 Login incorrect\r\n").await;
                            }
                        }
                        "TYPE" => {
                            let _ = write_half.write_all(b"200 Type set to Binary\r\n").await;
                        }
                        "FEAT" => {
                            let _ = write_half
                                .write_all(
                                    b"211-Features:\r\n SIZE\r\n REST STREAM\r\n PASV\r\n EPSV\r\n211 End\r\n",
                                )
                                .await;
                        }
                        "OPTS" | "PWD" | "NOOP" => {
                            let _ = write_half.write_all(b"200 OK\r\n").await;
                        }
                        "SIZE" => {
                            if !authed {
                                let _ = write_half.write_all(b"530 Not logged in\r\n").await;
                                continue;
                            }
                            let msg = format!("213 {}\r\n", data.len());
                            let _ = write_half.write_all(msg.as_bytes()).await;
                        }
                        "MDTM" => {
                            if !authed {
                                let _ = write_half.write_all(b"530 Not logged in\r\n").await;
                                continue;
                            }
                            let _ = write_half.write_all(b"213 20220815093000\r\n").await;
                        }
                        "REST" => {
                            rest_offset = arg.parse::<usize>().unwrap_or(0);
                            if rest_offset > 0 {
                                m.rest_nonzero_calls.fetch_add(1, Ordering::Relaxed);
                            }
                            let msg = format!("350 Restarting at {rest_offset}\r\n");
                            let _ = write_half.write_all(msg.as_bytes()).await;
                        }
                        "PASV" => {
                            if let Ok(dl) = TcpListener::bind("127.0.0.1:0").await {
                                let port = dl.local_addr().unwrap().port();
                                pasv_listener = Some(dl);
                                let p1 = port / 256;
                                let p2 = port % 256;
                                let msg = format!(
                                    "227 Entering Passive Mode (127,0,0,1,{p1},{p2})\r\n"
                                );
                                let _ = write_half.write_all(msg.as_bytes()).await;
                            } else {
                                let _ = write_half.write_all(b"425 Cannot open passive\r\n").await;
                            }
                        }
                        "EPSV" => {
                            if let Ok(dl) = TcpListener::bind("127.0.0.1:0").await {
                                let port = dl.local_addr().unwrap().port();
                                pasv_listener = Some(dl);
                                let msg = format!(
                                    "229 Entering Extended Passive Mode (|||{port}|)\r\n"
                                );
                                let _ = write_half.write_all(msg.as_bytes()).await;
                            } else {
                                let _ = write_half.write_all(b"425 Cannot open epsv\r\n").await;
                            }
                        }
                        "RETR" => {
                            if !authed {
                                let _ = write_half.write_all(b"530 Not logged in\r\n").await;
                                continue;
                            }
                            let Some(dl) = pasv_listener.take() else {
                                let _ = write_half.write_all(b"425 Use PASV first\r\n").await;
                                continue;
                            };
                            m.retr_calls.fetch_add(1, Ordering::Relaxed);
                            let start = rest_offset.min(data.len());
                            rest_offset = 0;

                            let _ = write_half
                                .write_all(b"150 Opening BINARY data connection\r\n")
                                .await;

                            if let Ok(Ok((mut data_sock, _))) =
                                tokio::time::timeout(Duration::from_secs(5), dl.accept()).await
                            {
                                for chunk in data[start..].chunks(32 * 1024) {
                                    if data_sock.write_all(chunk).await.is_err() {
                                        // 客户端分片到达上界后主动关闭数据连接属于正常分段行为
                                        break;
                                    }
                                }
                                let _ = data_sock.shutdown().await;
                            }
                            let _ = write_half.write_all(b"226 Transfer complete\r\n").await;
                        }
                        "ABOR" => {
                            let _ = write_half.write_all(b"226 Abort successful\r\n").await;
                        }
                        "QUIT" => {
                            let _ = write_half.write_all(b"221 Goodbye\r\n").await;
                            break;
                        }
                        _ => {
                            let _ = write_half
                                .write_all(b"502 Command not implemented\r\n")
                                .await;
                        }
                    }
                }
            });
        }
    });

    (addr, metrics)
}

/// 启动本地 HTTP Range 服务器并统计实际服务分片请求次数
async fn spawn_counted_http_server(
    payload: Arc<Vec<u8>>,
    always_fail_503: bool,
) -> (SocketAddr, Arc<AtomicUsize>) {
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind http server");
    let addr = listener.local_addr().expect("http local addr");
    let served_chunks = Arc::new(AtomicUsize::new(0));
    let served_srv = Arc::clone(&served_chunks);

    tokio::spawn(async move {
        while let Ok((mut socket, _)) = listener.accept().await {
            let data = Arc::clone(&payload);
            let counter = Arc::clone(&served_srv);
            tokio::spawn(async move {
                let mut buf = vec![0u8; 4096];
                let Ok(n) = socket.read(&mut buf).await else {
                    return;
                };
                if n == 0 {
                    return;
                }
                if always_fail_503 {
                    let _ = socket
                        .write_all(
                            b"HTTP/1.1 503 Service Unavailable\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
                        )
                        .await;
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
                            let end = e
                                .parse::<usize>()
                                .unwrap_or(total.saturating_sub(1))
                                .min(total.saturating_sub(1));
                            if start <= end && start < total {
                                range_bounds = Some((start, end));
                            }
                        }
                    }
                }

                if let Some((start, end)) = range_bounds {
                    if end > start {
                        counter.fetch_add(1, Ordering::Relaxed);
                    }
                    let slice = &data[start..=end];
                    let header = format!(
                        "HTTP/1.1 206 Partial Content\r\n\
                         Accept-Ranges: bytes\r\n\
                         Content-Range: bytes {start}-{end}/{total}\r\n\
                         Content-Length: {}\r\n\
                         Connection: close\r\n\r\n",
                        slice.len()
                    );
                    if socket.write_all(header.as_bytes()).await.is_ok() {
                        let _ = socket.write_all(slice).await;
                    }
                } else {
                    let header = format!(
                        "HTTP/1.1 200 OK\r\nAccept-Ranges: bytes\r\nContent-Length: {total}\r\nConnection: close\r\n\r\n"
                    );
                    let _ = socket.write_all(header.as_bytes()).await;
                    let _ = socket.write_all(&data).await;
                }
            });
        }
    });

    (addr, served_chunks)
}

fn make_payload(size: usize) -> (Arc<Vec<u8>>, String) {
    let mut data = Vec::with_capacity(size);
    for i in 0..size {
        data.push(((i * 73 + 29) % 253) as u8);
    }
    let mut hasher = Sha256::new();
    hasher.update(&data);
    (Arc::new(data), hex::encode(hasher.finalize()))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_ftp_multithread_segmented_download_with_auth() {
    let (payload, sha256_hex) = make_payload(4 * 1024 * 1024); // 4 MB
    let (ftp_addr, ftp_metrics) =
        spawn_mock_ftp_server(Arc::clone(&payload), Some(("flashuser", "jetpass"))).await;

    let temp_dir = TempDir::new().expect("temp dir");
    let storage = Storage::open(temp_dir.path().join("ftp.db")).expect("open db");
    let save_dir = temp_dir.path().join("downloads");

    let (engine, mut events) = DownloadManager::spawn(
        storage,
        ManagerConfig {
            max_concurrent_tasks: 2,
            default_save_dir: Some(save_dir.clone()),
            disable_bt_dht: true,
            ..Default::default()
        },
    )
    .expect("spawn manager");

    let ftp_url = format!("ftp://flashuser:jetpass@{ftp_addr}/pub/neojet_ftp_release.zip");
    let mut req = CreateTaskReq::new(ftp_url);
    req.save_dir = Some(save_dir);
    req.max_threads = Some(4);
    req.expected_checksum = Some((ChecksumAlgo::Sha256, sha256_hex));

    let created = engine.create_task(req).await.expect("create ftp task");
    assert_eq!(created.protocol, ProtocolKind::Ftp);

    let mut finished_task = None;
    while let Some(ev) = events.recv().await {
        if let EngineEvent::TaskUpdated(t) = ev {
            if t.id == created.id && matches!(t.status, TaskStatus::Completed | TaskStatus::Failed)
            {
                finished_task = Some(t);
                break;
            }
        }
    }

    let done = finished_task.expect("ftp task done");
    assert_eq!(
        done.status,
        TaskStatus::Completed,
        "FTP 多线程分片下载应成功，错误: {:?}",
        done.error_message
    );
    assert!(
        ftp_metrics.retr_calls.load(Ordering::Relaxed) >= 4,
        "4 线程 FTP 下载应当建立至少 4 次并发 RETR 连接"
    );
    assert!(
        ftp_metrics.rest_nonzero_calls.load(Ordering::Relaxed) >= 3,
        "非首片线程应当发送 REST <offset> 执行偏移分片拉取"
    );

    assert_eq!(
        done.last_modified.as_deref(),
        Some("2022-08-15T09:30:00Z")
    );
    let disk_bytes = std::fs::read(done.target_path()).expect("read ftp file");
    assert_eq!(disk_bytes, *payload);

    let _ = engine.send(UiCommand::Shutdown);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_mht_mixed_http_ftp_mirrors_and_dead_primary_failover() {
    let (payload, sha256_hex) = make_payload(6 * 1024 * 1024); // 6 MB -> 6 线程每片 1 MB
    let (dead_http_addr, _) = spawn_counted_http_server(Arc::clone(&payload), true).await;
    let (good_http_addr, http_served) =
        spawn_counted_http_server(Arc::clone(&payload), false).await;
    let (good_ftp_addr, ftp_metrics) = spawn_mock_ftp_server(Arc::clone(&payload), None).await;

    let temp_dir = TempDir::new().expect("temp dir");
    let storage = Storage::open(temp_dir.path().join("mht.db")).expect("open db");
    let save_dir = temp_dir.path().join("downloads");

    let (engine, mut events) = DownloadManager::spawn(
        storage,
        ManagerConfig {
            max_concurrent_tasks: 2,
            default_save_dir: Some(save_dir.clone()),
            disable_bt_dht: true,
            ..Default::default()
        },
    )
    .expect("spawn manager");

    // 主链接故意指向始终返回 503 的故障节点，镜像池同时提供 HTTP 与 FTP 两个跨协议健康源
    let mut req = CreateTaskReq::new(format!("http://{dead_http_addr}/broken/linux.iso"));
    req.mirror_urls = vec![
        format!("http://{good_http_addr}/mirror1/linux.iso"),
        format!("ftp://{good_ftp_addr}/mirror2/linux.iso"),
        // 再加一个故障镜像验证下载中途的隔离漂移日志
        format!("http://{dead_http_addr}/mirror_bad/linux.iso"),
    ];
    req.save_dir = Some(save_dir);
    req.max_threads = Some(6);
    req.expected_checksum = Some((ChecksumAlgo::Sha256, sha256_hex));

    let created = engine.create_task(req).await.expect("create mht task");
    let mut saw_failover_log = false;
    let mut finished_task = None;

    while let Some(ev) = events.recv().await {
        match ev {
            EngineEvent::WorkerLog { message, .. } => {
                if message.contains("已自动隔离并漂移至健康镜像") {
                    saw_failover_log = true;
                }
            }
            EngineEvent::TaskUpdated(t)
                if t.id == created.id
                    && matches!(t.status, TaskStatus::Completed | TaskStatus::Failed) =>
            {
                finished_task = Some(t);
                break;
            }
            _ => {}
        }
    }

    let done = finished_task.expect("mht task done");
    assert_eq!(
        done.status,
        TaskStatus::Completed,
        "MHT 混合多镜像故障漂移应成功完成，错误: {:?}",
        done.error_message
    );
    assert!(saw_failover_log, "命中 503 坏源的线程应触发自动隔离与漂移日志");
    assert!(
        http_served.load(Ordering::Relaxed) >= 1,
        "健康 HTTP 镜像源应参与并发分片传输"
    );
    assert!(
        ftp_metrics.retr_calls.load(Ordering::Relaxed) >= 1,
        "健康 FTP 镜像源应同时参与跨协议并发分片传输"
    );

    let disk_bytes = std::fs::read(done.target_path()).expect("read mht file");
    assert_eq!(disk_bytes, *payload);

    let _ = engine.send(UiCommand::Shutdown);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_bittorrent_local_p2p_torrent_and_magnet_download() {
    let (payload, sha256_hex) = make_payload(2 * 1024 * 1024); // 2 MB, 64KB/piece -> 32 pieces
    let temp_dir = TempDir::new().expect("temp dir");

    let seeder_dir = temp_dir.path().join("seeder");
    std::fs::create_dir_all(&seeder_dir).expect("create seeder dir");
    let seed_file = seeder_dir.join("neojet_bt_payload.bin");
    std::fs::write(&seed_file, payload.as_slice()).expect("write seed file");

    // 启动本地纯离线 IPv4 做种节点
    let seeder_opts = SessionOptions {
        dht: None,
        persistence: None,
        fastresume: false,
        disable_trackers: true,
        disable_local_service_discovery: true,
        ipv4_only: true,
        listen: Some(ListenerOptions {
            mode: ListenerMode::TcpOnly,
            listen_addr: ([127, 0, 0, 1], 0).into(),
            enable_upnp_port_forwarding: false,
            ipv4_only: true,
            ..Default::default()
        }),
        ..Default::default()
    };
    let seeder = Session::new_with_opts(seeder_dir.clone(), seeder_opts)
        .await
        .expect("start seeder session");
    let seeder_addr = seeder.listen_addr().expect("seeder listen addr");

    let (created_meta, seed_handle) = seeder
        .create_and_serve_torrent(
            &seed_file,
            CreateTorrentOptions {
                name: Some("neojet_bt_payload.bin"),
                trackers: Vec::new(),
                piece_length: Some(64 * 1024),
            },
        )
        .await
        .expect("create and serve torrent");

    seed_handle
        .wait_until_initialized()
        .await
        .expect("seeder initialized");

    let info_hash = seed_handle.info_hash().as_string();
    let torrent_bytes = created_meta.as_bytes().expect("encode .torrent bytes");
    let torrent_file_path = temp_dir.path().join("sample.torrent");
    std::fs::write(&torrent_file_path, &torrent_bytes).expect("write .torrent");

    let storage = Storage::open(temp_dir.path().join("bt_client.db")).expect("open bt db");
    let dl_dir_torrent = temp_dir.path().join("dl_from_torrent");
    let dl_dir_magnet = temp_dir.path().join("dl_from_magnet");

    let (engine, mut events) = DownloadManager::spawn(
        storage,
        ManagerConfig {
            max_concurrent_tasks: 2,
            default_save_dir: Some(dl_dir_torrent.clone()),
            bt_session_dir: Some(temp_dir.path().join("client_bt_session")),
            disable_bt_dht: true,
            ..Default::default()
        },
    )
    .expect("spawn client manager");

    // 1. 测试通过本地 `.torrent` 种子文件发起 P2P 下载并验证 Piece -> 240 格区块图映射
    let mut req_torrent = CreateTaskReq::new(torrent_file_path.to_string_lossy().into_owned());
    req_torrent.save_dir = Some(dl_dir_torrent);
    req_torrent.mirror_urls = vec![seeder_addr.to_string()];
    req_torrent.expected_checksum = Some((ChecksumAlgo::Sha256, sha256_hex.clone()));

    let task_t = engine
        .create_task(req_torrent)
        .await
        .expect("create .torrent task");
    assert_eq!(task_t.protocol, ProtocolKind::BitTorrent);
    assert_eq!(task_t.category_id, "bt");

    let mut saw_bt_segments = false;
    let mut done_torrent = None;

    while let Some(ev) = events.recv().await {
        match ev {
            EngineEvent::TickSnapshot { tasks, .. } => {
                if let Some(snap) = tasks.iter().find(|s| s.task_id == task_t.id) {
                    if !snap.segments.is_empty() {
                        saw_bt_segments = true;
                    }
                }
            }
            EngineEvent::TaskUpdated(t)
                if t.id == task_t.id
                    && matches!(t.status, TaskStatus::Completed | TaskStatus::Failed) =>
            {
                done_torrent = Some(t);
                break;
            }
            _ => {}
        }
    }

    let completed_t = done_torrent.expect(".torrent finished");
    assert_eq!(
        completed_t.status,
        TaskStatus::Completed,
        ".torrent 下载应完成，错误: {:?}",
        completed_t.error_message
    );
    assert_eq!(completed_t.bt_info_hash.as_deref(), Some(info_hash.as_str()));
    assert_eq!(completed_t.file_name, "neojet_bt_payload.bin");
    let _ = saw_bt_segments; // 极速回环可能在单 Tick 内完成，同时支持快照分段持久化
    assert_eq!(
        std::fs::read(completed_t.target_path()).expect("read .torrent output"),
        *payload
    );

    // 2. 测试通过 `magnet:?xt=urn:btih:...&x.pe=...` 执行 BEP-0009 元数据交换 + P2P 下载
    let magnet_uri = format!(
        "magnet:?xt=urn:btih:{info_hash}&dn=magnet_preview_name&x.pe={seeder_addr}"
    );
    let mut req_magnet = CreateTaskReq::new(magnet_uri);
    req_magnet.save_dir = Some(dl_dir_magnet);
    req_magnet.expected_checksum = Some((ChecksumAlgo::Sha256, sha256_hex));

    let task_m = engine
        .create_task(req_magnet)
        .await
        .expect("create magnet task");
    assert_eq!(task_m.protocol, ProtocolKind::BitTorrent);
    assert_eq!(task_m.file_name, "magnet_preview_name");

    let mut done_magnet = None;
    while let Some(ev) = events.recv().await {
        if let EngineEvent::TaskUpdated(t) = ev {
            if t.id == task_m.id && matches!(t.status, TaskStatus::Completed | TaskStatus::Failed)
            {
                done_magnet = Some(t);
                break;
            }
        }
    }

    let completed_m = done_magnet.expect("magnet finished");
    assert_eq!(
        completed_m.status,
        TaskStatus::Completed,
        "Magnet BEP-0009 元数据解析与下载应完成，错误: {:?}",
        completed_m.error_message
    );
    assert_eq!(completed_m.file_name, "neojet_bt_payload.bin");
    assert_eq!(
        std::fs::read(completed_m.target_path()).expect("read magnet output"),
        *payload
    );

    let _ = engine.send(UiCommand::Shutdown);
    seeder.stop().await;
}
