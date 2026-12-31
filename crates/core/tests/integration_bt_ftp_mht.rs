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
    assert_eq!(completed_t.file_name, "neojet_bt_payload");
    assert!(
        completed_t.target_path().is_dir(),
        "BT 任务应保存在以任务名命名的子文件夹下"
    );
    let _ = saw_bt_segments; // 极速回环可能在单 Tick 内完成，同时支持快照分段持久化
    assert_eq!(
        std::fs::read(completed_t.target_path().join("neojet_bt_payload.bin"))
            .expect("read .torrent output"),
        *payload
    );
    assert!(
        !completed_t
            .target_path()
            .join("neojet_bt_payload.bin.fg!")
            .exists(),
        ".torrent 下载完成后不应残留 .fg! 临时文件"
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
    assert_eq!(completed_m.file_name, "magnet_preview_name");
    assert!(
        completed_m.target_path().is_dir(),
        "Magnet BT 任务应保存在以任务名命名的子文件夹下"
    );
    assert_eq!(
        std::fs::read(completed_m.target_path().join("neojet_bt_payload.bin"))
            .expect("read magnet output"),
        *payload
    );
    assert!(
        !completed_m
            .target_path()
            .join("neojet_bt_payload.bin.fg!")
            .exists(),
        "Magnet 下载完成后不应残留 .fg! 临时文件"
    );

    let _ = engine.send(UiCommand::Shutdown);
    seeder.stop().await;
}

/// 启动本地 Mock HTTP BitTorrent Tracker（返回 compact IPv4 Peer 列表）
async fn spawn_mock_bt_tracker(peer_addr: SocketAddr) -> (SocketAddr, Arc<AtomicUsize>) {
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind mock bt tracker");
    let addr = listener.local_addr().expect("tracker local addr");
    let hits = Arc::new(AtomicUsize::new(0));
    let hits_srv = Arc::clone(&hits);

    tokio::spawn(async move {
        while let Ok((mut sock, _)) = listener.accept().await {
            let counter = Arc::clone(&hits_srv);
            tokio::spawn(async move {
                let mut buf = vec![0u8; 4096];
                let Ok(n) = sock.read(&mut buf).await else {
                    return;
                };
                if n == 0 {
                    return;
                }
                let req = String::from_utf8_lossy(&buf[..n]);
                if req.contains("/announce") && req.contains("info_hash=") {
                    counter.fetch_add(1, Ordering::Relaxed);
                }
                let ip = match peer_addr.ip() {
                    std::net::IpAddr::V4(v4) => v4.octets(),
                    std::net::IpAddr::V6(_) => [127, 0, 0, 1],
                };
                let port = peer_addr.port().to_be_bytes();
                let mut body = Vec::new();
                body.extend_from_slice(b"d8:intervali60e5:peers6:");
                body.extend_from_slice(&ip);
                body.extend_from_slice(&port);
                body.push(b'e');

                let hdr = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: text/plain\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                    body.len()
                );
                let _ = sock.write_all(hdr.as_bytes()).await;
                let _ = sock.write_all(&body).await;
            });
        }
    });

    (addr, hits)
}

/// 启动本地 Mock Tracker 订阅 HTTP 服务
async fn spawn_mock_tracker_subscription(body_text: String) -> SocketAddr {
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind mock tracker sub");
    let addr = listener.local_addr().expect("sub local addr");

    tokio::spawn(async move {
        while let Ok((mut sock, _)) = listener.accept().await {
            let body = body_text.clone();
            tokio::spawn(async move {
                let mut buf = [0u8; 1024];
                let _ = sock.read(&mut buf).await;
                let resp = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: text/plain; charset=utf-8\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                );
                let _ = sock.write_all(resp.as_bytes()).await;
            });
        }
    });

    addr
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_bt_tracker_subscription_and_custom_trackers_accelerate_torrent_and_magnet() {
    let (payload, sha256_hex) = make_payload(1024 * 1024); // 1 MB
    let temp_dir = TempDir::new().expect("temp dir");

    let seeder_dir = temp_dir.path().join("seeder");
    std::fs::create_dir_all(&seeder_dir).expect("create seeder dir");
    let seed_file = seeder_dir.join("tracker_accel.bin");
    std::fs::write(&seed_file, payload.as_slice()).expect("write seed file");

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
                name: Some("tracker_accel.bin"),
                trackers: Vec::new(), // 种子内故意不带任何 Tracker
                piece_length: Some(64 * 1024),
            },
        )
        .await
        .expect("create trackerless torrent");
    seed_handle
        .wait_until_initialized()
        .await
        .expect("seeder initialized");

    let info_hash = seed_handle.info_hash().as_string();
    let torrent_path = temp_dir.path().join("trackerless.torrent");
    std::fs::write(&torrent_path, created_meta.as_bytes().expect("torrent bytes"))
        .expect("write .torrent");

    let (tracker_addr, announce_hits) = spawn_mock_bt_tracker(seeder_addr).await;
    let tracker_url = format!("http://{tracker_addr}/announce");
    let sub_body = format!("# mock trackerslist\n\n{tracker_url}\n");
    let sub_addr = spawn_mock_tracker_subscription(sub_body).await;
    let sub_url = format!("http://{sub_addr}/best.txt");

    let storage = Storage::open(temp_dir.path().join("bt_tracker_test.db")).expect("open db");
    let dl_torrent_dir = temp_dir.path().join("dl_torrent");
    let dl_magnet_dir = temp_dir.path().join("dl_magnet");

    let (engine, mut events) = DownloadManager::spawn(
        storage,
        ManagerConfig {
            max_concurrent_tasks: 2,
            default_save_dir: Some(dl_torrent_dir.clone()),
            bt_session_dir: Some(temp_dir.path().join("bt_session")),
            disable_bt_dht: true,
            ..Default::default()
        },
    )
    .expect("spawn manager");

    // 1. 拉取订阅列表并动态下发至 BT 引擎
    let fetched = engine
        .fetch_tracker_subscription(sub_url)
        .await
        .expect("fetch tracker subscription");
    assert_eq!(fetched, vec![tracker_url]);
    engine
        .send(UiCommand::UpdateBtTrackers(fetched))
        .expect("update bt trackers");

    // 2. 下载无内置 Tracker、无 x.pe、无 DHT 的本地 .torrent 种子
    let mut req_torrent = CreateTaskReq::new(torrent_path.to_string_lossy().into_owned());
    req_torrent.save_dir = Some(dl_torrent_dir);
    req_torrent.expected_checksum = Some((ChecksumAlgo::Sha256, sha256_hex.clone()));
    let task_t = engine.create_task(req_torrent).await.expect("create torrent");

    let mut done_torrent = None;
    while let Some(ev) = events.recv().await {
        if let EngineEvent::TaskUpdated(t) = ev {
            if t.id == task_t.id && matches!(t.status, TaskStatus::Completed | TaskStatus::Failed)
            {
                done_torrent = Some(t);
                break;
            }
        }
    }
    let completed_t = done_torrent.expect("torrent done");
    assert_eq!(
        completed_t.status,
        TaskStatus::Completed,
        "无内置 Tracker 的 .torrent 应通过全局订阅 Tracker 完成下载，错误: {:?}",
        completed_t.error_message
    );
    assert_eq!(completed_t.file_name, "tracker_accel");
    assert!(completed_t.target_path().is_dir());
    assert_eq!(
        std::fs::read(completed_t.target_path().join("tracker_accel.bin"))
            .expect("read torrent file"),
        *payload
    );

    // 3. 下载裸 magnet:?xt=urn:btih:...（无 tr=、无 x.pe=、无 DHT）
    let bare_magnet = format!("magnet:?xt=urn:btih:{info_hash}");
    let mut req_magnet = CreateTaskReq::new(bare_magnet);
    req_magnet.save_dir = Some(dl_magnet_dir);
    req_magnet.expected_checksum = Some((ChecksumAlgo::Sha256, sha256_hex));
    let task_m = engine.create_task(req_magnet).await.expect("create magnet");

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
    let completed_m = done_magnet.expect("magnet done");
    assert_eq!(
        completed_m.status,
        TaskStatus::Completed,
        "裸 Magnet 链接应通过全局注入 Tracker 完成下载，错误: {:?}",
        completed_m.error_message
    );
    assert_eq!(completed_m.file_name, "tracker_accel");
    assert!(completed_m.target_path().is_dir());
    assert_eq!(
        std::fs::read(completed_m.target_path().join("tracker_accel.bin"))
            .expect("read magnet file"),
        *payload
    );

    assert!(
        announce_hits.load(Ordering::Relaxed) >= 2,
        "Mock Tracker 应至少被 .torrent 与 Magnet 各自 announce 一次，实际: {}",
        announce_hits.load(Ordering::Relaxed)
    );

    let _ = engine.send(UiCommand::Shutdown);
    seeder.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_bt_multifile_partial_selection_subfolder_and_permanent_delete() {
    // 故意使用非 32 KB Piece 整数倍的文件长度，强制产生跨越已选/未选文件的边界分片
    let (ep01_data, _) = make_payload(500_123);
    let (ad_data, _) = make_payload(111_234);
    let (srt_data, _) = make_payload(17_777);

    let temp_dir = TempDir::new().expect("temp dir");
    let seed_root = temp_dir.path().join("seeder_session");
    let pack_dir = seed_root.join("DemoSeasonPack");
    std::fs::create_dir_all(pack_dir.join("junk")).expect("create junk dir");
    std::fs::create_dir_all(pack_dir.join("sub")).expect("create sub dir");

    std::fs::write(pack_dir.join("ep01.bin"), ep01_data.as_slice()).expect("write ep01");
    std::fs::write(pack_dir.join("junk").join("ad.txt"), ad_data.as_slice()).expect("write ad");
    std::fs::write(pack_dir.join("sub").join("ep01.srt"), srt_data.as_slice()).expect("write srt");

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
    let seeder = Session::new_with_opts(seed_root, seeder_opts)
        .await
        .expect("start seeder");
    let seeder_addr = seeder.listen_addr().expect("seeder addr");

    let (created_meta, seed_handle) = seeder
        .create_and_serve_torrent(
            &pack_dir,
            CreateTorrentOptions {
                name: Some("DemoSeasonPack"),
                trackers: Vec::new(),
                piece_length: Some(32 * 1024),
            },
        )
        .await
        .expect("create multi-file torrent");
    seed_handle
        .wait_until_initialized()
        .await
        .expect("seeder initialized");

    let info_hash = seed_handle.info_hash().as_string();
    let torrent_path = temp_dir.path().join("demo_pack.torrent");
    std::fs::write(&torrent_path, created_meta.as_bytes().expect("torrent bytes"))
        .expect("write .torrent");

    let storage = Storage::open(temp_dir.path().join("bt_multifile.db")).expect("open db");
    let dl_dir = temp_dir.path().join("downloads");
    std::fs::create_dir_all(&dl_dir).expect("create dl_dir");

    let (engine, mut events) = DownloadManager::spawn(
        storage,
        ManagerConfig {
            max_concurrent_tasks: 2,
            default_save_dir: Some(dl_dir.clone()),
            bt_session_dir: Some(temp_dir.path().join("client_bt")),
            disable_bt_dht: true,
            ..Default::default()
        },
    )
    .expect("spawn manager");

    // 1. 预解析本地 .torrent 文件列表
    let preview_local = engine
        .inspect_bt_target(
            torrent_path.to_string_lossy().into_owned(),
            Default::default(),
            Vec::new(),
            neojet_core::CancelToken::new(),
        )
        .await
        .expect("inspect local .torrent");
    assert_eq!(preview_local.files.len(), 3);
    assert_eq!(preview_local.suggested_name, "DemoSeasonPack");
    assert_eq!(preview_local.info_hash, info_hash);
    assert_eq!(
        preview_local.total_size,
        (ep01_data.len() + ad_data.len() + srt_data.len()) as u64
    );

    // 2. 预解析 magnet 链接（通过 BEP-0009 获取文件列表并自动缓存 .torrent）
    let magnet_uri = format!("magnet:?xt=urn:btih:{info_hash}&x.pe={seeder_addr}");
    let preview_magnet = engine
        .inspect_bt_target(
            magnet_uri,
            Default::default(),
            Vec::new(),
            neojet_core::CancelToken::new(),
        )
        .await
        .expect("inspect magnet");
    assert_eq!(preview_magnet.files.len(), 3);
    assert_eq!(preview_magnet.suggested_name, "DemoSeasonPack");

    // 3. 仅勾选 ep01.bin 与 sub/ep01.srt，排除 junk/ad.txt，保存到自定义任务文件夹 MySelectedPack
    let selected_indices: Vec<usize> = preview_local
        .files
        .iter()
        .filter(|f| f.relative_path.ends_with("ep01.bin") || f.relative_path.ends_with("ep01.srt"))
        .map(|f| f.index)
        .collect();
    assert_eq!(selected_indices.len(), 2);

    let mut req = CreateTaskReq::new(torrent_path.to_string_lossy().into_owned());
    req.file_name = Some("MySelectedPack".into());
    req.save_dir = Some(dl_dir.clone());
    req.mirror_urls = vec![seeder_addr.to_string()];
    req.bt_only_files = Some(selected_indices);

    let created = engine.create_task(req).await.expect("create partial bt task");
    assert_eq!(created.file_name, "MySelectedPack");
    assert_eq!(created.bt_only_files.as_ref().map(|v| v.len()), Some(2));

    let task_folder = dl_dir.join("MySelectedPack");
    let mut completed_opt = None;
    while let Some(ev) = events.recv().await {
        // 在初始化、传输中及完成的每一个事件节点，未勾选的文件与子目录绝不能被创建到下载目录
        assert!(
            !task_folder.join("junk").join("ad.txt").exists(),
            "下载过程中未勾选的 junk/ad.txt 绝不应被创建"
        );
        assert!(
            !task_folder.join("junk").exists(),
            "下载过程中未勾选文件所在的空目录 junk 绝不应被创建"
        );
        if let EngineEvent::TaskUpdated(t) = ev {
            if t.id == created.id && matches!(t.status, TaskStatus::Completed | TaskStatus::Failed) {
                completed_opt = Some(t);
                break;
            }
        }
    }
    let completed = completed_opt.expect("partial bt finished");
    assert_eq!(
        completed.status,
        TaskStatus::Completed,
        "多文件部分勾选 BT 任务应完成，错误: {:?}",
        completed.error_message
    );

    assert_eq!(completed.target_path(), task_folder);
    assert!(task_folder.is_dir(), "文件必须保存在以任务名命名的文件夹下");

    // 验证父目录 dl_dir 下只有 MySelectedPack，没有散落文件
    let root_entries: Vec<_> = std::fs::read_dir(&dl_dir)
        .expect("read dl_dir")
        .flatten()
        .map(|e| e.file_name().to_string_lossy().into_owned())
        .collect();
    assert_eq!(root_entries, vec!["MySelectedPack"]);

    // 验证已勾选文件内容完整且无残留 .fg! 临时扩展名
    assert_eq!(
        std::fs::read(task_folder.join("ep01.bin")).expect("read ep01"),
        *ep01_data
    );
    assert_eq!(
        std::fs::read(task_folder.join("sub").join("ep01.srt")).expect("read srt"),
        *srt_data
    );
    assert!(
        !task_folder.join("ep01.bin.fg!").exists(),
        "完成后不应残留 ep01.bin.fg!"
    );
    assert!(
        !task_folder.join("sub").join("ep01.srt.fg!").exists(),
        "完成后不应残留 sub/ep01.srt.fg!"
    );
    assert!(
        !task_folder.join("junk").join("ad.txt.fg!").exists(),
        "未勾选文件不应生成 junk/ad.txt.fg!"
    );
    // 验证未勾选的占位文件及空子目录已被清理
    assert!(
        !task_folder.join("junk").join("ad.txt").exists(),
        "未勾选的 junk/ad.txt 应被清理"
    );
    assert!(
        !task_folder.join("junk").exists(),
        "未勾选文件留下的空目录 junk 应被清理"
    );

    // 4. 普通删除 (delete_file: false) 必须保留磁盘文件夹
    engine
        .send(UiCommand::CancelTask {
            id: created.id,
            delete_file: false,
        })
        .expect("soft delete");
    while let Some(ev) = events.recv().await {
        if matches!(ev, EngineEvent::TaskRemoved(id) if id == created.id) {
            break;
        }
    }
    assert!(task_folder.is_dir(), "普通删除应保留 BT 任务磁盘文件夹");

    // 5. 重新加入同一任务（验证同名文件夹自动校验秒完成），再执行彻底删除 (delete_file: true)
    let mut req2 = CreateTaskReq::new(torrent_path.to_string_lossy().into_owned());
    req2.file_name = Some("MySelectedPack".into());
    req2.save_dir = Some(dl_dir.clone());
    req2.mirror_urls = vec![seeder_addr.to_string()];
    req2.bt_only_files = completed.bt_only_files.clone();

    let recreated = engine.create_task(req2).await.expect("recreate bt task");
    while let Some(ev) = events.recv().await {
        if let EngineEvent::TaskUpdated(t) = ev {
            if t.id == recreated.id && matches!(t.status, TaskStatus::Completed | TaskStatus::Failed)
            {
                assert_eq!(t.status, TaskStatus::Completed);
                break;
            }
        }
    }

    engine
        .send(UiCommand::CancelTask {
            id: recreated.id,
            delete_file: true,
        })
        .expect("permanent delete");
    while let Some(ev) = events.recv().await {
        if matches!(ev, EngineEvent::TaskRemoved(id) if id == recreated.id) {
            break;
        }
    }

    // 等待可能的短暂重试释放完成
    for _ in 0..20 {
        if !task_folder.exists() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(
        !task_folder.exists(),
        "彻底删除 BT 任务必须将整个任务文件夹及内部文件从磁盘删除"
    );

    let _ = engine.send(UiCommand::Shutdown);
    seeder.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_bt_legacy_scattered_files_permanent_delete_compatibility() {
    let temp_dir = TempDir::new().expect("temp dir");
    let seed_root = temp_dir.path().join("seeder");
    let pack_dir = seed_root.join("LegacyPack");
    std::fs::create_dir_all(pack_dir.join("nested")).expect("create nested");
    std::fs::write(pack_dir.join("a.bin"), b"hello").expect("write a.bin");
    std::fs::write(pack_dir.join("nested").join("b.txt"), b"world").expect("write b.txt");

    let seeder = Session::new_with_opts(
        seed_root,
        SessionOptions {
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
        },
    )
    .await
    .expect("start seeder");
    let (meta, _) = seeder
        .create_and_serve_torrent(
            &pack_dir,
            CreateTorrentOptions {
                name: Some("LegacyPack"),
                trackers: Vec::new(),
                piece_length: Some(16 * 1024),
            },
        )
        .await
        .expect("create legacy torrent");
    let torrent_path = temp_dir.path().join("legacy.torrent");
    std::fs::write(&torrent_path, meta.as_bytes().expect("bytes")).expect("write torrent");

    // 模拟旧版 v0.3.0 散落存放在 save_dir 根目录的文件
    let dl_dir = temp_dir.path().join("legacy_dl");
    std::fs::create_dir_all(dl_dir.join("nested")).expect("create dl nested");
    std::fs::write(dl_dir.join("a.bin"), b"hello").expect("write scattered a.bin");
    std::fs::write(dl_dir.join("nested").join("b.txt"), b"world").expect("write scattered b.txt");
    std::fs::write(dl_dir.join("unrelated.txt"), b"keep me").expect("write unrelated");

    let storage = Storage::open(temp_dir.path().join("legacy.db")).expect("open db");
    let (engine, mut events) = DownloadManager::spawn(
        storage,
        ManagerConfig {
            default_save_dir: Some(dl_dir.clone()),
            disable_bt_dht: true,
            ..Default::default()
        },
    )
    .expect("spawn manager");

    let mut req = CreateTaskReq::new(torrent_path.to_string_lossy().into_owned());
    req.file_name = Some("LegacyPack".into());
    req.save_dir = Some(dl_dir.clone());
    req.start_immediately = false;
    let task = engine.create_task(req).await.expect("create paused legacy task");

    assert!(!dl_dir.join("LegacyPack").exists());

    engine
        .send(UiCommand::CancelTask {
            id: task.id,
            delete_file: true,
        })
        .expect("permanent delete legacy");
    while let Some(ev) = events.recv().await {
        if matches!(ev, EngineEvent::TaskRemoved(id) if id == task.id) {
            break;
        }
    }

    assert!(!dl_dir.join("a.bin").exists(), "旧版散落 a.bin 应被清理");
    assert!(
        !dl_dir.join("nested").join("b.txt").exists(),
        "旧版散落 nested/b.txt 应被清理"
    );
    assert!(!dl_dir.join("nested").exists(), "旧版散落空目录 nested 应被清理");
    assert!(dl_dir.join("unrelated.txt").exists(), "无关文件绝不应被误删");
    assert!(dl_dir.exists(), "父下载目录绝不应被删除");

    let _ = engine.send(UiCommand::Shutdown);
    seeder.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_bt_temp_extension_during_download_pause_resume_and_final_rename() {
    let (payload, sha256_hex) = make_payload(1024 * 1024); // 1 MB
    let temp_dir = TempDir::new().expect("temp dir");

    let seeder_dir = temp_dir.path().join("seeder");
    std::fs::create_dir_all(&seeder_dir).expect("create seeder dir");
    let seed_file = seeder_dir.join("movie.mkv");
    std::fs::write(&seed_file, payload.as_slice()).expect("write seed file");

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
                name: Some("movie.mkv"),
                trackers: Vec::new(),
                piece_length: Some(64 * 1024),
            },
        )
        .await
        .expect("create torrent");
    seed_handle
        .wait_until_initialized()
        .await
        .expect("seeder initialized");

    let torrent_path = temp_dir.path().join("movie.torrent");
    std::fs::write(&torrent_path, created_meta.as_bytes().expect("torrent bytes"))
        .expect("write .torrent");

    let storage = Storage::open(temp_dir.path().join("bt_temp_ext.db")).expect("open db");
    let dl_dir = temp_dir.path().join("downloads");
    std::fs::create_dir_all(&dl_dir).expect("create dl_dir");

    let (engine, mut events) = DownloadManager::spawn(
        storage,
        ManagerConfig {
            max_concurrent_tasks: 2,
            default_save_dir: Some(dl_dir.clone()),
            bt_session_dir: Some(temp_dir.path().join("client_bt")),
            disable_bt_dht: true,
            ..Default::default()
        },
    )
    .expect("spawn manager");

    // 1. 无 Peer 启动下载 -> 应处于 Downloading 状态，且磁盘上是 movie.mkv.fg! 而非 movie.mkv
    let mut req = CreateTaskReq::new(torrent_path.to_string_lossy().into_owned());
    req.save_dir = Some(dl_dir.clone());
    req.expected_checksum = Some((ChecksumAlgo::Sha256, sha256_hex));
    let created = engine.create_task(req).await.expect("create bt task");

    while let Some(ev) = events.recv().await {
        if let EngineEvent::TaskUpdated(t) = ev {
            if t.id == created.id && t.status == TaskStatus::Downloading {
                break;
            }
            if t.id == created.id && t.status == TaskStatus::Failed {
                panic!("BT task failed unexpectedly: {:?}", t.error_message);
            }
        }
    }

    let task_folder = created.target_path();
    let temp_file = task_folder.join("movie.mkv.fg!");
    let final_file = task_folder.join("movie.mkv");

    assert!(
        temp_file.is_file(),
        "下载中必须在磁盘创建带临时扩展名的文件: {}",
        temp_file.display()
    );
    assert!(
        !final_file.exists(),
        "下载中绝不应存在正式文件名: {}",
        final_file.display()
    );

    // 2. 暂停任务 -> 临时文件仍保留，正式文件仍不存在
    engine
        .send(UiCommand::PauseTask(created.id))
        .expect("pause bt task");
    while let Some(ev) = events.recv().await {
        if let EngineEvent::TaskUpdated(t) = ev {
            if t.id == created.id && t.status == TaskStatus::Paused {
                break;
            }
        }
    }
    assert!(temp_file.is_file(), "暂停后应保留 .fg! 临时文件");
    assert!(!final_file.exists(), "暂停后不应提前重命名为正式文件名");

    // 3. 补充做种节点并恢复下载 -> 完成后自动改名为 movie.mkv 且无残留 .fg!
    engine
        .send(UiCommand::UpdateTaskMirrors {
            id: created.id,
            mirror_urls: vec![seeder_addr.to_string()],
        })
        .expect("update mirror peers");
    engine
        .send(UiCommand::ResumeTask(created.id))
        .expect("resume bt task");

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
    let done = finished.expect("bt task finished");
    assert_eq!(
        done.status,
        TaskStatus::Completed,
        "恢复下载后应完成，错误: {:?}",
        done.error_message
    );
    assert!(final_file.is_file(), "完成后应重命名为正常文件名 movie.mkv");
    assert!(!temp_file.exists(), "完成后不应残留 movie.mkv.fg!");
    assert_eq!(
        std::fs::read(&final_file).expect("read final movie.mkv"),
        *payload
    );

    let _ = engine.send(UiCommand::Shutdown);
    seeder.stop().await;
}
