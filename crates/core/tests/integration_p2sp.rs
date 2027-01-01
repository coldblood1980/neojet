use librqbit::{CreateTorrentOptions, ListenerMode, ListenerOptions, Session, SessionOptions};
use neojet_core::ed2k_driver::md4_digest;
use neojet_core::p2sp::append_bencode_url_list;
use neojet_core::{
    ChecksumAlgo, CreateTaskReq, DownloadManager, Ed2kRuntimeConfig, EngineEvent, ManagerConfig,
    Storage, TaskStatus, UiCommand,
};
use sha2::{Digest, Sha256};
use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tempfile::TempDir;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

fn make_payload(size: usize) -> (Arc<Vec<u8>>, String) {
    let mut data = Vec::with_capacity(size);
    for i in 0..size {
        data.push(((i * 97 + 31) % 251) as u8);
    }
    let mut hasher = Sha256::new();
    hasher.update(&data);
    (Arc::new(data), hex::encode(hasher.finalize()))
}

fn parse_range_header(req: &str, total: usize) -> Option<(usize, usize)> {
    for line in req.lines() {
        let lower = line.to_ascii_lowercase();
        if let Some(rest) = lower.strip_prefix("range: bytes=") {
            if let Some((s, e)) = rest.trim().split_once('-') {
                let start = s.parse::<usize>().ok()?;
                let end = if e.is_empty() {
                    total.saturating_sub(1)
                } else {
                    e.parse::<usize>().ok()?.min(total.saturating_sub(1))
                };
                if start <= end && start < total {
                    return Some((start, end));
                }
            }
        }
    }
    None
}

fn parse_request_path(req: &str) -> String {
    req.lines()
        .next()
        .and_then(|l| l.split_whitespace().nth(1))
        .unwrap_or("/")
        .to_string()
}

/// 启动可控速率与可选伴随文件 (.meta4 / .torrent / .sha256) 的本地 HTTP 服务器
async fn spawn_http_server(
    payload: Arc<Vec<u8>>,
    throttle_bytes_per_chunk: Option<(usize, Duration)>,
    sidecars: Vec<(String, Vec<u8>, &'static str)>,
) -> SocketAddr {
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind http server");
    let addr = listener.local_addr().expect("http addr");
    let sidecars = Arc::new(sidecars);

    tokio::spawn(async move {
        while let Ok((mut sock, _)) = listener.accept().await {
            let data = Arc::clone(&payload);
            let sc = Arc::clone(&sidecars);
            tokio::spawn(async move {
                let mut buf = vec![0u8; 4096];
                let Ok(n) = sock.read(&mut buf).await else {
                    return;
                };
                if n == 0 {
                    return;
                }
                let req = String::from_utf8_lossy(&buf[..n]);
                let path = parse_request_path(&req);

                if let Some((_, body, ctype)) = sc.iter().find(|(p, _, _)| p == &path) {
                    let hdr = format!(
                        "HTTP/1.1 200 OK\r\nContent-Type: {ctype}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                        body.len()
                    );
                    let _ = sock.write_all(hdr.as_bytes()).await;
                    let _ = sock.write_all(body).await;
                    return;
                }

                let total = data.len();
                let (start, end, is_partial) = match parse_range_header(&req, total) {
                    Some((s, e)) => (s, e, true),
                    None => (0, total.saturating_sub(1), false),
                };
                let slice = &data[start..=end];
                let hdr = if is_partial {
                    format!(
                        "HTTP/1.1 206 Partial Content\r\nAccept-Ranges: bytes\r\nContent-Range: bytes {start}-{end}/{total}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                        slice.len()
                    )
                } else {
                    format!(
                        "HTTP/1.1 200 OK\r\nAccept-Ranges: bytes\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                        slice.len()
                    )
                };
                if sock.write_all(hdr.as_bytes()).await.is_err() {
                    return;
                }

                if let Some((chunk_sz, delay)) = throttle_bytes_per_chunk {
                    // 首段快速放出 16 KB，让本地尽快落盘 4 KB 重叠校验样本，后续限速模拟慢源
                    let burst = 16 * 1024;
                    let first = slice.len().min(burst);
                    if sock.write_all(&slice[..first]).await.is_err() {
                        return;
                    }
                    for chunk in slice[first..].chunks(chunk_sz) {
                        tokio::time::sleep(delay).await;
                        if sock.write_all(chunk).await.is_err() {
                            return;
                        }
                    }
                } else {
                    let _ = sock.write_all(slice).await;
                }
            });
        }
    });

    addr
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_http_low_speed_auto_discovers_metalink_and_rejects_corrupt_mirror() {
    let (payload, sha256_hex) = make_payload(2 * 1024 * 1024); // 2 MB
    let corrupt_payload = Arc::new(vec![0xFFu8; payload.len()]); // 同大小但内容完全不同

    let bad_mirror_addr = spawn_http_server(corrupt_payload, None, Vec::new()).await;
    let good_mirror_addr = spawn_http_server(Arc::clone(&payload), None, Vec::new()).await;

    let meta4_xml = format!(
        r#"<?xml version="1.0" encoding="UTF-8"?>
<metalink xmlns="urn:ietf:params:xml:ns:metalink">
  <file name="dist_pack.bin">
    <size>{}</size>
    <hash type="sha-256">{sha256_hex}</hash>
    <url priority="1">http://{bad_mirror_addr}/dist_pack.bin</url>
    <url priority="2">http://{good_mirror_addr}/dist_pack.bin</url>
  </file>
</metalink>"#,
        payload.len()
    );

    let slow_primary_addr = spawn_http_server(
        Arc::clone(&payload),
        Some((16 * 1024, Duration::from_millis(120))), // ~133 KB/s 慢源
        vec![(
            "/dist_pack.bin.meta4".to_string(),
            meta4_xml.into_bytes(),
            "application/metalink4+xml",
        )],
    )
    .await;

    let temp_dir = TempDir::new().expect("temp dir");
    let storage = Storage::open(temp_dir.path().join("p2sp_meta4.db")).expect("open db");
    let save_dir = temp_dir.path().join("downloads");

    let (engine, mut events) = DownloadManager::spawn(
        storage,
        ManagerConfig {
            max_concurrent_tasks: 2,
            default_save_dir: Some(save_dir.clone()),
            disable_bt_dht: true,
            auto_p2sp_accelerate: true,
            target_bandwidth_mbps: 100, // 100 Mbps -> 50% = 6.25 MB/s，必然触发低速寻源
            p2sp_trigger_delay: Duration::from_millis(300),
            ..Default::default()
        },
    )
    .expect("spawn manager");

    let mut req = CreateTaskReq::new(format!("http://{slow_primary_addr}/dist_pack.bin"));
    req.save_dir = Some(save_dir);
    req.max_threads = Some(2);
    req.expected_checksum = Some((ChecksumAlgo::Sha256, sha256_hex));

    let created = engine.create_task(req).await.expect("create task");
    let mut saw_rejected_bad = false;
    let mut saw_injected_good = false;
    let mut finished = None;

    let deadline = tokio::time::Instant::now() + Duration::from_secs(20);
    while tokio::time::Instant::now() < deadline {
        let Some(ev) = tokio::time::timeout(Duration::from_secs(10), events.recv())
            .await
            .ok()
            .flatten()
        else {
            break;
        };
        match ev {
            EngineEvent::WorkerLog { message, .. } => {
                if message.contains("未通过校验已忽略") && message.contains(&bad_mirror_addr.to_string()) {
                    saw_rejected_bad = true;
                }
                if message.contains("已热注入并发池") && message.contains(&good_mirror_addr.to_string()) {
                    saw_injected_good = true;
                }
            }
            EngineEvent::TaskUpdated(t)
                if t.id == created.id && matches!(t.status, TaskStatus::Completed | TaskStatus::Failed) =>
            {
                finished = Some(t);
                break;
            }
            _ => {}
        }
    }

    let done = finished.expect("task completed");
    assert_eq!(done.status, TaskStatus::Completed, "err={:?}", done.error_message);
    assert!(saw_rejected_bad, "同大小但内容不同的坏镜像必须被 4 KB 重叠校验拦截");
    assert!(saw_injected_good, "同内容健康镜像必须被热注入并发池");
    assert_eq!(std::fs::read(done.target_path()).expect("read output"), *payload);

    let _ = engine.send(UiCommand::Shutdown);
}

// ---------------------------------------------------------------------------
// Mock eD2k Server (支持 OP_SEARCHREQUEST / OP_SEARCHRESULT + OP_GETSOURCES) + Peer
// ---------------------------------------------------------------------------

async fn write_ed2k_pkt(
    sock: &mut tokio::net::TcpStream,
    proto: u8,
    opcode: u8,
    payload: &[u8],
) -> std::io::Result<()> {
    let len = (payload.len() as u32) + 1;
    let mut frame = Vec::with_capacity(6 + payload.len());
    frame.push(proto);
    frame.extend_from_slice(&len.to_le_bytes());
    frame.push(opcode);
    frame.extend_from_slice(payload);
    sock.write_all(&frame).await
}

async fn read_ed2k_pkt(sock: &mut tokio::net::TcpStream) -> std::io::Result<(u8, u8, Vec<u8>)> {
    let mut hdr = [0u8; 5];
    sock.read_exact(&mut hdr).await?;
    let len = u32::from_le_bytes([hdr[1], hdr[2], hdr[3], hdr[4]]) as usize;
    let op = sock.read_u8().await?;
    let mut body = vec![0u8; len.saturating_sub(1)];
    if !body.is_empty() {
        sock.read_exact(&mut body).await?;
    }
    Ok((hdr[0], op, body))
}

async fn spawn_mock_ed2k_peer(payload: Arc<Vec<u8>>, hash: [u8; 16]) -> SocketAddr {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind ed2k peer");
    let addr = listener.local_addr().expect("peer addr");
    tokio::spawn(async move {
        while let Ok((mut sock, _)) = listener.accept().await {
            let data = Arc::clone(&payload);
            tokio::spawn(async move {
                loop {
                    let Ok((_, op, body)) = read_ed2k_pkt(&mut sock).await else {
                        break;
                    };
                    match op {
                        0x01 => {
                            let mut ans = Vec::with_capacity(32);
                            ans.extend_from_slice(&[0xAAu8; 16]);
                            ans.extend_from_slice(&0u32.to_le_bytes());
                            ans.extend_from_slice(&4662u16.to_le_bytes());
                            ans.extend_from_slice(&0u32.to_le_bytes());
                            ans.extend_from_slice(&0u32.to_le_bytes());
                            ans.extend_from_slice(&0u16.to_le_bytes());
                            if write_ed2k_pkt(&mut sock, 0xE3, 0x4C, &ans).await.is_err() {
                                break;
                            }
                        }
                        0x54 => {
                            let _ = write_ed2k_pkt(&mut sock, 0xE3, 0x55, &[]).await;
                        }
                        0x4F => {
                            let mut fs = Vec::with_capacity(18);
                            fs.extend_from_slice(&hash);
                            fs.extend_from_slice(&0u16.to_le_bytes());
                            let _ = write_ed2k_pkt(&mut sock, 0xE3, 0x50, &fs).await;
                        }
                        0x47 if body.len() >= 40 => {
                            for i in 0..3 {
                                let s = u32::from_le_bytes(
                                    body[16 + i * 4..20 + i * 4].try_into().unwrap(),
                                ) as usize;
                                let e = u32::from_le_bytes(
                                    body[28 + i * 4..32 + i * 4].try_into().unwrap(),
                                ) as usize;
                                if s >= e || s >= data.len() {
                                    continue;
                                }
                                let end_c = e.min(data.len());
                                let mut resp = Vec::with_capacity(24 + (end_c - s));
                                resp.extend_from_slice(&hash);
                                resp.extend_from_slice(&(s as u32).to_le_bytes());
                                resp.extend_from_slice(&(end_c as u32).to_le_bytes());
                                resp.extend_from_slice(&data[s..end_c]);
                                if write_ed2k_pkt(&mut sock, 0xE3, 0x46, &resp).await.is_err() {
                                    return;
                                }
                            }
                        }
                        0x56 => break,
                        _ => {}
                    }
                }
            });
        }
    });
    addr
}

async fn spawn_mock_ed2k_search_server(
    file_hash: [u8; 16],
    file_name: &'static str,
    file_size: u64,
    peer_addr: SocketAddr,
) -> (SocketAddr, Arc<AtomicBool>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind ed2k srv");
    let addr = listener.local_addr().expect("srv addr");
    let saw_search = Arc::new(AtomicBool::new(false));
    let saw_c = Arc::clone(&saw_search);

    tokio::spawn(async move {
        while let Ok((mut sock, _)) = listener.accept().await {
            let saw = Arc::clone(&saw_c);
            tokio::spawn(async move {
                loop {
                    let Ok((_, op, _)) = read_ed2k_pkt(&mut sock).await else {
                        break;
                    };
                    match op {
                        0x01 => {
                            let id_bytes = 100_000_000u32.to_le_bytes();
                            let _ = write_ed2k_pkt(&mut sock, 0xE3, 0x40, &id_bytes).await;
                        }
                        0x16 => {
                            // OP_SEARCHREQUEST -> 回复 OP_SEARCHRESULT
                            saw.store(true, Ordering::Relaxed);
                            let mut payload = Vec::new();
                            payload.extend_from_slice(&1u32.to_le_bytes());
                            payload.extend_from_slice(&file_hash);
                            let ip_le = u32::from_le_bytes([127, 0, 0, 1]);
                            payload.extend_from_slice(&ip_le.to_le_bytes());
                            payload.extend_from_slice(&peer_addr.port().to_le_bytes());
                            payload.extend_from_slice(&3u32.to_le_bytes());
                            payload.push(0x80 | 0x02);
                            payload.push(0x01); // FT_FILENAME
                            let nb = file_name.as_bytes();
                            payload.extend_from_slice(&(nb.len() as u16).to_le_bytes());
                            payload.extend_from_slice(nb);
                            payload.push(0x80 | 0x03);
                            payload.push(0x02); // FT_FILESIZE
                            payload.extend_from_slice(&(file_size as u32).to_le_bytes());
                            payload.push(0x80 | 0x03);
                            payload.push(0x15); // FT_SOURCES
                            payload.extend_from_slice(&12u32.to_le_bytes());
                            let _ = write_ed2k_pkt(&mut sock, 0xE3, 0x33, &payload).await;
                        }
                        0x19 => {
                            let mut found = Vec::with_capacity(23);
                            found.extend_from_slice(&file_hash);
                            found.push(1);
                            found.extend_from_slice(&[127, 0, 0, 1]);
                            found.extend_from_slice(&peer_addr.port().to_le_bytes());
                            let _ = write_ed2k_pkt(&mut sock, 0xE3, 0x42, &found).await;
                        }
                        _ => {}
                    }
                }
            });
        }
    });
    (addr, saw_search)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_http_low_speed_cross_protocol_ed2k_search_and_hybrid_download() {
    let (payload, sha256_hex) = make_payload(1024 * 1024); // 1 MB
    let md4 = md4_digest(&payload);
    let peer_addr = spawn_mock_ed2k_peer(Arc::clone(&payload), md4).await;
    let (srv_addr, saw_search) =
        spawn_mock_ed2k_search_server(md4, "hybrid_ed2k.bin", payload.len() as u64, peer_addr)
            .await;

    let slow_http_addr = spawn_http_server(
        Arc::clone(&payload),
        Some((16 * 1024, Duration::from_millis(250))), // ~64 KB/s 慢源
        Vec::new(),
    )
    .await;

    let temp_dir = TempDir::new().expect("temp dir");
    let storage = Storage::open(temp_dir.path().join("p2sp_ed2k.db")).expect("open db");
    let save_dir = temp_dir.path().join("downloads");

    let (engine, mut events) = DownloadManager::spawn(
        storage,
        ManagerConfig {
            max_concurrent_tasks: 2,
            default_save_dir: Some(save_dir.clone()),
            disable_bt_dht: true,
            auto_p2sp_accelerate: true,
            target_bandwidth_mbps: 100,
            p2sp_trigger_delay: Duration::from_millis(300),
            ed2k_config: Some(Ed2kRuntimeConfig {
                servers: vec![srv_addr.to_string()],
                ..Default::default()
            }),
            ..Default::default()
        },
    )
    .expect("spawn manager");

    let mut req = CreateTaskReq::new(format!("http://{slow_http_addr}/hybrid_ed2k.bin"));
    req.save_dir = Some(save_dir);
    req.max_threads = Some(1);
    req.expected_checksum = Some((ChecksumAlgo::Sha256, sha256_hex));

    let created = engine.create_task(req).await.expect("create task");
    let mut saw_ed2k_hybrid_log = false;
    let mut finished = None;

    let deadline = tokio::time::Instant::now() + Duration::from_secs(20);
    while tokio::time::Instant::now() < deadline {
        let Some(ev) = tokio::time::timeout(Duration::from_secs(10), events.recv())
            .await
            .ok()
            .flatten()
        else {
            break;
        };
        match ev {
            EngineEvent::WorkerLog { message, .. } => {
                if message.contains("跨协议 eD2k 命中同文件") {
                    saw_ed2k_hybrid_log = true;
                }
            }
            EngineEvent::TaskUpdated(t)
                if t.id == created.id && matches!(t.status, TaskStatus::Completed | TaskStatus::Failed) =>
            {
                finished = Some(t);
                break;
            }
            _ => {}
        }
    }

    let done = finished.expect("task done");
    assert_eq!(done.status, TaskStatus::Completed, "err={:?}", done.error_message);
    assert!(saw_search.load(Ordering::Relaxed), "应向 eD2k 服务器发起 OP_SEARCHREQUEST");
    assert!(saw_ed2k_hybrid_log, "应通过 4 KB 重叠校验并接入跨协议 eD2k P2P 加速");
    assert_eq!(std::fs::read(done.target_path()).expect("read output"), *payload);

    let _ = engine.send(UiCommand::Shutdown);
}

async fn spawn_mock_bt_tracker(peer_addr: SocketAddr) -> SocketAddr {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind tracker");
    let addr = listener.local_addr().expect("tracker addr");
    tokio::spawn(async move {
        while let Ok((mut sock, _)) = listener.accept().await {
            tokio::spawn(async move {
                let mut buf = [0u8; 2048];
                let _ = sock.read(&mut buf).await;
                let mut body = Vec::new();
                body.extend_from_slice(b"d8:intervali60e5:peers6:");
                body.extend_from_slice(&[127, 0, 0, 1]);
                body.extend_from_slice(&peer_addr.port().to_be_bytes());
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
    addr
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_http_low_speed_companion_torrent_bt_p2p_hybrid_download() {
    let (payload, sha256_hex) = make_payload(1024 * 1024); // 1 MB
    let temp_dir = TempDir::new().expect("temp dir");
    let seeder_dir = temp_dir.path().join("seeder");
    std::fs::create_dir_all(&seeder_dir).expect("mkdir seeder");
    let seed_file = seeder_dir.join("companion_file.bin");
    std::fs::write(&seed_file, payload.as_slice()).expect("write seed");

    let seeder = Session::new_with_opts(
        seeder_dir,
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
    let seeder_addr = seeder.listen_addr().expect("seeder addr");
    let tracker_addr = spawn_mock_bt_tracker(seeder_addr).await;

    let (created_meta, seed_handle) = seeder
        .create_and_serve_torrent(
            &seed_file,
            CreateTorrentOptions {
                name: Some("companion_file.bin"),
                trackers: vec![format!("http://{tracker_addr}/announce")],
                piece_length: Some(64 * 1024),
            },
        )
        .await
        .expect("create torrent");
    seed_handle.wait_until_initialized().await.expect("seeder init");
    let torrent_bytes = created_meta.as_bytes().expect("torrent bytes");

    let slow_http_addr = spawn_http_server(
        Arc::clone(&payload),
        Some((16 * 1024, Duration::from_millis(250))),
        vec![(
            "/companion_file.bin.torrent".to_string(),
            torrent_bytes.to_vec(),
            "application/x-bittorrent",
        )],
    )
    .await;

    let storage = Storage::open(temp_dir.path().join("p2sp_bt.db")).expect("open db");
    let save_dir = temp_dir.path().join("downloads");

    let (engine, mut events) = DownloadManager::spawn(
        storage,
        ManagerConfig {
            max_concurrent_tasks: 2,
            default_save_dir: Some(save_dir.clone()),
            bt_session_dir: Some(temp_dir.path().join("bt_client")),
            disable_bt_dht: true,
            auto_p2sp_accelerate: true,
            target_bandwidth_mbps: 100,
            p2sp_trigger_delay: Duration::from_millis(300),
            ..Default::default()
        },
    )
    .expect("spawn manager");

    let mut req = CreateTaskReq::new(format!("http://{slow_http_addr}/companion_file.bin"));
    req.save_dir = Some(save_dir);
    req.max_threads = Some(1);
    req.expected_checksum = Some((ChecksumAlgo::Sha256, sha256_hex));

    let created = engine.create_task(req).await.expect("create task");
    let mut saw_bt_hybrid_log = false;
    let mut finished = None;

    let deadline = tokio::time::Instant::now() + Duration::from_secs(20);
    while tokio::time::Instant::now() < deadline {
        let Some(ev) = tokio::time::timeout(Duration::from_secs(10), events.recv())
            .await
            .ok()
            .flatten()
        else {
            break;
        };
        match ev {
            EngineEvent::WorkerLog { message, .. } => {
                if message.contains("启动 BT P2P 跨协议混合校验下载") {
                    saw_bt_hybrid_log = true;
                }
            }
            EngineEvent::TaskUpdated(t)
                if t.id == created.id && matches!(t.status, TaskStatus::Completed | TaskStatus::Failed) =>
            {
                finished = Some(t);
                break;
            }
            _ => {}
        }
    }

    let done = finished.expect("task done");
    assert_eq!(done.status, TaskStatus::Completed, "err={:?}", done.error_message);
    assert!(saw_bt_hybrid_log, "应探测到伴随 .torrent 并启动 BT P2P 混合下载");
    assert_eq!(std::fs::read(done.target_path()).expect("read output"), *payload);

    let _ = engine.send(UiCommand::Shutdown);
    seeder.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_bt_low_speed_bep19_webseed_loopback_peer_acceleration() {
    let (payload, sha256_hex) = make_payload(512 * 1024); // 512 KB
    let webseed_addr = spawn_http_server(Arc::clone(&payload), None, Vec::new()).await;

    let temp_dir = TempDir::new().expect("temp dir");
    let gen_dir = temp_dir.path().join("gen");
    std::fs::create_dir_all(&gen_dir).expect("mkdir gen");
    let seed_file = gen_dir.join("webseed_iso.bin");
    std::fs::write(&seed_file, payload.as_slice()).expect("write seed");

    // 仅用来生成 .torrent，随后立即停止做种节点（确保 P2P Peer 数为 0，100% 由 BEP-0019 WebSeed 供给）
    let gen_session = Session::new_with_opts(
        gen_dir,
        SessionOptions {
            dht: None,
            persistence: None,
            fastresume: false,
            disable_trackers: true,
            disable_local_service_discovery: true,
            ipv4_only: true,
            listen: None,
            ..Default::default()
        },
    )
    .await
    .expect("start gen session");
    let (created_meta, _) = gen_session
        .create_and_serve_torrent(
            &seed_file,
            CreateTorrentOptions {
                name: Some("webseed_iso.bin"),
                trackers: Vec::new(),
                piece_length: Some(64 * 1024),
            },
        )
        .await
        .expect("create torrent");
    let base_bytes = created_meta.as_bytes().expect("bytes");
    gen_session.stop().await;

    let with_ws = append_bencode_url_list(
        &base_bytes,
        &[format!("http://{webseed_addr}/webseed_iso.bin")],
    )
    .expect("append url-list");
    let torrent_path = temp_dir.path().join("webseed_iso.torrent");
    std::fs::write(&torrent_path, with_ws).expect("write torrent");

    let storage = Storage::open(temp_dir.path().join("bt_ws.db")).expect("open db");
    let save_dir = temp_dir.path().join("downloads");

    let (engine, mut events) = DownloadManager::spawn(
        storage,
        ManagerConfig {
            max_concurrent_tasks: 2,
            default_save_dir: Some(save_dir.clone()),
            bt_session_dir: Some(temp_dir.path().join("bt_ws_client")),
            disable_bt_dht: true,
            auto_p2sp_accelerate: true,
            target_bandwidth_mbps: 100,
            p2sp_trigger_delay: Duration::from_millis(300),
            ..Default::default()
        },
    )
    .expect("spawn manager");

    let mut req = CreateTaskReq::new(torrent_path.to_string_lossy().into_owned());
    req.save_dir = Some(save_dir);
    req.expected_checksum = Some((ChecksumAlgo::Sha256, sha256_hex));

    let created = engine.create_task(req).await.expect("create bt ws task");
    let mut saw_ws_log = false;
    let mut finished = None;

    let deadline = tokio::time::Instant::now() + Duration::from_secs(20);
    while tokio::time::Instant::now() < deadline {
        let Some(ev) = tokio::time::timeout(Duration::from_secs(10), events.recv())
            .await
            .ok()
            .flatten()
        else {
            break;
        };
        match ev {
            EngineEvent::WorkerLog { message, .. } => {
                if message.contains("BEP-0019 WebSeed") {
                    saw_ws_log = true;
                }
            }
            EngineEvent::TaskUpdated(t)
                if t.id == created.id && matches!(t.status, TaskStatus::Completed | TaskStatus::Failed) =>
            {
                finished = Some(t);
                break;
            }
            _ => {}
        }
    }

    let done = finished.expect("bt ws finished");
    assert_eq!(done.status, TaskStatus::Completed, "err={:?}", done.error_message);
    assert!(saw_ws_log, "应激活 BEP-0019 WebSeed 回环加速源");
    let final_file = done.target_path().join("webseed_iso.bin");
    let temp_file = done.target_path().join("webseed_iso.bin.fg!");
    assert!(final_file.is_file(), "完成后应重命名为 webseed_iso.bin");
    assert!(!temp_file.exists(), "完成后不应残留 .fg! 文件");
    assert_eq!(std::fs::read(&final_file).expect("read ws output"), *payload);

    let _ = engine.send(UiCommand::Shutdown);
}
