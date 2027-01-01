use neojet_core::{
    CreateTaskReq, DownloadManager, EngineEvent, ManagerConfig, Storage, TaskStatus,
};
use sha2::{Digest, Sha256};
use std::net::SocketAddr;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tempfile::TempDir;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

fn make_deterministic_payload(size: usize) -> Vec<u8> {
    let mut data = vec![0u8; size];
    let mut x: u64 = 0x9E37_79B9_7F4A_7C15;
    for b in &mut data {
        x = x.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
        *b = (x >> 33) as u8;
    }
    data
}

fn sha256_hex(bytes: &[u8]) -> String {
    let mut hasher = Sha256::new();
    hasher.update(bytes);
    format!("{:x}", hasher.finalize())
}

fn parse_range_header(req: &str, total: usize) -> Option<(usize, usize)> {
    for line in req.lines() {
        let lower = line.to_ascii_lowercase();
        if let Some(rest) = lower.strip_prefix("range:") {
            let spec = rest.trim().strip_prefix("bytes=")?;
            let (s_str, e_str) = spec.split_once('-')?;
            let start = s_str.trim().parse::<usize>().ok()?;
            let end = if e_str.trim().is_empty() {
                total.saturating_sub(1)
            } else {
                e_str.trim().parse::<usize>().ok()?.min(total.saturating_sub(1))
            };
            if start <= end && start < total {
                return Some((start, end));
            }
        }
    }
    None
}

async fn read_http_request(stream: &mut TcpStream) -> Option<String> {
    let mut buf = vec![0u8; 4096];
    let mut total = 0usize;
    loop {
        let n = stream.read(&mut buf[total..]).await.ok()?;
        if n == 0 {
            return None;
        }
        total += n;
        if buf[..total].windows(4).any(|w| w == b"\r\n\r\n") || total == buf.len() {
            break;
        }
    }
    Some(String::from_utf8_lossy(&buf[..total]).into_owned())
}

struct MockRangeStats {
    active_streams: AtomicUsize,
    peak_active_streams: AtomicUsize,
    non_probe_requests: AtomicUsize,
    rejected_429_count: AtomicUsize,
}

async fn spawn_throttled_range_server(
    payload: Arc<Vec<u8>>,
    bytes_per_tick: usize,
    tick_delay: Duration,
    max_concurrent_before_429: Option<usize>,
) -> (SocketAddr, Arc<MockRangeStats>, tokio::task::JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind mock server");
    let addr = listener.local_addr().expect("local addr");
    let stats = Arc::new(MockRangeStats {
        active_streams: AtomicUsize::new(0),
        peak_active_streams: AtomicUsize::new(0),
        non_probe_requests: AtomicUsize::new(0),
        rejected_429_count: AtomicUsize::new(0),
    });
    let stats_srv = Arc::clone(&stats);

    let handle = tokio::spawn(async move {
        loop {
            let Ok((mut stream, _)) = listener.accept().await else {
                break;
            };
            let _ = stream.set_nodelay(true);
            let data = Arc::clone(&payload);
            let st = Arc::clone(&stats_srv);

            tokio::spawn(async move {
                loop {
                    let Some(req) = read_http_request(&mut stream).await else {
                        break;
                    };
                    let total = data.len();
                    let range_opt = parse_range_header(&req, total);
                    let (start, end, is_partial) = match range_opt {
                        Some((s, e)) => (s, e, true),
                        None => (0, total.saturating_sub(1), false),
                    };
                    let len = end.saturating_sub(start) + 1;
                    let is_probe = is_partial && start == 0 && end == 0;

                    if !is_probe {
                        st.non_probe_requests.fetch_add(1, Ordering::Relaxed);
                        if let Some(limit) = max_concurrent_before_429 {
                            let cur = st.active_streams.load(Ordering::SeqCst);
                            if cur >= limit {
                                st.rejected_429_count.fetch_add(1, Ordering::Relaxed);
                                let resp = "HTTP/1.1 429 Too Many Requests\r\nContent-Length: 0\r\nConnection: close\r\n\r\n";
                                let _ = stream.write_all(resp.as_bytes()).await;
                                break;
                            }
                        }

                        let active_now = st.active_streams.fetch_add(1, Ordering::SeqCst) + 1;
                        let _ = st.peak_active_streams.fetch_max(active_now, Ordering::SeqCst);

                        let hdr = if is_partial {
                            format!(
                                "HTTP/1.1 206 Partial Content\r\nAccept-Ranges: bytes\r\nContent-Length: {len}\r\nContent-Range: bytes {start}-{end}/{total}\r\nConnection: keep-alive\r\n\r\n"
                            )
                        } else {
                            format!(
                                "HTTP/1.1 200 OK\r\nAccept-Ranges: bytes\r\nContent-Length: {len}\r\nConnection: keep-alive\r\n\r\n"
                            )
                        };
                        let write_ok = stream.write_all(hdr.as_bytes()).await.is_ok();
                        if write_ok {
                            let mut pos = start;
                            let end_incl = end;
                            while pos <= end_incl {
                                let take = bytes_per_tick.min(end_incl - pos + 1);
                                if stream.write_all(&data[pos..pos + take]).await.is_err() {
                                    break;
                                }
                                pos += take;
                                if !tick_delay.is_zero() && pos <= end_incl {
                                    tokio::time::sleep(tick_delay).await;
                                }
                            }
                        }
                        st.active_streams.fetch_sub(1, Ordering::SeqCst);
                    } else {
                        let hdr = format!(
                            "HTTP/1.1 206 Partial Content\r\nAccept-Ranges: bytes\r\nContent-Length: 1\r\nContent-Range: bytes 0-0/{total}\r\nConnection: close\r\n\r\n"
                        );
                        let _ = stream.write_all(hdr.as_bytes()).await;
                        let _ = stream.write_all(&data[..1]).await;
                        break;
                    }
                }
            });
        }
    });

    (addr, stats, handle)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_adaptive_threads_scales_up_on_per_connection_throttled_server() {
    let payload = Arc::new(make_deterministic_payload(24 * 1024 * 1024));
    let expected_sha = sha256_hex(&payload);
    // 单连接限速约 1 MB/s (64KB / 60ms)，总目标 100 Mbps (12.5 MB/s)，24 MB 文件档位: 初始 4 -> 上限 12
    let (addr, stats, srv_handle) = spawn_throttled_range_server(
        Arc::clone(&payload),
        64 * 1024,
        Duration::from_millis(60),
        None,
    )
    .await;

    let tmp = TempDir::new().expect("temp dir");
    let storage = Storage::open(tmp.path().join("test.db")).expect("open db");
    let cfg = ManagerConfig {
        default_save_dir: Some(tmp.path().to_path_buf()),
        auto_p2sp_accelerate: false,
        adaptive_threads: true,
        adaptive_max_threads: 12,
        target_bandwidth_mbps: 100,
        adaptive_eval_interval: Duration::from_millis(350),
        ..Default::default()
    };
    let (engine, mut events) = DownloadManager::spawn(storage, cfg).expect("spawn manager");

    let mut req = CreateTaskReq::new(format!("http://{addr}/adaptive_scale.bin"));
    req.max_threads = None;
    req.auto_threads = None;
    let task = engine.create_task(req).await.expect("create task");
    assert!(task.auto_threads);

    let mut saw_scale_up_log = false;
    let mut final_status = task.status;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    while tokio::time::Instant::now() < deadline {
        match tokio::time::timeout(Duration::from_secs(5), events.recv()).await {
            Ok(Some(EngineEvent::WorkerLog { task_id, message, .. })) if task_id == task.id => {
                if message.contains("自动扩容并发线程") {
                    saw_scale_up_log = true;
                }
            }
            Ok(Some(EngineEvent::TaskUpdated(updated))) if updated.id == task.id => {
                final_status = updated.status;
                if matches!(final_status, TaskStatus::Completed | TaskStatus::Failed) {
                    break;
                }
            }
            Ok(Some(_)) => {}
            _ => break,
        }
    }

    srv_handle.abort();
    assert_eq!(final_status, TaskStatus::Completed, "adaptive scale-up task should complete");
    assert!(saw_scale_up_log, "expected adaptive AIMD scale-up worker log");
    let peak = stats.peak_active_streams.load(Ordering::SeqCst);
    assert!(
        peak >= 8,
        "expected live adaptive scale-up from initial 4 threads to >= 8 concurrent streams, got peak={peak}"
    );

    let downloaded = std::fs::read(tmp.path().join("adaptive_scale.bin")).expect("read file");
    assert_eq!(downloaded.len(), payload.len());
    assert_eq!(sha256_hex(&downloaded), expected_sha);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_adaptive_threads_small_file_uses_single_thread() {
    let payload = Arc::new(make_deterministic_payload(1024 * 1024));
    let expected_sha = sha256_hex(&payload);
    let (addr, stats, srv_handle) =
        spawn_throttled_range_server(Arc::clone(&payload), 256 * 1024, Duration::ZERO, None).await;

    let tmp = TempDir::new().expect("temp dir");
    let storage = Storage::open(tmp.path().join("test.db")).expect("open db");
    let cfg = ManagerConfig {
        default_save_dir: Some(tmp.path().to_path_buf()),
        auto_p2sp_accelerate: false,
        adaptive_threads: true,
        adaptive_max_threads: 32,
        target_bandwidth_mbps: 100,
        adaptive_eval_interval: Duration::from_millis(350),
        ..Default::default()
    };
    let (engine, mut events) = DownloadManager::spawn(storage, cfg).expect("spawn manager");

    let mut req = CreateTaskReq::new(format!("http://{addr}/small_1mb.bin"));
    req.max_threads = None;
    req.auto_threads = None;
    let task = engine.create_task(req).await.expect("create task");
    assert!(task.auto_threads);

    let mut final_status = task.status;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(15);
    while tokio::time::Instant::now() < deadline {
        match tokio::time::timeout(Duration::from_secs(5), events.recv()).await {
            Ok(Some(EngineEvent::TaskUpdated(updated))) if updated.id == task.id => {
                final_status = updated.status;
                if matches!(final_status, TaskStatus::Completed | TaskStatus::Failed) {
                    break;
                }
            }
            Ok(Some(_)) => {}
            _ => break,
        }
    }

    srv_handle.abort();
    assert_eq!(final_status, TaskStatus::Completed);
    assert_eq!(
        stats.non_probe_requests.load(Ordering::SeqCst),
        1,
        "1 MB file (< 2 MB tier) should only open 1 transfer connection"
    );
    let downloaded = std::fs::read(tmp.path().join("small_1mb.bin")).expect("read file");
    assert_eq!(sha256_hex(&downloaded), expected_sha);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_adaptive_threads_429_rate_limit_congestion_backoff() {
    let payload = Arc::new(make_deterministic_payload(18 * 1024 * 1024));
    let expected_sha = sha256_hex(&payload);
    // 超过 2 条并发连接即返回 HTTP 429 Too Many Requests；初始 4 线程应触发限流收缩且任务不失败
    let (addr, stats, srv_handle) = spawn_throttled_range_server(
        Arc::clone(&payload),
        128 * 1024,
        Duration::from_millis(8),
        Some(2),
    )
    .await;

    let tmp = TempDir::new().expect("temp dir");
    let storage = Storage::open(tmp.path().join("test.db")).expect("open db");
    let cfg = ManagerConfig {
        default_save_dir: Some(tmp.path().to_path_buf()),
        auto_p2sp_accelerate: false,
        adaptive_threads: true,
        adaptive_max_threads: 12,
        target_bandwidth_mbps: 100,
        adaptive_eval_interval: Duration::from_millis(350),
        ..Default::default()
    };
    let (engine, mut events) = DownloadManager::spawn(storage, cfg).expect("spawn manager");

    let mut req = CreateTaskReq::new(format!("http://{addr}/limited_429.bin"));
    req.max_threads = None;
    req.auto_threads = None;
    let task = engine.create_task(req).await.expect("create task");
    assert!(task.auto_threads);

    let mut saw_backoff_log = false;
    let mut final_status = task.status;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    while tokio::time::Instant::now() < deadline {
        match tokio::time::timeout(Duration::from_secs(5), events.recv()).await {
            Ok(Some(EngineEvent::WorkerLog { task_id, message, .. })) if task_id == task.id => {
                if message.contains("429") || message.contains("收缩") {
                    saw_backoff_log = true;
                }
            }
            Ok(Some(EngineEvent::TaskUpdated(updated))) if updated.id == task.id => {
                final_status = updated.status;
                if matches!(final_status, TaskStatus::Completed | TaskStatus::Failed) {
                    break;
                }
            }
            Ok(Some(_)) => {}
            _ => break,
        }
    }

    srv_handle.abort();
    assert_eq!(final_status, TaskStatus::Completed, "429-throttled task must still succeed");
    assert!(
        stats.rejected_429_count.load(Ordering::SeqCst) > 0,
        "mock server should have emitted at least one HTTP 429"
    );
    assert!(saw_backoff_log, "expected congestion backoff log on HTTP 429");

    let downloaded = std::fs::read(tmp.path().join("limited_429.bin")).expect("read file");
    assert_eq!(downloaded.len(), payload.len());
    assert_eq!(sha256_hex(&downloaded), expected_sha);
}
