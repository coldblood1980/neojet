use crate::error::{CoreError, CoreResult};
use crate::http_driver::tokio_util_cancel::CancelToken;
use crate::model::{
    DownloadTask, Segment, SegmentStatus, TaskId, MAX_EXTRA_BT_TRACKERS,
    parse_subscription_trackers_body, validate_single_tracker_url,
    validate_tracker_subscription_url,
};
use crate::protocol::{EngineEvent, LogLevel};
use chrono::Utc;
use futures_util::StreamExt;
use librqbit::api::TorrentIdOrHash;
use librqbit::dht::DhtPersistenceConfig;
use librqbit::{
    AddTorrent, AddTorrentOptions, Api, ConnectionOptions, DhtSessionConfig, ListenerMode,
    ListenerOptions, ManagedTorrent, Session, SessionOptions, TorrentStatsState,
};
use percent_encoding::percent_decode_str;
use std::collections::HashSet;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::sync::mpsc::UnboundedSender;
use tokio::sync::OnceCell;

const MAX_BT_DISPLAY_BUCKETS: usize = 240;
const MAX_TRACKER_SUB_BYTES: usize = 2 * 1024 * 1024;

#[derive(Debug, Clone, Default)]
pub struct BtLiveSnapshot {
    pub downloaded_bytes: u64,
    pub total_bytes: Option<u64>,
    pub uploaded_bytes: u64,
    pub download_speed_bps: u64,
    pub upload_speed_bps: u64,
    pub connected_peers: u32,
    pub seen_peers: u32,
    pub segments: Vec<Segment>,
}

/// 供 `DownloadManager` 100ms Tick 无锁/低开销采样的 BT 任务实时状态表
#[derive(Default)]
pub struct SharedBtProgress {
    inner: Mutex<BtLiveSnapshot>,
}

impl SharedBtProgress {
    pub fn new() -> Arc<Self> {
        Arc::new(Self::default())
    }

    pub fn update(&self, snap: BtLiveSnapshot) {
        if let Ok(mut g) = self.inner.lock() {
            *g = snap;
        }
    }

    pub fn snapshot(&self) -> BtLiveSnapshot {
        self.inner
            .lock()
            .map(|g| g.clone())
            .unwrap_or_default()
    }
}

#[derive(Debug, Clone)]
pub struct BtResolvedMeta {
    pub display_name: String,
    pub info_hash: String,
    pub total_bytes: Option<u64>,
}

/// 懒加载的全局共享 `librqbit::Session` 宿主（仅当用户首次执行 BT / 磁力任务时按需初始化 DHT 与监听端口）
#[derive(Clone)]
pub struct BtSessionManager {
    cell: Arc<OnceCell<Arc<Session>>>,
    session_dir: PathBuf,
    disable_dht: bool,
    socks_proxy_url: Arc<Mutex<Option<String>>>,
    extra_trackers: Arc<Mutex<Vec<String>>>,
}

impl BtSessionManager {
    pub fn new(session_dir: PathBuf, disable_dht: bool, socks_proxy_url: Option<String>) -> Self {
        Self {
            cell: Arc::new(OnceCell::new()),
            session_dir,
            disable_dht,
            socks_proxy_url: Arc::new(Mutex::new(socks_proxy_url)),
            extra_trackers: Arc::new(Mutex::new(Vec::new())),
        }
    }

    pub fn update_socks_proxy(&self, socks_proxy_url: Option<String>) {
        if let Ok(mut guard) = self.socks_proxy_url.lock() {
            *guard = socks_proxy_url;
        }
    }

    pub fn set_extra_trackers(&self, trackers: Vec<String>) {
        if let Ok(mut guard) = self.extra_trackers.lock() {
            *guard = trackers;
        }
    }

    pub fn extra_trackers(&self) -> Vec<String> {
        self.extra_trackers
            .lock()
            .map(|g| g.clone())
            .unwrap_or_default()
    }

    pub async fn get_or_init(&self) -> CoreResult<Arc<Session>> {
        let dir = self.session_dir.clone();
        let disable_dht = self.disable_dht;
        let socks_url = self
            .socks_proxy_url
            .lock()
            .ok()
            .and_then(|g| g.clone());

        self.cell
            .get_or_try_init(|| async move {
                let _ = std::fs::create_dir_all(&dir);

                let dht_cfg = if disable_dht {
                    None
                } else {
                    Some(DhtSessionConfig {
                        bootstrap_addrs: None,
                        port: None,
                        persistence: Some(DhtPersistenceConfig {
                            dump_interval: Some(Duration::from_secs(60)),
                            config_filename: Some(dir.join("dht_routing.json")),
                        }),
                    })
                };

                let opts = SessionOptions {
                    dht: dht_cfg,
                    persistence: None,
                    fastresume: false,
                    listen: Some(ListenerOptions {
                        mode: if disable_dht {
                            ListenerMode::TcpOnly
                        } else {
                            ListenerMode::TcpAndUtp
                        },
                        listen_addr: ([0, 0, 0, 0], 0).into(),
                        enable_upnp_port_forwarding: false,
                        ipv4_only: disable_dht,
                        ..Default::default()
                    }),
                    connect: socks_url.clone().map(|url| ConnectionOptions {
                        proxy_url: Some(url),
                        enable_tcp: true,
                        peer_opts: None,
                    }),
                    disable_local_service_discovery: disable_dht,
                    ipv4_only: disable_dht,
                    client_name_and_version: Some(concat!("Neojet ", env!("CARGO_PKG_VERSION")).into()),
                    ..Default::default()
                };

                match Session::new_with_opts(dir.clone(), opts).await {
                    Ok(s) => Ok(s),
                    Err(first_err) if !disable_dht => {
                        tracing::warn!(
                            "初始化持久化双栈 BT Session 失败 ({first_err:#})，回退无状态 IPv4 模式"
                        );
                        let fallback_opts = SessionOptions {
                            dht: Some(DhtSessionConfig {
                                bootstrap_addrs: None,
                                port: None,
                                persistence: None,
                            }),
                            persistence: None,
                            listen: Some(ListenerOptions {
                                mode: ListenerMode::TcpOnly,
                                listen_addr: ([0, 0, 0, 0], 0).into(),
                                enable_upnp_port_forwarding: false,
                                ipv4_only: true,
                                ..Default::default()
                            }),
                            connect: socks_url.map(|url| ConnectionOptions {
                                proxy_url: Some(url),
                                enable_tcp: true,
                                peer_opts: None,
                            }),
                            ipv4_only: true,
                            client_name_and_version: Some(concat!("Neojet ", env!("CARGO_PKG_VERSION")).into()),
                            ..Default::default()
                        };
                        Session::new_with_opts(dir, fallback_opts)
                            .await
                            .map_err(|e| CoreError::BitTorrent(format!("BT 引擎初始化失败: {e:#}")))
                    }
                    Err(e) => Err(CoreError::BitTorrent(format!("BT 引擎初始化失败: {e:#}"))),
                }
            })
            .await
            .cloned()
    }

    pub async fn shutdown(&self) {
        if let Some(session) = self.cell.get() {
            session.stop().await;
        }
    }
}

/// 从磁力链接提取预览名称 (`dn=`) 或 `btih` 短哈希作为初始占位文件名
pub fn extract_provisional_bt_name(raw_target: &str) -> String {
    let trimmed = raw_target.trim();
    let lower = trimmed.to_ascii_lowercase();

    if lower.starts_with("magnet:") {
        if let Some((_, query)) = trimmed.split_once('?') {
            let mut btih_short: Option<String> = None;
            for pair in query.split('&') {
                if let Some((k, v)) = pair.split_once('=') {
                    if k.eq_ignore_ascii_case("dn") && !v.is_empty() {
                        let plus_fixed = v.replace('+', " ");
                        let decoded = percent_decode_str(&plus_fixed)
                            .decode_utf8_lossy()
                            .trim()
                            .to_string();
                        if !decoded.is_empty() {
                            return decoded;
                        }
                    } else if k.eq_ignore_ascii_case("xt") {
                        if let Some(hash) = v.rsplit(':').next() {
                            let clean: String = hash.chars().take(12).collect();
                            if !clean.is_empty() {
                                btih_short = Some(clean);
                            }
                        }
                    }
                }
            }
            if let Some(h) = btih_short {
                return format!("magnet_{h}");
            }
        }
        return format!("magnet_{}", Utc::now().timestamp());
    }

    let local_path = strip_file_uri_prefix(trimmed);
    Path::new(&local_path)
        .file_stem()
        .and_then(|s| s.to_str())
        .map(|s| percent_decode_str(s).decode_utf8_lossy().into_owned())
        .filter(|s| !s.trim().is_empty())
        .unwrap_or_else(|| format!("torrent_{}", Utc::now().timestamp()))
}

/// 从磁力链接 `x.pe=` 参数或 `mirror_urls` 中的 `ip:port` 提取直连初始 Peer 列表（支持 BEP-0009）
pub fn extract_initial_peers(raw_target: &str, extra_mirrors: &[String]) -> Vec<SocketAddr> {
    let mut peers = Vec::new();
    let trimmed = raw_target.trim();

    if trimmed.to_ascii_lowercase().starts_with("magnet:") {
        if let Some((_, query)) = trimmed.split_once('?') {
            for pair in query.split('&') {
                if let Some((k, v)) = pair.split_once('=') {
                    if k.eq_ignore_ascii_case("x.pe") || k.eq_ignore_ascii_case("pe") {
                        let decoded = percent_decode_str(v).decode_utf8_lossy();
                        if let Ok(addr) = decoded.trim().parse::<SocketAddr>() {
                            if !peers.contains(&addr) {
                                peers.push(addr);
                            }
                        }
                    }
                }
            }
        }
    }

    for item in extra_mirrors {
        let candidate = item
            .trim()
            .trim_start_matches("peer://")
            .trim_start_matches("bt://");
        if let Ok(addr) = candidate.parse::<SocketAddr>() {
            if !peers.contains(&addr) {
                peers.push(addr);
            }
        }
    }

    peers
}

fn strip_file_uri_prefix(raw: &str) -> String {
    let trimmed = raw.trim();
    if trimmed.to_ascii_lowercase().starts_with("file://") {
        if let Ok(u) = url::Url::parse(trimmed) {
            if let Ok(p) = u.to_file_path() {
                return p.to_string_lossy().into_owned();
            }
        }
    }
    trimmed.trim_matches('"').to_string()
}

/// 合并单任务附加 Tracker（`mirror_urls`）与全局订阅/自定义 Tracker，校验并去重
pub fn merge_task_and_global_trackers(
    task_mirrors: &[String],
    global_trackers: &[String],
) -> Vec<String> {
    let mut out = Vec::new();
    let mut seen = HashSet::new();
    for raw in task_mirrors.iter().chain(global_trackers.iter()) {
        if let Ok(valid) = validate_single_tracker_url(raw) {
            if seen.insert(valid.clone()) {
                out.push(valid);
                if out.len() >= MAX_EXTRA_BT_TRACKERS {
                    break;
                }
            }
        }
    }
    out
}

/// 将额外 Tracker 作为 `&tr=` 参数注入磁力链接（弥补 `librqbit` 9.x 在 Magnet 分支忽略 `AddTorrentOptions::trackers` 的限制）
pub fn augment_magnet_with_trackers(magnet_uri: &str, extra_trackers: &[String]) -> String {
    if extra_trackers.is_empty() {
        return magnet_uri.to_string();
    }
    let mut existing = HashSet::new();
    if let Ok(parsed) = url::Url::parse(magnet_uri) {
        for (k, v) in parsed.query_pairs() {
            if k.eq_ignore_ascii_case("tr") {
                existing.insert(v.trim().to_string());
            }
        }
    }

    let mut out = magnet_uri.to_string();
    let mut has_query = out.contains('?');
    for raw in extra_trackers {
        let tr = raw.trim();
        if tr.is_empty() || !existing.insert(tr.to_string()) {
            continue;
        }
        let encoded: String = url::form_urlencoded::byte_serialize(tr.as_bytes()).collect();
        out.push(if has_query { '&' } else { '?' });
        has_query = true;
        out.push_str("tr=");
        out.push_str(&encoded);
    }
    out
}

/// 拉取并解析远程 Tracker 订阅列表（遵循全局 HTTP 客户端与代理设置，限制最大响应 2 MB）
pub async fn fetch_tracker_subscription_list(
    client: &reqwest::Client,
    sub_url: &str,
) -> CoreResult<Vec<String>> {
    let clean_url = validate_tracker_subscription_url(sub_url).map_err(CoreError::BitTorrent)?;
    let resp = client
        .get(&clean_url)
        .timeout(Duration::from_secs(20))
        .send()
        .await
        .map_err(|e| CoreError::BitTorrent(format!("拉取订阅失败: {e}")))?;

    if !resp.status().is_success() {
        return Err(CoreError::BitTorrent(format!(
            "订阅服务器返回 HTTP {}",
            resp.status()
        )));
    }

    let mut bytes = Vec::new();
    let mut stream = resp.bytes_stream();
    while let Some(chunk_res) = stream.next().await {
        let chunk = chunk_res
            .map_err(|e| CoreError::BitTorrent(format!("读取订阅响应内容失败: {e}")))?;
        if bytes.len().saturating_add(chunk.len()) > MAX_TRACKER_SUB_BYTES {
            return Err(CoreError::BitTorrent(
                "订阅响应体积超过 2 MB 上限，请检查是否为纯文本 Tracker 列表".into(),
            ));
        }
        bytes.extend_from_slice(&chunk);
    }

    let body_text = String::from_utf8_lossy(&bytes);
    let trackers = parse_subscription_trackers_body(&body_text);
    if trackers.is_empty() {
        let lower = body_text.to_ascii_lowercase();
        if lower.contains("<html") || lower.contains("<!doctype html") {
            return Err(CoreError::BitTorrent(
                "订阅地址返回了 HTML 网页而非纯文本列表，请使用 raw 纯文本直链".into(),
            ));
        }
        return Err(CoreError::BitTorrent(
            "未从该订阅地址解析到任何有效的 http(s)/udp Tracker".into(),
        ));
    }

    Ok(trackers)
}

fn build_add_torrent_source(
    raw_target: &str,
    extra_trackers: &[String],
) -> CoreResult<AddTorrent<'static>> {
    let trimmed = raw_target.trim();
    let lower = trimmed.to_ascii_lowercase();

    if lower.starts_with("magnet:") {
        let augmented = augment_magnet_with_trackers(trimmed, extra_trackers);
        return Ok(AddTorrent::from_url(augmented));
    }

    if lower.starts_with("http://") || lower.starts_with("https://") {
        return Ok(AddTorrent::from_url(trimmed.to_string()));
    }

    if trimmed.len() == 40 && trimmed.bytes().all(|b| b.is_ascii_hexdigit()) {
        let base = format!("magnet:?xt=urn:btih:{trimmed}");
        let augmented = augment_magnet_with_trackers(&base, extra_trackers);
        return Ok(AddTorrent::from_url(augmented));
    }

    let path_str = strip_file_uri_prefix(trimmed);
    let bytes = std::fs::read(&path_str).map_err(|e| {
        CoreError::BitTorrent(format!("读取本地种子文件 '{path_str}' 失败: {e}"))
    })?;
    Ok(AddTorrent::from_bytes(bytes))
}

/// 将 `librqbit` 的 Piece 完成位图映射为最多 240 个虚拟 `Segment`，驱动 FlashGet 经典 240 格区块图实时点亮
pub fn map_bt_pieces_to_segments(
    api: &Api,
    handle: &Arc<ManagedTorrent>,
    total_bytes: u64,
    is_live_transferring: bool,
) -> Vec<Segment> {
    if total_bytes == 0 {
        return Vec::new();
    }

    let Ok((bf, total_pieces)) = api.api_dump_haves(TorrentIdOrHash::Id(handle.id())) else {
        return Vec::new();
    };
    if total_pieces == 0 {
        return Vec::new();
    }

    let buckets = (total_pieces as usize).clamp(1, MAX_BT_DISPLAY_BUCKETS);
    let mut segments = Vec::with_capacity(buckets);
    let mut marked_active_head = false;

    for b in 0..buckets {
        let p_start = (b * total_pieces as usize) / buckets;
        let p_end = (((b + 1) * total_pieces as usize) / buckets)
            .max(p_start + 1)
            .min(total_pieces as usize);
        let piece_span = (p_end - p_start).max(1);

        let mut have_cnt = 0usize;
        for p in p_start..p_end {
            if bf.get(p).as_deref() == Some(&true) {
                have_cnt += 1;
            }
        }

        let start_byte = (b as u64 * total_bytes) / (buckets as u64);
        let end_byte = if b + 1 == buckets {
            total_bytes - 1
        } else {
            (((b + 1) as u64 * total_bytes) / (buckets as u64))
                .saturating_sub(1)
                .max(start_byte)
        };
        let byte_span = end_byte - start_byte + 1;

        let (current_byte, status) = if have_cnt >= piece_span {
            (end_byte + 1, SegmentStatus::Completed)
        } else if have_cnt > 0 {
            let partial = ((byte_span as u128 * have_cnt as u128) / piece_span as u128) as u64;
            let cur = (start_byte + partial).min(end_byte);
            let st = if is_live_transferring {
                marked_active_head = true;
                SegmentStatus::Active
            } else {
                SegmentStatus::Pending
            };
            (cur, st)
        } else if is_live_transferring && !marked_active_head {
            marked_active_head = true;
            (start_byte, SegmentStatus::Active)
        } else {
            (start_byte, SegmentStatus::Pending)
        };

        segments.push(Segment {
            index: b as u16,
            start_byte,
            current_byte,
            end_byte,
            status,
        });
    }

    segments
}

/// 执行完整的 BT / 磁力链接下载生命周期：元数据解析 -> 分片校验 -> P2P 传输监控 -> 完成通知
#[allow(clippy::too_many_arguments)]
pub async fn execute_bt_download<F>(
    bt_mgr: BtSessionManager,
    task: DownloadTask,
    bt_progress: Arc<SharedBtProgress>,
    event_tx: UnboundedSender<EngineEvent>,
    cancel_token: CancelToken,
    on_resolved: F,
) -> CoreResult<u64>
where
    F: FnOnce(BtResolvedMeta) + Send + 'static,
{
    std::fs::create_dir_all(&task.save_dir)?;
    let session = bt_mgr.get_or_init().await?;
    let api = Api::new(Arc::clone(&session), None);

    let global_trackers = bt_mgr.extra_trackers();
    let merged_trackers = merge_task_and_global_trackers(&task.mirror_urls, &global_trackers);

    let add_src = build_add_torrent_source(&task.url, &merged_trackers)?;
    let initial_peers = extract_initial_peers(&task.url, &task.mirror_urls);

    emit_worker_log(
        &event_tx,
        task.id,
        0,
        LogLevel::Info,
        if task.url.trim().to_ascii_lowercase().starts_with("magnet:") {
            "正在连接 DHT 网络与 Tracker 解析磁力链接元数据 (BEP-0009)...".into()
        } else {
            "正在解析 .torrent 种子元数据并校验本地分片完整性...".into()
        },
    );

    if !merged_trackers.is_empty() {
        emit_worker_log(
            &event_tx,
            task.id,
            0,
            LogLevel::Info,
            format!(
                "已启用 {} 条加速 Tracker（订阅与自定义源），正在并发连接寻址...",
                merged_trackers.len()
            ),
        );
    }

    let add_opts = AddTorrentOptions {
        paused: false,
        overwrite: true,
        output_folder: Some(task.save_dir.to_string_lossy().into_owned()),
        initial_peers: if initial_peers.is_empty() {
            None
        } else {
            Some(initial_peers)
        },
        trackers: (!merged_trackers.is_empty()).then_some(merged_trackers),
        ..Default::default()
    };

    let add_resp = tokio::select! {
        _ = cancel_token.cancelled() => return Err(CoreError::Cancelled),
        r = session.add_torrent(add_src, Some(add_opts)) => {
            r.map_err(|e| CoreError::BitTorrent(format!("添加种子/磁力任务失败: {e:#}")))?
        }
    };

    let handle = add_resp
        .into_handle()
        .ok_or_else(|| CoreError::BitTorrent("未能获取有效的 BT 任务句柄".into()))?;

    let info_hash = handle.info_hash().as_string();
    let resolved_name = resolve_on_disk_entry_name(&handle, &task.file_name);

    // 等待本地已有文件块的 SHA1 完整性校验结束
    let init_res = tokio::select! {
        _ = cancel_token.cancelled() => {
            let _ = session.delete(TorrentIdOrHash::Id(handle.id()), false).await;
            return Err(CoreError::Cancelled);
        }
        r = handle.wait_until_initialized() => r,
    };

    if let Err(err) = init_res {
        let _ = session.delete(TorrentIdOrHash::Id(handle.id()), false).await;
        return Err(CoreError::BitTorrent(format!("BT 任务初始化失败: {err:#}")));
    }

    let initial_stats = handle.stats();
    let total_bytes = (initial_stats.total_bytes > 0).then_some(initial_stats.total_bytes);

    emit_worker_log(
        &event_tx,
        task.id,
        0,
        LogLevel::Info,
        format!(
            "种子就绪: {} | InfoHash: {} | 总大小: {} 字节",
            resolved_name, info_hash, initial_stats.total_bytes
        ),
    );

    let init_segs = map_bt_pieces_to_segments(
        &api,
        &handle,
        initial_stats.total_bytes,
        !initial_stats.finished,
    );
    bt_progress.update(BtLiveSnapshot {
        downloaded_bytes: initial_stats.progress_bytes,
        total_bytes,
        uploaded_bytes: initial_stats.uploaded_bytes,
        download_speed_bps: 0,
        upload_speed_bps: 0,
        connected_peers: 0,
        seen_peers: 0,
        segments: init_segs,
    });

    on_resolved(BtResolvedMeta {
        display_name: resolved_name,
        info_hash,
        total_bytes,
    });

    if initial_stats.finished {
        emit_worker_log(
            &event_tx,
            task.id,
            0,
            LogLevel::Info,
            "本地分片 SHA1 校验已 100% 完整，无需重复下载".into(),
        );
        let _ = session.delete(TorrentIdOrHash::Id(handle.id()), false).await;
        return Ok(initial_stats.total_bytes);
    }

    let mut poll_ticker = tokio::time::interval(Duration::from_millis(200));
    poll_ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    let mut last_logged_peers: u32 = 0;

    loop {
        tokio::select! {
            _ = cancel_token.cancelled() => {
                let _ = session.pause(&handle).await;
                let _ = session.delete(TorrentIdOrHash::Id(handle.id()), false).await;
                return Err(CoreError::Cancelled);
            }
            _ = poll_ticker.tick() => {
                let st = handle.stats();
                if matches!(st.state, TorrentStatsState::Error) {
                    let msg = st.error.unwrap_or_else(|| "未知 BT 传输错误".into());
                    let _ = session.delete(TorrentIdOrHash::Id(handle.id()), false).await;
                    return Err(CoreError::BitTorrent(msg));
                }

                let (dl_bps, ul_bps, live_peers, seen_peers) = match &st.live {
                    Some(live) => (
                        live.download_speed.as_bytes(),
                        live.upload_speed.as_bytes(),
                        live.snapshot.peer_stats.live,
                        live.snapshot.peer_stats.seen,
                    ),
                    None => (0, 0, 0, 0),
                };

                if live_peers != last_logged_peers && (live_peers > 0 || last_logged_peers > 0) {
                    last_logged_peers = live_peers;
                    emit_worker_log(
                        &event_tx,
                        task.id,
                        1,
                        LogLevel::Info,
                        format!(
                            "P2P 节点连接更新: 已连接 {live_peers} 个活跃 Peer (累计发现 {seen_peers} 个节点)"
                        ),
                    );
                }

                let segs = map_bt_pieces_to_segments(
                    &api,
                    &handle,
                    st.total_bytes,
                    live_peers > 0 && !st.finished,
                );

                bt_progress.update(BtLiveSnapshot {
                    downloaded_bytes: st.progress_bytes,
                    total_bytes: (st.total_bytes > 0).then_some(st.total_bytes),
                    uploaded_bytes: st.uploaded_bytes,
                    download_speed_bps: dl_bps,
                    upload_speed_bps: ul_bps,
                    connected_peers: live_peers,
                    seen_peers,
                    segments: segs,
                });

                if st.finished {
                    emit_worker_log(
                        &event_tx,
                        task.id,
                        0,
                        LogLevel::Info,
                        format!("BT 任务全部分片 SHA1 校验通过，下载完成 ({} 字节)", st.total_bytes),
                    );
                    let _ = session.delete(TorrentIdOrHash::Id(handle.id()), false).await;
                    return Ok(st.total_bytes);
                }
            }
        }
    }
}

/// 解析种子在 `save_dir` 下的真实落盘文件名（单文件种子）或根目录名（多文件种子）
fn resolve_on_disk_entry_name(handle: &Arc<ManagedTorrent>, fallback: &str) -> String {
    if let Ok(Some(single_file)) = handle.with_metadata(|meta| {
        if meta.file_infos.len() == 1 {
            Some(
                meta.file_infos[0]
                    .relative_filename
                    .to_string_lossy()
                    .into_owned(),
            )
        } else {
            None
        }
    }) {
        if !single_file.trim().is_empty() {
            return single_file;
        }
    }

    handle
        .name()
        .filter(|n| !n.trim().is_empty())
        .unwrap_or_else(|| fallback.to_string())
}

fn emit_worker_log(
    tx: &UnboundedSender<EngineEvent>,
    task_id: TaskId,
    worker_id: u8,
    level: LogLevel,
    message: String,
) {
    let _ = tx.send(EngineEvent::WorkerLog {
        task_id,
        worker_id,
        timestamp: Utc::now().timestamp_millis(),
        level,
        message,
    });
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_extract_provisional_bt_name_and_peers() {
        let magnet = "magnet:?xt=urn:btih:0123456789abcdef0123456789abcdef01234567&dn=Ubuntu+24.04+Desktop.iso&x.pe=127.0.0.1:51413";
        assert_eq!(
            extract_provisional_bt_name(magnet),
            "Ubuntu 24.04 Desktop.iso"
        );
        let peers = extract_initial_peers(magnet, &["127.0.0.1:51414".to_string()]);
        assert_eq!(peers.len(), 2);
        assert_eq!(peers[0], "127.0.0.1:51413".parse().unwrap());
        assert_eq!(peers[1], "127.0.0.1:51414".parse().unwrap());
    }

    #[test]
    fn test_augment_magnet_with_trackers_dedups_and_roundtrips() {
        let base = "magnet:?xt=urn:btih:0123456789abcdef0123456789abcdef01234567&tr=udp%3A%2F%2Fexist.example.com%3A1337%2Fannounce";
        let extra = vec![
            "udp://exist.example.com:1337/announce".to_string(),
            "https://new.example.com:443/announce?k=1".to_string(),
            "http://127.0.0.1:8080/announce".to_string(),
        ];
        let augmented = augment_magnet_with_trackers(base, &extra);
        let parsed = url::Url::parse(&augmented).expect("valid augmented magnet");
        let trs: Vec<String> = parsed
            .query_pairs()
            .filter(|(k, _)| k == "tr")
            .map(|(_, v)| v.into_owned())
            .collect();
        assert_eq!(
            trs,
            vec![
                "udp://exist.example.com:1337/announce",
                "https://new.example.com:443/announce?k=1",
                "http://127.0.0.1:8080/announce",
            ]
        );
    }
}
