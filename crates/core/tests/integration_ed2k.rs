use flate2::Compression;
use flate2::write::ZlibEncoder;
use neojet_core::ed2k_driver::{ED2K_PART_SIZE, compute_ed2k_file_hashes, md4_hash_to_kad_target_bytes};
use neojet_core::{
    CreateTaskReq, DownloadManager, Ed2kRuntimeConfig, EngineEvent, ManagerConfig, ProtocolKind,
    Storage, TaskStatus, UiCommand,
};
use std::io::Write;
use std::net::{Ipv4Addr, SocketAddr};
use std::sync::Arc;
use tempfile::TempDir;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream, UdpSocket};

const OP_EDONKEYPROT: u8 = 0xE3;
const OP_EMULEPROT: u8 = 0xC5;

const OP_LOGINREQUEST: u8 = 0x01;
const OP_GETSOURCES: u8 = 0x19;
const OP_IDCHANGE: u8 = 0x40;
const OP_FOUNDSOURCES: u8 = 0x42;

const OP_HELLO: u8 = 0x01;
const OP_SENDINGPART: u8 = 0x46;
const OP_REQUESTPARTS: u8 = 0x47;
const OP_HELLOANSWER: u8 = 0x4C;
const OP_SETREQFILEID: u8 = 0x4F;
const OP_FILESTATUS: u8 = 0x50;
const OP_STARTUPLOADREQ: u8 = 0x54;
const OP_ACCEPTUPLOADREQ: u8 = 0x55;
const OP_CANCELTRANSFER: u8 = 0x56;
const OP_COMPRESSEDPART: u8 = 0x40;

async fn write_pkt(stream: &mut TcpStream, proto: u8, opcode: u8, payload: &[u8]) {
    let len_plus_1 = (payload.len() as u32) + 1;
    let mut buf = Vec::with_capacity(6 + payload.len());
    buf.push(proto);
    buf.extend_from_slice(&len_plus_1.to_le_bytes());
    buf.push(opcode);
    buf.extend_from_slice(payload);
    let _ = stream.write_all(&buf).await;
}

async fn read_pkt(stream: &mut TcpStream) -> Option<(u8, u8, Vec<u8>)> {
    let mut hdr = [0u8; 5];
    stream.read_exact(&mut hdr).await.ok()?;
    let proto = hdr[0];
    let len_plus_1 = u32::from_le_bytes([hdr[1], hdr[2], hdr[3], hdr[4]]) as usize;
    if len_plus_1 == 0 {
        return None;
    }
    let opcode = stream.read_u8().await.ok()?;
    let mut payload = vec![0u8; len_plus_1 - 1];
    if !payload.is_empty() {
        stream.read_exact(&mut payload).await.ok()?;
    }
    Some((proto, opcode, payload))
}

async fn spawn_mock_ed2k_server(file_hash: [u8; 16], peer_addrs: Vec<SocketAddr>) -> SocketAddr {
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind mock ed2k server");
    let addr = listener.local_addr().expect("srv addr");

    tokio::spawn(async move {
        while let Ok((mut stream, _)) = listener.accept().await {
            let peers = peer_addrs.clone();
            tokio::spawn(async move {
                while let Some((proto, opcode, payload)) = read_pkt(&mut stream).await {
                    if proto != OP_EDONKEYPROT {
                        continue;
                    }
                    match opcode {
                        OP_LOGINREQUEST => {
                            // HighID: 127.0.0.1
                            let mut resp = Vec::with_capacity(8);
                            resp.extend_from_slice(&[127, 0, 0, 1]);
                            resp.extend_from_slice(&0u32.to_le_bytes());
                            write_pkt(&mut stream, OP_EDONKEYPROT, OP_IDCHANGE, &resp).await;
                        }
                        OP_GETSOURCES if payload.len() >= 16 => {
                            let mut resp = Vec::with_capacity(17 + peers.len() * 6);
                            resp.extend_from_slice(&file_hash);
                            resp.push(peers.len() as u8);
                            for p in &peers {
                                if let SocketAddr::V4(v4) = p {
                                    resp.extend_from_slice(&v4.ip().octets());
                                    resp.extend_from_slice(&v4.port().to_le_bytes());
                                }
                            }
                            write_pkt(&mut stream, OP_EDONKEYPROT, OP_FOUNDSOURCES, &resp).await;
                        }
                        _ => {}
                    }
                }
            });
        }
    });

    addr
}

async fn spawn_mock_emule_peer(
    file_hash: [u8; 16],
    payload: Arc<Vec<u8>>,
    use_zlib_compressed: bool,
    corrupt_first_byte: bool,
) -> SocketAddr {
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind mock emule peer");
    let addr = listener.local_addr().expect("peer addr");

    tokio::spawn(async move {
        while let Ok((mut stream, _)) = listener.accept().await {
            let data = Arc::clone(&payload);
            tokio::spawn(async move {
                while let Some((proto, opcode, body)) = read_pkt(&mut stream).await {
                    if proto != OP_EDONKEYPROT {
                        continue;
                    }
                    match opcode {
                        OP_HELLO => {
                            let mut ans = Vec::with_capacity(32);
                            ans.extend_from_slice(&[0u8; 16]);
                            ans.extend_from_slice(&[127, 0, 0, 1]);
                            ans.extend_from_slice(&4662u16.to_le_bytes());
                            ans.extend_from_slice(&0u32.to_le_bytes());
                            ans.extend_from_slice(&0u32.to_le_bytes());
                            ans.extend_from_slice(&0u16.to_le_bytes());
                            write_pkt(&mut stream, OP_EDONKEYPROT, OP_HELLOANSWER, &ans).await;
                        }
                        OP_SETREQFILEID => {
                            let parts = (data.len() as u64).div_ceil(ED2K_PART_SIZE).max(1) as u16;
                            let bm_len = (parts as usize).div_ceil(8);
                            let mut fs = Vec::with_capacity(18 + bm_len);
                            fs.extend_from_slice(&file_hash);
                            fs.extend_from_slice(&parts.to_le_bytes());
                            fs.extend(std::iter::repeat_n(0xFFu8, bm_len));
                            write_pkt(&mut stream, OP_EDONKEYPROT, OP_FILESTATUS, &fs).await;
                        }
                        OP_STARTUPLOADREQ => {
                            write_pkt(&mut stream, OP_EDONKEYPROT, OP_ACCEPTUPLOADREQ, &[]).await;
                        }
                        OP_REQUESTPARTS if body.len() >= 40 => {
                            let mut starts = [0u32; 3];
                            let mut ends = [0u32; 3];
                            for i in 0..3 {
                                let o = 16 + i * 4;
                                starts[i] =
                                    u32::from_le_bytes(body[o..o + 4].try_into().unwrap());
                            }
                            for i in 0..3 {
                                let o = 28 + i * 4;
                                ends[i] = u32::from_le_bytes(body[o..o + 4].try_into().unwrap());
                            }
                            for i in 0..3 {
                                let s = starts[i] as usize;
                                let e = ends[i] as usize;
                                if e <= s || s >= data.len() {
                                    continue;
                                }
                                let end_clamped = e.min(data.len());
                                let mut chunk = data[s..end_clamped].to_vec();
                                if corrupt_first_byte && s == 0 && !chunk.is_empty() {
                                    chunk[0] ^= 0xFF;
                                }

                                if use_zlib_compressed {
                                    let mut enc =
                                        ZlibEncoder::new(Vec::new(), Compression::default());
                                    enc.write_all(&chunk).expect("zlib write");
                                    let comp = enc.finish().expect("zlib finish");
                                    // 故意拆成两个压缩片段验证重组解压逻辑
                                    let mid = (comp.len() / 2).max(1);
                                    for part in [&comp[..mid], &comp[mid..]] {
                                        if part.is_empty() {
                                            continue;
                                        }
                                        let mut p = Vec::with_capacity(24 + part.len());
                                        p.extend_from_slice(&file_hash);
                                        p.extend_from_slice(&(s as u32).to_le_bytes());
                                        p.extend_from_slice(&(comp.len() as u32).to_le_bytes());
                                        p.extend_from_slice(part);
                                        write_pkt(&mut stream, OP_EMULEPROT, OP_COMPRESSEDPART, &p)
                                            .await;
                                    }
                                } else {
                                    let mut p = Vec::with_capacity(24 + chunk.len());
                                    p.extend_from_slice(&file_hash);
                                    p.extend_from_slice(&(s as u32).to_le_bytes());
                                    p.extend_from_slice(&(end_clamped as u32).to_le_bytes());
                                    p.extend_from_slice(&chunk);
                                    write_pkt(&mut stream, OP_EDONKEYPROT, OP_SENDINGPART, &p)
                                        .await;
                                }
                            }
                        }
                        OP_CANCELTRANSFER => break,
                        _ => {}
                    }
                }
            });
        }
    });

    addr
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_ed2k_server_discovery_dual_peer_raw_and_compressed() {
    let payload: Arc<Vec<u8>> =
        Arc::new((0..(2 * 1024 * 1024)).map(|i| ((i * 29 + 13) % 251) as u8).collect());
    let mut cursor = std::io::Cursor::new(&*payload);
    let (file_hash, _, total_size) = compute_ed2k_file_hashes(&mut cursor).expect("compute md4");
    let md4_hex = hex::encode_upper(file_hash);

    let peer_raw = spawn_mock_emule_peer(file_hash, Arc::clone(&payload), false, false).await;
    let peer_zlib = spawn_mock_emule_peer(file_hash, Arc::clone(&payload), true, false).await;
    let srv_addr = spawn_mock_ed2k_server(file_hash, vec![peer_raw, peer_zlib]).await;

    let temp_dir = TempDir::new().expect("temp dir");
    let save_dir = temp_dir.path().join("downloads");
    let storage = Storage::open(temp_dir.path().join("ed2k.db")).expect("open storage");

    let (engine, mut events) = DownloadManager::spawn(
        storage,
        ManagerConfig {
            max_concurrent_tasks: 2,
            default_save_dir: Some(save_dir.clone()),
            ..Default::default()
        },
    )
    .expect("spawn manager");

    let link = format!("ed2k://|file|neojet_ed2k_test.bin|{total_size}|{md4_hex}|/");
    let mut req = CreateTaskReq::new(link);
    req.save_dir = Some(save_dir.clone());
    req.max_threads = Some(2);
    req.mirror_urls = vec![format!(
        "ed2k://|server|{}|{}|/",
        srv_addr.ip(),
        srv_addr.port()
    )];

    let task = engine.create_task(req).await.expect("create ed2k task");
    assert_eq!(task.protocol, ProtocolKind::Ed2k);
    assert_eq!(task.total_size, Some(total_size));
    assert_eq!(task.bt_info_hash.as_deref(), Some(md4_hex.as_str()));

    let mut finished = None;
    while let Some(ev) = events.recv().await {
        if let EngineEvent::TaskUpdated(t) = ev {
            if t.id == task.id && matches!(t.status, TaskStatus::Completed | TaskStatus::Failed) {
                finished = Some(t);
                break;
            }
        }
    }
    let finished = finished.expect("ed2k task finished");
    assert_eq!(
        finished.status,
        TaskStatus::Completed,
        "err: {:?}",
        finished.error_message
    );
    assert_eq!(
        std::fs::read(finished.target_path()).expect("read output"),
        *payload
    );

    let _ = engine.send(UiCommand::Shutdown);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_ed2k_corrupt_payload_rejected_by_md4_verification() {
    let payload: Arc<Vec<u8>> =
        Arc::new((0..(512 * 1024)).map(|i| ((i * 17 + 7) % 241) as u8).collect());
    let mut cursor = std::io::Cursor::new(&*payload);
    let (file_hash, _, total_size) = compute_ed2k_file_hashes(&mut cursor).expect("compute md4");
    let md4_hex = hex::encode_upper(file_hash);

    let bad_peer = spawn_mock_emule_peer(file_hash, Arc::clone(&payload), false, true).await;

    let temp_dir = TempDir::new().expect("temp dir");
    let save_dir = temp_dir.path().join("downloads");
    let storage = Storage::open(temp_dir.path().join("ed2k_bad.db")).expect("open storage");

    let (engine, mut events) = DownloadManager::spawn(
        storage,
        ManagerConfig {
            max_concurrent_tasks: 1,
            default_save_dir: Some(save_dir.clone()),
            ..Default::default()
        },
    )
    .expect("spawn manager");

    let link = format!("ed2k://|file|corrupt.bin|{total_size}|{md4_hex}|/|sources,{bad_peer}|/");
    let mut req = CreateTaskReq::new(link);
    req.save_dir = Some(save_dir);
    req.max_threads = Some(1);

    let task = engine.create_task(req).await.expect("create bad ed2k task");

    let mut finished = None;
    while let Some(ev) = events.recv().await {
        if let EngineEvent::TaskUpdated(t) = ev {
            if t.id == task.id && matches!(t.status, TaskStatus::Completed | TaskStatus::Failed) {
                finished = Some(t);
                break;
            }
        }
    }
    let finished = finished.expect("bad ed2k task finished");
    assert_eq!(finished.status, TaskStatus::Failed);
    let err_msg = finished.error_message.unwrap_or_default();
    assert!(
        err_msg.contains("校验失败"),
        "应因 MD4 校验失败而拒绝: {err_msg}"
    );

    let _ = engine.send(UiCommand::Shutdown);
}

async fn spawn_mock_kad_udp_node(file_hash: [u8; 16], peer_addr: SocketAddr) -> SocketAddr {
    let sock = UdpSocket::bind("127.0.0.1:0")
        .await
        .expect("bind mock kad udp node");
    let local_addr = sock.local_addr().expect("kad local addr");
    let target = md4_hash_to_kad_target_bytes(&file_hash);

    tokio::spawn(async move {
        let mut buf = [0u8; 2048];
        while let Ok((n, from)) = sock.recv_from(&mut buf).await {
            if n < 2 || buf[0] != 0xE4 {
                continue;
            }
            // KADEMLIA2_SEARCH_SOURCE_REQ (0x33)
            if buf[1] == 0x33 && n >= 18 && buf[2..18] == target {
                let mut resp = Vec::with_capacity(64);
                resp.push(0xE4);
                resp.push(0x3B); // KADEMLIA2_SEARCH_RES
                resp.extend_from_slice(&[0x11u8; 16]); // senderID
                resp.extend_from_slice(&target); // targetID
                resp.extend_from_slice(&1u16.to_le_bytes()); // count = 1
                resp.extend_from_slice(&[0x22u8; 16]); // answerID
                resp.push(3u8); // tagCount = 3

                // TAG_SOURCETYPE (0xFF) = 1 (direct TCP HighID)
                resp.push(0x80 | 0x09); // compact UINT8
                resp.push(0xFF);
                resp.push(1);

                let ip_u32 = match peer_addr.ip() {
                    std::net::IpAddr::V4(v4) => u32::from(v4),
                    std::net::IpAddr::V6(_) => u32::from(Ipv4Addr::LOCALHOST),
                };
                // TAG_SOURCEIP (0xFE)
                resp.push(0x80 | 0x03); // compact UINT32
                resp.push(0xFE);
                resp.extend_from_slice(&ip_u32.to_le_bytes());

                // TAG_SOURCEPORT (0xFD)
                resp.push(0x80 | 0x08); // compact UINT16
                resp.push(0xFD);
                resp.extend_from_slice(&peer_addr.port().to_le_bytes());

                let _ = sock.send_to(&resp, from).await;
            }
        }
    });

    local_addr
}

async fn spawn_mock_binary_http_server(path_map: Vec<(&'static str, Vec<u8>)>) -> SocketAddr {
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind mock binary http");
    let addr = listener.local_addr().expect("http addr");
    let map = Arc::new(path_map);

    tokio::spawn(async move {
        while let Ok((mut sock, _)) = listener.accept().await {
            let map_c = Arc::clone(&map);
            tokio::spawn(async move {
                let mut buf = [0u8; 2048];
                let Ok(n) = sock.read(&mut buf).await else {
                    return;
                };
                let req = String::from_utf8_lossy(&buf[..n]);
                let req_path = req
                    .lines()
                    .next()
                    .and_then(|l| l.split_whitespace().nth(1))
                    .unwrap_or("/");
                if let Some((_, body)) = map_c.iter().find(|(p, _)| *p == req_path) {
                    let hdr = format!(
                        "HTTP/1.1 200 OK\r\nContent-Type: application/octet-stream\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                        body.len()
                    );
                    let _ = sock.write_all(hdr.as_bytes()).await;
                    let _ = sock.write_all(body).await;
                } else {
                    let _ = sock
                        .write_all(b"HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
                        .await;
                }
            });
        }
    });

    addr
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_ed2k_server_met_and_nodes_dat_kad_discovery() {
    let payload: Arc<Vec<u8>> =
        Arc::new((0..(512 * 1024)).map(|i| ((i * 31 + 19) % 251) as u8).collect());
    let mut cursor = std::io::Cursor::new(&*payload);
    let (file_hash, _, total_size) = compute_ed2k_file_hashes(&mut cursor).expect("compute md4");
    let md4_hex = hex::encode_upper(file_hash);

    let peer_addr = spawn_mock_emule_peer(file_hash, Arc::clone(&payload), false, false).await;
    let srv_addr = spawn_mock_ed2k_server(file_hash, vec![peer_addr]).await;
    let kad_addr = spawn_mock_kad_udp_node(file_hash, peer_addr).await;

    // 构造真实二进制 server.met
    let mut met_bytes = Vec::new();
    met_bytes.push(0x0E);
    met_bytes.extend_from_slice(&1u32.to_le_bytes());
    let srv_octets = match srv_addr.ip() {
        std::net::IpAddr::V4(v4) => v4.octets(),
        _ => [127, 0, 0, 1],
    };
    met_bytes.extend_from_slice(&srv_octets);
    met_bytes.extend_from_slice(&srv_addr.port().to_le_bytes());
    met_bytes.extend_from_slice(&0u32.to_le_bytes()); // tag count

    // 构造真实二进制 nodes.dat v2
    let mut nodes_bytes = Vec::new();
    nodes_bytes.extend_from_slice(&0u32.to_le_bytes()); // version marker
    nodes_bytes.extend_from_slice(&2u32.to_le_bytes()); // version 2
    nodes_bytes.extend_from_slice(&1u32.to_le_bytes()); // count = 1
    nodes_bytes.extend_from_slice(&[0x55u8; 16]); // node id
    nodes_bytes.extend_from_slice(&u32::from(Ipv4Addr::LOCALHOST).to_le_bytes());
    nodes_bytes.extend_from_slice(&kad_addr.port().to_le_bytes());
    nodes_bytes.extend_from_slice(&4662u16.to_le_bytes());
    nodes_bytes.push(8); // version
    nodes_bytes.extend_from_slice(&[0u8; 8]); // kad udp key
    nodes_bytes.push(1); // verified

    let http_addr = spawn_mock_binary_http_server(vec![
        ("/server.met", met_bytes),
        ("/nodes.dat", nodes_bytes),
    ])
    .await;
    let met_url = format!("http://{http_addr}/server.met");
    let nodes_url = format!("http://{http_addr}/nodes.dat");

    let temp_dir = TempDir::new().expect("temp dir");
    let dl_kad_dir = temp_dir.path().join("dl_kad");
    let dl_met_dir = temp_dir.path().join("dl_met");
    let storage = Storage::open(temp_dir.path().join("ed2k_sync.db")).expect("open storage");

    let (engine, mut events) = DownloadManager::spawn(
        storage,
        ManagerConfig {
            max_concurrent_tasks: 2,
            default_save_dir: Some(dl_kad_dir.clone()),
            ed2k_config: Some(Ed2kRuntimeConfig::default()),
            ..Default::default()
        },
    )
    .expect("spawn manager");

    // 1. 同步远程 server.met 与 nodes.dat
    let report = engine
        .sync_ed2k_sources(vec![met_url.clone()], vec![nodes_url.clone()])
        .await
        .expect("sync ed2k sources");
    assert!(report.errors.is_empty(), "同步不应出错: {:?}", report.errors);
    assert_eq!(report.met_servers, vec![srv_addr.to_string()]);
    assert_eq!(report.kad_nodes.len(), 1);
    assert_eq!(report.kad_nodes[0].udp_port, kad_addr.port());

    // 2. 仅下发 Kad 节点（无任何 TCP 服务器），验证纯 Kad2 UDP 查源下载
    engine
        .send(UiCommand::UpdateEd2kConfig(Ed2kRuntimeConfig {
            servers: Vec::new(),
            server_met_urls: Vec::new(),
            nodes_dat_urls: vec![nodes_url],
            kad_nodes: report.kad_nodes.clone(),
        }))
        .expect("set kad-only config");

    let link_kad = format!("ed2k://|file|kad_only.bin|{total_size}|{md4_hex}|/");
    let mut req_kad = CreateTaskReq::new(link_kad);
    req_kad.save_dir = Some(dl_kad_dir);
    req_kad.max_threads = Some(1);
    let task_kad = engine.create_task(req_kad).await.expect("create kad task");

    let mut done_kad = None;
    while let Some(ev) = events.recv().await {
        if let EngineEvent::TaskUpdated(t) = ev {
            if t.id == task_kad.id && matches!(t.status, TaskStatus::Completed | TaskStatus::Failed)
            {
                done_kad = Some(t);
                break;
            }
        }
    }
    let done_kad = done_kad.expect("kad task finished");
    assert_eq!(
        done_kad.status,
        TaskStatus::Completed,
        "纯 nodes.dat Kad2 UDP 查源应完成下载，错误: {:?}",
        done_kad.error_message
    );
    assert_eq!(std::fs::read(done_kad.target_path()).expect("read kad file"), *payload);

    // 3. 仅下发 server.met 解析所得服务器（无 Kad 节点），验证 server.met 查源下载
    engine
        .send(UiCommand::UpdateEd2kConfig(Ed2kRuntimeConfig {
            servers: report.met_servers.clone(),
            server_met_urls: vec![met_url],
            nodes_dat_urls: Vec::new(),
            kad_nodes: Vec::new(),
        }))
        .expect("set met-only config");

    let link_met = format!("ed2k://|file|met_only.bin|{total_size}|{md4_hex}|/");
    let mut req_met = CreateTaskReq::new(link_met);
    req_met.save_dir = Some(dl_met_dir);
    req_met.max_threads = Some(1);
    let task_met = engine.create_task(req_met).await.expect("create met task");

    let mut done_met = None;
    while let Some(ev) = events.recv().await {
        if let EngineEvent::TaskUpdated(t) = ev {
            if t.id == task_met.id && matches!(t.status, TaskStatus::Completed | TaskStatus::Failed)
            {
                done_met = Some(t);
                break;
            }
        }
    }
    let done_met = done_met.expect("met task finished");
    assert_eq!(
        done_met.status,
        TaskStatus::Completed,
        "server.met 源应完成下载，错误: {:?}",
        done_met.error_message
    );
    assert_eq!(std::fs::read(done_met.target_path()).expect("read met file"), *payload);

    let _ = engine.send(UiCommand::Shutdown);
}
