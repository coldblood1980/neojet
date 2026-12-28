use flate2::Compression;
use flate2::write::ZlibEncoder;
use neojet_core::ed2k_driver::{ED2K_PART_SIZE, compute_ed2k_file_hashes};
use neojet_core::{
    CreateTaskReq, DownloadManager, EngineEvent, ManagerConfig, ProtocolKind, Storage, TaskStatus,
    UiCommand,
};
use std::io::Write;
use std::net::SocketAddr;
use std::sync::Arc;
use tempfile::TempDir;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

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
