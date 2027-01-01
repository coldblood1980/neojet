use crate::disk::{RandomAccessFile, SegmentWriteBuffer, compute_worker_flush_chunk_bytes};
use crate::error::{CoreError, CoreResult};
use crate::ftp_driver::download_ftp_segment;
use crate::http_driver::{
    SharedSegmentTable, download_single_assignment, tokio_util_cancel::CancelToken,
};
use crate::limiter::HierarchicalLimiter;
use crate::model::*;
use crate::protocol::{EngineEvent, LogLevel};
use bytes::Bytes;
use chrono::Utc;
use encoding_rs::GBK;
use flate2::read::{GzDecoder, ZlibDecoder};
use futures_util::StreamExt;
use percent_encoding::percent_decode_str;
use std::collections::{HashMap, HashSet, VecDeque};
use std::io::Read;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::path::PathBuf;
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpStream, UdpSocket};
use tokio::sync::mpsc::UnboundedSender;
use tokio::sync::Notify;

/// eDonkey2000 / eMule 标准分块大小：9,728,000 字节 (9500 KiB)
pub const ED2K_PART_SIZE: u64 = 9_728_000;
/// eDonkey2000 / eMule 标准子块请求大小：184,320 字节 (180 KiB)
pub const ED2K_BLOCK_SIZE: u64 = 184_320;
const MAX_ED2K_PACKET_LEN: usize = 2 * 1024 * 1024;
const MAX_ED2K_CONCURRENT_PEERS: usize = 20;
const ED2K_CLIENT_PORT: u16 = 4662;

/// 按文件大小与全局线程上限计算 eD2k 并发 Peer 槽位数（自适应 `4..=20`，手动模式沿用 `task.max_threads`）
pub fn compute_adaptive_ed2k_peers(
    file_size: u64,
    auto_threads: bool,
    task_max_threads: u8,
    global_max_threads: u8,
) -> usize {
    if !auto_threads {
        return (task_max_threads as usize).clamp(1, MAX_ED2K_CONCURRENT_PEERS);
    }
    const MB: u64 = 1024 * 1024;
    const GB: u64 = 1024 * MB;
    let tier = if file_size < 16 * MB {
        4usize
    } else if file_size < 256 * MB {
        8
    } else if file_size < GB {
        14
    } else {
        20
    };
    let cap = (global_max_threads as usize).clamp(1, MAX_ED2K_CONCURRENT_PEERS);
    tier.min(cap).max(1)
}

// 协议标识字节
const OP_EDONKEYPROT: u8 = 0xE3;
const OP_EMULEPROT: u8 = 0xC5;
const OP_PACKEDPROT: u8 = 0xD4;

// 服务器操作码 (OP_EDONKEYPROT)
const OP_LOGINREQUEST: u8 = 0x01;
const OP_SEARCHREQUEST: u8 = 0x16;
const OP_GETSOURCES: u8 = 0x19;
const OP_SEARCHRESULT: u8 = 0x33;
const OP_SERVERMESSAGE: u8 = 0x38;
const OP_IDCHANGE: u8 = 0x40;
const OP_FOUNDSOURCES: u8 = 0x42;
const OP_FOUNDSOURCES_OBFU: u8 = 0x44;

// 搜索结果 Tag ID
const FT_FILENAME: u8 = 0x01;
const FT_FILESIZE: u8 = 0x02;
const FT_SOURCES: u8 = 0x15;
const FT_FILESIZE_HI: u8 = 0x3A;

// Peer 操作码 (OP_EDONKEYPROT)
const OP_HELLO: u8 = 0x01;
const OP_SENDINGPART: u8 = 0x46;
const OP_REQUESTPARTS: u8 = 0x47;
const OP_FILEREQANSNOFIL: u8 = 0x48;
const OP_HELLOANSWER: u8 = 0x4C;
const OP_SETREQFILEID: u8 = 0x4F;
const OP_FILESTATUS: u8 = 0x50;
const OP_HASHSETREQUEST: u8 = 0x51;
const OP_HASHSETANSWER: u8 = 0x52;
const OP_STARTUPLOADREQ: u8 = 0x54;
const OP_ACCEPTUPLOADREQ: u8 = 0x55;
const OP_CANCELTRANSFER: u8 = 0x56;
const OP_REQFILENAME: u8 = 0x58;
const OP_QUEUERANKING: u8 = 0x5C;

// eMule 扩展操作码 (OP_EMULEPROT)
const OP_EMULEINFO: u8 = 0x01;
const OP_EMULEINFOANSWER: u8 = 0x02;
const OP_COMPRESSEDPART: u8 = 0x40;
const OP_COMPRESSEDPART_I64: u8 = 0x41;
const OP_SENDINGPART_I64: u8 = 0x46;
const OP_REQUESTPARTS_I64: u8 = 0x47;
const OP_QUEUERANKING_EMULE: u8 = 0x60;

// Tag 类型与名称
const TAGTYPE_STRING: u8 = 0x02;
const TAGTYPE_UINT32: u8 = 0x03;
const CT_NAME: u8 = 0x01;
const CT_VERSION: u8 = 0x11;
const CT_SERVER_FLAGS: u8 = 0x20;
const CT_EMULE_VERSION: u8 = 0xFB;
const EMULE_COMPAT_VERSION: u32 = 0x003C_0000;

/// 内置经典公共 eD2k 引导服务器（仅在未显式传入 `Ed2kRuntimeConfig` 且非纯本地回环源时兜底使用）
const DEFAULT_PUBLIC_ED2K_SERVERS: &[&str] = &[
    "45.82.80.155:5687",
    "91.208.162.87:4232",
    "145.239.2.134:4661",
    "176.123.5.89:4725",
];

const MAX_REMOTE_ED2K_FETCH_BYTES: usize = 8 * 1024 * 1024;
const MAX_REMOTE_ED2K_GUNZIP_BYTES: u64 = 16 * 1024 * 1024;

// Kademlia2 协议常量
const OP_KADEMLIAHEADER: u8 = 0xE4;
const OP_KADEMLIAPACKEDPROT: u8 = 0xE5;
const KADEMLIA2_REQ: u8 = 0x21;
const KADEMLIA2_RES: u8 = 0x29;
const KADEMLIA2_SEARCH_SOURCE_REQ: u8 = 0x33;
const KADEMLIA2_SEARCH_RES: u8 = 0x3B;

// ---------------------------------------------------------------------------
// RFC 1320 MD4 纯 Rust 实现（零外部依赖）
// ---------------------------------------------------------------------------

#[derive(Clone)]
pub struct Md4 {
    state: [u32; 4],
    buffer: [u8; 64],
    buf_len: usize,
    total_len: u64,
}

impl Default for Md4 {
    fn default() -> Self {
        Self::new()
    }
}

impl Md4 {
    pub fn new() -> Self {
        Self {
            state: [0x6745_2301, 0xEFCD_AB89, 0x98BA_DCFE, 0x1032_5476],
            buffer: [0u8; 64],
            buf_len: 0,
            total_len: 0,
        }
    }

    pub fn update(&mut self, mut input: &[u8]) {
        self.total_len = self.total_len.wrapping_add(input.len() as u64);

        if self.buf_len > 0 {
            let need = 64 - self.buf_len;
            if input.len() < need {
                self.buffer[self.buf_len..self.buf_len + input.len()].copy_from_slice(input);
                self.buf_len += input.len();
                return;
            }
            self.buffer[self.buf_len..64].copy_from_slice(&input[..need]);
            let block = self.buffer;
            self.compress(&block);
            self.buf_len = 0;
            input = &input[need..];
        }

        while input.len() >= 64 {
            let block: [u8; 64] = input[..64].try_into().expect("slice len 64");
            self.compress(&block);
            input = &input[64..];
        }

        if !input.is_empty() {
            self.buffer[..input.len()].copy_from_slice(input);
            self.buf_len = input.len();
        }
    }

    pub fn finalize(mut self) -> [u8; 16] {
        let bit_len = self.total_len.wrapping_mul(8);
        self.update(&[0x80]);

        if self.buf_len > 56 {
            let pad = [0u8; 64];
            let rem = 64 - self.buf_len;
            self.update(&pad[..rem]);
        }

        let pad_len = 56 - self.buf_len;
        if pad_len > 0 {
            let pad = [0u8; 56];
            self.update(&pad[..pad_len]);
        }

        self.update(&bit_len.to_le_bytes());

        let mut out = [0u8; 16];
        for (i, word) in self.state.iter().enumerate() {
            out[i * 4..i * 4 + 4].copy_from_slice(&word.to_le_bytes());
        }
        out
    }

    fn compress(&mut self, block: &[u8; 64]) {
        let mut x = [0u32; 16];
        for (i, slot) in x.iter_mut().enumerate() {
            *slot = u32::from_le_bytes([
                block[i * 4],
                block[i * 4 + 1],
                block[i * 4 + 2],
                block[i * 4 + 3],
            ]);
        }

        let mut a = self.state[0];
        let mut b = self.state[1];
        let mut c = self.state[2];
        let mut d = self.state[3];

        #[inline]
        fn f(x: u32, y: u32, z: u32) -> u32 {
            (x & y) | (!x & z)
        }
        #[inline]
        fn g(x: u32, y: u32, z: u32) -> u32 {
            (x & y) | (x & z) | (y & z)
        }
        #[inline]
        fn h(x: u32, y: u32, z: u32) -> u32 {
            x ^ y ^ z
        }

        // Round 1
        const R1_SHIFTS: [u32; 4] = [3, 7, 11, 19];
        for i in 0..16 {
            let s = R1_SHIFTS[i % 4];
            match i % 4 {
                0 => a = a.wrapping_add(f(b, c, d)).wrapping_add(x[i]).rotate_left(s),
                1 => d = d.wrapping_add(f(a, b, c)).wrapping_add(x[i]).rotate_left(s),
                2 => c = c.wrapping_add(f(d, a, b)).wrapping_add(x[i]).rotate_left(s),
                _ => b = b.wrapping_add(f(c, d, a)).wrapping_add(x[i]).rotate_left(s),
            }
        }

        // Round 2
        const R2_IDX: [usize; 16] = [0, 4, 8, 12, 1, 5, 9, 13, 2, 6, 10, 14, 3, 7, 11, 15];
        const R2_SHIFTS: [u32; 4] = [3, 5, 9, 13];
        const R2_K: u32 = 0x5A82_7999;
        for (i, &k) in R2_IDX.iter().enumerate() {
            let s = R2_SHIFTS[i % 4];
            match i % 4 {
                0 => a = a.wrapping_add(g(b, c, d)).wrapping_add(x[k]).wrapping_add(R2_K).rotate_left(s),
                1 => d = d.wrapping_add(g(a, b, c)).wrapping_add(x[k]).wrapping_add(R2_K).rotate_left(s),
                2 => c = c.wrapping_add(g(d, a, b)).wrapping_add(x[k]).wrapping_add(R2_K).rotate_left(s),
                _ => b = b.wrapping_add(g(c, d, a)).wrapping_add(x[k]).wrapping_add(R2_K).rotate_left(s),
            }
        }

        // Round 3
        const R3_IDX: [usize; 16] = [0, 8, 4, 12, 2, 10, 6, 14, 1, 9, 5, 13, 3, 11, 7, 15];
        const R3_SHIFTS: [u32; 4] = [3, 9, 11, 15];
        const R3_K: u32 = 0x6ED9_EBA1;
        for (i, &k) in R3_IDX.iter().enumerate() {
            let s = R3_SHIFTS[i % 4];
            match i % 4 {
                0 => a = a.wrapping_add(h(b, c, d)).wrapping_add(x[k]).wrapping_add(R3_K).rotate_left(s),
                1 => d = d.wrapping_add(h(a, b, c)).wrapping_add(x[k]).wrapping_add(R3_K).rotate_left(s),
                2 => c = c.wrapping_add(h(d, a, b)).wrapping_add(x[k]).wrapping_add(R3_K).rotate_left(s),
                _ => b = b.wrapping_add(h(c, d, a)).wrapping_add(x[k]).wrapping_add(R3_K).rotate_left(s),
            }
        }

        self.state[0] = self.state[0].wrapping_add(a);
        self.state[1] = self.state[1].wrapping_add(b);
        self.state[2] = self.state[2].wrapping_add(c);
        self.state[3] = self.state[3].wrapping_add(d);
    }
}

pub fn md4_digest(data: &[u8]) -> [u8; 16] {
    let mut h = Md4::new();
    h.update(data);
    h.finalize()
}

/// 按 eD2k 9,728,000 字节分块规则计算 `(root_hash, part_hashes, total_size)`
pub fn compute_ed2k_file_hashes<R: Read>(reader: &mut R) -> std::io::Result<([u8; 16], Vec<[u8; 16]>, u64)> {
    let mut buf = vec![0u8; 64 * 1024];
    let mut part_hashes: Vec<[u8; 16]> = Vec::new();
    let mut cur_part = Md4::new();
    let mut cur_part_len: u64 = 0;
    let mut total_size: u64 = 0;

    loop {
        let n = reader.read(&mut buf)?;
        if n == 0 {
            break;
        }
        let mut slice = &buf[..n];
        total_size += n as u64;

        while !slice.is_empty() {
            let space = (ED2K_PART_SIZE - cur_part_len) as usize;
            let take = slice.len().min(space);
            cur_part.update(&slice[..take]);
            cur_part_len += take as u64;
            slice = &slice[take..];

            if cur_part_len == ED2K_PART_SIZE {
                part_hashes.push(cur_part.finalize());
                cur_part = Md4::new();
                cur_part_len = 0;
            }
        }
    }

    if total_size == 0 {
        return Ok((md4_digest(b""), Vec::new(), 0));
    }

    if cur_part_len > 0 {
        part_hashes.push(cur_part.finalize());
    }

    let root = if total_size < ED2K_PART_SIZE {
        part_hashes[0]
    } else {
        let mut root_hasher = Md4::new();
        for ph in &part_hashes {
            root_hasher.update(ph);
        }
        root_hasher.finalize()
    };

    Ok((root, part_hashes, total_size))
}

/// 异步校验下载完成的 eD2k 本地文件大小、分块哈希与根哈希
pub async fn verify_ed2k_file_hash(
    path: PathBuf,
    expected_size: u64,
    expected_file_hash: [u8; 16],
    expected_part_hashes: Vec<[u8; 16]>,
) -> CoreResult<()> {
    tokio::task::spawn_blocking(move || {
        let mut file = std::fs::File::open(&path)?;
        let (root_hash, part_hashes, actual_size) = compute_ed2k_file_hashes(&mut file)?;
        if actual_size != expected_size {
            return Err(CoreError::Ed2k(format!(
                "eD2k 文件大小不匹配: 期望 {expected_size} 字节，实际 {actual_size} 字节"
            )));
        }

        if !expected_part_hashes.is_empty() && expected_part_hashes.len() == part_hashes.len() {
            for (idx, (exp, act)) in expected_part_hashes
                .iter()
                .zip(part_hashes.iter())
                .enumerate()
            {
                if exp != act {
                    return Err(CoreError::ChecksumMismatch {
                        expected: format!("part#{idx}:{}", hex::encode_upper(exp)),
                        actual: format!("part#{idx}:{}", hex::encode_upper(act)),
                    });
                }
            }
        }

        let mut matched = root_hash == expected_file_hash;
        if !matched && expected_size > 0 && expected_size % ED2K_PART_SIZE == 0 {
            // 兼容旧版 eMule 在整数分块大小文件末尾追加空尾块 MD4("") 计算的根哈希
            let mut h = Md4::new();
            for ph in &part_hashes {
                h.update(ph);
            }
            h.update(&md4_digest(b""));
            if h.finalize() == expected_file_hash {
                matched = true;
            } else if expected_size == ED2K_PART_SIZE && part_hashes[0] == expected_file_hash {
                matched = true;
            }
        }

        if !matched {
            return Err(CoreError::ChecksumMismatch {
                expected: hex::encode_upper(expected_file_hash),
                actual: hex::encode_upper(root_hash),
            });
        }
        Ok(())
    })
    .await
    .map_err(|e| CoreError::Internal(format!("eD2k 校验线程异常: {e}")))?
}

// ---------------------------------------------------------------------------
// ed2k:// 链接解析
// ---------------------------------------------------------------------------

#[derive(Debug, Clone)]
pub struct ParsedEd2kLink {
    pub file_name: String,
    pub file_size: u64,
    pub file_hash: [u8; 16],
    pub file_hash_hex: String,
    pub part_hashes: Vec<[u8; 16]>,
    pub aich_hash: Option<String>,
    pub web_seeds: Vec<String>,
    pub peer_sources: Vec<String>,
    pub server_sources: Vec<String>,
}

fn decode_ed2k_filename(raw: &str) -> String {
    let decoded_bytes = percent_decode_str(raw).collect::<Vec<u8>>();
    match std::str::from_utf8(&decoded_bytes) {
        Ok(s) => s.trim().to_string(),
        Err(_) => GBK.decode(&decoded_bytes).0.trim().to_string(),
    }
}

fn decode_hex_md4(s: &str) -> Option<[u8; 16]> {
    let t = s.trim();
    if t.len() != 32 {
        return None;
    }
    let bytes = hex::decode(t).ok()?;
    bytes.try_into().ok()
}

impl ParsedEd2kLink {
    pub fn parse(raw: &str) -> CoreResult<Self> {
        let trimmed = raw.trim();
        let lower = trimmed.to_ascii_lowercase();
        if !lower.starts_with("ed2k://") {
            return Err(CoreError::Ed2k(format!("非 eD2k 协议链接: {trimmed}")));
        }

        let after_scheme = &trimmed[7..];
        let body = after_scheme.strip_prefix('|').unwrap_or(after_scheme);
        let parts: Vec<&str> = body.split('|').collect();
        if parts.len() < 4 || !parts[0].eq_ignore_ascii_case("file") {
            return Err(CoreError::Ed2k(
                "无效的 eD2k 文件链接格式，应为 ed2k://|file|文件名|字节大小|MD4哈希|/".into(),
            ));
        }

        let file_name = decode_ed2k_filename(parts[1]);
        if file_name.is_empty() {
            return Err(CoreError::Ed2k("eD2k 链接中的文件名为空".into()));
        }

        let file_size = parts[2]
            .trim()
            .parse::<u64>()
            .map_err(|_| CoreError::Ed2k(format!("eD2k 文件大小无效: '{}'", parts[2])))?;

        let file_hash = decode_hex_md4(parts[3])
            .ok_or_else(|| CoreError::Ed2k(format!("eD2k MD4 哈希无效（应为 32 位十六进制）: '{}'", parts[3])))?;

        if file_size == 0 && file_hash != md4_digest(b"") {
            return Err(CoreError::Ed2k(
                "eD2k 文件大小为 0 且 MD4 不是空文件哈希".into(),
            ));
        }

        let mut part_hashes = Vec::new();
        let mut aich_hash = None;
        let mut web_seeds = Vec::new();
        let mut peer_sources = Vec::new();
        let server_sources = Vec::new();

        for seg in &parts[4..] {
            let s = seg.trim();
            if s.is_empty() || s == "/" {
                continue;
            }
            let s_lower = s.to_ascii_lowercase();
            if let Some(val) = s.strip_prefix("p=").or_else(|| s.strip_prefix("P=")) {
                for h_str in val.split(':') {
                    if let Some(h) = decode_hex_md4(h_str) {
                        part_hashes.push(h);
                    }
                }
            } else if let Some(val) = s.strip_prefix("h=").or_else(|| s.strip_prefix("H=")) {
                let h = val.trim();
                if !h.is_empty() {
                    aich_hash = Some(h.to_string());
                }
            } else if s_lower.starts_with("s=") || s_lower.starts_with("s,") {
                let val = s[2..].trim();
                let val_lower = val.to_ascii_lowercase();
                if val_lower.starts_with("http://")
                    || val_lower.starts_with("https://")
                    || val_lower.starts_with("ftp://")
                    || val_lower.starts_with("ftps://")
                {
                    let seed = percent_decode_str(val).decode_utf8_lossy().into_owned();
                    let final_seed = if url::Url::parse(&seed).is_ok() {
                        seed
                    } else {
                        val.to_string()
                    };
                    if !web_seeds.contains(&final_seed) {
                        web_seeds.push(final_seed);
                    }
                }
            } else if s_lower.starts_with("sources,") || s_lower.starts_with("sources=") {
                let val = s[8..].trim();
                for entry in val.split(',') {
                    let ep = entry.trim().trim_end_matches('/');
                    if is_valid_host_port(ep) && !peer_sources.iter().any(|p| p == ep) {
                        peer_sources.push(ep.to_string());
                    }
                }
            }
        }

        Ok(Self {
            file_name,
            file_size,
            file_hash,
            file_hash_hex: hex::encode_upper(file_hash),
            part_hashes,
            aich_hash,
            web_seeds,
            peer_sources,
            server_sources,
        })
    }
}

/// 解析 `ed2k://|server|<host>|<port>|/` 服务器链接 -> `Some("host:port")`
pub fn parse_ed2k_server_link(raw: &str) -> Option<String> {
    let trimmed = raw.trim();
    if !trimmed.to_ascii_lowercase().starts_with("ed2k://") {
        return None;
    }
    let body = trimmed[7..].strip_prefix('|').unwrap_or(&trimmed[7..]);
    let parts: Vec<&str> = body.split('|').collect();
    if parts.len() >= 3 && parts[0].eq_ignore_ascii_case("server") {
        let host = parts[1].trim();
        let port = parts[2].trim().parse::<u16>().ok()?;
        if !host.is_empty() && port > 0 {
            return Some(if host.contains(':') && !host.starts_with('[') {
                format!("[{host}]:{port}")
            } else {
                format!("{host}:{port}")
            });
        }
    }
    None
}

/// 从任意剪贴板或拖拽文本中提取合法的 `ed2k://|file|...|/` 链接（兼容文件名包含空格）
pub fn extract_ed2k_link_from_text(raw_text: &str) -> Option<String> {
    let lower = raw_text.to_ascii_lowercase();
    let mut search_from = 0usize;
    while let Some(rel) = lower[search_from..].find("ed2k://|file|") {
        let start = search_from + rel;
        let rest = &raw_text[start..];
        let line_end = rest.find(['\r', '\n']).unwrap_or(rest.len());
        let line = &rest[..line_end];

        // 优先截取到最后一个 `|/` 闭合符（兼容 `/|sources,ip:port|/` 扩展尾缀）
        if let Some(end_idx) = line.rfind("|/") {
            let candidate = &line[..end_idx + 2];
            if ParsedEd2kLink::parse(candidate).is_ok() {
                return Some(candidate.to_string());
            }
        }
        // 回退按空白边界尝试解析
        let ws_end = line.find(char::is_whitespace).unwrap_or(line.len());
        let candidate = line[..ws_end].trim_matches(|c: char| matches!(c, '"' | '\'' | '<' | '>'));
        if ParsedEd2kLink::parse(candidate).is_ok() {
            return Some(candidate.to_string());
        }
        search_from = start + 7;
    }
    None
}

fn is_valid_host_port(ep: &str) -> bool {
    if ep.is_empty() {
        return false;
    }
    if ep.parse::<SocketAddr>().is_ok() {
        return true;
    }
    if let Some((host, port_str)) = ep.rsplit_once(':') {
        let host = host.trim();
        !host.is_empty()
            && !host.contains('/')
            && !host.contains(char::is_whitespace)
            && port_str.trim().parse::<u16>().is_ok_and(|p| p > 0)
    } else {
        false
    }
}

fn is_loopback_endpoint(ep: &str) -> bool {
    let ep = ep.trim();
    if let Ok(sa) = ep.parse::<SocketAddr>() {
        return sa.ip().is_loopback();
    }
    if let Some((host, _)) = ep.rsplit_once(':') {
        let h = host.trim().trim_matches(|c| c == '[' || c == ']');
        return h.eq_ignore_ascii_case("localhost")
            || h.parse::<IpAddr>().is_ok_and(|ip| ip.is_loopback());
    }
    false
}

fn is_loopback_url(raw_url: &str) -> bool {
    url::Url::parse(raw_url)
        .ok()
        .and_then(|u| u.host_str().map(|s| s.to_string()))
        .is_some_and(|h| {
            h.eq_ignore_ascii_case("localhost")
                || h.trim_matches(|c| c == '[' || c == ']')
                    .parse::<IpAddr>()
                    .is_ok_and(|ip| ip.is_loopback())
        })
}

#[derive(Default)]
struct ResolvedEd2kSources {
    servers: Vec<String>,
    peers: Vec<String>,
    web_seeds: Vec<String>,
}

fn collect_ed2k_sources(
    link: &ParsedEd2kLink,
    mirror_urls: &[String],
    ed2k_cfg: Option<&Ed2kRuntimeConfig>,
    only_loopback_global: bool,
) -> ResolvedEd2kSources {
    let mut out = ResolvedEd2kSources::default();
    let push_unique = |list: &mut Vec<String>, val: String| {
        if !val.is_empty() && !list.contains(&val) {
            list.push(val);
        }
    };

    for s in &link.server_sources {
        push_unique(&mut out.servers, s.clone());
    }
    for p in &link.peer_sources {
        push_unique(&mut out.peers, p.clone());
    }
    for w in &link.web_seeds {
        push_unique(&mut out.web_seeds, w.clone());
    }

    for item in mirror_urls {
        let t = item.trim();
        if t.is_empty() {
            continue;
        }
        let lower = t.to_ascii_lowercase();
        if let Some(srv) = parse_ed2k_server_link(t) {
            push_unique(&mut out.servers, srv);
        } else if let Some(rest) = t
            .strip_prefix("server://")
            .or_else(|| t.strip_prefix("SERVER://"))
        {
            let ep = rest.trim_end_matches('/');
            if is_valid_host_port(ep) {
                push_unique(&mut out.servers, ep.to_string());
            }
        } else if let Some(rest) = t
            .strip_prefix("peer://")
            .or_else(|| t.strip_prefix("PEER://"))
        {
            let ep = rest.trim_end_matches('/');
            if is_valid_host_port(ep) {
                push_unique(&mut out.peers, ep.to_string());
            }
        } else if lower.starts_with("http://")
            || lower.starts_with("https://")
            || lower.starts_with("ftp://")
            || lower.starts_with("ftps://")
        {
            push_unique(&mut out.web_seeds, t.to_string());
        } else if is_valid_host_port(t) {
            push_unique(&mut out.peers, t.to_string());
        }
    }

    match ed2k_cfg {
        Some(cfg) => {
            for srv in &cfg.servers {
                if let Ok(ep) = validate_ed2k_server_entry(srv) {
                    if !only_loopback_global || is_loopback_endpoint(&ep) {
                        push_unique(&mut out.servers, ep);
                    }
                }
            }
        }
        None => {
            let has_any =
                !out.servers.is_empty() || !out.peers.is_empty() || !out.web_seeds.is_empty();
            let only_loopback = has_any
                && out.servers.iter().all(|s| is_loopback_endpoint(s))
                && out.peers.iter().all(|p| is_loopback_endpoint(p))
                && out.web_seeds.iter().all(|w| is_loopback_url(w));

            if !only_loopback {
                for srv in DEFAULT_PUBLIC_ED2K_SERVERS {
                    push_unique(&mut out.servers, (*srv).to_string());
                }
            }
        }
    }

    out
}

fn maybe_gunzip_bytes(raw: &[u8]) -> CoreResult<Vec<u8>> {
    if raw.len() >= 2 && raw[0] == 0x1F && raw[1] == 0x8B {
        let mut decoder = GzDecoder::new(raw).take(MAX_REMOTE_ED2K_GUNZIP_BYTES + 1);
        let mut out = Vec::new();
        decoder
            .read_to_end(&mut out)
            .map_err(|e| CoreError::Ed2k(format!("gzip 解压失败: {e}")))?;
        if out.len() as u64 > MAX_REMOTE_ED2K_GUNZIP_BYTES {
            return Err(CoreError::Ed2k("解压后的文件超过 16 MB 上限".into()));
        }
        Ok(out)
    } else {
        Ok(raw.to_vec())
    }
}

struct ByteCursor<'a> {
    data: &'a [u8],
    pos: usize,
}

impl<'a> ByteCursor<'a> {
    fn new(data: &'a [u8]) -> Self {
        Self { data, pos: 0 }
    }

    fn remaining(&self) -> usize {
        self.data.len().saturating_sub(self.pos)
    }

    fn read_u8(&mut self) -> Option<u8> {
        let b = *self.data.get(self.pos)?;
        self.pos += 1;
        Some(b)
    }

    fn read_u16_le(&mut self) -> Option<u16> {
        let s = self.data.get(self.pos..self.pos + 2)?;
        self.pos += 2;
        Some(u16::from_le_bytes([s[0], s[1]]))
    }

    fn read_u32_le(&mut self) -> Option<u32> {
        let s = self.data.get(self.pos..self.pos + 4)?;
        self.pos += 4;
        Some(u32::from_le_bytes([s[0], s[1], s[2], s[3]]))
    }

    fn read_bytes(&mut self, len: usize) -> Option<&'a [u8]> {
        let end = self.pos.checked_add(len)?;
        let s = self.data.get(self.pos..end)?;
        self.pos = end;
        Some(s)
    }
}

fn looks_like_html(bytes: &[u8]) -> bool {
    let sample_len = bytes.len().min(512);
    let sample = String::from_utf8_lossy(&bytes[..sample_len]).to_ascii_lowercase();
    sample.contains("<!doctype html") || sample.contains("<html")
}

fn decode_ed2k_tag_string(bytes: &[u8]) -> String {
    match std::str::from_utf8(bytes) {
        Ok(s) => s.trim().to_string(),
        Err(_) => GBK.decode(bytes).0.trim().to_string(),
    }
}

/// 解析二进制 `server.met` 服务器列表（自动兼容 gzip 压缩、compact `0x80` Tag、`TAGTYPE_STR1..16` 与 `ST_DYNIP` 域名回退）
pub fn parse_server_met_bytes(raw: &[u8]) -> CoreResult<Vec<String>> {
    let data = maybe_gunzip_bytes(raw)?;
    if data.len() < 5 {
        return Err(CoreError::Ed2k("server.met 数据过短，无法解析".into()));
    }
    if looks_like_html(&data) {
        return Err(CoreError::Ed2k(
            "server.met 源返回了 HTML 网页而非二进制列表，请检查直链地址".into(),
        ));
    }

    let mut cur = ByteCursor::new(&data);
    let header = cur.read_u8().unwrap_or(0);
    if !matches!(header, 0x0E | 0xE0 | 0x0F) {
        return Err(CoreError::Ed2k(format!(
            "未知的 server.met 文件头标识: 0x{header:02X}"
        )));
    }

    let count = cur.read_u32_le().unwrap_or(0) as usize;
    let mut servers = Vec::new();
    let mut seen = HashSet::new();

    for _ in 0..count {
        let (Some(ip_bytes), Some(port), Some(tag_count)) =
            (cur.read_bytes(4), cur.read_u16_le(), cur.read_u32_le())
        else {
            break;
        };

        let mut dyn_ip: Option<String> = None;
        let mut tag_ok = true;
        for _ in 0..tag_count {
            let Some(raw_type) = cur.read_u8() else {
                tag_ok = false;
                break;
            };
            let (tag_type, name_id) = if (raw_type & 0x80) != 0 {
                let Some(nid) = cur.read_u8() else {
                    tag_ok = false;
                    break;
                };
                (raw_type & 0x7F, Some(nid))
            } else {
                let Some(nlen) = cur.read_u16_le() else {
                    tag_ok = false;
                    break;
                };
                let Some(nbytes) = cur.read_bytes(nlen as usize) else {
                    tag_ok = false;
                    break;
                };
                let nid = (nbytes.len() == 1).then(|| nbytes[0]);
                (raw_type, nid)
            };

            match tag_type {
                0x01 => {
                    if cur.read_bytes(16).is_none() {
                        tag_ok = false;
                        break;
                    }
                }
                0x02 => {
                    let Some(slen) = cur.read_u16_le() else {
                        tag_ok = false;
                        break;
                    };
                    let Some(sbytes) = cur.read_bytes(slen as usize) else {
                        tag_ok = false;
                        break;
                    };
                    if name_id == Some(0x85) {
                        let host = decode_ed2k_tag_string(sbytes);
                        if !host.is_empty() && !host.contains(char::is_whitespace) {
                            dyn_ip = Some(host);
                        }
                    }
                }
                0x03 | 0x04 => {
                    if cur.read_bytes(4).is_none() {
                        tag_ok = false;
                        break;
                    }
                }
                0x05 | 0x09 => {
                    if cur.read_bytes(1).is_none() {
                        tag_ok = false;
                        break;
                    }
                }
                0x06 => {
                    let Some(blen) = cur.read_u16_le() else {
                        tag_ok = false;
                        break;
                    };
                    let skip = (blen as usize).div_ceil(8);
                    if cur.read_bytes(skip).is_none() {
                        tag_ok = false;
                        break;
                    }
                }
                0x07 => {
                    let Some(blen) = cur.read_u32_le() else {
                        tag_ok = false;
                        break;
                    };
                    if cur.read_bytes(blen as usize).is_none() {
                        tag_ok = false;
                        break;
                    }
                }
                0x08 => {
                    if cur.read_bytes(2).is_none() {
                        tag_ok = false;
                        break;
                    }
                }
                0x0B => {
                    if cur.read_bytes(8).is_none() {
                        tag_ok = false;
                        break;
                    }
                }
                0x11..=0x20 => {
                    let slen = (tag_type - 0x10) as usize;
                    let Some(sbytes) = cur.read_bytes(slen) else {
                        tag_ok = false;
                        break;
                    };
                    if name_id == Some(0x85) {
                        let host = decode_ed2k_tag_string(sbytes);
                        if !host.is_empty() && !host.contains(char::is_whitespace) {
                            dyn_ip = Some(host);
                        }
                    }
                }
                _ => {
                    tag_ok = false;
                    break;
                }
            }
        }

        if port > 0 {
            let ip = Ipv4Addr::new(ip_bytes[0], ip_bytes[1], ip_bytes[2], ip_bytes[3]);
            let candidate = if ip.is_unspecified() {
                dyn_ip.map(|h| format!("{h}:{port}"))
            } else {
                Some(format!("{ip}:{port}"))
            };
            if let Some(ep) = candidate {
                if validate_ed2k_server_entry(&ep).is_ok() && seen.insert(ep.clone()) {
                    servers.push(ep);
                    if servers.len() >= MAX_ED2K_MET_SERVERS {
                        break;
                    }
                }
            }
        }

        if !tag_ok {
            break;
        }
    }

    if servers.is_empty() {
        return Err(CoreError::Ed2k(
            "未从 server.met 中解析到任何有效的 eD2k 服务器".into(),
        ));
    }

    Ok(servers)
}

/// 解析二进制 eMule Kad `nodes.dat` 节点列表（兼容 v0 / v1 / v2 / v3 Bootstrap 与 gzip）
pub fn parse_nodes_dat_bytes(raw: &[u8]) -> CoreResult<Vec<Ed2kKadNode>> {
    let data = maybe_gunzip_bytes(raw)?;
    if data.len() < 4 {
        return Err(CoreError::Ed2k("nodes.dat 数据过短，无法解析".into()));
    }
    if looks_like_html(&data) {
        return Err(CoreError::Ed2k(
            "nodes.dat 源返回了 HTML 网页而非二进制节点文件，请检查直链地址".into(),
        ));
    }

    let mut cur = ByteCursor::new(&data);
    let first = cur.read_u32_le().unwrap_or(0);

    let (count, entry_size): (usize, usize) = if first != 0 {
        // Version 0: [count: u32][entries * 25]
        (first as usize, 25)
    } else {
        let Some(version) = cur.read_u32_le() else {
            return Err(CoreError::Ed2k("nodes.dat 缺少版本字段".into()));
        };
        match version {
            1 => {
                let Some(cnt) = cur.read_u32_le() else {
                    return Err(CoreError::Ed2k("nodes.dat v1 缺少节点数量字段".into()));
                };
                (cnt as usize, 25)
            }
            2 => {
                let Some(cnt) = cur.read_u32_le() else {
                    return Err(CoreError::Ed2k("nodes.dat v2 缺少节点数量字段".into()));
                };
                (cnt as usize, 34)
            }
            3 => {
                let _edition = cur.read_u32_le().ok_or_else(|| {
                    CoreError::Ed2k("nodes.dat v3 缺少 edition 字段".into())
                })?;
                let cnt = cur.read_u32_le().ok_or_else(|| {
                    CoreError::Ed2k("nodes.dat v3 缺少节点数量字段".into())
                })? as usize;
                let esize = if cnt > 0 && cur.remaining() == cnt.saturating_mul(25) {
                    25
                } else {
                    34
                };
                (cnt, esize)
            }
            other => {
                return Err(CoreError::Ed2k(format!(
                    "不支持的 nodes.dat 版本: {other}"
                )));
            }
        }
    };

    let mut nodes = Vec::new();
    let mut seen = HashSet::new();

    for _ in 0..count {
        let Some(entry) = cur.read_bytes(entry_size) else {
            break;
        };
        let id_bytes = &entry[0..16];
        let ip_le = u32::from_le_bytes([entry[16], entry[17], entry[18], entry[19]]);
        let ip = Ipv4Addr::from(ip_le);
        let udp_port = u16::from_le_bytes([entry[20], entry[21]]);
        let tcp_port = u16::from_le_bytes([entry[22], entry[23]]);
        let node_ver = entry[24];

        if ip.is_unspecified() || udp_port == 0 {
            continue;
        }
        let ip_str = ip.to_string();
        if !seen.insert((ip_str.clone(), udp_port)) {
            continue;
        }
        nodes.push(Ed2kKadNode {
            id_hex: hex::encode_upper(id_bytes),
            ip: ip_str,
            udp_port,
            tcp_port,
            version: node_ver,
        });
        if nodes.len() >= MAX_ED2K_KAD_NODES {
            break;
        }
    }

    if nodes.is_empty() {
        return Err(CoreError::Ed2k(
            "未从 nodes.dat 中解析到任何有效的 Kad 节点".into(),
        ));
    }

    Ok(nodes)
}

async fn fetch_binary_with_cap(
    client: &reqwest::Client,
    url: &str,
    label: &str,
) -> CoreResult<Vec<u8>> {
    let resp = client
        .get(url)
        .timeout(Duration::from_secs(20))
        .send()
        .await
        .map_err(|e| CoreError::Ed2k(format!("拉取 {label} ({url}) 失败: {e}")))?;

    if !resp.status().is_success() {
        return Err(CoreError::Ed2k(format!(
            "{label} ({url}) 返回 HTTP {}",
            resp.status()
        )));
    }

    let mut out = Vec::new();
    let mut stream = resp.bytes_stream();
    while let Some(chunk_res) = stream.next().await {
        let chunk = chunk_res
            .map_err(|e| CoreError::Ed2k(format!("读取 {label} ({url}) 响应失败: {e}")))?;
        if out.len().saturating_add(chunk.len()) > MAX_REMOTE_ED2K_FETCH_BYTES {
            return Err(CoreError::Ed2k(format!(
                "{label} ({url}) 响应超过 8 MB 上限"
            )));
        }
        out.extend_from_slice(&chunk);
    }
    Ok(out)
}

/// 并发拉取并解析配置的 `server.met` 源与 `nodes.dat` 源（自动遵循全局 HTTP 代理）
pub async fn sync_ed2k_remote_sources(
    client: &reqwest::Client,
    server_met_urls: &[String],
    nodes_dat_urls: &[String],
) -> Ed2kSyncReport {
    let mut report = Ed2kSyncReport::default();
    let mut seen_servers = HashSet::new();
    let mut seen_nodes = HashSet::new();

    for raw_url in server_met_urls {
        let url = raw_url.trim();
        if url.is_empty() {
            continue;
        }
        match fetch_binary_with_cap(client, url, "server.met").await {
            Ok(bytes) => match parse_server_met_bytes(&bytes) {
                Ok(list) => {
                    for srv in list {
                        if seen_servers.insert(srv.clone()) {
                            report.met_servers.push(srv);
                            if report.met_servers.len() >= MAX_ED2K_MET_SERVERS {
                                break;
                            }
                        }
                    }
                }
                Err(e) => report.errors.push(format!("server.met [{url}]: {e}")),
            },
            Err(e) => report.errors.push(e.to_string()),
        }
    }

    for raw_url in nodes_dat_urls {
        let url = raw_url.trim();
        if url.is_empty() {
            continue;
        }
        match fetch_binary_with_cap(client, url, "nodes.dat").await {
            Ok(bytes) => match parse_nodes_dat_bytes(&bytes) {
                Ok(list) => {
                    for node in list {
                        if seen_nodes.insert((node.ip.clone(), node.udp_port)) {
                            report.kad_nodes.push(node);
                            if report.kad_nodes.len() >= MAX_ED2K_KAD_NODES {
                                break;
                            }
                        }
                    }
                }
                Err(e) => report.errors.push(format!("nodes.dat [{url}]: {e}")),
            },
            Err(e) => report.errors.push(e.to_string()),
        }
    }

    report
}

/// 将 16 字节 MD4 文件哈希转换为 eMule Kad `CUInt128` 线上小端字序
pub fn md4_hash_to_kad_target_bytes(md4: &[u8; 16]) -> [u8; 16] {
    let mut out = [0u8; 16];
    for w in 0..4 {
        let base = w * 4;
        out[base] = md4[base + 3];
        out[base + 1] = md4[base + 2];
        out[base + 2] = md4[base + 1];
        out[base + 3] = md4[base];
    }
    out
}

fn xor_distance(a: &[u8; 16], b: &[u8; 16]) -> [u8; 16] {
    let mut out = [0u8; 16];
    for i in 0..16 {
        out[i] = a[i] ^ b[i];
    }
    out
}

fn decode_kad_udp_packet(raw: &[u8]) -> Option<(u8, &[u8])> {
    if raw.len() < 2 {
        return None;
    }
    let proto = raw[0];
    let opcode = raw[1];
    if proto == OP_KADEMLIAHEADER {
        return Some((opcode, &raw[2..]));
    }
    None
}

fn decode_kad_udp_packet_owned(raw: &[u8]) -> Option<(u8, Vec<u8>)> {
    if raw.len() < 2 {
        return None;
    }
    let proto = raw[0];
    let opcode = raw[1];
    match proto {
        OP_KADEMLIAHEADER => Some((opcode, raw[2..].to_vec())),
        OP_KADEMLIAPACKEDPROT => {
            let mut decoder = ZlibDecoder::new(&raw[2..]).take(256 * 1024);
            let mut out = Vec::new();
            decoder.read_to_end(&mut out).ok()?;
            Some((opcode, out))
        }
        _ => None,
    }
}

fn parse_kad_search_res(payload: &[u8], target_bytes: &[u8; 16]) -> Vec<String> {
    // 标准 eMule KADEMLIA2_SEARCH_RES: [senderID:16][targetID:16][count:u16]
    // 兼容精简版: [targetID:16][count:u16]
    let header_end = if payload.len() >= 34 && payload[16..32] == *target_bytes {
        32
    } else if payload.len() >= 18 && payload[0..16] == *target_bytes {
        16
    } else {
        return Vec::new();
    };

    let mut cur = ByteCursor::new(&payload[header_end..]);
    let count = cur.read_u16_le().unwrap_or(0) as usize;
    let mut found = Vec::new();

    for _ in 0..count {
        if cur.read_bytes(16).is_none() {
            break;
        }
        let Some(tag_count) = cur.read_u8() else {
            break;
        };

        let mut source_type: Option<u64> = None;
        let mut source_ip: Option<Ipv4Addr> = None;
        let mut source_port: Option<u16> = None;
        let mut ok = true;

        for _ in 0..tag_count {
            let Some(raw_type) = cur.read_u8() else {
                ok = false;
                break;
            };
            let (tag_type, name_id, name_str) = if (raw_type & 0x80) != 0 {
                let Some(nid) = cur.read_u8() else {
                    ok = false;
                    break;
                };
                (raw_type & 0x7F, Some(nid), None)
            } else {
                let Some(nlen) = cur.read_u16_le() else {
                    ok = false;
                    break;
                };
                let Some(nbytes) = cur.read_bytes(nlen as usize) else {
                    ok = false;
                    break;
                };
                let nid = (nbytes.len() == 1).then(|| nbytes[0]);
                let nstr = String::from_utf8_lossy(nbytes).to_ascii_lowercase();
                (raw_type, nid, Some(nstr))
            };

            let mut int_val: Option<u64> = None;
            match tag_type {
                0x01 => {
                    if cur.read_bytes(16).is_none() {
                        ok = false;
                        break;
                    }
                }
                0x02 => {
                    let Some(slen) = cur.read_u16_le() else {
                        ok = false;
                        break;
                    };
                    if cur.read_bytes(slen as usize).is_none() {
                        ok = false;
                        break;
                    }
                }
                0x03 => {
                    let Some(v) = cur.read_u32_le() else {
                        ok = false;
                        break;
                    };
                    int_val = Some(v as u64);
                }
                0x04 => {
                    if cur.read_bytes(4).is_none() {
                        ok = false;
                        break;
                    }
                }
                0x05 | 0x09 => {
                    let Some(v) = cur.read_u8() else {
                        ok = false;
                        break;
                    };
                    int_val = Some(v as u64);
                }
                0x06 => {
                    let Some(blen) = cur.read_u16_le() else {
                        ok = false;
                        break;
                    };
                    if cur.read_bytes((blen as usize).div_ceil(8)).is_none() {
                        ok = false;
                        break;
                    }
                }
                0x07 => {
                    let Some(blen) = cur.read_u32_le() else {
                        ok = false;
                        break;
                    };
                    if cur.read_bytes(blen as usize).is_none() {
                        ok = false;
                        break;
                    }
                }
                0x08 => {
                    let Some(v) = cur.read_u16_le() else {
                        ok = false;
                        break;
                    };
                    int_val = Some(v as u64);
                }
                0x0B => {
                    let Some(b) = cur.read_bytes(8) else {
                        ok = false;
                        break;
                    };
                    int_val = Some(u64::from_le_bytes(b.try_into().unwrap()));
                }
                0x11..=0x20 => {
                    let slen = (tag_type - 0x10) as usize;
                    if cur.read_bytes(slen).is_none() {
                        ok = false;
                        break;
                    }
                }
                _ => {
                    ok = false;
                    break;
                }
            }

            if let Some(v) = int_val {
                if name_id == Some(0xFF) || name_str.as_deref() == Some("type") {
                    source_type = Some(v);
                } else if name_id == Some(0xFE) || name_str.as_deref() == Some("ip") {
                    source_ip = Some(Ipv4Addr::from(v as u32));
                } else if name_id == Some(0xFD) || name_str.as_deref() == Some("port") {
                    source_port = Some(v as u16);
                }
            }
        }

        let allowed_type = source_type.is_none_or(|t| matches!(t, 1 | 4));
        if allowed_type {
            if let (Some(ip), Some(port)) = (source_ip, source_port) {
                if !ip.is_unspecified() && port > 0 {
                    let ep = format!("{ip}:{port}");
                    if !found.contains(&ep) {
                        found.push(ep);
                    }
                }
            }
        }

        if !ok {
            break;
        }
    }

    found
}

fn parse_kad_res_contacts(payload: &[u8]) -> Vec<Ed2kKadNode> {
    // KADEMLIA2_RES: [targetID:16][count:u8][contacts * 25]
    if payload.len() < 17 {
        return Vec::new();
    }
    let count = payload[16] as usize;
    let mut cur = ByteCursor::new(&payload[17..]);
    let mut out = Vec::new();
    for _ in 0..count {
        let Some(entry) = cur.read_bytes(25) else {
            break;
        };
        let id_bytes = &entry[0..16];
        let ip = Ipv4Addr::from(u32::from_le_bytes([entry[16], entry[17], entry[18], entry[19]]));
        let udp_port = u16::from_le_bytes([entry[20], entry[21]]);
        let tcp_port = u16::from_le_bytes([entry[22], entry[23]]);
        let version = entry[24];
        if !ip.is_unspecified() && udp_port > 0 {
            out.push(Ed2kKadNode {
                id_hex: hex::encode_upper(id_bytes),
                ip: ip.to_string(),
                udp_port,
                tcp_port,
                version,
            });
        }
    }
    out
}

async fn query_kad_nodes_for_sources(
    mut kad_nodes: Vec<Ed2kKadNode>,
    file_hash: [u8; 16],
    file_size: u64,
    cancel_token: CancelToken,
) -> Vec<String> {
    if kad_nodes.is_empty() {
        return Vec::new();
    }

    let target = md4_hash_to_kad_target_bytes(&file_hash);
    kad_nodes.sort_by_key(|n| {
        let mut id = [0u8; 16];
        if let Ok(b) = hex::decode(&n.id_hex) {
            if b.len() == 16 {
                id.copy_from_slice(&b);
            }
        }
        xor_distance(&id, &target)
    });

    let all_loopback = kad_nodes
        .iter()
        .all(|n| n.ip.parse::<IpAddr>().is_ok_and(|ip| ip.is_loopback()));
    let bind_addr = if all_loopback {
        "127.0.0.1:0"
    } else {
        "0.0.0.0:0"
    };
    let Ok(sock) = UdpSocket::bind(bind_addr).await else {
        return Vec::new();
    };

    let mut queried = HashSet::new();
    let mut initial_batch = Vec::new();
    for node in kad_nodes.into_iter().take(32) {
        if let Ok(sa) = format!("{}:{}", node.ip, node.udp_port).parse::<SocketAddr>() {
            if queried.insert(sa) {
                initial_batch.push((sa, node));
            }
        }
    }

    async fn send_kad_queries(
        sock: &UdpSocket,
        sa: SocketAddr,
        node_id_hex: &str,
        target: &[u8; 16],
        file_size: u64,
    ) {
        let mut req_nodes = Vec::with_capacity(35);
        req_nodes.push(OP_KADEMLIAHEADER);
        req_nodes.push(KADEMLIA2_REQ);
        req_nodes.push(0x04); // KADEMLIA_FIND_NODE
        req_nodes.extend_from_slice(target);
        let mut recv_id = [0u8; 16];
        if let Ok(b) = hex::decode(node_id_hex) {
            if b.len() == 16 {
                recv_id.copy_from_slice(&b);
            }
        }
        req_nodes.extend_from_slice(&recv_id);

        let mut search_src = Vec::with_capacity(28);
        search_src.push(OP_KADEMLIAHEADER);
        search_src.push(KADEMLIA2_SEARCH_SOURCE_REQ);
        search_src.extend_from_slice(target);
        search_src.extend_from_slice(&0u16.to_le_bytes()); // startPos
        search_src.extend_from_slice(&file_size.to_le_bytes());

        let _ = sock.send_to(&req_nodes, sa).await;
        let _ = sock.send_to(&search_src, sa).await;
    }

    let mut outstanding = 0usize;
    for (sa, node) in &initial_batch {
        send_kad_queries(&sock, *sa, &node.id_hex, &target, file_size).await;
        outstanding += 1;
    }

    let mut discovered_peers = Vec::new();
    let mut extra_sent = 0usize;
    let mut buf = vec![0u8; 65536];
    let deadline = tokio::time::Instant::now() + Duration::from_secs(4);
    let _ = decode_kad_udp_packet;

    loop {
        if cancel_token.is_cancelled() {
            break;
        }
        let rem = deadline.saturating_duration_since(tokio::time::Instant::now());
        if rem.is_zero() || (outstanding == 0 && !discovered_peers.is_empty()) {
            break;
        }

        let recv_res = tokio::select! {
            _ = cancel_token.cancelled() => break,
            r = tokio::time::timeout(rem, sock.recv_from(&mut buf)) => r,
        };
        let Ok(Ok((n, _from))) = recv_res else {
            break;
        };
        let Some((opcode, payload)) = decode_kad_udp_packet_owned(&buf[..n]) else {
            continue;
        };

        match opcode {
            KADEMLIA2_SEARCH_RES => {
                let peers = parse_kad_search_res(&payload, &target);
                if !peers.is_empty() {
                    outstanding = outstanding.saturating_sub(1);
                    for p in peers {
                        if !discovered_peers.contains(&p) {
                            discovered_peers.push(p);
                        }
                    }
                }
            }
            KADEMLIA2_RES => {
                if extra_sent < 16 {
                    for contact in parse_kad_res_contacts(&payload) {
                        if extra_sent >= 16 {
                            break;
                        }
                        if let Ok(sa) =
                            format!("{}:{}", contact.ip, contact.udp_port).parse::<SocketAddr>()
                        {
                            if queried.insert(sa) {
                                send_kad_queries(&sock, sa, &contact.id_hex, &target, file_size)
                                    .await;
                                extra_sent += 1;
                                outstanding += 1;
                            }
                        }
                    }
                }
            }
            _ => {}
        }
    }

    discovered_peers
}

// ---------------------------------------------------------------------------
// 二进制数据包编解码 & SOCKS5 代理连接
// ---------------------------------------------------------------------------

fn generate_emule_user_hash() -> [u8; 16] {
    let mut hash = *uuid::Uuid::new_v4().as_bytes();
    hash[5] = 14;
    hash[14] = 111;
    hash
}

fn push_string_tag(buf: &mut Vec<u8>, name_id: u8, val: &str) {
    buf.push(TAGTYPE_STRING);
    buf.extend_from_slice(&1u16.to_le_bytes());
    buf.push(name_id);
    let bytes = val.as_bytes();
    buf.extend_from_slice(&(bytes.len() as u16).to_le_bytes());
    buf.extend_from_slice(bytes);
}

fn push_u32_tag(buf: &mut Vec<u8>, name_id: u8, val: u32) {
    buf.push(TAGTYPE_UINT32);
    buf.extend_from_slice(&1u16.to_le_bytes());
    buf.push(name_id);
    buf.extend_from_slice(&val.to_le_bytes());
}

async fn write_ed2k_packet(
    stream: &mut TcpStream,
    proto: u8,
    opcode: u8,
    payload: &[u8],
) -> CoreResult<()> {
    let len_field = (payload.len() as u32)
        .checked_add(1)
        .ok_or_else(|| CoreError::Ed2k("eD2k 数据包过大".into()))?;
    let mut frame = Vec::with_capacity(6 + payload.len());
    frame.push(proto);
    frame.extend_from_slice(&len_field.to_le_bytes());
    frame.push(opcode);
    frame.extend_from_slice(payload);
    stream.write_all(&frame).await?;
    Ok(())
}

async fn read_ed2k_packet(stream: &mut TcpStream) -> CoreResult<(u8, u8, Vec<u8>)> {
    let mut header = [0u8; 5];
    stream.read_exact(&mut header).await?;
    let proto = header[0];
    if !matches!(proto, OP_EDONKEYPROT | OP_EMULEPROT | OP_PACKEDPROT) {
        return Err(CoreError::Ed2k(format!("未知 eD2k 协议标识: 0x{proto:02X}")));
    }
    let len_plus_1 = u32::from_le_bytes([header[1], header[2], header[3], header[4]]) as usize;
    if len_plus_1 == 0 || len_plus_1 > MAX_ED2K_PACKET_LEN {
        return Err(CoreError::Ed2k(format!("非法 eD2k 数据包长度: {len_plus_1}")));
    }
    let opcode = stream.read_u8().await?;
    let mut payload = vec![0u8; len_plus_1 - 1];
    if !payload.is_empty() {
        stream.read_exact(&mut payload).await?;
    }

    if proto == OP_PACKEDPROT {
        let mut decoder = ZlibDecoder::new(&payload[..]);
        let mut decompressed = Vec::new();
        decoder
            .read_to_end(&mut decompressed)
            .map_err(|e| CoreError::Ed2k(format!("OP_PACKEDPROT zlib 解压失败: {e}")))?;
        return Ok((OP_EMULEPROT, opcode, decompressed));
    }

    Ok((proto, opcode, payload))
}

async fn connect_tcp_with_proxy(
    endpoint: &str,
    socks_proxy_url: Option<&str>,
) -> CoreResult<TcpStream> {
    if !is_loopback_endpoint(endpoint) {
        if let Some(proxy_raw) = socks_proxy_url {
            if let Ok(parsed) = url::Url::parse(proxy_raw) {
                let proxy_host = parsed.host_str().unwrap_or("127.0.0.1");
                let proxy_port = parsed.port().unwrap_or(1080);
                let proxy_addr = format!("{proxy_host}:{proxy_port}");
                let target_owned = endpoint.to_string();
                let username = parsed.username().to_string();
                let password = parsed.password().unwrap_or("").to_string();

                let stream_res = tokio::time::timeout(Duration::from_secs(12), async move {
                    if !username.is_empty() || !password.is_empty() {
                        tokio_socks::tcp::Socks5Stream::connect_with_password(
                            proxy_addr.as_str(),
                            target_owned.as_str(),
                            &username,
                            &password,
                        )
                        .await
                        .map(|s| s.into_inner())
                    } else {
                        tokio_socks::tcp::Socks5Stream::connect(
                            proxy_addr.as_str(),
                            target_owned.as_str(),
                        )
                        .await
                        .map(|s| s.into_inner())
                    }
                })
                .await
                .map_err(|_| CoreError::Ed2k(format!("通过 SOCKS5 连接 {endpoint} 超时")))?
                .map_err(|e| CoreError::Ed2k(format!("SOCKS5 连接 {endpoint} 失败: {e}")))?;

                return Ok(stream_res);
            }
        }
    }

    tokio::time::timeout(Duration::from_secs(10), TcpStream::connect(endpoint))
        .await
        .map_err(|_| CoreError::Ed2k(format!("连接 {endpoint} 超时")))?
        .map_err(CoreError::Io)
}

/// eD2k 跨协议按文件名与精确字节大小搜索命中条目
#[derive(Debug, Clone)]
pub struct Ed2kSearchMatch {
    pub file_hash: [u8; 16],
    pub file_hash_hex: String,
    pub file_name: String,
    pub file_size: u64,
    pub source_count: u32,
    pub direct_peers: Vec<String>,
}

/// 从文件名提取适合 eD2k 服务器全文搜索的关键词
pub fn extract_ed2k_search_keyword(file_name: &str) -> String {
    let trimmed = file_name.trim();
    if trimmed.is_empty() {
        return String::new();
    }
    let stem = std::path::Path::new(trimmed)
        .file_stem()
        .and_then(|s| s.to_str())
        .filter(|s| s.chars().count() >= 3)
        .unwrap_or(trimmed);

    let normalized: String = stem
        .chars()
        .map(|c| {
            if matches!(c, '_' | '-' | '.' | '/' | '\\' | '[' | ']' | '(' | ')') {
                ' '
            } else {
                c
            }
        })
        .collect();
    let collapsed = normalized
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ");
    if collapsed.chars().count() >= 3 {
        collapsed
    } else {
        trimmed.to_string()
    }
}

/// 编码 eD2k `OP_SEARCHREQUEST (0x16)` 二进制检索表达式（关键词 + 精确文件大小约束）
pub fn encode_ed2k_search_request(keyword: &str, exact_size: u64) -> Vec<u8> {
    let kw_bytes = keyword.trim().as_bytes();
    let mut out = Vec::with_capacity(64 + kw_bytes.len());

    let can_bound_u32 = exact_size > 1 && exact_size < (u32::MAX as u64).saturating_sub(1);
    if can_bound_u32 {
        // AND(keyword, AND(size > exact_size - 1, size < exact_size + 1))
        out.push(0x00);
        out.push(0x00); // AND
    }

    // String term: 0x01 + u16 len + UTF-8 bytes
    out.push(0x01);
    let len_u16 = kw_bytes.len().min(u16::MAX as usize) as u16;
    out.extend_from_slice(&len_u16.to_le_bytes());
    out.extend_from_slice(&kw_bytes[..len_u16 as usize]);

    if can_bound_u32 {
        out.push(0x00);
        out.push(0x00); // AND

        // Min size: FT_FILESIZE > exact_size - 1 (op 0x01)
        out.push(0x03);
        out.extend_from_slice(&((exact_size - 1) as u32).to_le_bytes());
        out.push(0x01); // ED2K_SEARCH_OP_GREATER
        out.extend_from_slice(&1u16.to_le_bytes());
        out.push(FT_FILESIZE);

        // Max size: FT_FILESIZE < exact_size + 1 (op 0x02)
        out.push(0x03);
        out.extend_from_slice(&((exact_size + 1) as u32).to_le_bytes());
        out.push(0x02); // ED2K_SEARCH_OP_LESS
        out.extend_from_slice(&1u16.to_le_bytes());
        out.push(FT_FILESIZE);
    }

    out
}

/// 解析 eD2k `OP_SEARCHRESULT (0x33)` 载荷，严格过滤出字节大小与 `exact_size` 100% 相等的候选文件
pub fn parse_ed2k_search_results(payload: &[u8], exact_size: u64) -> Vec<Ed2kSearchMatch> {
    let mut cur = ByteCursor::new(payload);
    let Some(count) = cur.read_u32_le() else {
        return Vec::new();
    };
    let mut matches: Vec<Ed2kSearchMatch> = Vec::new();
    let max_entries = (count as usize).min(256);

    for _ in 0..max_entries {
        let Some(hash_slice) = cur.read_bytes(16) else {
            break;
        };
        let mut file_hash = [0u8; 16];
        file_hash.copy_from_slice(hash_slice);

        let (Some(client_id), Some(client_port), Some(tag_count)) =
            (cur.read_u32_le(), cur.read_u16_le(), cur.read_u32_le())
        else {
            break;
        };

        let mut file_name = String::new();
        let mut size_lo: u64 = 0;
        let mut size_hi: u64 = 0;
        let mut source_count: u32 = 0;
        let mut tag_ok = true;

        for _ in 0..tag_count {
            let Some(raw_type) = cur.read_u8() else {
                tag_ok = false;
                break;
            };
            let (tag_type, name_id) = if (raw_type & 0x80) != 0 {
                let Some(nid) = cur.read_u8() else {
                    tag_ok = false;
                    break;
                };
                (raw_type & 0x7F, Some(nid))
            } else {
                let Some(nlen) = cur.read_u16_le() else {
                    tag_ok = false;
                    break;
                };
                let Some(nbytes) = cur.read_bytes(nlen as usize) else {
                    tag_ok = false;
                    break;
                };
                let nid = (nbytes.len() == 1).then(|| nbytes[0]);
                (raw_type, nid)
            };

            match tag_type {
                0x01 => {
                    if cur.read_bytes(16).is_none() {
                        tag_ok = false;
                        break;
                    }
                }
                0x02 => {
                    let Some(slen) = cur.read_u16_le() else {
                        tag_ok = false;
                        break;
                    };
                    let Some(sbytes) = cur.read_bytes(slen as usize) else {
                        tag_ok = false;
                        break;
                    };
                    if name_id == Some(FT_FILENAME) {
                        file_name = decode_ed2k_tag_string(sbytes);
                    }
                }
                0x03 => {
                    let Some(val) = cur.read_u32_le() else {
                        tag_ok = false;
                        break;
                    };
                    match name_id {
                        Some(FT_FILESIZE) => size_lo = u64::from(val),
                        Some(FT_FILESIZE_HI) => size_hi = u64::from(val),
                        Some(FT_SOURCES) => source_count = val,
                        _ => {}
                    }
                }
                0x04 => {
                    if cur.read_bytes(4).is_none() {
                        tag_ok = false;
                        break;
                    }
                }
                0x05 | 0x09 => {
                    let Some(val) = cur.read_u8() else {
                        tag_ok = false;
                        break;
                    };
                    if name_id == Some(FT_SOURCES) {
                        source_count = u32::from(val);
                    } else if name_id == Some(FT_FILESIZE) {
                        size_lo = u64::from(val);
                    }
                }
                0x06 => {
                    let Some(blen) = cur.read_u16_le() else {
                        tag_ok = false;
                        break;
                    };
                    if cur.read_bytes((blen as usize).div_ceil(8)).is_none() {
                        tag_ok = false;
                        break;
                    }
                }
                0x07 => {
                    let Some(blen) = cur.read_u32_le() else {
                        tag_ok = false;
                        break;
                    };
                    if cur.read_bytes(blen as usize).is_none() {
                        tag_ok = false;
                        break;
                    }
                }
                0x08 => {
                    let Some(val) = cur.read_u16_le() else {
                        tag_ok = false;
                        break;
                    };
                    if name_id == Some(FT_SOURCES) {
                        source_count = u32::from(val);
                    } else if name_id == Some(FT_FILESIZE) {
                        size_lo = u64::from(val);
                    }
                }
                0x0B => {
                    let Some(bytes) = cur.read_bytes(8) else {
                        tag_ok = false;
                        break;
                    };
                    if name_id == Some(FT_FILESIZE) {
                        size_lo = u64::from_le_bytes(bytes.try_into().unwrap());
                        size_hi = 0;
                    }
                }
                0x11..=0x20 => {
                    let slen = (tag_type - 0x10) as usize;
                    let Some(sbytes) = cur.read_bytes(slen) else {
                        tag_ok = false;
                        break;
                    };
                    if name_id == Some(FT_FILENAME) {
                        file_name = decode_ed2k_tag_string(sbytes);
                    }
                }
                _ => {
                    tag_ok = false;
                    break;
                }
            }
        }

        if !tag_ok {
            break;
        }

        let entry_size = (size_hi << 32) | size_lo;
        if entry_size != exact_size {
            continue;
        }

        let mut direct_peers = Vec::new();
        if client_id >= 16_777_216 && client_port > 0 {
            let b = client_id.to_le_bytes();
            let ep = SocketAddr::from((Ipv4Addr::new(b[0], b[1], b[2], b[3]), client_port))
                .to_string();
            direct_peers.push(ep);
        }

        if let Some(existing) = matches.iter_mut().find(|m| m.file_hash == file_hash) {
            existing.source_count = existing.source_count.max(source_count);
            for p in direct_peers {
                if !existing.direct_peers.contains(&p) {
                    existing.direct_peers.push(p);
                }
            }
            if existing.file_name.is_empty() && !file_name.is_empty() {
                existing.file_name = file_name;
            }
        } else {
            matches.push(Ed2kSearchMatch {
                file_hash,
                file_hash_hex: hex::encode_upper(file_hash),
                file_name,
                file_size: entry_size,
                source_count,
                direct_peers,
            });
        }
    }

    matches.sort_by_key(|m| std::cmp::Reverse(m.source_count));
    matches
}

async fn login_ed2k_server(
    stream: &mut TcpStream,
    user_hash: &[u8; 16],
    server_ep: &str,
    cancel_token: &CancelToken,
) -> CoreResult<u32> {
    let mut login = Vec::with_capacity(64);
    login.extend_from_slice(user_hash);
    login.extend_from_slice(&0u32.to_le_bytes());
    login.extend_from_slice(&ED2K_CLIENT_PORT.to_le_bytes());
    login.extend_from_slice(&4u32.to_le_bytes());
    push_string_tag(&mut login, CT_NAME, "Neojet");
    push_u32_tag(&mut login, CT_VERSION, 0x3C);
    push_u32_tag(&mut login, CT_SERVER_FLAGS, 0x038D);
    push_u32_tag(&mut login, CT_EMULE_VERSION, EMULE_COMPAT_VERSION);

    write_ed2k_packet(stream, OP_EDONKEYPROT, OP_LOGINREQUEST, &login).await?;

    let login_deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    loop {
        let remaining = login_deadline.saturating_duration_since(tokio::time::Instant::now());
        if remaining.is_zero() {
            return Err(CoreError::Ed2k(format!("eD2k 服务器 [{server_ep}] 登录响应超时")));
        }
        let (proto, opcode, payload) = tokio::select! {
            _ = cancel_token.cancelled() => return Err(CoreError::Cancelled),
            r = tokio::time::timeout(remaining, read_ed2k_packet(stream)) => {
                r.map_err(|_| CoreError::Ed2k(format!("eD2k 服务器 [{server_ep}] 登录超时")))??
            }
        };
        if proto == OP_EDONKEYPROT && opcode == OP_IDCHANGE && payload.len() >= 4 {
            return Ok(u32::from_le_bytes([
                payload[0], payload[1], payload[2], payload[3],
            ]));
        }
    }
}

/// 并发向最多 3 台 eD2k 服务器发起关键词 + 精确大小检索，返回去重并按源数降序排列的候选文件列表
pub async fn search_ed2k_servers_by_name_and_size(
    servers: &[String],
    keyword: &str,
    exact_size: u64,
    socks_proxy: Option<String>,
    cancel_token: CancelToken,
) -> Vec<Ed2kSearchMatch> {
    let kw = keyword.trim();
    if kw.is_empty() || exact_size == 0 || servers.is_empty() {
        return Vec::new();
    }
    let query_payload = Arc::new(encode_ed2k_search_request(kw, exact_size));
    let user_hash = generate_emule_user_hash();

    let mut set = tokio::task::JoinSet::new();
    for srv in servers.iter().take(3).cloned() {
        let qp = Arc::clone(&query_payload);
        let proxy = socks_proxy.clone();
        let ct = cancel_token.clone();
        set.spawn(async move {
            let mut stream = tokio::select! {
                _ = ct.cancelled() => return Vec::new(),
                r = connect_tcp_with_proxy(&srv, proxy.as_deref()) => match r {
                    Ok(s) => s,
                    Err(_) => return Vec::new(),
                }
            };
            if login_ed2k_server(&mut stream, &user_hash, &srv, &ct)
                .await
                .is_err()
            {
                return Vec::new();
            }
            if write_ed2k_packet(&mut stream, OP_EDONKEYPROT, OP_SEARCHREQUEST, &qp)
                .await
                .is_err()
            {
                return Vec::new();
            }

            let deadline = tokio::time::Instant::now() + Duration::from_secs(6);
            let mut collected = Vec::new();
            loop {
                let rem = deadline.saturating_duration_since(tokio::time::Instant::now());
                if rem.is_zero() {
                    break;
                }
                let res = tokio::select! {
                    _ = ct.cancelled() => break,
                    r = tokio::time::timeout(rem, read_ed2k_packet(&mut stream)) => r,
                };
                let Ok(Ok((proto, opcode, payload))) = res else {
                    break;
                };
                if matches!(proto, OP_EDONKEYPROT | OP_EMULEPROT) && opcode == OP_SEARCHRESULT {
                    collected.extend(parse_ed2k_search_results(&payload, exact_size));
                    if !collected.is_empty() {
                        break;
                    }
                }
            }
            collected
        });
    }

    let mut merged: Vec<Ed2kSearchMatch> = Vec::new();
    while let Some(Ok(list)) = set.join_next().await {
        for m in list {
            if let Some(existing) = merged.iter_mut().find(|e| e.file_hash == m.file_hash) {
                existing.source_count = existing.source_count.max(m.source_count);
                for p in m.direct_peers {
                    if !existing.direct_peers.contains(&p) {
                        existing.direct_peers.push(p);
                    }
                }
            } else {
                merged.push(m);
            }
        }
    }
    merged.sort_by_key(|m| std::cmp::Reverse(m.source_count));
    merged
}

/// 从单个 eD2k Peer 拉取一段精确字节切片 `[sample_offset, sample_offset + sample_len)`，
/// 供跨协议 4 KB 重叠校验确认候选 eD2k 文件与当前 HTTP 任务 100% 为同一文件。
#[allow(clippy::too_many_arguments)]
pub async fn fetch_ed2k_peer_sample_slice(
    peer_ep: &str,
    file_hash: [u8; 16],
    file_size: u64,
    sample_offset: u64,
    sample_len: usize,
    socks_proxy: Option<&str>,
    cancel_token: &CancelToken,
) -> CoreResult<Vec<u8>> {
    if sample_len == 0 {
        return Ok(Vec::new());
    }
    let user_hash = generate_emule_user_hash();
    let mut stream = tokio::select! {
        _ = cancel_token.cancelled() => return Err(CoreError::Cancelled),
        r = connect_tcp_with_proxy(peer_ep, socks_proxy) => r?,
    };

    let hello = build_hello_payload(&user_hash, true);
    write_ed2k_packet(&mut stream, OP_EDONKEYPROT, OP_HELLO, &hello).await?;

    let hs_deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    loop {
        let rem = hs_deadline.saturating_duration_since(tokio::time::Instant::now());
        if rem.is_zero() {
            return Err(CoreError::Ed2k(format!("采样校验 Peer [{peer_ep}] 握手超时")));
        }
        let (proto, opcode, _) = tokio::select! {
            _ = cancel_token.cancelled() => return Err(CoreError::Cancelled),
            r = tokio::time::timeout(rem, read_ed2k_packet(&mut stream)) => {
                r.map_err(|_| CoreError::Ed2k(format!("采样校验 Peer [{peer_ep}] 握手超时")))??
            }
        };
        if proto == OP_EDONKEYPROT && opcode == OP_HELLOANSWER {
            break;
        } else if proto == OP_EDONKEYPROT && opcode == OP_HELLO {
            let ans = build_hello_payload(&user_hash, false);
            let _ = write_ed2k_packet(&mut stream, OP_EDONKEYPROT, OP_HELLOANSWER, &ans).await;
        } else if proto == OP_EMULEPROT && opcode == OP_EMULEINFO {
            let info = build_emule_info_payload();
            let _ = write_ed2k_packet(&mut stream, OP_EMULEPROT, OP_EMULEINFOANSWER, &info).await;
        }
    }

    write_ed2k_packet(&mut stream, OP_EDONKEYPROT, OP_REQFILENAME, &file_hash).await?;
    write_ed2k_packet(&mut stream, OP_EDONKEYPROT, OP_SETREQFILEID, &file_hash).await?;
    write_ed2k_packet(&mut stream, OP_EDONKEYPROT, OP_STARTUPLOADREQ, &file_hash).await?;

    let slot_deadline = tokio::time::Instant::now() + Duration::from_secs(12);
    loop {
        let rem = slot_deadline.saturating_duration_since(tokio::time::Instant::now());
        if rem.is_zero() {
            return Err(CoreError::Ed2k(format!("采样校验 Peer [{peer_ep}] 等待槽位超时")));
        }
        let (proto, opcode, _) = tokio::select! {
            _ = cancel_token.cancelled() => return Err(CoreError::Cancelled),
            r = tokio::time::timeout(rem, read_ed2k_packet(&mut stream)) => {
                r.map_err(|_| CoreError::Ed2k(format!("采样校验 Peer [{peer_ep}] 排队超时")))??
            }
        };
        match (proto, opcode) {
            (OP_EDONKEYPROT, OP_ACCEPTUPLOADREQ) => break,
            (OP_EDONKEYPROT, OP_FILEREQANSNOFIL) => {
                return Err(CoreError::Ed2k(format!("采样校验 Peer [{peer_ep}] 未持有目标文件")));
            }
            (OP_EDONKEYPROT, OP_HELLO) => {
                let ans = build_hello_payload(&user_hash, false);
                let _ = write_ed2k_packet(&mut stream, OP_EDONKEYPROT, OP_HELLOANSWER, &ans).await;
            }
            (OP_EMULEPROT, OP_EMULEINFO) => {
                let info = build_emule_info_payload();
                let _ = write_ed2k_packet(&mut stream, OP_EMULEPROT, OP_EMULEINFOANSWER, &info).await;
            }
            _ => {}
        }
    }

    let use_i64 = file_size >= u32::MAX as u64;
    let end_excl = sample_offset.saturating_add(sample_len as u64);
    send_request_parts(&mut stream, &file_hash, use_i64, &[(sample_offset, end_excl)]).await?;

    let mut out = vec![0u8; sample_len];
    let mut filled = vec![false; sample_len];
    let mut filled_cnt = 0usize;
    let mut compressed_accum: HashMap<u64, CompressedBlockAccum> = HashMap::new();
    let recv_deadline = tokio::time::Instant::now() + Duration::from_secs(12);

    while filled_cnt < sample_len {
        let rem = recv_deadline.saturating_duration_since(tokio::time::Instant::now());
        if rem.is_zero() {
            return Err(CoreError::Ed2k(format!("采样校验 Peer [{peer_ep}] 接收切片超时")));
        }
        let (proto, opcode, payload) = tokio::select! {
            _ = cancel_token.cancelled() => return Err(CoreError::Cancelled),
            r = tokio::time::timeout(rem, read_ed2k_packet(&mut stream)) => {
                r.map_err(|_| CoreError::Ed2k(format!("采样校验 Peer [{peer_ep}] 接收超时")))??
            }
        };

        let maybe_chunk: Option<(u64, Vec<u8>)> = match (proto, opcode) {
            (OP_EDONKEYPROT, OP_SENDINGPART) if payload.len() >= 24 && payload[..16] == file_hash => {
                let start = u32::from_le_bytes(payload[16..20].try_into().unwrap()) as u64;
                let end_c = u32::from_le_bytes(payload[20..24].try_into().unwrap()) as u64;
                let take = payload[24..].len().min(end_c.saturating_sub(start) as usize);
                Some((start, payload[24..24 + take].to_vec()))
            }
            (OP_EMULEPROT, OP_SENDINGPART_I64) if payload.len() >= 32 && payload[..16] == file_hash => {
                let start = u64::from_le_bytes(payload[16..24].try_into().unwrap());
                let end_c = u64::from_le_bytes(payload[24..32].try_into().unwrap());
                let take = payload[32..].len().min(end_c.saturating_sub(start) as usize);
                Some((start, payload[32..32 + take].to_vec()))
            }
            (OP_EMULEPROT, OP_COMPRESSEDPART) if payload.len() >= 24 && payload[..16] == file_hash => {
                let start = u32::from_le_bytes(payload[16..20].try_into().unwrap()) as u64;
                let total_comp = u32::from_le_bytes(payload[20..24].try_into().unwrap()) as usize;
                handle_compressed_fragment(&mut compressed_accum, start, total_comp, &payload[24..])?
            }
            (OP_EMULEPROT, OP_COMPRESSEDPART_I64) if payload.len() >= 28 && payload[..16] == file_hash => {
                let start = u64::from_le_bytes(payload[16..24].try_into().unwrap());
                let total_comp = u32::from_le_bytes(payload[24..28].try_into().unwrap()) as usize;
                handle_compressed_fragment(&mut compressed_accum, start, total_comp, &payload[28..])?
            }
            (OP_EDONKEYPROT, OP_FILEREQANSNOFIL) => {
                return Err(CoreError::Ed2k(format!("采样校验 Peer [{peer_ep}] 已移除文件")));
            }
            _ => None,
        };

        if let Some((c_start, c_data)) = maybe_chunk {
            let c_end = c_start.saturating_add(c_data.len() as u64);
            let ov_start = c_start.max(sample_offset);
            let ov_end = c_end.min(end_excl);
            if ov_start < ov_end {
                let src_i = (ov_start - c_start) as usize;
                let dst_i = (ov_start - sample_offset) as usize;
                let len = (ov_end - ov_start) as usize;
                out[dst_i..dst_i + len].copy_from_slice(&c_data[src_i..src_i + len]);
                for flag in &mut filled[dst_i..dst_i + len] {
                    if !*flag {
                        *flag = true;
                        filled_cnt += 1;
                    }
                }
            }
        }
    }

    let _ = write_ed2k_packet(&mut stream, OP_EDONKEYPROT, OP_CANCELTRANSFER, &[]).await;
    Ok(out)
}

/// 将已通过 4 KB 重叠校验的同大小 eD2k 文件挂载为当前 HTTP 任务的跨协议 P2P 加速引擎
#[allow(clippy::too_many_arguments)]
pub async fn run_ed2k_hybrid_assist(
    matched: Ed2kSearchMatch,
    servers: Vec<String>,
    kad_nodes: Vec<Ed2kKadNode>,
    socks_proxy: Option<String>,
    seg_table: Arc<SharedSegmentTable>,
    disk: RandomAccessFile,
    limiter: HierarchicalLimiter,
    flush_chunk_bytes: usize,
    connected_peers: Arc<AtomicU32>,
    task_id: TaskId,
    event_tx: UnboundedSender<EngineEvent>,
    cancel_token: CancelToken,
) {
    let user_hash = generate_emule_user_hash();
    let link = ParsedEd2kLink {
        file_name: matched.file_name,
        file_size: matched.file_size,
        file_hash: matched.file_hash,
        file_hash_hex: matched.file_hash_hex,
        part_hashes: Vec::new(),
        aich_hash: None,
        web_seeds: Vec::new(),
        peer_sources: matched.direct_peers.clone(),
        server_sources: servers.clone(),
    };

    let peer_queue: Arc<Mutex<VecDeque<String>>> = Arc::new(Mutex::new(VecDeque::new()));
    let seen_peers: Arc<Mutex<HashSet<String>>> = Arc::new(Mutex::new(HashSet::new()));
    let notify = Arc::new(Notify::new());
    {
        let mut q = peer_queue.lock().unwrap();
        let mut seen = seen_peers.lock().unwrap();
        for p in matched.direct_peers {
            if seen.insert(p.clone()) {
                q.push_back(p);
            }
        }
    }

    let mut discovery_handles = Vec::new();
    for srv in servers.into_iter().take(4) {
        let pq = Arc::clone(&peer_queue);
        let sp = Arc::clone(&seen_peers);
        let nt = Arc::clone(&notify);
        let tx = event_tx.clone();
        let ct = cancel_token.clone();
        let proxy = socks_proxy.clone();
        let fhash = link.file_hash;
        let fsize = link.file_size;
        discovery_handles.push(tokio::spawn(async move {
            if let Ok(peers) = query_ed2k_server_sources(
                srv.clone(),
                user_hash,
                fhash,
                fsize,
                proxy,
                task_id,
                tx.clone(),
                ct,
            )
            .await
            {
                let mut added = 0usize;
                {
                    let mut q = pq.lock().unwrap();
                    let mut seen = sp.lock().unwrap();
                    for p in peers {
                        if seen.insert(p.clone()) {
                            q.push_back(p);
                            added += 1;
                        }
                    }
                }
                if added > 0 {
                    emit_worker_log(
                        &tx,
                        task_id,
                        91,
                        LogLevel::Info,
                        format!("跨协议 eD2k 加速 [{srv}] 发现 {added} 个同文件 Peer"),
                    );
                    nt.notify_waiters();
                }
            }
        }));
    }

    if !kad_nodes.is_empty() {
        let pq = Arc::clone(&peer_queue);
        let sp = Arc::clone(&seen_peers);
        let nt = Arc::clone(&notify);
        let ct = cancel_token.clone();
        let fhash = link.file_hash;
        let fsize = link.file_size;
        discovery_handles.push(tokio::spawn(async move {
            let peers = query_kad_nodes_for_sources(kad_nodes, fhash, fsize, ct).await;
            if !peers.is_empty() {
                let mut q = pq.lock().unwrap();
                let mut seen = sp.lock().unwrap();
                for p in peers {
                    if seen.insert(p.clone()) {
                        q.push_back(p);
                    }
                }
                nt.notify_waiters();
            }
        }));
    }

    let servers_done = Arc::new(Notify::new());
    let servers_finished = Arc::new(std::sync::atomic::AtomicBool::new(discovery_handles.is_empty()));
    {
        let sd = Arc::clone(&servers_done);
        let sf = Arc::clone(&servers_finished);
        tokio::spawn(async move {
            for h in discovery_handles {
                let _ = h.await;
            }
            sf.store(true, Ordering::SeqCst);
            sd.notify_waiters();
        });
    }

    let mut workers = tokio::task::JoinSet::new();
    for slot in 0..4u8 {
        let worker_id = 92 + slot;
        let pq = Arc::clone(&peer_queue);
        let nt = Arc::clone(&notify);
        let sd = Arc::clone(&servers_done);
        let sf = Arc::clone(&servers_finished);
        let link_w = link.clone();
        let seg_w = Arc::clone(&seg_table);
        let disk_w = disk.clone();
        let lim_w = limiter.clone();
        let cp_w = Arc::clone(&connected_peers);
        let tx_w = event_tx.clone();
        let ct_w = cancel_token.clone();
        let proxy_w = socks_proxy.clone();

        workers.spawn(async move {
            loop {
                if ct_w.is_cancelled() || seg_w.is_all_completed() {
                    break;
                }
                let next_peer = pq.lock().unwrap().pop_front();
                let Some(peer_ep) = next_peer else {
                    if sf.load(Ordering::SeqCst) {
                        break;
                    }
                    tokio::select! {
                        _ = ct_w.cancelled() => break,
                        _ = nt.notified() => continue,
                        _ = sd.notified() => continue,
                        _ = tokio::time::sleep(Duration::from_millis(300)) => continue,
                    }
                };
                let _ = run_ed2k_peer_worker(
                    worker_id,
                    peer_ep,
                    user_hash,
                    link_w.clone(),
                    proxy_w.clone(),
                    Arc::clone(&seg_w),
                    disk_w.clone(),
                    lim_w.clone(),
                    flush_chunk_bytes,
                    Arc::clone(&cp_w),
                    task_id,
                    tx_w.clone(),
                    ct_w.clone(),
                )
                .await;
            }
        });
    }

    while workers.join_next().await.is_some() {}
}

/// 公开包装：查询单个 eD2k 服务器指定哈希文件的 Peer 列表
pub async fn query_ed2k_server_sources_public(
    server_ep: String,
    file_hash: [u8; 16],
    file_size: u64,
    socks_proxy: Option<String>,
    task_id: TaskId,
    event_tx: UnboundedSender<EngineEvent>,
    cancel_token: CancelToken,
) -> CoreResult<Vec<String>> {
    let user_hash = generate_emule_user_hash();
    query_ed2k_server_sources(
        server_ep,
        user_hash,
        file_hash,
        file_size,
        socks_proxy,
        task_id,
        event_tx,
        cancel_token,
    )
    .await
}

// ---------------------------------------------------------------------------
// eD2k 索引服务器查源
// ---------------------------------------------------------------------------

async fn query_ed2k_server_sources(
    server_ep: String,
    user_hash: [u8; 16],
    file_hash: [u8; 16],
    file_size: u64,
    socks_proxy: Option<String>,
    task_id: TaskId,
    event_tx: UnboundedSender<EngineEvent>,
    cancel_token: CancelToken,
) -> CoreResult<Vec<String>> {
    let mut stream = tokio::select! {
        _ = cancel_token.cancelled() => return Err(CoreError::Cancelled),
        r = connect_tcp_with_proxy(&server_ep, socks_proxy.as_deref()) => r?,
    };

    // 发送 OP_LOGINREQUEST (0xE3, 0x01)
    let mut login = Vec::with_capacity(64);
    login.extend_from_slice(&user_hash);
    login.extend_from_slice(&0u32.to_le_bytes()); // client ID (请求分配)
    login.extend_from_slice(&ED2K_CLIENT_PORT.to_le_bytes());
    login.extend_from_slice(&4u32.to_le_bytes()); // tag count
    push_string_tag(&mut login, CT_NAME, "Neojet");
    push_u32_tag(&mut login, CT_VERSION, 0x3C);
    push_u32_tag(&mut login, CT_SERVER_FLAGS, 0x038D);
    push_u32_tag(&mut login, CT_EMULE_VERSION, EMULE_COMPAT_VERSION);

    write_ed2k_packet(&mut stream, OP_EDONKEYPROT, OP_LOGINREQUEST, &login).await?;

    // 等待 OP_IDCHANGE
    let login_deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    loop {
        let remaining = login_deadline.saturating_duration_since(tokio::time::Instant::now());
        if remaining.is_zero() {
            return Err(CoreError::Ed2k(format!("eD2k 服务器 [{server_ep}] 登录响应超时")));
        }
        let pkt = tokio::select! {
            _ = cancel_token.cancelled() => return Err(CoreError::Cancelled),
            r = tokio::time::timeout(remaining, read_ed2k_packet(&mut stream)) => {
                r.map_err(|_| CoreError::Ed2k(format!("eD2k 服务器 [{server_ep}] 登录超时")))??
            }
        };
        let (proto, opcode, payload) = pkt;
        if proto == OP_EDONKEYPROT && opcode == OP_SERVERMESSAGE && payload.len() >= 2 {
            let msg_len = u16::from_le_bytes([payload[0], payload[1]]) as usize;
            if payload.len() >= 2 + msg_len {
                let msg = String::from_utf8_lossy(&payload[2..2 + msg_len]);
                let first_line = msg.lines().next().unwrap_or("").trim();
                if !first_line.is_empty() {
                    emit_worker_log(
                        &event_tx,
                        task_id,
                        0,
                        LogLevel::Info,
                        format!("eD2k 服务器 [{server_ep}]: {first_line}"),
                    );
                }
            }
        } else if proto == OP_EDONKEYPROT && opcode == OP_IDCHANGE && payload.len() >= 4 {
            let assigned_id = u32::from_le_bytes([payload[0], payload[1], payload[2], payload[3]]);
            emit_worker_log(
                &event_tx,
                task_id,
                0,
                LogLevel::Info,
                format!(
                    "已登录 eD2k 服务器 [{server_ep}] (ID: {assigned_id} {})",
                    if assigned_id >= 16_777_216 {
                        "HighID"
                    } else {
                        "LowID"
                    }
                ),
            );
            break;
        }
    }

    // 发送 OP_GETSOURCES (0xE3, 0x19)
    let mut query = Vec::with_capacity(24);
    query.extend_from_slice(&file_hash);
    if file_size >= u32::MAX as u64 {
        query.extend_from_slice(&0u32.to_le_bytes()); // 64-bit size marker
        query.extend_from_slice(&file_size.to_le_bytes());
    } else {
        query.extend_from_slice(&(file_size as u32).to_le_bytes());
    }
    write_ed2k_packet(&mut stream, OP_EDONKEYPROT, OP_GETSOURCES, &query).await?;

    // 读取 OP_FOUNDSOURCES (0x42) / OP_FOUNDSOURCES_OBFU (0x44)
    let mut found_peers = Vec::new();
    let src_deadline = tokio::time::Instant::now() + Duration::from_secs(8);
    loop {
        let remaining = src_deadline.saturating_duration_since(tokio::time::Instant::now());
        if remaining.is_zero() {
            break;
        }
        let res = tokio::select! {
            _ = cancel_token.cancelled() => return Err(CoreError::Cancelled),
            r = tokio::time::timeout(remaining, read_ed2k_packet(&mut stream)) => r,
        };
        let Ok(Ok((proto, opcode, payload))) = res else {
            break;
        };
        if proto != OP_EDONKEYPROT {
            continue;
        }
        if (opcode == OP_FOUNDSOURCES || opcode == OP_FOUNDSOURCES_OBFU) && payload.len() >= 17 {
            if payload[..16] != file_hash {
                continue;
            }
            let count = payload[16] as usize;
            let mut cursor = 17usize;
            for _ in 0..count {
                if cursor + 6 > payload.len() {
                    break;
                }
                let ip_le = u32::from_le_bytes([
                    payload[cursor],
                    payload[cursor + 1],
                    payload[cursor + 2],
                    payload[cursor + 3],
                ]);
                let port = u16::from_le_bytes([payload[cursor + 4], payload[cursor + 5]]);
                let b0 = payload[cursor];
                let b1 = payload[cursor + 1];
                let b2 = payload[cursor + 2];
                let b3 = payload[cursor + 3];
                cursor += 6;

                if opcode == OP_FOUNDSOURCES_OBFU {
                    if cursor >= payload.len() {
                        break;
                    }
                    let crypt_opt = payload[cursor];
                    cursor += 1;
                    if (crypt_opt & 0x80) != 0 {
                        if cursor + 16 > payload.len() {
                            break;
                        }
                        cursor += 16;
                    }
                }

                // 过滤 LowID (ip_le < 16_777_216) 与 0 端口
                if ip_le >= 16_777_216 && port > 0 {
                    let addr = SocketAddr::from((Ipv4Addr::new(b0, b1, b2, b3), port));
                    let s = addr.to_string();
                    if !found_peers.contains(&s) {
                        found_peers.push(s);
                    }
                }
            }
            break;
        }
    }

    Ok(found_peers)
}

// ---------------------------------------------------------------------------
// eD2k / eMule Peer 握手与分片传输
// ---------------------------------------------------------------------------

struct PeerCountGuard(Arc<AtomicU32>);

impl PeerCountGuard {
    fn acquire(counter: Arc<AtomicU32>) -> Self {
        counter.fetch_add(1, Ordering::Relaxed);
        Self(counter)
    }
}

impl Drop for PeerCountGuard {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::Relaxed);
    }
}

fn build_hello_payload(user_hash: &[u8; 16], include_hash_len_prefix: bool) -> Vec<u8> {
    let mut buf = Vec::with_capacity(64);
    if include_hash_len_prefix {
        buf.push(16u8);
    }
    buf.extend_from_slice(user_hash);
    buf.extend_from_slice(&0u32.to_le_bytes()); // IP
    buf.extend_from_slice(&ED2K_CLIENT_PORT.to_le_bytes());
    buf.extend_from_slice(&3u32.to_le_bytes()); // tag count
    push_string_tag(&mut buf, CT_NAME, "Neojet");
    push_u32_tag(&mut buf, CT_VERSION, 0x3C);
    push_u32_tag(&mut buf, CT_EMULE_VERSION, EMULE_COMPAT_VERSION);
    buf.extend_from_slice(&0u32.to_le_bytes()); // server IP
    buf.extend_from_slice(&0u16.to_le_bytes()); // server port
    buf
}

fn build_emule_info_payload() -> Vec<u8> {
    let mut buf = Vec::with_capacity(16);
    buf.push(0x47); // client version
    buf.push(0x01); // protocol version
    buf.extend_from_slice(&0u32.to_le_bytes()); // tag count
    buf
}

fn parse_part_bitmap(payload: &[u8], file_hash: &[u8; 16], file_size: u64) -> Option<Vec<bool>> {
    if payload.len() < 18 || payload[..16] != *file_hash {
        return None;
    }
    let part_count = u16::from_le_bytes([payload[16], payload[17]]) as usize;
    if part_count == 0 {
        let total_parts = file_size.div_ceil(ED2K_PART_SIZE).max(1) as usize;
        return Some(vec![true; total_parts]);
    }
    let bytes_needed = part_count.div_ceil(8);
    if payload.len() < 18 + bytes_needed {
        return None;
    }
    let mut bitmap = Vec::with_capacity(part_count);
    for i in 0..part_count {
        let b = payload[18 + i / 8];
        bitmap.push((b & (1 << (i % 8))) != 0);
    }
    Some(bitmap)
}

async fn send_request_parts(
    stream: &mut TcpStream,
    file_hash: &[u8; 16],
    use_i64: bool,
    ranges: &[(u64, u64)], // (start, end_exclusive)
) -> CoreResult<()> {
    if use_i64 {
        let mut p = Vec::with_capacity(16 + 48);
        p.extend_from_slice(file_hash);
        for i in 0..3 {
            let s = ranges.get(i).map(|r| r.0).unwrap_or(0);
            p.extend_from_slice(&s.to_le_bytes());
        }
        for i in 0..3 {
            let e = ranges.get(i).map(|r| r.1).unwrap_or(0);
            p.extend_from_slice(&e.to_le_bytes());
        }
        write_ed2k_packet(stream, OP_EMULEPROT, OP_REQUESTPARTS_I64, &p).await
    } else {
        let mut p = Vec::with_capacity(16 + 24);
        p.extend_from_slice(file_hash);
        for i in 0..3 {
            let s = ranges.get(i).map(|r| r.0 as u32).unwrap_or(0);
            p.extend_from_slice(&s.to_le_bytes());
        }
        for i in 0..3 {
            let e = ranges.get(i).map(|r| r.1 as u32).unwrap_or(0);
            p.extend_from_slice(&e.to_le_bytes());
        }
        write_ed2k_packet(stream, OP_EDONKEYPROT, OP_REQUESTPARTS, &p).await
    }
}

struct CompressedBlockAccum {
    total_compressed_len: usize,
    data: Vec<u8>,
}

struct ActiveSegGuard {
    table: Arc<SharedSegmentTable>,
    seg_index: Option<u16>,
}

impl ActiveSegGuard {
    fn new(table: Arc<SharedSegmentTable>, seg_index: u16) -> Self {
        Self {
            table,
            seg_index: Some(seg_index),
        }
    }

    fn complete(&mut self) {
        self.seg_index = None;
    }
}

impl Drop for ActiveSegGuard {
    fn drop(&mut self) {
        if let Some(idx) = self.seg_index.take() {
            self.table.release_to_pending(idx);
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn run_ed2k_peer_worker(
    worker_id: u8,
    peer_ep: String,
    user_hash: [u8; 16],
    link: ParsedEd2kLink,
    socks_proxy: Option<String>,
    seg_table: Arc<SharedSegmentTable>,
    disk: RandomAccessFile,
    limiter: HierarchicalLimiter,
    flush_chunk_bytes: usize,
    connected_peers: Arc<AtomicU32>,
    task_id: TaskId,
    event_tx: UnboundedSender<EngineEvent>,
    cancel_token: CancelToken,
) -> CoreResult<()> {
    let mut stream = tokio::select! {
        _ = cancel_token.cancelled() => return Err(CoreError::Cancelled),
        r = connect_tcp_with_proxy(&peer_ep, socks_proxy.as_deref()) => r?,
    };

    // 1. 握手：发送 OP_HELLO
    let hello = build_hello_payload(&user_hash, true);
    write_ed2k_packet(&mut stream, OP_EDONKEYPROT, OP_HELLO, &hello).await?;

    let hs_deadline = tokio::time::Instant::now() + Duration::from_secs(12);
    loop {
        let remaining = hs_deadline.saturating_duration_since(tokio::time::Instant::now());
        if remaining.is_zero() {
            return Err(CoreError::Ed2k(format!("Peer [{peer_ep}] 握手超时")));
        }
        let (proto, opcode, _) = tokio::select! {
            _ = cancel_token.cancelled() => return Err(CoreError::Cancelled),
            r = tokio::time::timeout(remaining, read_ed2k_packet(&mut stream)) => {
                r.map_err(|_| CoreError::Ed2k(format!("Peer [{peer_ep}] 握手响应超时")))??
            }
        };
        if proto == OP_EDONKEYPROT && opcode == OP_HELLOANSWER {
            break;
        } else if proto == OP_EDONKEYPROT && opcode == OP_HELLO {
            let ans = build_hello_payload(&user_hash, false);
            let _ = write_ed2k_packet(&mut stream, OP_EDONKEYPROT, OP_HELLOANSWER, &ans).await;
        } else if proto == OP_EMULEPROT && opcode == OP_EMULEINFO {
            let info = build_emule_info_payload();
            let _ = write_ed2k_packet(&mut stream, OP_EMULEPROT, OP_EMULEINFOANSWER, &info).await;
        }
    }

    // 2. 请求文件名、声明目标文件 ID 及排队获取上传槽位
    write_ed2k_packet(&mut stream, OP_EDONKEYPROT, OP_REQFILENAME, &link.file_hash).await?;
    write_ed2k_packet(&mut stream, OP_EDONKEYPROT, OP_SETREQFILEID, &link.file_hash).await?;
    if link.file_size >= ED2K_PART_SIZE && link.part_hashes.is_empty() {
        let _ = write_ed2k_packet(&mut stream, OP_EDONKEYPROT, OP_HASHSETREQUEST, &link.file_hash).await;
    }
    write_ed2k_packet(&mut stream, OP_EDONKEYPROT, OP_STARTUPLOADREQ, &link.file_hash).await?;

    let mut part_bitmap: Option<Vec<bool>> = None;
    let slot_deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    loop {
        if seg_table.is_all_completed() {
            return Ok(());
        }
        let remaining = slot_deadline.saturating_duration_since(tokio::time::Instant::now());
        if remaining.is_zero() {
            return Err(CoreError::Ed2k(format!("Peer [{peer_ep}] 等待上传槽位超时")));
        }
        let (proto, opcode, payload) = tokio::select! {
            _ = cancel_token.cancelled() => return Err(CoreError::Cancelled),
            r = tokio::time::timeout(remaining, read_ed2k_packet(&mut stream)) => {
                r.map_err(|_| CoreError::Ed2k(format!("Peer [{peer_ep}] 排队超时")))??
            }
        };
        match (proto, opcode) {
            (OP_EDONKEYPROT, OP_FILESTATUS) => {
                part_bitmap = parse_part_bitmap(&payload, &link.file_hash, link.file_size);
            }
            (OP_EDONKEYPROT, OP_FILEREQANSNOFIL) => {
                return Err(CoreError::Ed2k(format!("Peer [{peer_ep}] 未持有目标文件")));
            }
            (OP_EDONKEYPROT, OP_QUEUERANKING) if payload.len() >= 2 => {
                let rank = u16::from_le_bytes([payload[0], payload[1]]);
                emit_worker_log(
                    &event_tx,
                    task_id,
                    worker_id,
                    LogLevel::Info,
                    format!("eD2k [{peer_ep}] 正在对方上传队列中等待，当前排位: #{rank}"),
                );
            }
            (OP_EMULEPROT, OP_QUEUERANKING_EMULE) if payload.len() >= 2 => {
                let rank = u16::from_le_bytes([payload[0], payload[1]]);
                emit_worker_log(
                    &event_tx,
                    task_id,
                    worker_id,
                    LogLevel::Info,
                    format!("eD2k [{peer_ep}] 排队中，当前排位: #{rank}"),
                );
            }
            (OP_EDONKEYPROT, OP_ACCEPTUPLOADREQ) => {
                break;
            }
            (OP_EDONKEYPROT, OP_HELLO) => {
                let ans = build_hello_payload(&user_hash, false);
                let _ = write_ed2k_packet(&mut stream, OP_EDONKEYPROT, OP_HELLOANSWER, &ans).await;
            }
            (OP_EMULEPROT, OP_EMULEINFO) => {
                let info = build_emule_info_payload();
                let _ = write_ed2k_packet(&mut stream, OP_EMULEPROT, OP_EMULEINFOANSWER, &info).await;
            }
            (OP_EDONKEYPROT, OP_HASHSETANSWER) => {}
            _ => {}
        }
    }

    let _peer_guard = PeerCountGuard::acquire(connected_peers);
    emit_worker_log(
        &event_tx,
        task_id,
        worker_id,
        LogLevel::Info,
        format!("已获得 eD2k Peer [{peer_ep}] 上传槽位，开始分片传输"),
    );

    let use_i64 = link.file_size >= u32::MAX as u64;

    // 3. 分片下载主循环
    while !cancel_token.is_cancelled() {
        let Some(work) = seg_table.acquire_work_for_parts(part_bitmap.as_deref(), ED2K_PART_SIZE)
        else {
            break;
        };
        let mut seg_guard = ActiveSegGuard::new(Arc::clone(&seg_table), work.seg_index);

        if let Some(victim) = work.stolen_from {
            emit_worker_log(
                &event_tx,
                task_id,
                worker_id,
                LogLevel::Info,
                format!(
                    "eD2k [{peer_ep}] 动态窃取分片 #{victim} 后半段 -> 新分片 #{} [{}-{}]",
                    work.seg_index, work.start_offset, work.initial_end
                ),
            );
        }

        let mut next_req_offset = work.start_offset;
        let seg_end_excl = work.initial_end + 1;
        let mut write_cursor = work.start_offset;
        let mut compressed_accum: HashMap<u64, CompressedBlockAccum> = HashMap::new();
        let mut pending_blocks: VecDeque<(u64, u64)> = VecDeque::new();
        let mut seg_done = false;
        let mut seg_err: Option<CoreError> = None;

        let table_for_flush = Arc::clone(&seg_table);
        let seg_idx = work.seg_index;
        let mut write_buf = SegmentWriteBuffer::new(disk.clone(), flush_chunk_bytes, move |end| {
            table_for_flush.confirm_flushed(seg_idx, end);
        });

        while !seg_done {
            // 填充最多 3 个子块流水线
            if pending_blocks.is_empty() && next_req_offset < seg_end_excl {
                let mut batch = Vec::with_capacity(3);
                while batch.len() < 3 && next_req_offset < seg_end_excl {
                    let b_end = (next_req_offset + ED2K_BLOCK_SIZE).min(seg_end_excl);
                    batch.push((next_req_offset, b_end));
                    pending_blocks.push_back((next_req_offset, b_end));
                    next_req_offset = b_end;
                }
                if let Err(e) =
                    send_request_parts(&mut stream, &link.file_hash, use_i64, &batch).await
                {
                    seg_err = Some(e);
                    break;
                }
            } else if pending_blocks.is_empty() {
                break;
            }

            let (proto, opcode, payload) = tokio::select! {
                _ = cancel_token.cancelled() => {
                    seg_err = Some(CoreError::Cancelled);
                    break;
                }
                r = tokio::time::timeout(Duration::from_secs(20), read_ed2k_packet(&mut stream)) => {
                    match r {
                        Ok(Ok(pkt)) => pkt,
                        Ok(Err(e)) => {
                            seg_err = Some(e);
                            break;
                        }
                        Err(_) => {
                            seg_err = Some(CoreError::Ed2k(format!("Peer [{peer_ep}] 数据包接收超时")));
                            break;
                        }
                    }
                }
            };

            let maybe_chunk: Option<(u64, Vec<u8>)> = match (proto, opcode) {
                (OP_EDONKEYPROT, OP_SENDINGPART) if payload.len() >= 24 => {
                    if payload[..16] != link.file_hash {
                        None
                    } else {
                        let start = u32::from_le_bytes(payload[16..20].try_into().unwrap()) as u64;
                        let end_excl = u32::from_le_bytes(payload[20..24].try_into().unwrap()) as u64;
                        let data = &payload[24..];
                        let expected_len = end_excl.saturating_sub(start) as usize;
                        let take = data.len().min(expected_len);
                        Some((start, data[..take].to_vec()))
                    }
                }
                (OP_EMULEPROT, OP_SENDINGPART_I64) if payload.len() >= 32 => {
                    if payload[..16] != link.file_hash {
                        None
                    } else {
                        let start = u64::from_le_bytes(payload[16..24].try_into().unwrap());
                        let end_excl = u64::from_le_bytes(payload[24..32].try_into().unwrap());
                        let data = &payload[32..];
                        let expected_len = end_excl.saturating_sub(start) as usize;
                        let take = data.len().min(expected_len);
                        Some((start, data[..take].to_vec()))
                    }
                }
                (OP_EMULEPROT, OP_COMPRESSEDPART) if payload.len() >= 24 => {
                    if payload[..16] != link.file_hash {
                        None
                    } else {
                        let start = u32::from_le_bytes(payload[16..20].try_into().unwrap()) as u64;
                        let total_comp =
                            u32::from_le_bytes(payload[20..24].try_into().unwrap()) as usize;
                        handle_compressed_fragment(
                            &mut compressed_accum,
                            start,
                            total_comp,
                            &payload[24..],
                        )?
                    }
                }
                (OP_EMULEPROT, OP_COMPRESSEDPART_I64) if payload.len() >= 28 => {
                    if payload[..16] != link.file_hash {
                        None
                    } else {
                        let start = u64::from_le_bytes(payload[16..24].try_into().unwrap());
                        let total_comp =
                            u32::from_le_bytes(payload[24..28].try_into().unwrap()) as usize;
                        handle_compressed_fragment(
                            &mut compressed_accum,
                            start,
                            total_comp,
                            &payload[28..],
                        )?
                    }
                }
                (OP_EDONKEYPROT, OP_FILEREQANSNOFIL) => {
                    return Err(CoreError::Ed2k(format!("Peer [{peer_ep}] 已移除该文件")));
                }
                _ => None,
            };

            if let Some((start_off, chunk_bytes)) = maybe_chunk {
                let mut offset = start_off;
                let mut slice = chunk_bytes.as_slice();
                if offset < write_cursor {
                    let skip = (write_cursor - offset) as usize;
                    if skip >= slice.len() {
                        continue;
                    }
                    slice = &slice[skip..];
                    offset = write_cursor;
                }
                if offset != write_cursor {
                    // 仅对连续区间推进；若乱序则先直接写盘并检查是否覆盖当前分片边界
                    let (_, end_cur) = match seg_table.current_segment_bounds(work.seg_index) {
                        Some(b) => b,
                        None => {
                            seg_guard.complete();
                            break;
                        }
                    };
                    if offset <= end_cur {
                        let max_w = (end_cur - offset + 1) as usize;
                        let wlen = slice.len().min(max_w);
                        if wlen > 0 {
                            limiter.acquire(wlen).await;
                            disk.write_all_at(offset, Bytes::copy_from_slice(&slice[..wlen]))
                                .await?;
                        }
                    }
                    continue;
                }

                let (write_len, reached_end) =
                    seg_table.claim_chunk(work.seg_index, offset, slice.len());
                if write_len > 0 {
                    limiter.acquire(write_len).await;
                    if let Err(io_err) = write_buf.write(offset, &slice[..write_len]).await {
                        let _ = write_buf.finish().await;
                        seg_table.rollback_unflushed(work.seg_index);
                        seg_guard.complete();
                        return Err(io_err);
                    }
                    write_cursor += write_len as u64;
                }

                while let Some(&(_, b_end)) = pending_blocks.front() {
                    if write_cursor >= b_end {
                        pending_blocks.pop_front();
                    } else {
                        break;
                    }
                }

                if reached_end {
                    seg_done = true;
                    emit_worker_log(
                        &event_tx,
                        task_id,
                        worker_id,
                        LogLevel::Info,
                        format!("eD2k [{peer_ep}] 分片 #{} 下载完成", work.seg_index),
                    );
                }
            }
        }

        if let Err(io_err) = write_buf.finish().await {
            seg_table.rollback_unflushed(work.seg_index);
            seg_guard.complete();
            return Err(io_err);
        }
        if seg_done {
            seg_guard.complete();
        }
        if let Some(err) = seg_err {
            return Err(err);
        }
    }

    let _ = write_ed2k_packet(&mut stream, OP_EDONKEYPROT, OP_CANCELTRANSFER, &[]).await;
    Ok(())
}

fn handle_compressed_fragment(
    accum_map: &mut HashMap<u64, CompressedBlockAccum>,
    start: u64,
    total_compressed_len: usize,
    fragment: &[u8],
) -> CoreResult<Option<(u64, Vec<u8>)>> {
    if total_compressed_len == 0 || total_compressed_len > MAX_ED2K_PACKET_LEN {
        return Err(CoreError::Ed2k(format!(
            "非法压缩块长度: {total_compressed_len}"
        )));
    }
    let entry = accum_map
        .entry(start)
        .or_insert_with(|| CompressedBlockAccum {
            total_compressed_len,
            data: Vec::with_capacity(total_compressed_len),
        });
    entry.data.extend_from_slice(fragment);

    if entry.data.len() >= entry.total_compressed_len {
        let finished = accum_map.remove(&start).expect("entry exists");
        let mut decoder = ZlibDecoder::new(&finished.data[..finished.total_compressed_len]);
        let mut decompressed = Vec::new();
        decoder
            .read_to_end(&mut decompressed)
            .map_err(|e| CoreError::Ed2k(format!("OP_COMPRESSEDPART zlib 解压失败: {e}")))?;
        return Ok(Some((start, decompressed)));
    }
    Ok(None)
}

// ---------------------------------------------------------------------------
// 混合调度器入口（eD2k 服务器查源 + 多 Peer 并发 + HTTP/FTP WebSeed）
// ---------------------------------------------------------------------------

#[allow(clippy::too_many_arguments)]
pub async fn execute_ed2k_download(
    client: reqwest::Client,
    task: DownloadTask,
    link: ParsedEd2kLink,
    seg_table: Arc<SharedSegmentTable>,
    disk: RandomAccessFile,
    limiter: HierarchicalLimiter,
    disk_cache_mb: u32,
    socks_proxy: Option<String>,
    ed2k_cfg: Option<Ed2kRuntimeConfig>,
    connected_peers: Arc<AtomicU32>,
    adaptive_max_threads: u8,
    p2sp_trigger: Option<CancelToken>,
    event_tx: UnboundedSender<EngineEvent>,
    cancel_token: CancelToken,
) -> CoreResult<()> {
    let max_peers = compute_adaptive_ed2k_peers(
        link.file_size,
        task.auto_threads,
        task.max_threads,
        adaptive_max_threads,
    );
    let max_peers_hint = max_peers.clamp(1, u8::MAX as usize) as u8;
    let flush_chunk_bytes = compute_worker_flush_chunk_bytes(disk_cache_mb, max_peers_hint);
    let task_sources = collect_ed2k_sources(&link, &task.mirror_urls, Some(&Ed2kRuntimeConfig::default()), false);
    let task_has_any = !task_sources.servers.is_empty()
        || !task_sources.peers.is_empty()
        || !task_sources.web_seeds.is_empty();
    let task_only_loopback = task_has_any
        && task_sources.servers.iter().all(|s| is_loopback_endpoint(s))
        && task_sources.peers.iter().all(|p| is_loopback_endpoint(p))
        && task_sources.web_seeds.iter().all(|w| is_loopback_url(w));

    let mut effective_cfg = ed2k_cfg;
    if let Some(ref mut cfg) = effective_cfg {
        let need_met = cfg.servers.is_empty() && !cfg.server_met_urls.is_empty();
        let need_kad = cfg.kad_nodes.is_empty() && !cfg.nodes_dat_urls.is_empty();
        if need_met || need_kad {
            let met_urls: Vec<String> = if need_met {
                cfg.server_met_urls
                    .iter()
                    .filter(|u| !task_only_loopback || is_loopback_url(u))
                    .cloned()
                    .collect()
            } else {
                Vec::new()
            };
            let nodes_urls: Vec<String> = if need_kad {
                cfg.nodes_dat_urls
                    .iter()
                    .filter(|u| !task_only_loopback || is_loopback_url(u))
                    .cloned()
                    .collect()
            } else {
                Vec::new()
            };
            if !met_urls.is_empty() || !nodes_urls.is_empty() {
                emit_worker_log(
                    &event_tx,
                    task.id,
                    0,
                    LogLevel::Info,
                    format!(
                        "正在按需同步 eD2k 源（server.met: {} 个，nodes.dat: {} 个）...",
                        met_urls.len(),
                        nodes_urls.len()
                    ),
                );
                let report = sync_ed2k_remote_sources(&client, &met_urls, &nodes_urls).await;
                if need_met && !report.met_servers.is_empty() {
                    cfg.servers = report.met_servers;
                }
                if need_kad && !report.kad_nodes.is_empty() {
                    cfg.kad_nodes = report.kad_nodes;
                }
                for err in report.errors {
                    emit_worker_log(&event_tx, task.id, 0, LogLevel::Warn, err);
                }
            }
        }
    }

    let sources = collect_ed2k_sources(&link, &task.mirror_urls, effective_cfg.as_ref(), task_only_loopback);
    let kad_nodes: Vec<Ed2kKadNode> = effective_cfg
        .as_ref()
        .map(|cfg| {
            cfg.kad_nodes
                .iter()
                .filter(|n| {
                    !task_only_loopback
                        || n.ip.parse::<IpAddr>().is_ok_and(|ip| ip.is_loopback())
                })
                .cloned()
                .collect()
        })
        .unwrap_or_default();
    let user_hash = generate_emule_user_hash();

    emit_worker_log(
        &event_tx,
        task.id,
        0,
        LogLevel::Info,
        format!(
            "启动 eD2k 引擎 | MD4: {} | 服务器: {} 个 | Kad 节点: {} 个 | 直连节点: {} 个 | WebSeed: {} 个",
            link.file_hash_hex,
            sources.servers.len(),
            kad_nodes.len(),
            sources.peers.len(),
            sources.web_seeds.len()
        ),
    );

    if sources.servers.is_empty()
        && kad_nodes.is_empty()
        && sources.peers.is_empty()
        && sources.web_seeds.is_empty()
    {
        return Err(CoreError::Ed2k(
            "未找到任何可用的 eD2k 服务器、Kad 节点、直连节点或 WebSeed 镜像源".into(),
        ));
    }

    let peer_queue: Arc<Mutex<VecDeque<String>>> = Arc::new(Mutex::new(VecDeque::new()));
    let seen_peers: Arc<Mutex<HashSet<String>>> = Arc::new(Mutex::new(HashSet::new()));
    let notify = Arc::new(Notify::new());

    {
        let mut q = peer_queue.lock().unwrap();
        let mut seen = seen_peers.lock().unwrap();
        for p in sources.peers {
            if seen.insert(p.clone()) {
                q.push_back(p);
            }
        }
    }

    let servers_for_p2sp = sources.servers.clone();
    let kad_for_p2sp = kad_nodes.clone();

    // 1. 并发查询 eD2k 服务器源列表
    let mut server_handles = Vec::new();
    for srv in sources.servers {
        let pq = Arc::clone(&peer_queue);
        let sp = Arc::clone(&seen_peers);
        let nt = Arc::clone(&notify);
        let tx = event_tx.clone();
        let ct = cancel_token.clone();
        let proxy = socks_proxy.clone();
        let tid = task.id;
        let fhash = link.file_hash;
        let fsize = link.file_size;

        server_handles.push(tokio::spawn(async move {
            match query_ed2k_server_sources(
                srv.clone(),
                user_hash,
                fhash,
                fsize,
                proxy,
                tid,
                tx.clone(),
                ct,
            )
            .await
            {
                Ok(peers) => {
                    let mut added = 0usize;
                    if !peers.is_empty() {
                        let mut q = pq.lock().unwrap();
                        let mut seen = sp.lock().unwrap();
                        for p in peers {
                            if seen.insert(p.clone()) {
                                q.push_back(p);
                                added += 1;
                            }
                        }
                    }
                    if added > 0 {
                        emit_worker_log(
                            &tx,
                            tid,
                            0,
                            LogLevel::Info,
                            format!("eD2k 服务器 [{srv}] 返回 {added} 个新 Peer 节点"),
                        );
                        nt.notify_waiters();
                    }
                }
                Err(CoreError::Cancelled) => {}
                Err(e) => {
                    emit_worker_log(
                        &tx,
                        tid,
                        0,
                        LogLevel::Warn,
                        format!("查询 eD2k 服务器 [{srv}] 失败: {e}"),
                    );
                }
            }
        }));
    }

    // 1.5 并发通过 Kademlia2 UDP 节点查源
    if !kad_nodes.is_empty() {
        let pq = Arc::clone(&peer_queue);
        let sp = Arc::clone(&seen_peers);
        let nt = Arc::clone(&notify);
        let tx = event_tx.clone();
        let ct = cancel_token.clone();
        let tid = task.id;
        let fhash = link.file_hash;
        let fsize = link.file_size;
        let kad_cnt = kad_nodes.len();

        server_handles.push(tokio::spawn(async move {
            let peers = query_kad_nodes_for_sources(kad_nodes, fhash, fsize, ct).await;
            let mut added = 0usize;
            if !peers.is_empty() {
                let mut q = pq.lock().unwrap();
                let mut seen = sp.lock().unwrap();
                for p in peers {
                    if seen.insert(p.clone()) {
                        q.push_back(p);
                        added += 1;
                    }
                }
            }
            if added > 0 {
                emit_worker_log(
                    &tx,
                    tid,
                    0,
                    LogLevel::Info,
                    format!("Kad 网络（{kad_cnt} 个引导节点）返回 {added} 个新 Peer 节点"),
                );
                nt.notify_waiters();
            }
        }));
    }

    let servers_done = Arc::new(tokio::sync::Notify::new());
    let servers_finished_flag = Arc::new(std::sync::atomic::AtomicBool::new(server_handles.is_empty()));
    {
        let sd = Arc::clone(&servers_done);
        let sf = Arc::clone(&servers_finished_flag);
        tokio::spawn(async move {
            for h in server_handles {
                let _ = h.await;
            }
            sf.store(true, Ordering::SeqCst);
            sd.notify_waiters();
        });
    }

    // 1.8 低速二次扩源（再扫一轮服务器与 Kad 节点）
    if let Some(trig) = p2sp_trigger {
        let pq = Arc::clone(&peer_queue);
        let sp = Arc::clone(&seen_peers);
        let nt = Arc::clone(&notify);
        let tx = event_tx.clone();
        let ct = cancel_token.clone();
        let proxy = socks_proxy.clone();
        let seg_chk = Arc::clone(&seg_table);
        let tid = task.id;
        let fhash = link.file_hash;
        let fsize = link.file_size;
        tokio::spawn(async move {
            tokio::select! {
                _ = ct.cancelled() => return,
                _ = trig.cancelled() => {}
            }
            if seg_chk.is_all_completed() || ct.is_cancelled() {
                return;
            }
            emit_worker_log(
                &tx,
                tid,
                0,
                LogLevel::Info,
                "eD2k 当前速度未跑满带宽，正在触发二次服务器与 Kad 扩源...".into(),
            );
            for srv in servers_for_p2sp {
                if let Ok(peers) = query_ed2k_server_sources(
                    srv,
                    user_hash,
                    fhash,
                    fsize,
                    proxy.clone(),
                    tid,
                    tx.clone(),
                    ct.clone(),
                )
                .await
                {
                    let mut added = 0usize;
                    {
                        let mut q = pq.lock().unwrap();
                        let mut seen = sp.lock().unwrap();
                        for p in peers {
                            if seen.insert(p.clone()) {
                                q.push_back(p);
                                added += 1;
                            }
                        }
                    }
                    if added > 0 {
                        nt.notify_waiters();
                    }
                }
            }
            if !kad_for_p2sp.is_empty() && !ct.is_cancelled() {
                let peers = query_kad_nodes_for_sources(kad_for_p2sp, fhash, fsize, ct).await;
                if !peers.is_empty() {
                    let mut q = pq.lock().unwrap();
                    let mut seen = sp.lock().unwrap();
                    for p in peers {
                        if seen.insert(p.clone()) {
                            q.push_back(p);
                        }
                    }
                    nt.notify_waiters();
                }
            }
        });
    }

    // 2. 启动可选的 HTTP/FTP WebSeed 混合加速协程
    let mut worker_handles = tokio::task::JoinSet::new();
    for (idx, seed_url) in sources.web_seeds.into_iter().enumerate() {
        let client_w = client.clone();
        let headers_w = task.headers.clone();
        let seg_w = Arc::clone(&seg_table);
        let disk_w = disk.clone();
        let lim_w = limiter.clone();
        let tx_w = event_tx.clone();
        let ct_w = cancel_token.clone();
        let tid = task.id;
        let worker_id = (50 + idx).min(250) as u8;

        worker_handles.spawn(async move {
            while !ct_w.is_cancelled() {
                let Some(work) = seg_w.acquire_work() else {
                    break;
                };
                let proto = ProtocolKind::detect(&seed_url);
                let res = match proto {
                    ProtocolKind::Ftp => {
                        download_ftp_segment(
                            &seed_url,
                            true,
                            &work,
                            &seg_w,
                            &disk_w,
                            &lim_w,
                            flush_chunk_bytes,
                            &ct_w,
                        )
                        .await
                    }
                    _ => {
                        download_single_assignment(
                            &client_w,
                            &seed_url,
                            &headers_w,
                            true,
                            &work,
                            &seg_w,
                            &disk_w,
                            &lim_w,
                            flush_chunk_bytes,
                            &ct_w,
                        )
                        .await
                    }
                };
                match res {
                    Ok(()) => {
                        emit_worker_log(
                            &tx_w,
                            tid,
                            worker_id,
                            LogLevel::Info,
                            format!("eD2k WebSeed [{seed_url}] 完成分片 #{}", work.seg_index),
                        );
                    }
                    Err(CoreError::Cancelled) => {
                        seg_w.release_to_pending(work.seg_index);
                        break;
                    }
                    Err(e) => {
                        seg_w.release_to_pending(work.seg_index);
                        emit_worker_log(
                            &tx_w,
                            tid,
                            worker_id,
                            LogLevel::Warn,
                            format!("eD2k WebSeed [{seed_url}] 异常: {e}"),
                        );
                        break;
                    }
                }
            }
        });
    }

    // 3. 启动 P2P Peer 并发调度池
    for slot in 0..max_peers {
        let worker_id = (slot + 1) as u8;
        let pq = Arc::clone(&peer_queue);
        let nt = Arc::clone(&notify);
        let sd = Arc::clone(&servers_done);
        let sf = Arc::clone(&servers_finished_flag);
        let link_w = link.clone();
        let seg_w = Arc::clone(&seg_table);
        let disk_w = disk.clone();
        let lim_w = limiter.clone();
        let cp_w = Arc::clone(&connected_peers);
        let tx_w = event_tx.clone();
        let ct_w = cancel_token.clone();
        let proxy_w = socks_proxy.clone();
        let tid = task.id;

        worker_handles.spawn(async move {
            loop {
                if ct_w.is_cancelled() || seg_w.is_all_completed() {
                    break;
                }
                let next_peer = pq.lock().unwrap().pop_front();
                let Some(peer_ep) = next_peer else {
                    if sf.load(Ordering::SeqCst) {
                        break;
                    }
                    tokio::select! {
                        _ = ct_w.cancelled() => break,
                        _ = nt.notified() => continue,
                        _ = sd.notified() => continue,
                        _ = tokio::time::sleep(Duration::from_millis(300)) => continue,
                    }
                };

                match run_ed2k_peer_worker(
                    worker_id,
                    peer_ep.clone(),
                    user_hash,
                    link_w.clone(),
                    proxy_w.clone(),
                    Arc::clone(&seg_w),
                    disk_w.clone(),
                    lim_w.clone(),
                    flush_chunk_bytes,
                    Arc::clone(&cp_w),
                    tid,
                    tx_w.clone(),
                    ct_w.clone(),
                )
                .await
                {
                    Ok(()) => {}
                    Err(CoreError::Cancelled) => break,
                    Err(e) => {
                        emit_worker_log(
                            &tx_w,
                            tid,
                            worker_id,
                            LogLevel::Warn,
                            format!("eD2k 节点 [{peer_ep}] 结束: {e}"),
                        );
                    }
                }
            }
        });
    }

    while worker_handles.join_next().await.is_some() {}

    if cancel_token.is_cancelled() {
        return Err(CoreError::Cancelled);
    }

    if !seg_table.is_all_completed() {
        return Err(CoreError::Ed2k(
            "未能从 eD2k 服务器/节点获取完整文件数据（可稍后重试或在“管理多镜像源”中添加 server:// 或 HTTP/FTP WebSeed）"
                .into(),
        ));
    }

    disk.sync_data().await?;
    Ok(())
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
    fn test_rfc1320_md4_vectors() {
        assert_eq!(
            hex::encode(md4_digest(b"")),
            "31d6cfe0d16ae931b73c59d7e0c089c0"
        );
        assert_eq!(
            hex::encode(md4_digest(b"a")),
            "bde52cb31de33e46245e05fbdbd6fb24"
        );
        assert_eq!(
            hex::encode(md4_digest(b"abc")),
            "a448017aaf21d8525fc10ae87aa6729d"
        );
        assert_eq!(
            hex::encode(md4_digest(b"message digest")),
            "d9130a8164549fe818874806e1c7014b"
        );
        assert_eq!(
            hex::encode(md4_digest(b"abcdefghijklmnopqrstuvwxyz")),
            "d79e1c308aa5bbcdeea8ed63df412da9"
        );
    }

    #[test]
    fn test_parse_ed2k_links_and_extensions() {
        let link = "ed2k://|file|Ubuntu%2024.04.iso|1048576|0123456789ABCDEF0123456789ABCDEF|p=11111111111111111111111111111111:22222222222222222222222222222222|h=ABCDEF123456|s=https://mirror.example.com/ubuntu.iso|/|sources,1.2.3.4:4662,5.6.7.8:5555|/";
        let parsed = ParsedEd2kLink::parse(link).expect("parse ed2k link");
        assert_eq!(parsed.file_name, "Ubuntu 24.04.iso");
        assert_eq!(parsed.file_size, 1_048_576);
        assert_eq!(parsed.file_hash_hex, "0123456789ABCDEF0123456789ABCDEF");
        assert_eq!(parsed.part_hashes.len(), 2);
        assert_eq!(parsed.aich_hash.as_deref(), Some("ABCDEF123456"));
        assert_eq!(parsed.web_seeds, vec!["https://mirror.example.com/ubuntu.iso"]);
        assert_eq!(parsed.peer_sources, vec!["1.2.3.4:4662", "5.6.7.8:5555"]);

        // GBK 编码中文文件名兜底解码
        let gbk_bytes = GBK.encode("电驴测试.zip").0;
        let gbk_pct: String = gbk_bytes.iter().map(|b| format!("%{b:02X}")).collect();
        let gbk_link = format!("ed2k://|file|{gbk_pct}|4096|0123456789abcdef0123456789abcdef|/");
        let parsed_gbk = ParsedEd2kLink::parse(&gbk_link).expect("parse gbk ed2k link");
        assert_eq!(parsed_gbk.file_name, "电驴测试.zip");

        assert_eq!(
            parse_ed2k_server_link("ed2k://|server|127.0.0.1|4661|/").as_deref(),
            Some("127.0.0.1:4661")
        );

        let noisy_text = "下载链接: ed2k://|file|Movie Name.mkv|2048|0123456789abcdef0123456789abcdef|/ 欢迎分享";
        assert_eq!(
            extract_ed2k_link_from_text(noisy_text).as_deref(),
            Some("ed2k://|file|Movie Name.mkv|2048|0123456789abcdef0123456789abcdef|/")
        );
    }

    #[test]
    fn test_compute_ed2k_multipart_hash() {
        let size = ED2K_PART_SIZE as usize + 1234;
        let data = vec![0x42u8; size];
        let mut cursor = std::io::Cursor::new(&data);
        let (root, parts, total) = compute_ed2k_file_hashes(&mut cursor).expect("compute hash");
        assert_eq!(total, size as u64);
        assert_eq!(parts.len(), 2);
        assert_eq!(parts[0], md4_digest(&data[..ED2K_PART_SIZE as usize]));
        assert_eq!(parts[1], md4_digest(&data[ED2K_PART_SIZE as usize..]));
        let mut concat = Vec::with_capacity(32);
        concat.extend_from_slice(&parts[0]);
        concat.extend_from_slice(&parts[1]);
        assert_eq!(root, md4_digest(&concat));
    }

    #[test]
    fn test_parse_server_met_compact_tags_dynip_and_gzip() {
        use flate2::Compression;
        use flate2::write::GzEncoder;
        use std::io::Write;

        let mut met = Vec::new();
        met.push(0x0E); // header
        met.extend_from_slice(&2u32.to_le_bytes()); // 2 servers

        // Server 1: IP 45.82.80.155:5687 + compact ST_NAME (TAGTYPE_STR4 = 0x14) + UINT32 users
        met.extend_from_slice(&[45, 82, 80, 155]);
        met.extend_from_slice(&5687u16.to_le_bytes());
        met.extend_from_slice(&2u32.to_le_bytes());
        met.push(0x80 | 0x14); // compact name + TAGTYPE_STR4
        met.push(0x01); // ST_NAME
        met.extend_from_slice(b"Test");
        met.push(0x80 | 0x03); // compact name + TAGTYPE_UINT32
        met.push(0x0B); // ST_USERS
        met.extend_from_slice(&1000u32.to_le_bytes());

        // Server 2: 0.0.0.0:4661 + ST_DYNIP (0x85) hostname fallback
        met.extend_from_slice(&[0, 0, 0, 0]);
        met.extend_from_slice(&4661u16.to_le_bytes());
        met.extend_from_slice(&1u32.to_le_bytes());
        met.push(0x80 | 0x02); // compact name + TAGTYPE_STRING
        met.push(0x85); // ST_DYNIP
        let host = b"dyn.ed2k.example.com";
        met.extend_from_slice(&(host.len() as u16).to_le_bytes());
        met.extend_from_slice(host);

        let parsed = parse_server_met_bytes(&met).expect("parse raw server.met");
        assert_eq!(parsed, vec!["45.82.80.155:5687", "dyn.ed2k.example.com:4661"]);

        let mut gz = GzEncoder::new(Vec::new(), Compression::default());
        gz.write_all(&met).expect("gzip met");
        let gz_bytes = gz.finish().expect("finish gzip");
        assert_eq!(parse_server_met_bytes(&gz_bytes).expect("parse gzipped server.met"), parsed);
    }

    #[test]
    fn test_parse_nodes_dat_v0_v1_v2_v3() {
        let push_entry = |buf: &mut Vec<u8>, id_fill: u8, ip: Ipv4Addr, udp: u16, tcp: u16, ver: u8, v2: bool| {
            buf.extend(std::iter::repeat_n(id_fill, 16));
            buf.extend_from_slice(&u32::from(ip).to_le_bytes());
            buf.extend_from_slice(&udp.to_le_bytes());
            buf.extend_from_slice(&tcp.to_le_bytes());
            buf.push(ver);
            if v2 {
                buf.extend_from_slice(&[0u8; 8]); // kad udp key
                buf.push(1); // verified
            }
        };

        // v0
        let mut v0 = Vec::new();
        v0.extend_from_slice(&1u32.to_le_bytes());
        push_entry(&mut v0, 0xAA, Ipv4Addr::new(1, 2, 3, 4), 4672, 4662, 1, false);
        let p0 = parse_nodes_dat_bytes(&v0).expect("parse v0");
        assert_eq!(p0.len(), 1);
        assert_eq!(p0[0].ip, "1.2.3.4");
        assert_eq!(p0[0].udp_port, 4672);

        // v1
        let mut v1 = Vec::new();
        v1.extend_from_slice(&0u32.to_le_bytes());
        v1.extend_from_slice(&1u32.to_le_bytes());
        v1.extend_from_slice(&1u32.to_le_bytes());
        push_entry(&mut v1, 0xBB, Ipv4Addr::new(5, 6, 7, 8), 5672, 5662, 2, false);
        assert_eq!(parse_nodes_dat_bytes(&v1).expect("parse v1")[0].ip, "5.6.7.8");

        // v2
        let mut v2 = Vec::new();
        v2.extend_from_slice(&0u32.to_le_bytes());
        v2.extend_from_slice(&2u32.to_le_bytes());
        v2.extend_from_slice(&1u32.to_le_bytes());
        push_entry(&mut v2, 0xCC, Ipv4Addr::new(9, 10, 11, 12), 6672, 6662, 8, true);
        let p2 = parse_nodes_dat_bytes(&v2).expect("parse v2");
        assert_eq!(p2[0].ip, "9.10.11.12");
        assert_eq!(p2[0].version, 8);

        // v3 bootstrap (25-byte entries)
        let mut v3 = Vec::new();
        v3.extend_from_slice(&0u32.to_le_bytes());
        v3.extend_from_slice(&3u32.to_le_bytes());
        v3.extend_from_slice(&1u32.to_le_bytes()); // edition
        v3.extend_from_slice(&1u32.to_le_bytes()); // count
        push_entry(&mut v3, 0xDD, Ipv4Addr::new(127, 0, 0, 1), 7672, 7662, 8, false);
        assert_eq!(parse_nodes_dat_bytes(&v3).expect("parse v3")[0].ip, "127.0.0.1");
    }

    #[test]
    fn test_ed2k_search_request_and_result_parsing() {
        assert_eq!(
            extract_ed2k_search_keyword("ubuntu-24.04.1_desktop-amd64.iso"),
            "ubuntu 24 04 1 desktop amd64"
        );
        let req = encode_ed2k_search_request("ubuntu 24", 1048576);
        assert_eq!(req[0], 0x00);
        assert_eq!(req[1], 0x00);
        assert_eq!(req[2], 0x01);

        let mut payload = Vec::new();
        payload.extend_from_slice(&2u32.to_le_bytes()); // 2 entries (1 exact, 1 wrong size)

        // Entry 1: matching size 1048576
        payload.extend_from_slice(&[0x11u8; 16]);
        let ip = u32::from_le_bytes([127, 0, 0, 1]);
        payload.extend_from_slice(&ip.to_le_bytes());
        payload.extend_from_slice(&4662u16.to_le_bytes());
        payload.extend_from_slice(&3u32.to_le_bytes());
        payload.push(0x80 | 0x02);
        payload.push(FT_FILENAME);
        let nm = b"demo.bin";
        payload.extend_from_slice(&(nm.len() as u16).to_le_bytes());
        payload.extend_from_slice(nm);
        payload.push(0x80 | 0x03);
        payload.push(FT_FILESIZE);
        payload.extend_from_slice(&1048576u32.to_le_bytes());
        payload.push(0x80 | 0x03);
        payload.push(FT_SOURCES);
        payload.extend_from_slice(&42u32.to_le_bytes());

        // Entry 2: wrong size 2048 -> must be filtered out
        payload.extend_from_slice(&[0x22u8; 16]);
        payload.extend_from_slice(&0u32.to_le_bytes());
        payload.extend_from_slice(&0u16.to_le_bytes());
        payload.extend_from_slice(&1u32.to_le_bytes());
        payload.push(0x80 | 0x03);
        payload.push(FT_FILESIZE);
        payload.extend_from_slice(&2048u32.to_le_bytes());

        let parsed = parse_ed2k_search_results(&payload, 1048576);
        assert_eq!(parsed.len(), 1);
        assert_eq!(parsed[0].file_name, "demo.bin");
        assert_eq!(parsed[0].file_size, 1048576);
        assert_eq!(parsed[0].source_count, 42);
        assert_eq!(parsed[0].direct_peers, vec!["127.0.0.1:4662"]);
    }
}
