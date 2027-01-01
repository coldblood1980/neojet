use crate::bt_driver::BtSessionManager;
use crate::disk::RandomAccessFile;
use crate::ed2k_driver::{
    extract_ed2k_search_keyword, fetch_ed2k_peer_sample_slice, query_ed2k_server_sources_public,
    run_ed2k_hybrid_assist, search_ed2k_servers_by_name_and_size,
};
use crate::error::{CoreError, CoreResult};
use crate::ftp_driver::{fetch_ftp_range_bytes, probe_ftp_url};
use crate::http_driver::{
    probe_url, tokio_util_cancel::CancelToken, HttpClientPool, MirrorSourcePool, SharedSegmentTable,
};
use crate::limiter::HierarchicalLimiter;
use crate::model::{Ed2kKadNode, Ed2kRuntimeConfig, ProtocolKind, RequestHeaders, TaskId};
use crate::protocol::{EngineEvent, LogLevel};
use chrono::Utc;
use librqbit::api::TorrentIdOrHash;
use librqbit::storage::{BoxStorageFactory, StorageFactory, StorageFactoryExt, TorrentStorage};
use librqbit::{
    torrent_from_bytes, AddTorrent, AddTorrentOptions, CloneToOwned, ManagedTorrentShared,
    TorrentMetadata,
};
use reqwest::header::{HeaderMap, HeaderValue, ACCEPT_ENCODING, LINK, RANGE};
use std::collections::{HashMap, HashSet, VecDeque};
use std::net::SocketAddr;
use std::path::Path;
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::sync::mpsc::UnboundedSender;

const MAX_SIDECAR_BYTES: usize = 2 * 1024 * 1024;
const MAX_COMPANION_TORRENT_BYTES: usize = 16 * 1024 * 1024;
const OVERLAP_SAMPLE_BYTES: usize = 4096;
const MIN_OVERLAP_SAMPLE_BYTES: usize = 64;

// ---------------------------------------------------------------------------
// 纯 Rust SHA-1 (FIPS 180-4) 与 Base64 解码器（零额外依赖）
// ---------------------------------------------------------------------------

/// 计算字节切片的 SHA-1 摘要（用于 BT 混合写盘前单 Piece 强校验）
pub fn sha1_digest(data: &[u8]) -> [u8; 20] {
    let mut h0: u32 = 0x6745_2301;
    let mut h1: u32 = 0xEFCD_AB89;
    let mut h2: u32 = 0x98BA_DCFE;
    let mut h3: u32 = 0x1032_5476;
    let mut h4: u32 = 0xC3D2_E1F0;

    let bit_len = (data.len() as u64).wrapping_mul(8);
    let mut padded = Vec::with_capacity(data.len() + 72);
    padded.extend_from_slice(data);
    padded.push(0x80);
    while (padded.len() % 64) != 56 {
        padded.push(0);
    }
    padded.extend_from_slice(&bit_len.to_be_bytes());

    for chunk in padded.chunks_exact(64) {
        let mut w = [0u32; 80];
        for (i, slot) in w.iter_mut().take(16).enumerate() {
            let b = i * 4;
            *slot = u32::from_be_bytes([chunk[b], chunk[b + 1], chunk[b + 2], chunk[b + 3]]);
        }
        for i in 16..80 {
            w[i] = (w[i - 3] ^ w[i - 8] ^ w[i - 14] ^ w[i - 16]).rotate_left(1);
        }

        let (mut a, mut b, mut c, mut d, mut e) = (h0, h1, h2, h3, h4);
        for (i, &wi) in w.iter().enumerate() {
            let (f, k) = match i {
                0..=19 => ((b & c) | ((!b) & d), 0x5A82_7999u32),
                20..=39 => (b ^ c ^ d, 0x6ED9_EBA1u32),
                40..=59 => ((b & c) | (b & d) | (c & d), 0x8F1B_BCDCu32),
                _ => (b ^ c ^ d, 0xCA62_C1D6u32),
            };
            let temp = a
                .rotate_left(5)
                .wrapping_add(f)
                .wrapping_add(e)
                .wrapping_add(k)
                .wrapping_add(wi);
            e = d;
            d = c;
            c = b.rotate_left(30);
            b = a;
            a = temp;
        }

        h0 = h0.wrapping_add(a);
        h1 = h1.wrapping_add(b);
        h2 = h2.wrapping_add(c);
        h3 = h3.wrapping_add(d);
        h4 = h4.wrapping_add(e);
    }

    let mut out = [0u8; 20];
    out[0..4].copy_from_slice(&h0.to_be_bytes());
    out[4..8].copy_from_slice(&h1.to_be_bytes());
    out[8..12].copy_from_slice(&h2.to_be_bytes());
    out[12..16].copy_from_slice(&h3.to_be_bytes());
    out[16..20].copy_from_slice(&h4.to_be_bytes());
    out
}

pub fn decode_base64_clean(input: &str) -> Option<Vec<u8>> {
    let cleaned: Vec<u8> = input
        .bytes()
        .filter(|b| !b.is_ascii_whitespace())
        .collect();
    if cleaned.is_empty() || cleaned.len() % 4 != 0 {
        return None;
    }

    let val = |b: u8| -> Option<u8> {
        match b {
            b'A'..=b'Z' => Some(b - b'A'),
            b'a'..=b'z' => Some(b - b'a' + 26),
            b'0'..=b'9' => Some(b - b'0' + 52),
            b'+' | b'-' => Some(62),
            b'/' | b'_' => Some(63),
            _ => None,
        }
    };

    let mut out = Vec::with_capacity((cleaned.len() / 4) * 3);
    for chunk in cleaned.chunks_exact(4) {
        let a = val(chunk[0])?;
        let b = val(chunk[1])?;
        out.push((a << 2) | (b >> 4));
        if chunk[2] != b'=' {
            let c = val(chunk[2])?;
            out.push((b << 4) | (c >> 2));
            if chunk[3] != b'=' {
                let d = val(chunk[3])?;
                out.push((c << 6) | d);
            }
        }
    }
    Some(out)
}

// ---------------------------------------------------------------------------
// HTTP 标准镜像头解析 (RFC 6249 / Link / Digest / Content-MD5)
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Default)]
pub struct ProbeP2spHints {
    pub duplicate_urls: Vec<String>,
    pub metalink_urls: Vec<String>,
    pub torrent_urls: Vec<String>,
    pub sha256_hex: Option<String>,
    pub md5_hex: Option<String>,
}

fn resolve_maybe_relative_url(base_url: &str, raw_ref: &str) -> Option<String> {
    let trimmed = raw_ref.trim();
    if trimmed.is_empty() {
        return None;
    }
    if let Ok(parsed) = url::Url::parse(trimmed) {
        if matches!(parsed.scheme(), "http" | "https" | "ftp" | "ftps") {
            return Some(parsed.to_string());
        }
        return None;
    }
    let base = url::Url::parse(base_url).ok()?;
    let joined = base.join(trimmed).ok()?;
    matches!(joined.scheme(), "http" | "https" | "ftp" | "ftps").then(|| joined.to_string())
}

fn push_unique_str(list: &mut Vec<String>, item: String) {
    if !item.is_empty() && !list.contains(&item) {
        list.push(item);
    }
}

pub fn extract_p2sp_hints_from_headers(headers: &HeaderMap, base_url: &str) -> ProbeP2spHints {
    let mut hints = ProbeP2spHints::default();

    // 1. 解析 Link 头（rel=duplicate / rel=describedby）
    for val in headers.get_all(LINK) {
        let Ok(raw) = val.to_str() else {
            continue;
        };
        for entry in raw.split(',') {
            let entry = entry.trim();
            let Some(rest) = entry.strip_prefix('<') else {
                continue;
            };
            let Some((url_part, params_part)) = rest.split_once('>') else {
                continue;
            };
            let Some(resolved) = resolve_maybe_relative_url(base_url, url_part) else {
                continue;
            };
            let p_lower = params_part.to_ascii_lowercase();
            let u_lower = resolved.to_ascii_lowercase();

            if p_lower.contains("rel=duplicate") || p_lower.contains("rel=\"duplicate\"") {
                push_unique_str(&mut hints.duplicate_urls, resolved);
            } else if p_lower.contains("rel=describedby") || p_lower.contains("rel=\"describedby\"")
            {
                if p_lower.contains("metalink")
                    || u_lower.ends_with(".meta4")
                    || u_lower.ends_with(".metalink")
                {
                    push_unique_str(&mut hints.metalink_urls, resolved);
                } else if p_lower.contains("bittorrent") || u_lower.ends_with(".torrent") {
                    push_unique_str(&mut hints.torrent_urls, resolved);
                }
            }
        }
    }

    // 2. 解析 Digest / Repr-Digest 头
    for header_name in ["digest", "repr-digest"] {
        for val in headers.get_all(header_name) {
            let Ok(raw) = val.to_str() else {
                continue;
            };
            for part in raw.split(',') {
                let Some((alg_raw, val_raw)) = part.trim().split_once('=') else {
                    continue;
                };
                let alg = alg_raw.trim().to_ascii_lowercase();
                let encoded = val_raw.trim().trim_matches(':').trim();
                if alg == "sha-256" || alg == "sha256" {
                    if let Some(bytes) = decode_base64_clean(encoded) {
                        if bytes.len() == 32 && hints.sha256_hex.is_none() {
                            hints.sha256_hex = Some(hex::encode(bytes));
                        }
                    }
                } else if alg == "md5" {
                    if let Some(bytes) = decode_base64_clean(encoded) {
                        if bytes.len() == 16 && hints.md5_hex.is_none() {
                            hints.md5_hex = Some(hex::encode(bytes));
                        }
                    }
                }
            }
        }
    }

    // 3. 解析 Content-MD5 头
    if hints.md5_hex.is_none() {
        if let Some(raw) = headers.get("content-md5").and_then(|v| v.to_str().ok()) {
            if let Some(bytes) = decode_base64_clean(raw.trim()) {
                if bytes.len() == 16 {
                    hints.md5_hex = Some(hex::encode(bytes));
                }
            }
        }
    }

    hints
}

// ---------------------------------------------------------------------------
// Metalink XML / SHA256SUM / 开源镜像映射 / Bencode WebSeed 解析
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Default)]
pub struct MetalinkDiscovery {
    pub mirror_urls: Vec<String>,
    pub torrent_urls: Vec<String>,
    pub sha256_hex: Option<String>,
    pub md5_hex: Option<String>,
}

fn extract_xml_attr(tag_raw: &str, attr_name: &str) -> Option<String> {
    let lower = tag_raw.to_ascii_lowercase();
    let needle_eq = format!("{}=", attr_name.to_ascii_lowercase());
    let idx = lower.find(&needle_eq)?;
    let after = tag_raw[idx + needle_eq.len()..].trim_start();
    let quote = after.chars().next()?;
    if quote == '"' || quote == '\'' {
        let rest = &after[1..];
        let end = rest.find(quote)?;
        Some(rest[..end].trim().to_string())
    } else {
        None
    }
}

fn unescape_xml_entities(s: &str) -> String {
    s.replace("&amp;", "&")
        .replace("&lt;", "<")
        .replace("&gt;", ">")
        .replace("&quot;", "\"")
        .replace("&apos;", "'")
}

/// 轻量安全解析 Metalink v3 / v4 XML（严格校验 `<size>` 匹配 `expected_size` 防错配）
pub fn parse_metalink_xml(xml: &str, file_name: &str, expected_size: u64) -> MetalinkDiscovery {
    let mut out = MetalinkDiscovery::default();
    let lower = xml.to_ascii_lowercase();
    let target_name = file_name.trim().to_ascii_lowercase();

    let mut pos = 0usize;
    let mut matched_blocks: Vec<&str> = Vec::new();
    while let Some(rel_start) = lower[pos..].find("<file") {
        let start = pos + rel_start;
        let next_ch = xml[start + 5..].chars().next().unwrap_or('>');
        if !matches!(next_ch, ' ' | '>' | '\r' | '\n' | '\t') {
            pos = start + 5;
            continue;
        }
        let Some(rel_end) = lower[start..].find("</file>") else {
            break;
        };
        let end = start + rel_end + "</file>".len();
        let block = &xml[start..end];
        let b_lower = &lower[start..end];

        let name_ok = b_lower
            .find('>')
            .and_then(|gt| extract_xml_attr(&block[..gt], "name"))
            .is_none_or(|n| {
                let nl = n.to_ascii_lowercase();
                nl.is_empty()
                    || nl == target_name
                    || nl.ends_with(&format!("/{target_name}"))
                    || target_name.is_empty()
            });

        let size_ok = match (b_lower.find("<size>"), b_lower.find("</size>")) {
            (Some(s), Some(e)) if e > s + 6 => block[s + 6..e]
                .trim()
                .parse::<u64>()
                .ok()
                .is_none_or(|sz| expected_size == 0 || sz == expected_size),
            _ => true,
        };

        if name_ok && size_ok {
            matched_blocks.push(block);
        }
        pos = end;
    }

    if matched_blocks.is_empty() && !lower.contains("<file") {
        matched_blocks.push(xml);
    }

    for block in matched_blocks {
        let bl = block.to_ascii_lowercase();

        // <url ...>https://...</url>
        let mut p = 0usize;
        while let Some(rs) = bl[p..].find("<url") {
            let s = p + rs;
            let after_name = block[s + 4..].chars().next().unwrap_or(' ');
            if !matches!(after_name, '>' | ' ' | '\r' | '\n' | '\t') {
                p = s + 4;
                continue;
            }
            let Some(gt_rel) = bl[s..].find('>') else {
                break;
            };
            let content_start = s + gt_rel + 1;
            let Some(close_rel) = bl[content_start..].find("</url>") else {
                break;
            };
            let url_txt = unescape_xml_entities(block[content_start..content_start + close_rel].trim());
            let ul = url_txt.to_ascii_lowercase();
            if ul.starts_with("http://")
                || ul.starts_with("https://")
                || ul.starts_with("ftp://")
                || ul.starts_with("ftps://")
            {
                push_unique_str(&mut out.mirror_urls, url_txt);
            }
            p = content_start + close_rel + 6;
        }

        // <metaurl mediatype="torrent">...</metaurl>
        let mut mp = 0usize;
        while let Some(rs) = bl[mp..].find("<metaurl") {
            let s = mp + rs;
            let Some(gt_rel) = bl[s..].find('>') else {
                break;
            };
            let open_tag = &block[s..s + gt_rel];
            let content_start = s + gt_rel + 1;
            let Some(close_rel) = bl[content_start..].find("</metaurl>") else {
                break;
            };
            let media_type = extract_xml_attr(open_tag, "mediatype")
                .unwrap_or_default()
                .to_ascii_lowercase();
            let txt = unescape_xml_entities(block[content_start..content_start + close_rel].trim());
            if (media_type.contains("torrent") || txt.to_ascii_lowercase().ends_with(".torrent"))
                && (txt.starts_with("http://")
                    || txt.starts_with("https://")
                    || txt.starts_with("magnet:"))
            {
                push_unique_str(&mut out.torrent_urls, txt);
            }
            mp = content_start + close_rel + 10;
        }

        // <hash type="sha-256|md5">...</hash>
        let mut hp = 0usize;
        while let Some(rs) = bl[hp..].find("<hash") {
            let s = hp + rs;
            let Some(gt_rel) = bl[s..].find('>') else {
                break;
            };
            let open_tag = &block[s..s + gt_rel];
            let content_start = s + gt_rel + 1;
            let Some(close_rel) = bl[content_start..].find("</hash>") else {
                break;
            };
            let htype = extract_xml_attr(open_tag, "type")
                .unwrap_or_default()
                .to_ascii_lowercase();
            let hex_val = block[content_start..content_start + close_rel]
                .trim()
                .to_ascii_lowercase();
            if (htype == "sha-256" || htype == "sha256")
                && hex_val.len() == 64
                && hex_val.bytes().all(|b| b.is_ascii_hexdigit())
                && out.sha256_hex.is_none()
            {
                out.sha256_hex = Some(hex_val);
            } else if htype == "md5"
                && hex_val.len() == 32
                && hex_val.bytes().all(|b| b.is_ascii_hexdigit())
                && out.md5_hex.is_none()
            {
                out.md5_hex = Some(hex_val);
            }
            hp = content_start + close_rel + 7;
        }
    }

    out
}

/// 解析 `<url>.sha256` / `SHA256SUMS` 文本，提取目标文件对应的 64 位 SHA-256 哈希
pub fn parse_sha256sum_text(text: &str, file_name: &str) -> Option<String> {
    let target = file_name.trim().to_ascii_lowercase();
    let mut single_line_candidate: Option<String> = None;
    let mut line_count = 0usize;

    for raw_line in text.lines() {
        let line = raw_line.trim();
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        line_count += 1;

        // BSD style: SHA256 (file.iso) = <hex>
        if let Some(rest) = line.strip_prefix("SHA256 (").or_else(|| line.strip_prefix("sha256 ("))
        {
            if let Some((fname, hash_part)) = rest.split_once(") =") {
                let h = hash_part.trim();
                if h.len() == 64 && h.bytes().all(|b| b.is_ascii_hexdigit()) {
                    let fl = fname.trim().to_ascii_lowercase();
                    if fl == target || fl.ends_with(&format!("/{target}")) {
                        return Some(h.to_ascii_lowercase());
                    }
                    single_line_candidate = Some(h.to_ascii_lowercase());
                }
            }
            continue;
        }

        // GNU style: <64-hex> [* ]<filename>
        let mut parts = line.split_whitespace();
        let Some(first) = parts.next() else {
            continue;
        };
        if first.len() != 64 || !first.bytes().all(|b| b.is_ascii_hexdigit()) {
            continue;
        }
        let hex_lower = first.to_ascii_lowercase();
        if let Some(name_part) = parts.next() {
            let clean = name_part.trim_start_matches('*').to_ascii_lowercase();
            if clean == target || clean.ends_with(&format!("/{target}")) {
                return Some(hex_lower);
            }
        }
        single_line_candidate = Some(hex_lower);
    }

    if line_count == 1 {
        single_line_candidate
    } else {
        None
    }
}

/// 将知名开源分发站路径映射为国内/全球高速同源镜像候选列表（仅作为候选，须经 3 道门校验后才热注入）
pub fn map_known_opensource_mirrors(raw_url: &str) -> Vec<String> {
    let Ok(parsed) = url::Url::parse(raw_url.trim()) else {
        return Vec::new();
    };
    if !matches!(parsed.scheme(), "http" | "https") {
        return Vec::new();
    }
    let Some(host) = parsed.host_str().map(|h| h.to_ascii_lowercase()) else {
        return Vec::new();
    };
    if host == "localhost"
        || host
            .parse::<std::net::IpAddr>()
            .is_ok_and(|ip| ip.is_loopback())
    {
        return Vec::new();
    }
    let path = parsed.path();
    let mut out = Vec::new();

    if host == "releases.ubuntu.com" || host == "archive.ubuntu.com" {
        let prefix = if host == "releases.ubuntu.com" {
            "ubuntu-releases"
        } else {
            "ubuntu"
        };
        out.push(format!("https://mirrors.tuna.tsinghua.edu.cn/{prefix}{path}"));
        out.push(format!("https://mirrors.ustc.edu.cn/{prefix}{path}"));
        out.push(format!("https://mirrors.aliyun.com/{prefix}{path}"));
    } else if host == "cdimage.debian.org" || host == "deb.debian.org" {
        let prefix = if host == "cdimage.debian.org" {
            "debian-cd"
        } else {
            "debian"
        };
        out.push(format!("https://mirrors.tuna.tsinghua.edu.cn/{prefix}{path}"));
        out.push(format!("https://mirrors.ustc.edu.cn/{prefix}{path}"));
    } else if host == "dlcdn.apache.org" || host == "downloads.apache.org" {
        out.push(format!("https://mirrors.tuna.tsinghua.edu.cn/apache{path}"));
        out.push(format!("https://mirrors.ustc.edu.cn/apache{path}"));
        out.push(format!("https://archive.apache.org/dist{path}"));
    } else if host == "ftp.gnu.org" {
        let stripped = path.strip_prefix("/gnu").unwrap_or(path);
        out.push(format!("https://mirrors.tuna.tsinghua.edu.cn/gnu{stripped}"));
        out.push(format!("https://mirrors.ustc.edu.cn/gnu{stripped}"));
    } else if host == "cdn.kernel.org" {
        out.push(format!("https://mirrors.tuna.tsinghua.edu.cn/kernel{path}"));
        out.push(format!("https://mirrors.ustc.edu.cn/kernel{path}"));
    } else if host == "repo.msys2.org" {
        out.push(format!("https://mirrors.tuna.tsinghua.edu.cn/msys2{path}"));
        out.push(format!("https://mirrors.ustc.edu.cn/msys2{path}"));
    } else if host == "geo.mirror.pkgbuild.com" {
        out.push(format!("https://mirrors.tuna.tsinghua.edu.cn/archlinux{path}"));
        out.push(format!("https://mirrors.ustc.edu.cn/archlinux{path}"));
    }

    out.retain(|u| u != raw_url);
    out
}

// ---------------------------------------------------------------------------
// 极简安全 Bencode 解析器（提取 .torrent 顶层 BEP-0019 url-list / httpseeds）
// ---------------------------------------------------------------------------

enum BencodeVal<'a> {
    Int,
    Bytes(&'a [u8]),
    List(Vec<BencodeVal<'a>>),
    Dict(Vec<(&'a [u8], BencodeVal<'a>)>),
}

fn parse_bencode_at<'a>(data: &'a [u8], pos: &mut usize, depth: usize) -> Option<BencodeVal<'a>> {
    if depth > 32 {
        return None;
    }
    let &b = data.get(*pos)?;
    match b {
        b'i' => {
            *pos += 1;
            let rel_end = data[*pos..].iter().position(|&c| c == b'e')?;
            let txt = std::str::from_utf8(&data[*pos..*pos + rel_end]).ok()?;
            let _n = txt.parse::<i64>().ok()?;
            *pos += rel_end + 1;
            Some(BencodeVal::Int)
        }
        b'l' => {
            *pos += 1;
            let mut items = Vec::new();
            while *pos < data.len() && data[*pos] != b'e' {
                items.push(parse_bencode_at(data, pos, depth + 1)?);
            }
            if data.get(*pos) != Some(&b'e') {
                return None;
            }
            *pos += 1;
            Some(BencodeVal::List(items))
        }
        b'd' => {
            *pos += 1;
            let mut pairs = Vec::new();
            while *pos < data.len() && data[*pos] != b'e' {
                let BencodeVal::Bytes(key) = parse_bencode_at(data, pos, depth + 1)? else {
                    return None;
                };
                let val = parse_bencode_at(data, pos, depth + 1)?;
                pairs.push((key, val));
            }
            if data.get(*pos) != Some(&b'e') {
                return None;
            }
            *pos += 1;
            Some(BencodeVal::Dict(pairs))
        }
        b'0'..=b'9' => {
            let rel_colon = data[*pos..].iter().position(|&c| c == b':')?;
            let len_str = std::str::from_utf8(&data[*pos..*pos + rel_colon]).ok()?;
            let len = len_str.parse::<usize>().ok()?;
            *pos += rel_colon + 1;
            let end = (*pos).checked_add(len)?;
            let slice = data.get(*pos..end)?;
            *pos = end;
            Some(BencodeVal::Bytes(slice))
        }
        _ => None,
    }
}

/// 从 `.torrent` 原始字节提取 BEP-0019 `url-list` 与 BEP-0017 `httpseeds` HTTP/FTP WebSeed 链接
pub fn extract_torrent_webseeds(torrent_bytes: &[u8]) -> Vec<String> {
    let mut pos = 0usize;
    let Some(BencodeVal::Dict(pairs)) = parse_bencode_at(torrent_bytes, &mut pos, 0) else {
        return Vec::new();
    };
    let mut out = Vec::new();
    for (k, v) in pairs {
        if k == b"url-list" || k == b"httpseeds" {
            match v {
                BencodeVal::Bytes(b) => {
                    if let Ok(s) = std::str::from_utf8(b) {
                        let t = s.trim();
                        if matches!(ProtocolKind::detect(t), ProtocolKind::Http | ProtocolKind::Ftp) {
                            push_unique_str(&mut out, t.to_string());
                        }
                    }
                }
                BencodeVal::List(items) => {
                    for item in items {
                        if let BencodeVal::Bytes(b) = item {
                            if let Ok(s) = std::str::from_utf8(b) {
                                let t = s.trim();
                                if matches!(
                                    ProtocolKind::detect(t),
                                    ProtocolKind::Http | ProtocolKind::Ftp
                                ) {
                                    push_unique_str(&mut out, t.to_string());
                                }
                            }
                        }
                    }
                }
                _ => {}
            }
        }
    }
    out
}

/// 向已有的 Bencode `.torrent` 顶层字典注入 `url-list`（供测试与工具构造 BEP-0019 种子）
pub fn append_bencode_url_list(torrent_bytes: &[u8], urls: &[String]) -> Option<Vec<u8>> {
    if urls.is_empty() || torrent_bytes.len() < 2 {
        return None;
    }
    if torrent_bytes.first() != Some(&b'd') || torrent_bytes.last() != Some(&b'e') {
        return None;
    }
    let mut out = Vec::with_capacity(torrent_bytes.len() + 128);
    out.extend_from_slice(&torrent_bytes[..torrent_bytes.len() - 1]);
    out.extend_from_slice(b"8:url-listl");
    for u in urls {
        let bytes = u.as_bytes();
        out.extend_from_slice(format!("{}:", bytes.len()).as_bytes());
        out.extend_from_slice(bytes);
    }
    out.extend_from_slice(b"ee");
    Some(out)
}

// ---------------------------------------------------------------------------
// 三道防污染候选源校验器（精确总大小 + Range 支持 + 4 KB 重叠字节级比对）
// ---------------------------------------------------------------------------

async fn fetch_http_range_bytes(
    client: &reqwest::Client,
    url: &str,
    headers: &RequestHeaders,
    start_offset: u64,
    len: usize,
    cancel_token: &CancelToken,
) -> CoreResult<Vec<u8>> {
    if len == 0 {
        return Ok(Vec::new());
    }
    let end_inclusive = start_offset.saturating_add(len as u64 - 1);
    let mut req = client
        .get(url)
        .timeout(Duration::from_secs(12))
        .header(ACCEPT_ENCODING, HeaderValue::from_static("identity"))
        .header(RANGE, format!("bytes={start_offset}-{end_inclusive}"));
    if let Some(ua) = headers.user_agent.as_deref().filter(|s| !s.trim().is_empty()) {
        req = req.header(reqwest::header::USER_AGENT, ua.trim());
    }

    let resp = tokio::select! {
        _ = cancel_token.cancelled() => return Err(CoreError::Cancelled),
        r = req.send() => r?,
    };
    let status = resp.status();
    if start_offset > 0 && status != reqwest::StatusCode::PARTIAL_CONTENT {
        return Err(CoreError::HttpStatus(status.as_u16()));
    }
    if !status.is_success() {
        return Err(CoreError::HttpStatus(status.as_u16()));
    }

    let bytes = tokio::select! {
        _ = cancel_token.cancelled() => return Err(CoreError::Cancelled),
        b = resp.bytes() => b?,
    };
    if bytes.len() < len {
        return Err(CoreError::Io(std::io::Error::new(
            std::io::ErrorKind::UnexpectedEof,
            "候选镜像返回采样切片长度不足",
        )));
    }
    Ok(bytes[..len].to_vec())
}

async fn fetch_limited_sidecar_bytes(
    client: &reqwest::Client,
    url: &str,
    headers: &RequestHeaders,
    max_bytes: usize,
    cancel_token: &CancelToken,
) -> Option<Vec<u8>> {
    let mut req = client.get(url).timeout(Duration::from_secs(8));
    if let Some(ua) = headers.user_agent.as_deref().filter(|s| !s.trim().is_empty()) {
        req = req.header(reqwest::header::USER_AGENT, ua.trim());
    }
    let resp = tokio::select! {
        _ = cancel_token.cancelled() => return None,
        r = req.send() => r.ok()?,
    };
    if !resp.status().is_success() {
        return None;
    }
    use futures_util::StreamExt;
    let mut buf = Vec::new();
    let mut stream = resp.bytes_stream();
    while let Some(chunk_res) = tokio::select! {
        _ = cancel_token.cancelled() => return None,
        c = stream.next() => c,
    } {
        let Ok(chunk) = chunk_res else {
            return None;
        };
        if buf.len().saturating_add(chunk.len()) > max_bytes {
            return None;
        }
        buf.extend_from_slice(&chunk);
    }
    (!buf.is_empty()).then_some(buf)
}

pub async fn wait_for_flushed_samples(
    seg_table: &SharedSegmentTable,
    max_len: usize,
    cancel_token: &CancelToken,
) -> Vec<(u64, usize)> {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
    loop {
        let samples = seg_table.flushed_sample_ranges(max_len);
        if samples.iter().any(|&(_, len)| len >= MIN_OVERLAP_SAMPLE_BYTES) {
            return samples;
        }
        if tokio::time::Instant::now() >= deadline || cancel_token.is_cancelled() {
            return samples;
        }
        tokio::select! {
            _ = cancel_token.cancelled() => return Vec::new(),
            _ = tokio::time::sleep(Duration::from_millis(80)) => {}
        }
    }
}

/// 三道门严格校验候选 HTTP/FTP 镜像源：
/// 1) 精确总字节数与 Range/REST 支持；2) 本地已落盘样本区间；3) 逐字节 100% 一致。
pub async fn verify_candidate_mirror(
    client: &reqwest::Client,
    candidate_url: &str,
    headers: &RequestHeaders,
    expected_total_size: u64,
    seg_table: &SharedSegmentTable,
    disk: &RandomAccessFile,
    cancel_token: &CancelToken,
) -> Result<String, String> {
    let proto = ProtocolKind::detect(candidate_url);
    let probe = match proto {
        ProtocolKind::Http => probe_url(client, candidate_url, headers)
            .await
            .map_err(|e| format!("探测失败: {e}"))?,
        ProtocolKind::Ftp => probe_ftp_url(candidate_url)
            .await
            .map_err(|e| format!("FTP 探测失败: {e}"))?,
        _ => return Err("非 HTTP/FTP 协议".into()),
    };

    if !probe.accept_ranges {
        return Err("不支持 Range/REST 分片续传".into());
    }
    if probe.total_size != Some(expected_total_size) {
        return Err(format!(
            "文件大小不匹配（期望 {expected_total_size}，实际 {:?}）",
            probe.total_size
        ));
    }

    let samples = wait_for_flushed_samples(seg_table, OVERLAP_SAMPLE_BYTES, cancel_token).await;
    if samples.is_empty() {
        return Err("尚无已落盘样本区间可供防污染比对".into());
    }

    for (off, len) in samples {
        let local_bytes = disk
            .read_range_at(off, len)
            .await
            .map_err(|e| format!("读取本地样本失败: {e}"))?;
        let remote_bytes = match proto {
            ProtocolKind::Http => {
                fetch_http_range_bytes(client, &probe.final_url, headers, off, len, cancel_token)
                    .await
                    .map_err(|e| format!("拉取远程样本失败: {e}"))?
            }
            ProtocolKind::Ftp => fetch_ftp_range_bytes(&probe.final_url, off, len, cancel_token)
                .await
                .map_err(|e| format!("拉取 FTP 样本失败: {e}"))?,
            _ => unreachable!(),
        };
        if local_bytes != remote_bytes {
            return Err(format!(
                "偏移 {off} 处 {len}B 重叠字节比对不一致（疑似同名不同内容文件），已拦截拉黑"
            ));
        }
    }

    Ok(probe.final_url)
}

// ---------------------------------------------------------------------------
// HTTP -> 伴随 .torrent 跨协议混合 BT P2P 存储层（单 Piece SHA-1 强校验）
// ---------------------------------------------------------------------------

struct PendingPieceAccum {
    data: Box<[u8]>,
    expected_len: usize,
    covered: Vec<(usize, usize)>,
}

impl PendingPieceAccum {
    fn new(expected_len: usize) -> Self {
        Self {
            data: vec![0u8; expected_len].into_boxed_slice(),
            expected_len,
            covered: Vec::new(),
        }
    }

    fn write_slice(&mut self, rel_off: usize, buf: &[u8]) {
        let end = rel_off.saturating_add(buf.len()).min(self.expected_len);
        if rel_off >= end {
            return;
        }
        self.data[rel_off..end].copy_from_slice(&buf[..end - rel_off]);
        self.covered.push((rel_off, end));
        self.covered.sort_unstable_by_key(|&(s, _)| s);
        let mut merged: Vec<(usize, usize)> = Vec::with_capacity(self.covered.len());
        for (s, e) in self.covered.drain(..) {
            if let Some(last) = merged.last_mut() {
                if s <= last.1 {
                    last.1 = last.1.max(e);
                    continue;
                }
            }
            merged.push((s, e));
        }
        self.covered = merged;
    }

    fn is_complete(&self) -> bool {
        self.covered.len() == 1
            && self.covered[0].0 == 0
            && self.covered[0].1 >= self.expected_len
    }

    fn covers(&self, rel_start: usize, rel_end: usize) -> bool {
        self.covered
            .iter()
            .any(|&(s, e)| s <= rel_start && e >= rel_end)
    }
}

#[derive(Clone)]
pub struct HttpHybridBtStorageFactory {
    disk: RandomAccessFile,
    seg_table: Arc<SharedSegmentTable>,
    expected_total_size: u64,
    piece_length: u64,
    piece_sha1s: Arc<Vec<[u8; 20]>>,
    pending_pieces: Arc<Mutex<HashMap<u64, PendingPieceAccum>>>,
}

impl HttpHybridBtStorageFactory {
    pub fn from_torrent_bytes(
        torrent_bytes: &[u8],
        disk: RandomAccessFile,
        seg_table: Arc<SharedSegmentTable>,
        expected_total_size: u64,
    ) -> Option<Self> {
        let parsed = torrent_from_bytes(torrent_bytes).ok()?.clone_to_owned(None);
        let validated = parsed.info.data.validate().ok()?;

        let non_padding_files: Vec<_> = validated
            .iter_file_details_ext()
            .filter(|fd| !fd.details.attrs().padding)
            .collect();
        if non_padding_files.len() != 1 {
            return None;
        }
        if non_padding_files[0].details.len != expected_total_size {
            return None;
        }

        let piece_length = u64::from(validated.info().piece_length);
        if piece_length == 0 {
            return None;
        }
        let raw_pieces = validated.info().pieces.as_ref();
        if raw_pieces.len() % 20 != 0 || raw_pieces.is_empty() {
            return None;
        }
        let piece_sha1s: Vec<[u8; 20]> = raw_pieces
            .chunks_exact(20)
            .map(|c| {
                let mut h = [0u8; 20];
                h.copy_from_slice(c);
                h
            })
            .collect();

        Some(Self {
            disk,
            seg_table,
            expected_total_size,
            piece_length,
            piece_sha1s: Arc::new(piece_sha1s),
            pending_pieces: Arc::new(Mutex::new(HashMap::new())),
        })
    }
}

impl StorageFactory for HttpHybridBtStorageFactory {
    type Storage = HttpHybridBtStorage;

    fn create(
        &self,
        _shared: &ManagedTorrentShared,
        _metadata: &TorrentMetadata,
    ) -> anyhow::Result<Self::Storage> {
        Ok(HttpHybridBtStorage {
            disk: self.disk.clone(),
            seg_table: Arc::clone(&self.seg_table),
            expected_total_size: self.expected_total_size,
            piece_length: self.piece_length,
            piece_sha1s: Arc::clone(&self.piece_sha1s),
            pending_pieces: Arc::clone(&self.pending_pieces),
        })
    }

    fn clone_box(&self) -> BoxStorageFactory {
        self.clone().boxed()
    }
}

pub struct HttpHybridBtStorage {
    disk: RandomAccessFile,
    seg_table: Arc<SharedSegmentTable>,
    expected_total_size: u64,
    piece_length: u64,
    piece_sha1s: Arc<Vec<[u8; 20]>>,
    pending_pieces: Arc<Mutex<HashMap<u64, PendingPieceAccum>>>,
}

impl HttpHybridBtStorage {
    fn expected_len_for_piece(&self, piece_idx: u64) -> usize {
        let start = piece_idx.saturating_mul(self.piece_length);
        let rem = self.expected_total_size.saturating_sub(start);
        rem.min(self.piece_length) as usize
    }
}

impl TorrentStorage for HttpHybridBtStorage {
    fn init(
        &mut self,
        _shared: &ManagedTorrentShared,
        _metadata: &TorrentMetadata,
    ) -> anyhow::Result<()> {
        Ok(())
    }

    fn pread_exact(&self, _file_id: usize, offset: u64, buf: &mut [u8]) -> anyhow::Result<()> {
        if buf.is_empty() {
            return Ok(());
        }
        let end_inclusive = offset.saturating_add(buf.len() as u64 - 1);
        if end_inclusive >= self.expected_total_size {
            return Err(std::io::Error::new(
                std::io::ErrorKind::UnexpectedEof,
                "hybrid bt read out of bounds",
            )
            .into());
        }

        // 优先命中内存尚未完成校验的 Piece 缓冲
        if self.piece_length > 0 {
            let p_start_idx = offset / self.piece_length;
            let p_end_idx = end_inclusive / self.piece_length;
            if p_start_idx == p_end_idx {
                let rel_s = (offset % self.piece_length) as usize;
                let rel_e = rel_s + buf.len();
                if let Ok(g) = self.pending_pieces.lock() {
                    if let Some(acc) = g.get(&p_start_idx) {
                        if acc.covers(rel_s, rel_e) {
                            buf.copy_from_slice(&acc.data[rel_s..rel_e]);
                            return Ok(());
                        }
                    }
                }
            }
        }

        // 仅允许读取已被 HTTP/FTP/eD2k 确认物理落盘的区间，防止把预分配空洞误当已有分片
        if self.seg_table.is_range_flushed(offset, end_inclusive) {
            self.disk
                .read_exact_at_blocking(offset, buf)
                .map_err(|e| anyhow::anyhow!("{e}"))
        } else {
            Err(std::io::Error::new(
                std::io::ErrorKind::UnexpectedEof,
                "hybrid bt range not downloaded yet",
            )
            .into())
        }
    }

    fn pwrite_all(&self, _file_id: usize, offset: u64, buf: &[u8]) -> anyhow::Result<()> {
        if buf.is_empty() || self.piece_length == 0 {
            return Ok(());
        }
        let mut cur_off = offset;
        let mut src_pos = 0usize;
        let mut verified_to_commit: Vec<(u64, Box<[u8]>)> = Vec::new();

        {
            let mut guard = self
                .pending_pieces
                .lock()
                .map_err(|_| anyhow::anyhow!("hybrid bt piece cache poisoned"))?;

            while src_pos < buf.len() {
                let piece_idx = cur_off / self.piece_length;
                let rel_off = (cur_off % self.piece_length) as usize;
                let expected_len = self.expected_len_for_piece(piece_idx);
                if expected_len == 0 {
                    break;
                }
                let take = (expected_len.saturating_sub(rel_off)).min(buf.len() - src_pos);
                if take == 0 {
                    break;
                }

                let acc = guard
                    .entry(piece_idx)
                    .or_insert_with(|| PendingPieceAccum::new(expected_len));
                acc.write_slice(rel_off, &buf[src_pos..src_pos + take]);

                if acc.is_complete() {
                    if let Some(finished) = guard.remove(&piece_idx) {
                        verified_to_commit.push((piece_idx, finished.data));
                    }
                }

                cur_off += take as u64;
                src_pos += take;
            }
        }

        for (piece_idx, data) in verified_to_commit {
            let Some(&expected_sha1) = self.piece_sha1s.get(piece_idx as usize) else {
                continue;
            };
            let actual_sha1 = sha1_digest(&data);
            if actual_sha1 != expected_sha1 {
                tracing::warn!(
                    "HTTP+BT 混合 Piece #{piece_idx} SHA-1 校验不匹配，已丢弃避免污染 .fg!"
                );
                continue;
            }
            let p_start = piece_idx.saturating_mul(self.piece_length);
            let p_end = p_start.saturating_add(data.len() as u64 - 1);
            self.disk
                .write_all_at_blocking(p_start, &data)
                .map_err(|e| anyhow::anyhow!("{e}"))?;
            self.seg_table.mark_verified_external_range(p_start, p_end);
        }

        Ok(())
    }

    fn remove_file(&self, _file_id: usize, _filename: &Path) -> anyhow::Result<()> {
        Ok(())
    }

    fn remove_directory_if_empty(&self, _path: &Path) -> anyhow::Result<()> {
        Ok(())
    }

    fn ensure_file_length(&self, _file_id: usize, _length: u64) -> anyhow::Result<()> {
        Ok(())
    }

    fn take(&self) -> anyhow::Result<Box<dyn TorrentStorage>> {
        Ok(Box::new(HttpHybridBtStorage {
            disk: self.disk.clone(),
            seg_table: Arc::clone(&self.seg_table),
            expected_total_size: self.expected_total_size,
            piece_length: self.piece_length,
            piece_sha1s: Arc::clone(&self.piece_sha1s),
            pending_pieces: Arc::clone(&self.pending_pieces),
        }))
    }
}

// ---------------------------------------------------------------------------
// BT -> BEP-0019 WebSeed 回环 Peer 桥接器（零修改 librqbit 源码）
// ---------------------------------------------------------------------------

#[derive(Debug, Clone)]
pub struct BtWebSeedFileSpan {
    pub torrent_offset: u64,
    pub len: u64,
    pub rel_path: String,
}

#[derive(Debug, Clone)]
pub struct BtWebSeedSpec {
    pub listen_addr: SocketAddr,
    pub info_hash: [u8; 20],
    pub total_pieces: u32,
    pub piece_length: u64,
    pub total_bytes: u64,
    pub is_multi_file: bool,
    pub files: Vec<BtWebSeedFileSpan>,
    pub webseed_urls: Vec<String>,
    pub max_workers: usize,
}

fn build_webseed_file_url(base: &str, is_multi_file: bool, rel_path: &str) -> String {
    let trimmed = base.trim();
    if !is_multi_file {
        return trimmed.to_string();
    }
    let sep = if trimmed.ends_with('/') { "" } else { "/" };
    let clean_rel = rel_path.trim_start_matches('/').replace('\\', "/");
    format!("{trimmed}{sep}{clean_rel}")
}

async fn fetch_bt_piece_from_webseed(
    client: &reqwest::Client,
    spec: &BtWebSeedSpec,
    base_url: &str,
    piece_idx: u32,
    limiter: &HierarchicalLimiter,
    cancel_token: &CancelToken,
) -> CoreResult<Vec<u8>> {
    let p_start = u64::from(piece_idx).saturating_mul(spec.piece_length);
    if p_start >= spec.total_bytes {
        return Err(CoreError::BitTorrent("WebSeed Piece 越界".into()));
    }
    let p_len = spec.total_bytes.saturating_sub(p_start).min(spec.piece_length) as usize;
    let p_end = p_start + p_len as u64;
    let mut out = vec![0u8; p_len];

    for f in &spec.files {
        let f_start = f.torrent_offset;
        let f_end = f_start.saturating_add(f.len);
        let ov_start = p_start.max(f_start);
        let ov_end = p_end.min(f_end);
        if ov_start >= ov_end {
            continue;
        }
        let file_off = ov_start - f_start;
        let take = (ov_end - ov_start) as usize;
        let dst_off = (ov_start - p_start) as usize;
        let target_url = build_webseed_file_url(base_url, spec.is_multi_file, &f.rel_path);

        let chunk = match ProtocolKind::detect(&target_url) {
            ProtocolKind::Ftp => {
                fetch_ftp_range_bytes(&target_url, file_off, take, cancel_token).await?
            }
            _ => {
                fetch_http_range_bytes(
                    client,
                    &target_url,
                    &RequestHeaders::default(),
                    file_off,
                    take,
                    cancel_token,
                )
                .await?
            }
        };
        limiter.acquire(chunk.len()).await;
        out[dst_off..dst_off + take].copy_from_slice(&chunk);
    }

    Ok(out)
}

fn build_all_ones_bitfield(total_pieces: u32) -> Vec<u8> {
    let byte_len = (total_pieces as usize).div_ceil(8);
    let mut bf = vec![0xFFu8; byte_len];
    let rem = (total_pieces as usize) % 8;
    if rem != 0 && byte_len > 0 {
        // BEP-0003: 末尾多余低位必须清零
        let mask = 0xFFu8 << (8 - rem);
        bf[byte_len - 1] = mask;
    }
    bf
}

async fn write_bt_msg(stream: &mut TcpStream, msg_id: u8, payload: &[u8]) -> std::io::Result<()> {
    let len = (1 + payload.len()) as u32;
    stream.write_all(&len.to_be_bytes()).await?;
    stream.write_u8(msg_id).await?;
    if !payload.is_empty() {
        stream.write_all(payload).await?;
    }
    Ok(())
}

/// 启动回环 BEP-0019 WebSeed 虚拟 Peer（自适应模式支持 1~8 并发），直接注入 `librqbit::Session` 监听端口加速下载
pub fn spawn_bt_webseed_peer_bridge(
    client_pool: HttpClientPool,
    spec: BtWebSeedSpec,
    limiter: HierarchicalLimiter,
    cancel_token: CancelToken,
) {
    if spec.webseed_urls.is_empty() || spec.total_pieces == 0 || spec.listen_addr.port() == 0 {
        return;
    }
    let connect_addr = SocketAddr::from(([127, 0, 0, 1], spec.listen_addr.port()));
    let worker_count = spec.max_workers.clamp(1, 8);
    let spec_arc = Arc::new(spec);

    for idx in 0..worker_count {
        let client = client_pool.pick((idx + 1) as u8).clone();
        let spec_c = Arc::clone(&spec_arc);
        let lim_c = limiter.clone();
        let ct_c = cancel_token.clone();

        tokio::spawn(async move {
            let mut stream = match tokio::select! {
                _ = ct_c.cancelled() => return,
                r = TcpStream::connect(connect_addr) => r,
            } {
                Ok(s) => s,
                Err(_) => return,
            };
            let _ = stream.set_nodelay(true);

            // 1. 68 字节 BitTorrent 握手
            let mut peer_id = *b"-NJ0500-WS0000000000";
            let tag = format!("{:02}{:08x}", idx, rand_u32_from_uuid());
            peer_id[10..20].copy_from_slice(&tag.as_bytes()[..10]);

            let mut hs = [0u8; 68];
            hs[0] = 19;
            hs[1..20].copy_from_slice(b"BitTorrent protocol");
            hs[28..48].copy_from_slice(&spec_c.info_hash);
            hs[48..68].copy_from_slice(&peer_id);
            if stream.write_all(&hs).await.is_err() {
                return;
            }

            let mut reply_hs = [0u8; 68];
            let hs_ok = tokio::select! {
                _ = ct_c.cancelled() => return,
                r = tokio::time::timeout(Duration::from_secs(10), stream.read_exact(&mut reply_hs)) => r,
            };
            if !matches!(hs_ok, Ok(Ok(_))) || reply_hs[28..48] != spec_c.info_hash {
                return;
            }

            // 2. 宣告全量位图 (Bitfield id=5) 并主动 Unchoke (id=1)
            let bf = build_all_ones_bitfield(spec_c.total_pieces);
            if write_bt_msg(&mut stream, 5, &bf).await.is_err() {
                return;
            }
            if write_bt_msg(&mut stream, 1, &[]).await.is_err() {
                return;
            }

            let mut piece_cache: VecDeque<(u32, Arc<Vec<u8>>)> = VecDeque::with_capacity(2);
            let mut url_cursor = idx;

            // 3. 持续响应 librqbit 发出的 Request (id=6)
            loop {
                let mut len_buf = [0u8; 4];
                let rd = tokio::select! {
                    _ = ct_c.cancelled() => break,
                    r = stream.read_exact(&mut len_buf) => r,
                };
                if rd.is_err() {
                    break;
                }
                let msg_len = u32::from_be_bytes(len_buf) as usize;
                if msg_len == 0 {
                    continue; // Keep-Alive
                }
                if msg_len > 256 * 1024 {
                    break;
                }
                let mut msg = vec![0u8; msg_len];
                let rd_body = tokio::select! {
                    _ = ct_c.cancelled() => break,
                    r = stream.read_exact(&mut msg) => r,
                };
                if rd_body.is_err() {
                    break;
                }
                let msg_id = msg[0];
                if msg_id != 6 || msg.len() < 13 {
                    continue;
                }

                let piece_idx = u32::from_be_bytes([msg[1], msg[2], msg[3], msg[4]]);
                let begin = u32::from_be_bytes([msg[5], msg[6], msg[7], msg[8]]);
                let req_len = u32::from_be_bytes([msg[9], msg[10], msg[11], msg[12]]) as usize;

                let piece_bytes = if let Some((_, cached)) =
                    piece_cache.iter().find(|(p, _)| *p == piece_idx)
                {
                    Arc::clone(cached)
                } else {
                    let mut fetched: Option<Vec<u8>> = None;
                    for attempt in 0..spec_c.webseed_urls.len() {
                        let u = &spec_c.webseed_urls[(url_cursor + attempt) % spec_c.webseed_urls.len()];
                        match fetch_bt_piece_from_webseed(
                            &client,
                            &spec_c,
                            u,
                            piece_idx,
                            &lim_c,
                            &ct_c,
                        )
                        .await
                        {
                            Ok(data) => {
                                url_cursor = (url_cursor + attempt) % spec_c.webseed_urls.len();
                                fetched = Some(data);
                                break;
                            }
                            Err(CoreError::Cancelled) => return,
                            Err(_) => continue,
                        }
                    }
                    let Some(data) = fetched else {
                        continue;
                    };
                    let arc = Arc::new(data);
                    if piece_cache.len() >= 2 {
                        piece_cache.pop_front();
                    }
                    piece_cache.push_back((piece_idx, Arc::clone(&arc)));
                    arc
                };

                let b = begin as usize;
                let e = b.saturating_add(req_len).min(piece_bytes.len());
                if b >= e {
                    continue;
                }
                let mut payload = Vec::with_capacity(8 + (e - b));
                payload.extend_from_slice(&piece_idx.to_be_bytes());
                payload.extend_from_slice(&begin.to_be_bytes());
                payload.extend_from_slice(&piece_bytes[b..e]);
                if write_bt_msg(&mut stream, 7, &payload).await.is_err() {
                    break;
                }
            }
        });
    }
}

fn rand_u32_from_uuid() -> u32 {
    let b = *uuid::Uuid::new_v4().as_bytes();
    u32::from_le_bytes([b[0], b[1], b[2], b[3]])
}

// ---------------------------------------------------------------------------
// HTTP 任务全协议激进 P2SP 后台协调器
// ---------------------------------------------------------------------------

#[derive(Clone)]
pub struct HttpP2spAssistConfig {
    pub task_id: TaskId,
    pub trigger: CancelToken,
    pub bt_mgr: BtSessionManager,
    pub ed2k_config: Option<Ed2kRuntimeConfig>,
    pub socks_proxy: Option<String>,
    pub initial_hints: ProbeP2spHints,
    pub orig_url: String,
    pub final_url: String,
    pub file_name: String,
    pub total_size: u64,
    pub expected_sha256: Option<String>,
    pub dynamic_peers: Arc<AtomicU32>,
}

fn is_loopback_http_url(raw: &str) -> bool {
    url::Url::parse(raw)
        .ok()
        .and_then(|u| u.host_str().map(|h| h.to_string()))
        .is_some_and(|h| {
            h.eq_ignore_ascii_case("localhost")
                || h.parse::<std::net::IpAddr>()
                    .is_ok_and(|ip| ip.is_loopback())
        })
}

fn host_short_tag(url: &str, prefix: &str) -> String {
    let host = url::Url::parse(url)
        .ok()
        .and_then(|u| {
            let h = u.host_str()?.to_string();
            Some(match u.port() {
                Some(p) => format!("{h}:{p}"),
                None => h,
            })
        })
        .unwrap_or_else(|| "mirror".into());
    format!("{prefix} {host}")
}

fn emit_p2sp_log(
    tx: &UnboundedSender<EngineEvent>,
    task_id: TaskId,
    level: LogLevel,
    message: String,
) {
    let _ = tx.send(EngineEvent::WorkerLog {
        task_id,
        worker_id: 90,
        timestamp: Utc::now().timestamp_millis(),
        level,
        message,
    });
}

/// 后台全协议激进 P2SP 寻源协调器：低速触发后并发启动 Metalink / 开源镜像 / .torrent BT / eD2k 跨协议加速
#[allow(clippy::too_many_arguments)]
pub async fn run_http_p2sp_coordinator<F>(
    cfg: HttpP2spAssistConfig,
    client_pool: HttpClientPool,
    mirror_pool: Arc<MirrorSourcePool>,
    headers: RequestHeaders,
    seg_table: Arc<SharedSegmentTable>,
    disk: RandomAccessFile,
    limiter: HierarchicalLimiter,
    flush_chunk_bytes: usize,
    event_tx: UnboundedSender<EngineEvent>,
    cancel_token: CancelToken,
    on_mirror_injected: F,
) where
    F: Fn() + Send + Sync + 'static,
{
    let done_tok = seg_table.all_done_token();
    tokio::select! {
        _ = cancel_token.cancelled() => return,
        _ = done_tok.cancelled() => return,
        _ = cfg.trigger.cancelled() => {}
    }

    if cancel_token.is_cancelled() || seg_table.is_all_completed() {
        return;
    }

    seg_table.set_aggressive_split(true);
    let task_id = cfg.task_id;
    let only_loopback =
        is_loopback_http_url(&cfg.orig_url) || is_loopback_http_url(&cfg.final_url);

    emit_p2sp_log(
        &event_tx,
        task_id,
        LogLevel::Info,
        "当前下载速度未跑满带宽，已启动全协议 P2SP 自动寻源加速（Metalink / 镜像映射 / .torrent / eD2k）...".into(),
    );

    let on_injected = Arc::new(on_mirror_injected);
    let verified_urls: Arc<Mutex<HashSet<String>>> = Arc::new(Mutex::new(HashSet::new()));
    let assist_stop = CancelToken::new();

    // 子任务取消联动
    let stop_watcher = {
        let a = assist_stop.clone();
        let c = cancel_token.clone();
        let d = done_tok.clone();
        tokio::spawn(async move {
            tokio::select! {
                _ = c.cancelled() => a.cancel(),
                _ = d.cancelled() => a.cancel(),
            }
        })
    };

    let candidate_tx_list: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
    let candidate_notify = Arc::new(tokio::sync::Notify::new());
    let torrent_candidates: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
    let torrent_notify = Arc::new(tokio::sync::Notify::new());

    {
        let mut cands = candidate_tx_list.lock().unwrap();
        for u in &cfg.initial_hints.duplicate_urls {
            push_unique_str(&mut cands, u.clone());
        }
        for u in map_known_opensource_mirrors(&cfg.final_url) {
            push_unique_str(&mut cands, u);
        }
        if cfg.orig_url != cfg.final_url {
            for u in map_known_opensource_mirrors(&cfg.orig_url) {
                push_unique_str(&mut cands, u);
            }
        }
    }
    {
        let mut t_cands = torrent_candidates.lock().unwrap();
        for u in &cfg.initial_hints.torrent_urls {
            push_unique_str(&mut t_cands, u.clone());
        }
        for base in [&cfg.final_url, &cfg.orig_url] {
            if let Ok(parsed) = url::Url::parse(base) {
                if parsed.query().is_none() {
                    let t_url = format!("{base}.torrent");
                    push_unique_str(&mut t_cands, t_url);
                }
            }
        }
    }

    // 1. Metalink (.meta4 / .metalink) & .sha256 伴随探测
    let sidecar_task = {
        let client = client_pool.primary().clone();
        let headers_s = headers.clone();
        let ct = assist_stop.clone();
        let cands = Arc::clone(&candidate_tx_list);
        let c_notify = Arc::clone(&candidate_notify);
        let t_cands = Arc::clone(&torrent_candidates);
        let t_notify = Arc::clone(&torrent_notify);
        let tx = event_tx.clone();
        let initial_meta_urls = cfg.initial_hints.metalink_urls.clone();
        let orig_url = cfg.orig_url.clone();
        let final_url = cfg.final_url.clone();
        let file_name = cfg.file_name.clone();
        let expected_size = cfg.total_size;

        tokio::spawn(async move {
            let mut meta_urls = initial_meta_urls;
            for base in [&final_url, &orig_url] {
                if let Ok(parsed) = url::Url::parse(base) {
                    if parsed.query().is_none() {
                        push_unique_str(&mut meta_urls, format!("{base}.meta4"));
                        push_unique_str(&mut meta_urls, format!("{base}.metalink"));
                    }
                }
            }

            let mut discovered_sha256: Option<String> = None;
            for m_url in meta_urls {
                if ct.is_cancelled() {
                    break;
                }
                let Some(bytes) =
                    fetch_limited_sidecar_bytes(&client, &m_url, &headers_s, MAX_SIDECAR_BYTES, &ct)
                        .await
                else {
                    continue;
                };
                let xml = String::from_utf8_lossy(&bytes);
                let parsed = parse_metalink_xml(&xml, &file_name, expected_size);
                if !parsed.mirror_urls.is_empty() || !parsed.torrent_urls.is_empty() {
                    emit_p2sp_log(
                        &tx,
                        task_id,
                        LogLevel::Info,
                        format!(
                            "已从 Metalink [{m_url}] 解析到 {} 个镜像源、{} 个种子源",
                            parsed.mirror_urls.len(),
                            parsed.torrent_urls.len()
                        ),
                    );
                }
                if !parsed.mirror_urls.is_empty() {
                    let mut g = cands.lock().unwrap();
                    for u in parsed.mirror_urls {
                        push_unique_str(&mut g, u);
                    }
                    c_notify.notify_waiters();
                }
                if !parsed.torrent_urls.is_empty() {
                    let mut g = t_cands.lock().unwrap();
                    for u in parsed.torrent_urls {
                        push_unique_str(&mut g, u);
                    }
                    t_notify.notify_waiters();
                }
                if discovered_sha256.is_none() {
                    discovered_sha256 = parsed.sha256_hex;
                }
            }

            if discovered_sha256.is_none() {
                if let Ok(parsed) = url::Url::parse(&final_url) {
                    if parsed.query().is_none() {
                        for s_url in [format!("{final_url}.sha256"), format!("{final_url}.sha256sum")]
                        {
                            if let Some(bytes) = fetch_limited_sidecar_bytes(
                                &client,
                                &s_url,
                                &headers_s,
                                64 * 1024,
                                &ct,
                            )
                            .await
                            {
                                let text = String::from_utf8_lossy(&bytes);
                                if let Some(h) = parse_sha256sum_text(&text, &file_name) {
                                    emit_p2sp_log(
                                        &tx,
                                        task_id,
                                        LogLevel::Info,
                                        format!("已自动探测到伴随 SHA-256 校验值: {h}"),
                                    );
                                    break;
                                }
                            }
                        }
                    }
                }
            }
        })
    };

    // 2. 候选 HTTP/FTP 镜像校验与热注入循环
    let verifier_task = {
        let client_p = client_pool.clone();
        let m_pool = Arc::clone(&mirror_pool);
        let headers_v = headers.clone();
        let seg_v = Arc::clone(&seg_table);
        let disk_v = disk.clone();
        let ct = assist_stop.clone();
        let cands = Arc::clone(&candidate_tx_list);
        let c_notify = Arc::clone(&candidate_notify);
        let checked = Arc::clone(&verified_urls);
        let on_inj = Arc::clone(&on_injected);
        let tx = event_tx.clone();
        let expected_size = cfg.total_size;
        let orig_url = cfg.orig_url.clone();
        let final_url = cfg.final_url.clone();

        tokio::spawn(async move {
            let mut cursor = 0usize;
            let mut idle_rounds = 0u8;
            while !ct.is_cancelled() && !seg_v.is_all_completed() {
                let next_opt = {
                    let list = cands.lock().unwrap();
                    if cursor < list.len() {
                        let u = list[cursor].clone();
                        cursor += 1;
                        Some(u)
                    } else {
                        None
                    }
                };

                let Some(url) = next_opt else {
                    idle_rounds = idle_rounds.saturating_add(1);
                    if idle_rounds >= 10 {
                        break;
                    }
                    tokio::select! {
                        _ = ct.cancelled() => break,
                        _ = c_notify.notified() => {
                            idle_rounds = 0;
                            continue;
                        }
                        _ = tokio::time::sleep(Duration::from_millis(400)) => continue,
                    }
                };
                idle_rounds = 0;

                if url == orig_url || url == final_url || m_pool.contains_url(&url) {
                    continue;
                }
                {
                    let mut g = checked.lock().unwrap();
                    if !g.insert(url.clone()) {
                        continue;
                    }
                }

                let cli = client_p.pick((cursor % 4 + 1) as u8).clone();
                match verify_candidate_mirror(
                    &cli,
                    &url,
                    &headers_v,
                    expected_size,
                    &seg_v,
                    &disk_v,
                    &ct,
                )
                .await
                {
                    Ok(final_mirror) => {
                        let tag = host_short_tag(&final_mirror, "P2SP");
                        if m_pool.add_verified_mirror(final_mirror.clone(), tag.clone()) {
                            emit_p2sp_log(
                                &tx,
                                task_id,
                                LogLevel::Info,
                                format!("候选源通过精确大小与 4 KB 重叠校验，已热注入并发池: [{tag}]"),
                            );
                            on_inj();
                        }
                    }
                    Err(reason) => {
                        emit_p2sp_log(
                            &tx,
                            task_id,
                            LogLevel::Warn,
                            format!("候选镜像 [{url}] 未通过校验已忽略: {reason}"),
                        );
                    }
                }
            }
        })
    };

    // 3. 伴随 .torrent 跨协议 BT P2P 混合加速
    let bt_hybrid_task = {
        let client = client_pool.primary().clone();
        let headers_b = headers.clone();
        let bt_mgr = cfg.bt_mgr.clone();
        let seg_b = Arc::clone(&seg_table);
        let disk_b = disk.clone();
        let ct = assist_stop.clone();
        let t_cands = Arc::clone(&torrent_candidates);
        let t_notify = Arc::clone(&torrent_notify);
        let cands = Arc::clone(&candidate_tx_list);
        let c_notify = Arc::clone(&candidate_notify);
        let tx = event_tx.clone();
        let expected_size = cfg.total_size;
        let dyn_peers = Arc::clone(&cfg.dynamic_peers);

        tokio::spawn(async move {
            let mut tried = HashSet::new();
            let mut cursor = 0usize;
            let mut idle_rounds = 0u8;
            let mut torrent_bytes_opt: Option<(String, Vec<u8>)> = None;

            while !ct.is_cancelled() && !seg_b.is_all_completed() {
                let next_opt = {
                    let list = t_cands.lock().unwrap();
                    if cursor < list.len() {
                        let u = list[cursor].clone();
                        cursor += 1;
                        Some(u)
                    } else {
                        None
                    }
                };
                let Some(t_url) = next_opt else {
                    idle_rounds = idle_rounds.saturating_add(1);
                    if idle_rounds >= 6 {
                        break;
                    }
                    tokio::select! {
                        _ = ct.cancelled() => return,
                        _ = t_notify.notified() => {
                            idle_rounds = 0;
                            continue;
                        }
                        _ = tokio::time::sleep(Duration::from_millis(350)) => continue,
                    }
                };
                if !tried.insert(t_url.clone()) {
                    continue;
                }
                if !t_url.starts_with("http://") && !t_url.starts_with("https://") {
                    continue;
                }
                if let Some(bytes) = fetch_limited_sidecar_bytes(
                    &client,
                    &t_url,
                    &headers_b,
                    MAX_COMPANION_TORRENT_BYTES,
                    &ct,
                )
                .await
                {
                    if torrent_from_bytes(&bytes).is_ok() {
                        torrent_bytes_opt = Some((t_url, bytes));
                        break;
                    }
                }
            }

            let Some((t_url, t_bytes)) = torrent_bytes_opt else {
                return;
            };
            if ct.is_cancelled() || seg_b.is_all_completed() {
                return;
            }

            // 同步将 .torrent 内置的 BEP-0019 url-list 注入 HTTP 候选校验池
            let webseeds = extract_torrent_webseeds(&t_bytes);
            if !webseeds.is_empty() {
                let mut g = cands.lock().unwrap();
                for ws in webseeds {
                    push_unique_str(&mut g, ws);
                }
                c_notify.notify_waiters();
            }

            let Some(factory) = HttpHybridBtStorageFactory::from_torrent_bytes(
                &t_bytes,
                disk_b,
                Arc::clone(&seg_b),
                expected_size,
            ) else {
                return;
            };

            let Ok(session) = bt_mgr.get_or_init().await else {
                return;
            };
            let global_trackers = bt_mgr.extra_trackers();
            let add_opts = AddTorrentOptions {
                paused: false,
                overwrite: true,
                output_folder: Some(
                    std::env::temp_dir()
                        .join("neojet_p2sp_hybrid")
                        .join(task_id.to_string())
                        .to_string_lossy()
                        .into_owned(),
                ),
                storage_factory: Some(factory.boxed()),
                trackers: (!global_trackers.is_empty()).then_some(global_trackers),
                ..Default::default()
            };

            let add_resp = tokio::select! {
                _ = ct.cancelled() => return,
                r = session.add_torrent(AddTorrent::from_bytes(t_bytes), Some(add_opts)) => match r {
                    Ok(v) => v,
                    Err(_) => return,
                }
            };
            let Some(handle) = add_resp.into_handle() else {
                return;
            };
            emit_p2sp_log(
                &tx,
                task_id,
                LogLevel::Info,
                format!("已发现伴随种子 [{t_url}]，启动 BT P2P 跨协议混合校验下载（Piece SHA-1 保护）"),
            );

            let mut ticker = tokio::time::interval(Duration::from_millis(200));
            while !ct.is_cancelled() && !seg_b.is_all_completed() {
                tokio::select! {
                    _ = ct.cancelled() => break,
                    _ = ticker.tick() => {
                        let st = handle.stats();
                        if let Some(live) = &st.live {
                            dyn_peers.store(live.snapshot.peer_stats.live, Ordering::Relaxed);
                        }
                        if st.finished {
                            if expected_size > 0 {
                                seg_b.mark_verified_external_range(0, expected_size - 1);
                            }
                            break;
                        }
                    }
                }
            }
            dyn_peers.store(0, Ordering::Relaxed);
            let _ = session.pause(&handle).await;
            let tid = handle.id();
            drop(handle);
            let _ = session.delete(TorrentIdOrHash::Id(tid), false).await;
        })
    };

    // 4. eD2k 服务器跨协议按文件名+精确大小检索 + 4 KB 重叠校验 + 混合 P2P 供流
    let ed2k_hybrid_task = {
        let ed2k_cfg_opt = cfg.ed2k_config.clone();
        let proxy = cfg.socks_proxy.clone();
        let seg_e = Arc::clone(&seg_table);
        let disk_e = disk.clone();
        let lim_e = limiter.clone();
        let ct = assist_stop.clone();
        let tx = event_tx.clone();
        let file_name = cfg.file_name.clone();
        let expected_size = cfg.total_size;
        let dyn_peers = Arc::clone(&cfg.dynamic_peers);

        tokio::spawn(async move {
            let Some(ed2k_cfg) = ed2k_cfg_opt else {
                return;
            };
            let servers: Vec<String> = ed2k_cfg
                .servers
                .into_iter()
                .filter(|s| {
                    if !only_loopback {
                        return true;
                    }
                    let host = s
                        .rsplit_once(':')
                        .map(|(h, _)| h.trim_matches(['[', ']']))
                        .unwrap_or(s.as_str());
                    host.eq_ignore_ascii_case("localhost")
                        || host
                            .parse::<std::net::IpAddr>()
                            .is_ok_and(|ip| ip.is_loopback())
                })
                .collect();
            if servers.is_empty() {
                return;
            }
            let kad_nodes: Vec<Ed2kKadNode> = ed2k_cfg
                .kad_nodes
                .into_iter()
                .filter(|n| {
                    !only_loopback
                        || n.ip
                            .parse::<std::net::IpAddr>()
                            .is_ok_and(|ip| ip.is_loopback())
                })
                .collect();

            let keyword = extract_ed2k_search_keyword(&file_name);
            if keyword.is_empty() {
                return;
            }
            let matches = search_ed2k_servers_by_name_and_size(
                &servers,
                &keyword,
                expected_size,
                proxy.clone(),
                ct.clone(),
            )
            .await;
            if matches.is_empty() || ct.is_cancelled() || seg_e.is_all_completed() {
                return;
            }

            let samples = wait_for_flushed_samples(&seg_e, OVERLAP_SAMPLE_BYTES, &ct).await;
            let Some((sample_off, sample_len)) = samples.into_iter().next() else {
                return;
            };
            let Ok(local_slice) = disk_e.read_range_at(sample_off, sample_len).await else {
                return;
            };

            let mut verified_match = None;
            'outer: for mut m in matches.into_iter().take(3) {
                if ct.is_cancelled() || seg_e.is_all_completed() {
                    return;
                }
                if m.direct_peers.is_empty() {
                    for srv in servers.iter().take(2) {
                        if let Ok(found) = query_ed2k_server_sources_public(
                            srv.clone(),
                            m.file_hash,
                            expected_size,
                            proxy.clone(),
                            task_id,
                            tx.clone(),
                            ct.clone(),
                        )
                        .await
                        {
                            for p in found {
                                if !m.direct_peers.contains(&p) {
                                    m.direct_peers.push(p);
                                }
                            }
                        }
                    }
                }
                for peer_ep in m.direct_peers.iter().take(2) {
                    if let Ok(remote_slice) = fetch_ed2k_peer_sample_slice(
                        peer_ep,
                        m.file_hash,
                        expected_size,
                        sample_off,
                        sample_len,
                        proxy.as_deref(),
                        &ct,
                    )
                    .await
                    {
                        if remote_slice == local_slice {
                            emit_p2sp_log(
                                &tx,
                                task_id,
                                LogLevel::Info,
                                format!(
                                    "跨协议 eD2k 命中同文件 ({}, MD4 {}) 且 4 KB 重叠校验 100% 一致，接入 P2P 混合加速！",
                                    m.file_name, m.file_hash_hex
                                ),
                            );
                            verified_match = Some(m);
                            break 'outer;
                        } else {
                            emit_p2sp_log(
                                &tx,
                                task_id,
                                LogLevel::Warn,
                                format!(
                                    "eD2k 同大小候选 ({}) 重叠字节不一致，已拦截防止文件污染",
                                    m.file_hash_hex
                                ),
                            );
                        }
                    }
                }
            }

            if let Some(m) = verified_match {
                run_ed2k_hybrid_assist(
                    m,
                    servers,
                    kad_nodes,
                    proxy,
                    seg_e,
                    disk_e,
                    lim_e,
                    flush_chunk_bytes,
                    dyn_peers,
                    task_id,
                    tx,
                    ct,
                )
                .await;
            }
        })
    };

    let _ = sidecar_task.await;
    let _ = tokio::join!(verifier_task, bt_hybrid_task, ed2k_hybrid_task);
    assist_stop.cancel();
    let _ = stop_watcher.await;
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_sha1_fips_vectors() {
        assert_eq!(
            hex::encode(sha1_digest(b"")),
            "da39a3ee5e6b4b0d3255bfef95601890afd80709"
        );
        assert_eq!(
            hex::encode(sha1_digest(b"abc")),
            "a9993e364706816aba3e25717850c26c9cd0d89d"
        );
        assert_eq!(
            hex::encode(sha1_digest(
                b"abcdbcdecdefdefgefghfghighijhijkijkljklmklmnlmnomnopnopq"
            )),
            "84983e441c3bd26ebaae4aa1f95129e5e54670f1"
        );
    }

    #[test]
    fn test_extract_p2sp_hints_from_headers() {
        let mut h = HeaderMap::new();
        h.append(
            LINK,
            HeaderValue::from_static(
                r#"<https://m1.example.com/a.iso>; rel=duplicate; pri=1, </a.iso.meta4>; rel=describedby; type="application/metalink4+xml", <https://m2.example.com/a.iso.torrent>; rel=describedby; type="application/x-bittorrent""#,
            ),
        );
        // SHA-256 of empty bytes in base64
        h.insert(
            "digest",
            HeaderValue::from_static("SHA-256=47DEQpj8HBSa+/TImW+5JCeuQeRkm5NMpJWZG3hSuFU="),
        );
        let hints = extract_p2sp_hints_from_headers(&h, "https://origin.example.com/dir/a.iso");
        assert_eq!(hints.duplicate_urls, vec!["https://m1.example.com/a.iso"]);
        assert_eq!(
            hints.metalink_urls,
            vec!["https://origin.example.com/a.iso.meta4"]
        );
        assert_eq!(
            hints.torrent_urls,
            vec!["https://m2.example.com/a.iso.torrent"]
        );
        assert_eq!(
            hints.sha256_hex.as_deref(),
            Some("e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855")
        );
    }

    #[test]
    fn test_parse_metalink_sha256_and_webseeds() {
        let xml = r#"<?xml version="1.0" encoding="UTF-8"?>
<metalink xmlns="urn:ietf:params:xml:ns:metalink">
  <file name="wrong.iso">
    <size>999</size>
    <url>https://wrong.example.com/wrong.iso</url>
  </file>
  <file name="ubuntu.iso">
    <size>1024</size>
    <hash type="sha-256">e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855</hash>
    <metaurl mediatype="torrent">https://seed.example.com/ubuntu.iso.torrent</metaurl>
    <url priority="1">https://m1.example.com/ubuntu.iso</url>
    <url priority="2">ftp://m2.example.com/ubuntu.iso</url>
  </file>
</metalink>"#;
        let parsed = parse_metalink_xml(xml, "ubuntu.iso", 1024);
        assert_eq!(
            parsed.mirror_urls,
            vec![
                "https://m1.example.com/ubuntu.iso",
                "ftp://m2.example.com/ubuntu.iso"
            ]
        );
        assert_eq!(
            parsed.torrent_urls,
            vec!["https://seed.example.com/ubuntu.iso.torrent"]
        );
        assert_eq!(
            parsed.sha256_hex.as_deref(),
            Some("e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855")
        );

        let sum = "1111111111111111111111111111111111111111111111111111111111111111 *other.iso\n2222222222222222222222222222222222222222222222222222222222222222 *ubuntu.iso\n";
        assert_eq!(
            parse_sha256sum_text(sum, "ubuntu.iso").as_deref(),
            Some("2222222222222222222222222222222222222222222222222222222222222222")
        );

        let base_torrent = b"d4:infod6:lengthi10e4:name1:a12:piece lengthi16384e6:pieces20:01234567890123456789ee";
        let with_ws = append_bencode_url_list(
            base_torrent,
            &["http://127.0.0.1:8080/a.bin".to_string()],
        )
        .expect("append url-list");
        assert_eq!(
            extract_torrent_webseeds(&with_ws),
            vec!["http://127.0.0.1:8080/a.bin"]
        );
    }

    #[test]
    fn test_map_known_opensource_mirrors() {
        let mirrors = map_known_opensource_mirrors(
            "https://releases.ubuntu.com/24.04/ubuntu-24.04.1-desktop-amd64.iso",
        );
        assert!(mirrors
            .iter()
            .any(|u| u.contains("mirrors.tuna.tsinghua.edu.cn/ubuntu-releases")));
        assert!(map_known_opensource_mirrors("http://127.0.0.1:8080/test.iso").is_empty());
    }
}
