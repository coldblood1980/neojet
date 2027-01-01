use crate::disk::{RandomAccessFile, SegmentWriteBuffer};
use crate::error::{CoreError, CoreResult};
use crate::http_driver::{
    tokio_util_cancel::CancelToken, AssignedSegmentWork, ProbeMetadata, SharedSegmentTable,
};
use crate::limiter::HierarchicalLimiter;
use percent_encoding::percent_decode_str;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;
use suppaftp::tokio::{
    AsyncFtpStream, AsyncRustlsConnector, AsyncRustlsFtpStream, ImplAsyncFtpStream, TokioTlsStream,
};
use suppaftp::types::FileType;
use suppaftp::Status;
use tokio::io::AsyncReadExt;

const FTP_STALL_TIMEOUT: Duration = Duration::from_secs(15);

#[derive(Debug, Clone)]
pub struct ParsedFtpTarget {
    pub is_ftps: bool,
    pub host: String,
    pub port: u16,
    pub username: String,
    pub password: String,
    pub remote_path: String,
    pub file_name: Option<String>,
}

impl ParsedFtpTarget {
    pub fn parse(raw_url: &str) -> CoreResult<Self> {
        let parsed = url::Url::parse(raw_url)
            .map_err(|e| CoreError::InvalidUrl(raw_url.to_string(), e))?;

        let scheme = parsed.scheme().to_ascii_lowercase();
        let is_ftps = match scheme.as_str() {
            "ftp" => false,
            "ftps" => true,
            _ => {
                return Err(CoreError::UnsupportedTarget(format!(
                    "非 FTP/FTPS 协议链接: {raw_url}"
                )));
            }
        };

        let host = parsed
            .host_str()
            .filter(|h| !h.is_empty())
            .ok_or_else(|| CoreError::UnsupportedTarget(format!("FTP 链接缺少主机名: {raw_url}")))?
            .to_string();

        let port = parsed.port().unwrap_or(21);

        let username = if parsed.username().is_empty() {
            "anonymous".to_string()
        } else {
            percent_decode_str(parsed.username())
                .decode_utf8_lossy()
                .into_owned()
        };

        let password = match parsed.password() {
            Some(p) => percent_decode_str(p).decode_utf8_lossy().into_owned(),
            None if username == "anonymous" => "neojet@local".to_string(),
            None => String::new(),
        };

        let decoded_path = percent_decode_str(parsed.path())
            .decode_utf8_lossy()
            .into_owned();
        if decoded_path.is_empty() || decoded_path == "/" {
            return Err(CoreError::UnsupportedTarget(format!(
                "FTP 链接未指定远程文件路径: {raw_url}"
            )));
        }

        let file_name = parsed
            .path_segments()
            .and_then(|mut segs| segs.rfind(|s| !s.is_empty()))
            .map(|s| percent_decode_str(s).decode_utf8_lossy().into_owned())
            .filter(|s| !s.trim().is_empty());

        Ok(Self {
            is_ftps,
            host,
            port,
            username,
            password,
            remote_path: decoded_path,
            file_name,
        })
    }

    pub fn connect_addr(&self) -> String {
        if self.host.contains(':') && !self.host.starts_with('[') {
            format!("[{}]:{}", self.host, self.port)
        } else {
            format!("{}:{}", self.host, self.port)
        }
    }
}

#[allow(deprecated)]
fn build_ftps_connector() -> CoreResult<AsyncRustlsConnector> {
    use suppaftp::tokio_rustls::rustls::{crypto::ring, ClientConfig, RootCertStore};
    use suppaftp::tokio_rustls::TlsConnector;

    let mut root_store = RootCertStore::empty();
    root_store.extend(webpki_roots::TLS_SERVER_ROOTS.iter().cloned());

    let provider = Arc::new(ring::default_provider());
    let config = ClientConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .map_err(|e| CoreError::Ftp(format!("初始化 FTPS TLS 协议配置失败: {e}")))?
        .with_root_certificates(root_store)
        .with_no_client_auth();

    Ok(AsyncRustlsConnector::from(TlsConnector::from(Arc::new(
        config,
    ))))
}

/// 探测 FTP / FTPS 远程文件大小 (`SIZE`) 与断点续传能力 (`REST 0`)
pub async fn probe_ftp_url(raw_url: &str) -> CoreResult<ProbeMetadata> {
    let target = ParsedFtpTarget::parse(raw_url)?;
    let addr = target.connect_addr();

    if target.is_ftps {
        let connector = build_ftps_connector()?;
        let ftp = AsyncRustlsFtpStream::connect(&addr)
            .await
            .map_err(|e| CoreError::Ftp(format!("连接 FTPS 服务器 {addr} 失败: {e}")))?;
        let mut secure_ftp = ftp
            .into_secure(connector, &target.host)
            .await
            .map_err(|e| CoreError::Ftp(format!("FTPS AUTH TLS 握手失败: {e}")))?;
        probe_on_connected_stream(&mut secure_ftp, raw_url, &target).await
    } else {
        let mut ftp = AsyncFtpStream::connect(&addr)
            .await
            .map_err(|e| CoreError::Ftp(format!("连接 FTP 服务器 {addr} 失败: {e}")))?;
        probe_on_connected_stream(&mut ftp, raw_url, &target).await
    }
}

async fn probe_on_connected_stream<T: TokioTlsStream + Send + 'static>(
    ftp: &mut ImplAsyncFtpStream<T>,
    raw_url: &str,
    target: &ParsedFtpTarget,
) -> CoreResult<ProbeMetadata> {
    ftp.set_passive_nat_workaround(true);
    ftp.login(&target.username, &target.password)
        .await
        .map_err(|e| CoreError::Ftp(format!("FTP 登录失败 (用户 {}): {e}", target.username)))?;

    ftp.transfer_type(FileType::Binary)
        .await
        .map_err(|e| CoreError::Ftp(format!("切换 FTP Binary 模式 (TYPE I) 失败: {e}")))?;

    let total_size = ftp.size(&target.remote_path).await.ok().map(|sz| sz as u64);
    let last_modified = ftp.mdtm(&target.remote_path).await.ok().map(|dt| {
        format!(
            "{:04}-{:02}-{:02}T{:02}:{:02}:{:02}Z",
            dt.year(),
            dt.month(),
            dt.day(),
            dt.hour(),
            dt.minute(),
            dt.second()
        )
    });

    // 发送 REST 0 验证服务端是否支持 RFC 3659 字节偏移断点续传（预期 350）
    let supports_rest = total_size.is_some()
        && ftp
            .custom_command("REST 0", &[Status::RequestFilePending])
            .await
            .is_ok();

    let _ = ftp.quit().await;

    Ok(ProbeMetadata {
        final_url: raw_url.to_string(),
        suggested_filename: target.file_name.clone(),
        total_size,
        accept_ranges: supports_rest,
        etag: None,
        last_modified,
        p2sp_hints: Default::default(),
    })
}

/// 按偏移精确拉取 FTP / FTPS 指定长度字节切片（供 P2SP 4KB 重叠校验与 BT WebSeed 桥接使用）
pub async fn fetch_ftp_range_bytes(
    raw_url: &str,
    start_offset: u64,
    len: usize,
    cancel_token: &CancelToken,
) -> CoreResult<Vec<u8>> {
    if len == 0 {
        return Ok(Vec::new());
    }
    let target = ParsedFtpTarget::parse(raw_url)?;
    let addr = target.connect_addr();

    if target.is_ftps {
        let connector = build_ftps_connector()?;
        let ftp = tokio::select! {
            _ = cancel_token.cancelled() => return Err(CoreError::Cancelled),
            r = AsyncRustlsFtpStream::connect(&addr) => {
                r.map_err(|e| CoreError::Ftp(format!("连接 FTPS {addr} 失败: {e}")))?
            }
        };
        let mut secure_ftp = tokio::select! {
            _ = cancel_token.cancelled() => return Err(CoreError::Cancelled),
            r = ftp.into_secure(connector, &target.host) => {
                r.map_err(|e| CoreError::Ftp(format!("FTPS TLS 握手失败: {e}")))?
            }
        };
        fetch_range_on_stream(&mut secure_ftp, &target, start_offset, len, cancel_token).await
    } else {
        let mut ftp = tokio::select! {
            _ = cancel_token.cancelled() => return Err(CoreError::Cancelled),
            r = AsyncFtpStream::connect(&addr) => {
                r.map_err(|e| CoreError::Ftp(format!("连接 FTP {addr} 失败: {e}")))?
            }
        };
        fetch_range_on_stream(&mut ftp, &target, start_offset, len, cancel_token).await
    }
}

async fn fetch_range_on_stream<T: TokioTlsStream + Unpin + Send + 'static>(
    ftp: &mut ImplAsyncFtpStream<T>,
    target: &ParsedFtpTarget,
    start_offset: u64,
    len: usize,
    cancel_token: &CancelToken,
) -> CoreResult<Vec<u8>> {
    ftp.set_passive_nat_workaround(true);
    tokio::select! {
        _ = cancel_token.cancelled() => return Err(CoreError::Cancelled),
        r = ftp.login(&target.username, &target.password) => {
            r.map_err(|e| CoreError::Ftp(format!("FTP 登录失败: {e}")))?;
        }
    }
    tokio::select! {
        _ = cancel_token.cancelled() => return Err(CoreError::Cancelled),
        r = ftp.transfer_type(FileType::Binary) => {
            r.map_err(|e| CoreError::Ftp(format!("FTP TYPE I 失败: {e}")))?;
        }
    }
    if start_offset > 0 {
        let off = usize::try_from(start_offset)
            .map_err(|_| CoreError::Ftp("FTP 偏移超出平台 usize 范围".into()))?;
        ftp.resume_transfer(off)
            .await
            .map_err(|e| CoreError::Ftp(format!("设置 FTP REST 偏移失败: {e}")))?;
    }
    let mut data_stream = tokio::select! {
        _ = cancel_token.cancelled() => return Err(CoreError::Cancelled),
        r = ftp.retr_as_stream(&target.remote_path) => {
            r.map_err(|e| CoreError::Ftp(format!("FTP RETR '{}' 失败: {e}", target.remote_path)))?
        }
    };

    let mut out = vec![0u8; len];
    let mut pos = 0usize;
    while pos < len {
        let n = tokio::select! {
            _ = cancel_token.cancelled() => return Err(CoreError::Cancelled),
            r = tokio::time::timeout(FTP_STALL_TIMEOUT, data_stream.read(&mut out[pos..])) => {
                match r {
                    Ok(Ok(sz)) => sz,
                    Ok(Err(e)) => return Err(CoreError::Io(e)),
                    Err(_) => return Err(CoreError::Ftp("FTP 读取分片超时".into())),
                }
            }
        };
        if n == 0 {
            return Err(CoreError::Io(std::io::Error::new(
                std::io::ErrorKind::UnexpectedEof,
                "FTP 分片读取提前结束",
            )));
        }
        pos += n;
    }
    drop(data_stream);
    let _ = ftp.quit().await;
    Ok(out)
}

/// 使用 FTP `REST <offset>` + `RETR` 下载单个分片区间（支持中途被其他线程动态对半窃取后提前断流）
#[allow(clippy::too_many_arguments)]
pub async fn download_ftp_segment(
    raw_url: &str,
    accept_ranges: bool,
    work: &AssignedSegmentWork,
    seg_table: &Arc<SharedSegmentTable>,
    disk: &RandomAccessFile,
    limiter: &HierarchicalLimiter,
    flush_chunk_bytes: usize,
    cancel_token: &CancelToken,
) -> CoreResult<()> {
    let target = ParsedFtpTarget::parse(raw_url)?;
    let addr = target.connect_addr();

    if target.is_ftps {
        let connector = build_ftps_connector()?;
        let ftp = tokio::select! {
            _ = cancel_token.cancelled() => return Err(CoreError::Cancelled),
            r = AsyncRustlsFtpStream::connect(&addr) => {
                r.map_err(|e| CoreError::Ftp(format!("连接 FTPS {addr} 失败: {e}")))?
            }
        };
        let mut secure_ftp = tokio::select! {
            _ = cancel_token.cancelled() => return Err(CoreError::Cancelled),
            r = ftp.into_secure(connector, &target.host) => {
                r.map_err(|e| CoreError::Ftp(format!("FTPS TLS 握手失败: {e}")))?
            }
        };
        retr_segment_on_stream(
            &mut secure_ftp,
            &target,
            accept_ranges,
            work,
            seg_table,
            disk,
            limiter,
            flush_chunk_bytes,
            cancel_token,
        )
        .await
    } else {
        let mut ftp = tokio::select! {
            _ = cancel_token.cancelled() => return Err(CoreError::Cancelled),
            r = AsyncFtpStream::connect(&addr) => {
                r.map_err(|e| CoreError::Ftp(format!("连接 FTP {addr} 失败: {e}")))?
            }
        };
        retr_segment_on_stream(
            &mut ftp,
            &target,
            accept_ranges,
            work,
            seg_table,
            disk,
            limiter,
            flush_chunk_bytes,
            cancel_token,
        )
        .await
    }
}

#[allow(clippy::too_many_arguments)]
async fn retr_segment_on_stream<T: TokioTlsStream + Unpin + Send + 'static>(
    ftp: &mut ImplAsyncFtpStream<T>,
    target: &ParsedFtpTarget,
    accept_ranges: bool,
    work: &AssignedSegmentWork,
    seg_table: &Arc<SharedSegmentTable>,
    disk: &RandomAccessFile,
    limiter: &HierarchicalLimiter,
    flush_chunk_bytes: usize,
    cancel_token: &CancelToken,
) -> CoreResult<()> {
    if work.start_offset > 0 && !accept_ranges {
        return Err(CoreError::Ftp(
            "当前 FTP 服务器不支持 REST 偏移断点续传".into(),
        ));
    }

    ftp.set_passive_nat_workaround(true);

    tokio::select! {
        _ = cancel_token.cancelled() => return Err(CoreError::Cancelled),
        r = ftp.login(&target.username, &target.password) => {
            r.map_err(|e| CoreError::Ftp(format!("FTP 登录失败: {e}")))?;
        }
    }

    tokio::select! {
        _ = cancel_token.cancelled() => return Err(CoreError::Cancelled),
        r = ftp.transfer_type(FileType::Binary) => {
            r.map_err(|e| CoreError::Ftp(format!("FTP TYPE I 失败: {e}")))?;
        }
    }

    if work.start_offset > 0 {
        let off = usize::try_from(work.start_offset)
            .map_err(|_| CoreError::Ftp("FTP 偏移超出平台 usize 范围".into()))?;
        ftp.resume_transfer(off)
            .await
            .map_err(|e| CoreError::Ftp(format!("设置 FTP REST 偏移失败: {e}")))?;
    }

    let mut data_stream = tokio::select! {
        _ = cancel_token.cancelled() => return Err(CoreError::Cancelled),
        r = ftp.retr_as_stream(&target.remote_path) => {
            r.map_err(|e| CoreError::Ftp(format!("FTP RETR '{}' 失败: {e}", target.remote_path)))?
        }
    };

    let table_for_flush = Arc::clone(seg_table);
    let seg_idx = work.seg_index;
    let mut write_buf = SegmentWriteBuffer::new(disk.clone(), flush_chunk_bytes, move |end| {
        table_for_flush.confirm_flushed(seg_idx, end);
    });

    let mut buf = vec![0u8; 64 * 1024];
    let mut offset = work.start_offset;
    let mut stream_err: Option<CoreError> = None;
    let mut reached_early = false;

    loop {
        let n = tokio::select! {
            _ = cancel_token.cancelled() => {
                stream_err = Some(CoreError::Cancelled);
                break;
            }
            r = tokio::time::timeout(FTP_STALL_TIMEOUT, data_stream.read(&mut buf)) => {
                match r {
                    Ok(Ok(sz)) => sz,
                    Ok(Err(e)) => {
                        stream_err = Some(CoreError::Io(e));
                        break;
                    }
                    Err(_) => {
                        stream_err = Some(CoreError::Ftp("FTP 数据流 15 秒无响应，自动重连".into()));
                        break;
                    }
                }
            }
        };

        if n == 0 {
            break;
        }

        let (write_len, reached_end) = seg_table.claim_chunk(work.seg_index, offset, n);
        if write_len > 0 {
            limiter.acquire(write_len).await;
            if let Err(io_err) = write_buf.write(offset, &buf[..write_len]).await {
                let _ = write_buf.finish().await;
                seg_table.rollback_unflushed(work.seg_index);
                return Err(io_err);
            }
            offset += write_len as u64;
        }

        if reached_end {
            reached_early = true;
            break;
        }
    }

    if let Err(flush_err) = write_buf.finish().await {
        seg_table.rollback_unflushed(work.seg_index);
        return Err(flush_err);
    }

    if let Some(err) = stream_err {
        return Err(err);
    }

    if reached_early {
        // 已写满当前分片上界（或后半段已被空闲线程窃取），直接释放数据流与控制连接以立即断流
        return Ok(());
    }

    let _ = data_stream.finish().await;
    let _ = ftp.quit().await;

    let (_, reached_end) = seg_table.claim_chunk(work.seg_index, offset, 0);
    if !reached_end {
        return Err(CoreError::Ftp("FTP 数据连接在完成分片前提前断开".into()));
    }

    Ok(())
}

/// 当 FTP 服务器未返回 `SIZE` 时的单连接流式兜底下载
pub async fn execute_ftp_unknown_size_download(
    raw_url: &str,
    downloaded_counter: Arc<AtomicU64>,
    disk: RandomAccessFile,
    limiter: HierarchicalLimiter,
    flush_chunk_bytes: usize,
    cancel_token: CancelToken,
) -> CoreResult<u64> {
    let target = ParsedFtpTarget::parse(raw_url)?;
    let addr = target.connect_addr();

    if target.is_ftps {
        let connector = build_ftps_connector()?;
        let ftp = AsyncRustlsFtpStream::connect(&addr)
            .await
            .map_err(|e| CoreError::Ftp(format!("连接 FTPS {addr} 失败: {e}")))?;
        let mut secure_ftp = ftp
            .into_secure(connector, &target.host)
            .await
            .map_err(|e| CoreError::Ftp(format!("FTPS TLS 握手失败: {e}")))?;
        retr_unknown_size_on_stream(
            &mut secure_ftp,
            &target,
            downloaded_counter,
            disk,
            limiter,
            flush_chunk_bytes,
            cancel_token,
        )
        .await
    } else {
        let mut ftp = AsyncFtpStream::connect(&addr)
            .await
            .map_err(|e| CoreError::Ftp(format!("连接 FTP {addr} 失败: {e}")))?;
        retr_unknown_size_on_stream(
            &mut ftp,
            &target,
            downloaded_counter,
            disk,
            limiter,
            flush_chunk_bytes,
            cancel_token,
        )
        .await
    }
}

async fn retr_unknown_size_on_stream<T: TokioTlsStream + Unpin + Send + 'static>(
    ftp: &mut ImplAsyncFtpStream<T>,
    target: &ParsedFtpTarget,
    downloaded_counter: Arc<AtomicU64>,
    disk: RandomAccessFile,
    limiter: HierarchicalLimiter,
    flush_chunk_bytes: usize,
    cancel_token: CancelToken,
) -> CoreResult<u64> {
    ftp.set_passive_nat_workaround(true);
    ftp.login(&target.username, &target.password)
        .await
        .map_err(|e| CoreError::Ftp(format!("FTP 登录失败: {e}")))?;
    ftp.transfer_type(FileType::Binary)
        .await
        .map_err(|e| CoreError::Ftp(format!("FTP TYPE I 失败: {e}")))?;

    let mut data_stream = ftp
        .retr_as_stream(&target.remote_path)
        .await
        .map_err(|e| CoreError::Ftp(format!("FTP RETR 失败: {e}")))?;

    let mut write_buf = SegmentWriteBuffer::new(disk.clone(), flush_chunk_bytes, |_| {});
    let mut buf = vec![0u8; 64 * 1024];
    let mut offset: u64 = 0;
    let mut stream_err: Option<CoreError> = None;

    loop {
        let n = tokio::select! {
            _ = cancel_token.cancelled() => {
                stream_err = Some(CoreError::Cancelled);
                break;
            }
            r = tokio::time::timeout(FTP_STALL_TIMEOUT, data_stream.read(&mut buf)) => {
                match r {
                    Ok(Ok(sz)) => sz,
                    Ok(Err(e)) => {
                        stream_err = Some(CoreError::Io(e));
                        break;
                    }
                    Err(_) => {
                        stream_err = Some(CoreError::Ftp("FTP 数据流 15 秒无响应".into()));
                        break;
                    }
                }
            }
        };
        if n == 0 {
            break;
        }
        limiter.acquire(n).await;
        if let Err(io_err) = write_buf.write(offset, &buf[..n]).await {
            let _ = write_buf.finish().await;
            return Err(io_err);
        }
        offset += n as u64;
        downloaded_counter.store(offset, Ordering::Relaxed);
    }

    write_buf.finish().await?;
    if let Some(err) = stream_err {
        return Err(err);
    }

    let _ = data_stream.finish().await;
    let _ = ftp.quit().await;
    disk.sync_data().await?;
    Ok(offset)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_parse_ftp_url_with_credentials_and_encoded_path() {
        let t = ParsedFtpTarget::parse("ftp://alice:s3cr%40t@ftp.example.org:2121/pub/releases/Neojet%20Setup.exe")
            .expect("valid ftp url");
        assert!(!t.is_ftps);
        assert_eq!(t.host, "ftp.example.org");
        assert_eq!(t.port, 2121);
        assert_eq!(t.username, "alice");
        assert_eq!(t.password, "s3cr@t");
        assert_eq!(t.remote_path, "/pub/releases/Neojet Setup.exe");
        assert_eq!(t.file_name.as_deref(), Some("Neojet Setup.exe"));

        let anon = ParsedFtpTarget::parse("ftps://mirror.kernel.org/linux/kernel-6.12.tar.xz")
            .expect("valid ftps url");
        assert!(anon.is_ftps);
        assert_eq!(anon.port, 21);
        assert_eq!(anon.username, "anonymous");
        assert_eq!(anon.file_name.as_deref(), Some("kernel-6.12.tar.xz"));
    }
}
