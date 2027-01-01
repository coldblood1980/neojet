use crate::error::{CoreError, CoreResult};
use crate::model::{ChecksumAlgo, MAX_DISK_CACHE_MB, MIN_DISK_CACHE_MB};
use bytes::Bytes;
use chrono::{DateTime, Datelike, NaiveDateTime, Utc};
use md5::Md5;
use sha2::{Digest, Sha256};
use std::fs::{File, FileTimes, OpenOptions};
use std::io::Read;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tokio::sync::mpsc;
use tokio::task::JoinHandle;

const MIN_WORKER_FLUSH_CHUNK_BYTES: usize = 256 * 1024;
const MAX_WORKER_FLUSH_CHUNK_BYTES: usize = 16 * 1024 * 1024;

/// 标记 Windows NTFS 文件为稀疏文件，避免高偏移首次写入触发内核同步补零阻塞所有线程
#[cfg(windows)]
pub fn mark_file_sparse(file: &File) {
    use std::ffi::c_void;
    use std::os::windows::io::AsRawHandle;

    const FSCTL_SET_SPARSE: u32 = 0x0009_00C4;

    unsafe extern "system" {
        fn DeviceIoControl(
            h_device: *mut c_void,
            dw_io_control_code: u32,
            lp_in_buffer: *const c_void,
            n_in_buffer_size: u32,
            lp_out_buffer: *mut c_void,
            n_out_buffer_size: u32,
            lp_bytes_returned: *mut u32,
            lp_overlapped: *mut c_void,
        ) -> i32;
    }

    let handle = file.as_raw_handle();
    let mut bytes_returned: u32 = 0;
    unsafe {
        let _ = DeviceIoControl(
            handle,
            FSCTL_SET_SPARSE,
            std::ptr::null(),
            0,
            std::ptr::null_mut(),
            0,
            &mut bytes_returned,
            std::ptr::null_mut(),
        );
    }
}

#[cfg(not(windows))]
pub fn mark_file_sparse(_file: &File) {}

/// 按任务内存缓冲区预算与并发线程数计算单线程异步刷盘聚合块大小（256 KB ~ 16 MB）
/// 每个活跃线程最多占用 2 块（1 块内存收包聚合 + 1 块后台刷盘）。
pub fn compute_worker_flush_chunk_bytes(disk_cache_mb: u32, worker_count: u8) -> usize {
    let total_bytes =
        (disk_cache_mb.clamp(MIN_DISK_CACHE_MB, MAX_DISK_CACHE_MB) as usize) * 1024 * 1024;
    let slots = usize::from(worker_count.max(1)).saturating_mul(2);
    (total_bytes / slots).clamp(MIN_WORKER_FLUSH_CHUNK_BYTES, MAX_WORKER_FLUSH_CHUNK_BYTES)
}

/// 异步双缓冲写聚合器：在内存中将小包聚合为大块连续顺序写入，
/// 并通过容量为 1 的有界通道将磁盘 I/O 与网络接收协程完全解耦。
pub struct SegmentWriteBuffer {
    flush_chunk_bytes: usize,
    buf_start_offset: u64,
    buf: Vec<u8>,
    tx: Option<mpsc::Sender<(u64, Bytes)>>,
    writer_task: Option<JoinHandle<CoreResult<()>>>,
}

impl SegmentWriteBuffer {
    pub fn new<F>(disk: RandomAccessFile, flush_chunk_bytes: usize, on_flushed: F) -> Self
    where
        F: Fn(u64) + Send + 'static,
    {
        let chunk_size = flush_chunk_bytes.max(1);
        let (tx, mut rx) = mpsc::channel::<(u64, Bytes)>(1);
        let writer_task = tokio::spawn(async move {
            while let Some((offset, bytes)) = rx.recv().await {
                let end_offset = offset.saturating_add(bytes.len() as u64);
                disk.write_all_at(offset, bytes).await?;
                on_flushed(end_offset);
            }
            Ok(())
        });

        Self {
            flush_chunk_bytes: chunk_size,
            buf_start_offset: 0,
            buf: Vec::with_capacity(chunk_size),
            tx: Some(tx),
            writer_task: Some(writer_task),
        }
    }

    pub async fn write(&mut self, offset: u64, data: &[u8]) -> CoreResult<()> {
        if data.is_empty() {
            return Ok(());
        }
        if self.buf.is_empty() {
            self.buf_start_offset = offset;
        } else if offset != self.buf_start_offset.saturating_add(self.buf.len() as u64) {
            self.submit_current_buffer().await?;
            self.buf_start_offset = offset;
        }

        self.buf.extend_from_slice(data);
        if self.buf.len() >= self.flush_chunk_bytes {
            self.submit_current_buffer().await?;
        }
        Ok(())
    }

    /// 立即将当前内存中尚未达到聚合阈值的待写数据提交后台落盘（供低速 P2SP 触发 4 KB 重叠校验使用）
    pub async fn flush_now(&mut self) -> CoreResult<()> {
        if !self.buf.is_empty() {
            self.submit_current_buffer().await?;
        }
        Ok(())
    }

    async fn submit_current_buffer(&mut self) -> CoreResult<()> {
        if self.buf.is_empty() {
            return Ok(());
        }
        let offset = self.buf_start_offset;
        let next_cap = self.flush_chunk_bytes;
        let raw = std::mem::replace(&mut self.buf, Vec::with_capacity(next_cap));
        let bytes = Bytes::from(raw);

        let Some(tx) = self.tx.as_ref() else {
            return Err(CoreError::Internal("写聚合器通道已关闭".into()));
        };
        if tx.send((offset, bytes)).await.is_err() {
            // 后台写盘协程已提前因错误退出，等待并返回真实 I/O 错误
            if let Some(handle) = self.writer_task.take() {
                match handle.await {
                    Ok(Err(e)) => return Err(e),
                    Err(join_err) => {
                        return Err(CoreError::Internal(format!("异步写盘协程异常: {join_err}")));
                    }
                    Ok(Ok(())) => {}
                }
            }
            return Err(CoreError::Internal("异步写盘通道意外断开".into()));
        }
        Ok(())
    }

    /// 将当前缓冲区剩余字节全部送入后台并等待所有在途写入 100% 落盘完成
    pub async fn finish(mut self) -> CoreResult<()> {
        let submit_res = self.submit_current_buffer().await;
        drop(self.tx.take());
        if let Some(handle) = self.writer_task.take() {
            let join_res = handle
                .await
                .map_err(|e| CoreError::Internal(format!("异步写盘协程异常: {e}")))?;
            join_res?;
        }
        submit_res
    }
}

/// 支持多线程并发按偏移无锁随机写的临时文件句柄
#[derive(Clone)]
pub struct RandomAccessFile {
    file: Arc<File>,
    temp_path: PathBuf,
}

impl RandomAccessFile {
    /// 打开或创建 `.fg!` 临时文件；若首次创建且已知总大小则预分配空间
    pub async fn open_or_create(temp_path: PathBuf, preallocate_size: Option<u64>) -> CoreResult<Self> {
        tokio::task::spawn_blocking(move || {
            if let Some(parent) = temp_path.parent() {
                std::fs::create_dir_all(parent)?;
            }

            let file = OpenOptions::new()
                .read(true)
                .write(true)
                .create(true)
                .truncate(false)
                .open(&temp_path)?;

            if let Some(total) = preallocate_size {
                mark_file_sparse(&file);
                let current_len = file.metadata()?.len();
                if current_len != total {
                    file.set_len(total)?;
                }
            }

            Ok(Self {
                file: Arc::new(file),
                temp_path,
            })
        })
        .await
        .map_err(|e| CoreError::Internal(format!("磁盘打开线程异常: {e}")))?
    }

    /// 在指定偏移量完整写入数据块（内核级线程安全，不修改全局游标，无需互斥锁）
    pub async fn write_all_at(&self, offset: u64, data: Bytes) -> CoreResult<()> {
        let file = Arc::clone(&self.file);
        tokio::task::spawn_blocking(move || write_at_blocking(&file, offset, &data))
            .await
            .map_err(|e| CoreError::Internal(format!("磁盘写入线程异常: {e}")))?
    }

    /// 刷盘以确保所有内核缓冲落盘
    pub async fn sync_data(&self) -> CoreResult<()> {
        let file = Arc::clone(&self.file);
        tokio::task::spawn_blocking(move || {
            file.sync_data()?;
            Ok(())
        })
        .await
        .map_err(|e| CoreError::Internal(format!("磁盘同步线程异常: {e}")))?
    }

    /// 同步阻塞按偏移完整读取指定长度字节（供 P2SP 重叠校验与 BT 混合存储使用）
    pub fn read_exact_at_blocking(&self, offset: u64, buf: &mut [u8]) -> CoreResult<()> {
        read_exact_at_blocking_impl(&self.file, offset, buf)
    }

    /// 异步按偏移读取一段已落盘字节（用于 4 KB 同 Hash / 重叠特征比对）
    pub async fn read_range_at(&self, offset: u64, len: usize) -> CoreResult<Vec<u8>> {
        let file = Arc::clone(&self.file);
        tokio::task::spawn_blocking(move || {
            let mut buf = vec![0u8; len];
            read_exact_at_blocking_impl(&file, offset, &mut buf)?;
            Ok(buf)
        })
        .await
        .map_err(|e| CoreError::Internal(format!("磁盘读取线程异常: {e}")))?
    }

    /// 同步阻塞按偏移完整写入字节（供同步 `TorrentStorage::pwrite_all` 使用）
    pub fn write_all_at_blocking(&self, offset: u64, buf: &[u8]) -> CoreResult<()> {
        write_at_blocking(&self.file, offset, buf)
    }

    /// 将打开中的文件创建/修改时间同步为服务器时间
    pub async fn apply_server_time(&self, server_time: SystemTime) -> CoreResult<()> {
        let file = Arc::clone(&self.file);
        tokio::task::spawn_blocking(move || {
            apply_server_time_to_open_file(&file, server_time)?;
            Ok(())
        })
        .await
        .map_err(|e| CoreError::Internal(format!("磁盘时间戳设置线程异常: {e}")))?
    }

    pub fn temp_path(&self) -> &Path {
        &self.temp_path
    }
}

/// 解析 HTTP `Last-Modified` / RFC 3339 / RFC 850 / ANSI `asctime` / FTP `MDTM` 服务器时间戳
pub fn parse_server_timestamp(raw: &str) -> Option<SystemTime> {
    let s = raw.trim();
    if s.is_empty() {
        return None;
    }

    let dt_utc: Option<DateTime<Utc>> = DateTime::parse_from_rfc2822(s)
        .ok()
        .map(|dt| dt.with_timezone(&Utc))
        .or_else(|| {
            DateTime::parse_from_rfc3339(s)
                .ok()
                .map(|dt| dt.with_timezone(&Utc))
        })
        .or_else(|| {
            let after_weekday = s.split_once(',').map(|(_, rest)| rest.trim()).unwrap_or(s);
            let stripped_tz = after_weekday
                .strip_suffix("GMT")
                .or_else(|| after_weekday.strip_suffix("gmt"))
                .or_else(|| after_weekday.strip_suffix("UTC"))
                .or_else(|| after_weekday.strip_suffix("utc"))
                .unwrap_or(after_weekday)
                .trim();

            // 若为 RFC 850 两位年份 (如 "06-Nov-94 08:49:37")，需先展开为四位年份再交由 chrono 解析，
            // 因为 chrono 的 %Y 会将 "94" 解析为公元 94 年而非报错。
            let normalized_tz = if let Some((date_part, time_part)) = stripped_tz.split_once(' ') {
                let mut segs = date_part.split('-');
                if let (Some(day_s), Some(mon), Some(yy_str), None) =
                    (segs.next(), segs.next(), segs.next(), segs.next())
                {
                    if yy_str.len() == 2 && yy_str.bytes().all(|b| b.is_ascii_digit()) {
                        let yy: i32 = yy_str.parse().unwrap_or(0);
                        let yyyy = if yy >= 70 { 1900 + yy } else { 2000 + yy };
                        let day_fmt = match day_s.parse::<u32>() {
                            Ok(d) => format!("{d:02}"),
                            Err(_) => day_s.to_string(),
                        };
                        format!("{day_fmt}-{mon}-{yyyy} {time_part}")
                    } else {
                        stripped_tz.to_string()
                    }
                } else {
                    stripped_tz.to_string()
                }
            } else {
                stripped_tz.to_string()
            };

            NaiveDateTime::parse_from_str(&normalized_tz, "%d %b %Y %H:%M:%S")
                .or_else(|_| NaiveDateTime::parse_from_str(&normalized_tz, "%d-%b-%Y %H:%M:%S"))
                .ok()
                .map(|ndt| ndt.and_utc())
        })
        .or_else(|| {
            // ANSI C asctime(): e.g. "Sun Nov  6 08:49:37 1994"
            let parts: Vec<&str> = s.split_ascii_whitespace().collect();
            if parts.len() == 5 {
                let day: u32 = parts[2].parse().ok()?;
                let rest = format!("{} {:02} {} {}", parts[1], day, parts[3], parts[4]);
                NaiveDateTime::parse_from_str(&rest, "%b %d %H:%M:%S %Y")
                    .ok()
                    .map(|ndt| ndt.and_utc())
            } else {
                None
            }
        })
        .or_else(|| {
            // Raw FTP MDTM: "YYYYMMDDHHMMSS" or "YYYYMMDDHHMMSS.sss"
            if s.len() >= 14 && s.as_bytes()[..14].iter().all(u8::is_ascii_digit) {
                NaiveDateTime::parse_from_str(&s[..14], "%Y%m%d%H%M%S")
                    .ok()
                    .map(|ndt| ndt.and_utc())
            } else {
                None
            }
        });

    let dt = dt_utc?;
    if !(1980..=2200).contains(&dt.year()) {
        return None;
    }

    UNIX_EPOCH
        .checked_add(Duration::from_secs(dt.timestamp() as u64))?
        .checked_add(Duration::from_nanos(u64::from(dt.timestamp_subsec_nanos())))
}

/// 将指定服务器时间写入已打开文件句柄的修改时间与创建时间（Windows / macOS）
pub fn apply_server_time_to_open_file(file: &File, server_time: SystemTime) -> std::io::Result<()> {
    let mut times = FileTimes::new().set_modified(server_time);
    #[cfg(windows)]
    {
        use std::os::windows::fs::FileTimesExt;
        times = times.set_created(server_time);
    }
    #[cfg(target_os = "macos")]
    {
        use std::os::macos::fs::FileTimesExt;
        times = times.set_created(server_time);
    }
    file.set_times(times)
}

/// 将指定服务器时间写入本地文件路径的修改时间与创建时间（Windows / macOS）
pub fn apply_server_file_time(path: &Path, server_time: SystemTime) -> std::io::Result<()> {
    let file = OpenOptions::new().write(true).open(path)?;
    apply_server_time_to_open_file(&file, server_time)
}

#[cfg(windows)]
fn write_at_blocking(file: &File, mut offset: u64, mut buf: &[u8]) -> CoreResult<()> {
    use std::os::windows::fs::FileExt;
    while !buf.is_empty() {
        let n = file.seek_write(buf, offset)?;
        if n == 0 {
            return Err(CoreError::Io(std::io::Error::new(
                std::io::ErrorKind::WriteZero,
                "seek_write 返回 0 字节",
            )));
        }
        buf = &buf[n..];
        offset += n as u64;
    }
    Ok(())
}

#[cfg(unix)]
fn write_at_blocking(file: &File, mut offset: u64, mut buf: &[u8]) -> CoreResult<()> {
    use std::os::unix::fs::FileExt;
    while !buf.is_empty() {
        let n = file.write_at(buf, offset)?;
        if n == 0 {
            return Err(CoreError::Io(std::io::Error::new(
                std::io::ErrorKind::WriteZero,
                "write_at 返回 0 字节",
            )));
        }
        buf = &buf[n..];
        offset += n as u64;
    }
    Ok(())
}

#[cfg(windows)]
fn read_exact_at_blocking_impl(file: &File, mut offset: u64, mut buf: &mut [u8]) -> CoreResult<()> {
    use std::os::windows::fs::FileExt;
    while !buf.is_empty() {
        let n = file.seek_read(buf, offset)?;
        if n == 0 {
            return Err(CoreError::Io(std::io::Error::new(
                std::io::ErrorKind::UnexpectedEof,
                "seek_read 到达文件末尾",
            )));
        }
        buf = &mut buf[n..];
        offset += n as u64;
    }
    Ok(())
}

#[cfg(unix)]
fn read_exact_at_blocking_impl(file: &File, mut offset: u64, mut buf: &mut [u8]) -> CoreResult<()> {
    use std::os::unix::fs::FileExt;
    while !buf.is_empty() {
        let n = file.read_at(buf, offset)?;
        if n == 0 {
            return Err(CoreError::Io(std::io::Error::new(
                std::io::ErrorKind::UnexpectedEof,
                "read_at 到达文件末尾",
            )));
        }
        buf = &mut buf[n..];
        offset += n as u64;
    }
    Ok(())
}

/// 流式计算文件的 MD5 或 SHA256 哈希值
pub async fn verify_file_checksum(
    path: PathBuf,
    algo: ChecksumAlgo,
    expected_hex: String,
) -> CoreResult<()> {
    let actual_hex = tokio::task::spawn_blocking(move || -> CoreResult<String> {
        let mut file = File::open(&path)?;
        let mut buf = vec![0u8; 256 * 1024];
        match algo {
            ChecksumAlgo::Md5 => {
                let mut hasher = Md5::new();
                loop {
                    let n = file.read(&mut buf)?;
                    if n == 0 {
                        break;
                    }
                    hasher.update(&buf[..n]);
                }
                Ok(hex::encode(hasher.finalize()))
            }
            ChecksumAlgo::Sha256 => {
                let mut hasher = Sha256::new();
                loop {
                    let n = file.read(&mut buf)?;
                    if n == 0 {
                        break;
                    }
                    hasher.update(&buf[..n]);
                }
                Ok(hex::encode(hasher.finalize()))
            }
        }
    })
    .await
    .map_err(|e| CoreError::Internal(format!("哈希校验线程异常: {e}")))??;

    if !actual_hex.eq_ignore_ascii_case(expected_hex.trim()) {
        return Err(CoreError::ChecksumMismatch {
            expected: expected_hex,
            actual: actual_hex,
        });
    }
    Ok(())
}

/// 清洗非法文件名字符并在目标目录自动处理重名递增 `name (1).ext`
pub fn sanitize_and_resolve_filename(save_dir: &Path, raw_name: &str) -> String {
    let cleaned: String = raw_name
        .trim()
        .chars()
        .map(|c| match c {
            '\\' | '/' | ':' | '*' | '?' | '"' | '<' | '>' | '|' | '\0'..='\x1f' => '_',
            _ => c,
        })
        .collect();

    let base_name = cleaned.trim_matches(|c| c == '.' || c == ' ');
    let safe_name = if base_name.is_empty() {
        "download.bin".to_string()
    } else {
        base_name.to_string()
    };

    let candidate = save_dir.join(&safe_name);
    let temp_candidate = save_dir.join(format!("{}.{}", safe_name, crate::model::TEMP_FILE_EXT));
    if !candidate.exists() && !temp_candidate.exists() {
        return safe_name;
    }

    let path_obj = Path::new(&safe_name);
    let stem = path_obj
        .file_stem()
        .and_then(|s| s.to_str())
        .unwrap_or("download");
    let ext = path_obj.extension().and_then(|e| e.to_str());

    for idx in 1..10_000 {
        let numbered = match ext {
            Some(e) if !e.is_empty() => format!("{stem} ({idx}).{e}"),
            _ => format!("{stem} ({idx})"),
        };
        let p1 = save_dir.join(&numbered);
        let p2 = save_dir.join(format!("{}.{}", numbered, crate::model::TEMP_FILE_EXT));
        if !p1.exists() && !p2.exists() {
            return numbered;
        }
    }

    safe_name
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_parse_server_timestamp_formats() {
        let expected_2015 = UNIX_EPOCH + Duration::from_secs(1_445_412_480); // 2015-10-21T07:28:00Z
        assert_eq!(
            parse_server_timestamp("Wed, 21 Oct 2015 07:28:00 GMT"),
            Some(expected_2015)
        );
        // 错配星期几的 HTTP 头部也可容错解析
        assert_eq!(
            parse_server_timestamp("Mon, 21 Oct 2015 07:28:00 GMT"),
            Some(expected_2015)
        );
        assert_eq!(
            parse_server_timestamp("Wed, 21 Oct 2015 15:28:00 +0800"),
            Some(expected_2015)
        );

        let expected_2023 = UNIX_EPOCH + Duration::from_secs(1_684_593_000); // 2023-05-20T14:30:00Z
        assert_eq!(
            parse_server_timestamp("2023-05-20T14:30:00Z"),
            Some(expected_2023)
        );
        assert_eq!(
            parse_server_timestamp("20230520143000"),
            Some(expected_2023)
        );

        let expected_1994 = UNIX_EPOCH + Duration::from_secs(784_111_777); // 1994-11-06T08:49:37Z
        assert_eq!(
            parse_server_timestamp("Sunday, 06-Nov-94 08:49:37 GMT"),
            Some(expected_1994)
        );
        assert_eq!(
            parse_server_timestamp("Sun Nov  6 08:49:37 1994"),
            Some(expected_1994)
        );

        // 非法或早于 1980 年的占位时间直接拒绝
        assert_eq!(parse_server_timestamp(""), None);
        assert_eq!(parse_server_timestamp("not-a-date"), None);
        assert_eq!(parse_server_timestamp("Thu, 01 Jan 1970 00:00:00 GMT"), None);
    }

    #[test]
    fn test_apply_server_file_time_sets_created_and_modified() {
        let temp = tempfile::TempDir::new().expect("temp dir");
        let file_path = temp.path().join("srv_time_test.bin");
        std::fs::write(&file_path, b"neojet").expect("write test file");

        let target_time =
            parse_server_timestamp("Wed, 21 Oct 2015 07:28:00 GMT").expect("parse time");
        apply_server_file_time(&file_path, target_time).expect("apply server file time");

        let meta = std::fs::metadata(&file_path).expect("metadata");
        let modified = meta.modified().expect("modified");
        let mod_diff = modified
            .duration_since(target_time)
            .or_else(|_| target_time.duration_since(modified))
            .expect("duration diff");
        assert!(mod_diff <= Duration::from_secs(2), "modified diff={mod_diff:?}");

        #[cfg(windows)]
        {
            let created = meta.created().expect("created");
            let crt_diff = created
                .duration_since(target_time)
                .or_else(|_| target_time.duration_since(created))
                .expect("duration diff");
            assert!(crt_diff <= Duration::from_secs(2), "created diff={crt_diff:?}");
        }
    }

    #[test]
    fn test_compute_worker_flush_chunk_bytes_scaling() {
        assert_eq!(compute_worker_flush_chunk_bytes(32, 8), 2 * 1024 * 1024);
        assert_eq!(compute_worker_flush_chunk_bytes(4, 32), 256 * 1024);
        assert_eq!(compute_worker_flush_chunk_bytes(512, 1), 16 * 1024 * 1024);
        assert_eq!(compute_worker_flush_chunk_bytes(128, 8), 8 * 1024 * 1024);
    }

    #[tokio::test]
    async fn test_segment_write_buffer_coalesces_contiguous_and_non_contiguous() {
        let temp = tempfile::TempDir::new().expect("temp dir");
        let path = temp.path().join("buf_test.fg!");
        let disk = RandomAccessFile::open_or_create(path.clone(), Some(4096))
            .await
            .expect("open disk");

        let flushed = Arc::new(std::sync::Mutex::new(Vec::new()));
        let flushed_cb = Arc::clone(&flushed);
        let mut wb = SegmentWriteBuffer::new(disk.clone(), 16, move |end| {
            flushed_cb.lock().expect("lock").push(end);
        });

        // 连续写入触发聚合刷盘
        wb.write(0, b"01234567").await.expect("write 1");
        wb.write(8, b"89ABCDEF").await.expect("write 2");
        // 非连续偏移应先刷写前一缓冲再切换新偏移
        wb.write(32, b"XYZ").await.expect("write 3");
        wb.write(35, b"!").await.expect("write 4");
        wb.finish().await.expect("finish");

        let data = std::fs::read(&path).expect("read back");
        assert_eq!(&data[0..16], b"0123456789ABCDEF");
        assert_eq!(&data[32..36], b"XYZ!");
        let marks = flushed.lock().expect("lock").clone();
        assert_eq!(marks, vec![16, 36]);
    }
}
