use crate::error::{CoreError, CoreResult};
use crate::model::ChecksumAlgo;
use bytes::Bytes;
use chrono::{DateTime, Datelike, NaiveDateTime, Utc};
use md5::Md5;
use sha2::{Digest, Sha256};
use std::fs::{File, FileTimes, OpenOptions};
use std::io::Read;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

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
}
