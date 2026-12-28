use thiserror::Error;

#[derive(Debug, Error)]
pub enum CoreError {
    #[error("HTTP 请求错误: {0}")]
    Http(#[from] reqwest::Error),

    #[error("HTTP 状态码异常: {0}")]
    HttpStatus(u16),

    #[error("无效的 URL '{0}': {1}")]
    InvalidUrl(String, #[source] url::ParseError),

    #[error("FTP 传输错误: {0}")]
    Ftp(String),

    #[error("BT / 磁力链接错误: {0}")]
    BitTorrent(String),

    #[error("eD2k 传输错误: {0}")]
    Ed2k(String),

    #[error("yt-dlp 视频解析/下载错误: {0}")]
    YtDlp(String),

    #[error("不支持的下载链接或种子路径: {0}")]
    UnsupportedTarget(String),

    #[error("文件 I/O 错误: {0}")]
    Io(#[from] std::io::Error),

    #[error("数据库错误: {0}")]
    Database(#[from] rusqlite::Error),

    #[error("JSON 序列化错误: {0}")]
    Json(#[from] serde_json::Error),

    #[error("远程文件在断点续传期间已发生变更 (ETag/大小不匹配)")]
    RemoteFileChanged,

    #[error("文件校验失败: 期望 {expected}, 实际 {actual}")]
    ChecksumMismatch { expected: String, actual: String },

    #[error("任务不存在: {0}")]
    TaskNotFound(uuid::Uuid),

    #[error("任务已被取消或暂停")]
    Cancelled,

    #[error("内部调度错误: {0}")]
    Internal(String),
}

pub type CoreResult<T> = Result<T, CoreError>;
