//! 下载请求、元数据、续传记录与结果。

use std::{io, ops::Range, path::PathBuf};

use reqwest::{StatusCode, Url, header::HeaderValue};

/// 下载失败时返回的原因。
#[derive(Debug)]
pub enum DownloadError {
    Network(reqwest::Error),
    Disk(io::Error),
    InvalidResponse(&'static str),
    HttpStatus(StatusCode),
    Worker(tokio::task::JoinError),
    Cancelled,
}

impl std::fmt::Display for DownloadError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Network(e) => write!(f, "HTTP 请求失败: {e}"),
            Self::Disk(e) => write!(f, "文件操作失败: {e}"),
            Self::InvalidResponse(reason) => f.write_str(reason),
            Self::HttpStatus(status) => write!(f, "HTTP 响应失败: {status}"),
            Self::Worker(e) => write!(f, "下载任务异常: {e}"),
            Self::Cancelled => f.write_str("下载已取消"),
        }
    }
}
impl std::error::Error for DownloadError {}
impl From<reqwest::Error> for DownloadError {
    fn from(e: reqwest::Error) -> Self {
        Self::Network(e)
    }
}
impl From<io::Error> for DownloadError {
    fn from(e: io::Error) -> Self {
        Self::Disk(e)
    }
}
impl From<tokio::task::JoinError> for DownloadError {
    fn from(e: tokio::task::JoinError) -> Self {
        Self::Worker(e)
    }
}

/// 探测得到的响应信息。文件大小未知时为 None。
#[derive(Clone, Debug)]
pub struct Metadata {
    /// 文件名优先取响应头，其次取重定向后的 URL。
    pub file_name: String,
    pub size: Option<u64>,
    pub supports_range: bool,
    pub effective_url: Url,
    pub content_disposition: Option<HeaderValue>,
    pub(super) etag: Option<HeaderValue>,
}

/// 仅记录已同步的字节。续传时必须传回给原目标文件。
#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
pub struct Checkpoint {
    pub(super) path: PathBuf,
    pub(super) url: String,
    pub(super) etag: Vec<u8>,
    pub(super) size: u64,
    pub(super) ranges: Vec<Range<u64>>, // 半开区间，末尾偏移不包含在内。
}

/// 一次下载运行的正常退出结果。
#[derive(Debug)]
pub enum Outcome {
    Completed {
        bytes: u64,
    },
    /// 顺序下载暂停时没有可复用的分片记录。
    Paused {
        checkpoint: Option<Checkpoint>,
    },
}

/// 调用方指定的下载地址、目标文件和上一次暂停的续传记录。
#[derive(Clone, Debug)]
pub struct Download {
    pub url: Url,
    pub path: PathBuf,
    pub checkpoint: Option<Checkpoint>,
}
