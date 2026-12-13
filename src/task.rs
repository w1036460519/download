//! 下载记录及 HTTP 文件覆盖区间。

use serde::{Deserialize, Serialize};
use std::{ops::Range, path::PathBuf};

/// 任务归属的协议。编号沿用 App 的 C ABI。
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
#[repr(u8)]
pub(crate) enum Protocol {
    #[default]
    Http = 0,
    Torrent = 1,
}

/// 管理器使用的自有参数，调用结束后也可安全保留。
#[derive(Clone, Default, Deserialize)]
pub(crate) struct TaskParams {
    pub app_id: String,
    pub protocol: Option<Protocol>,
    pub task_id: Option<String>,
    /// 添加任务时由 App 指定的绝对保存目录，解析和控制操作无需提供。
    pub save_path: Option<PathBuf>,
    /// None 保留原选择，空集合表示全选。
    pub file_selection: Option<Vec<u32>>,
    #[serde(default)]
    pub delete_files: bool,
    pub magnet_url: Option<String>,
    pub torrent_path: Option<PathBuf>,
}

/// 任务的可发布状态，创建时复制，不借用管理器或数据库。
#[derive(Clone, Serialize)]
pub(crate) struct TaskFfi {
    pub app_id: String,
    pub task_id: String,
    pub name: String,
    #[serde(serialize_with = "serialize_path")]
    pub save_path: PathBuf,
    pub magnet_url: Option<String>,
    #[serde(serialize_with = "serialize_optional_path")]
    pub torrent_path: Option<PathBuf>,
    pub protocol: Protocol,
    pub status: u8,
    pub total_size: Option<u64>,
    pub downloaded: u64,
    #[serde(skip_serializing_if = "String::is_empty")]
    pub last_error: String,
    pub download_rate: f64,
    pub upload_rate: Option<f64>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub http_parts: Vec<crate::http::parts::HttpPart>,
    pub max_download_rate: f64,
    pub max_upload_rate: Option<f64>,
    pub download_rate_history: Vec<f64>,
    pub upload_rate_history: Vec<f64>,
    pub created_at: u64,
    pub modified_at: u64,
    pub completed_at: u64,
    pub is_directory: bool,
    pub deleted: bool,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub files: Vec<TaskFileFfi>,
}

/// 列表、详情和种子预解析共用的文件数据。
#[derive(Clone, Serialize)]
pub(crate) struct TaskFileFfi {
    pub index: Option<u32>,
    pub name: String,
    #[serde(serialize_with = "serialize_path")]
    pub path: PathBuf,
    #[serde(serialize_with = "serialize_optional_path")]
    pub full_path: Option<PathBuf>,
    pub size: Option<u64>,
    pub downloaded: Option<u64>,
    pub selected: Option<bool>,
    pub is_directory: bool,
    pub task_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub segments: Option<Vec<Segment>>,
}

fn serialize_path<S: serde::Serializer>(
    path: &std::path::Path,
    serializer: S,
) -> Result<S::Ok, S::Error> {
    serializer.serialize_str(&path.to_string_lossy())
}

fn serialize_optional_path<S: serde::Serializer>(
    path: &Option<PathBuf>,
    serializer: S,
) -> Result<S::Ok, S::Error> {
    path.as_deref()
        .map(std::path::Path::to_string_lossy)
        .serialize(serializer)
}

/// 单个任务文件，BT 使用元数据中的原始索引。
#[derive(Clone, PartialEq, Eq)]
pub(crate) struct TaskFile {
    /// 文件索引，HTTP 固定为 0。
    pub index: u32,
    /// 相对于任务实际保存目录的文件路径。
    pub relative_path: PathBuf,
    /// 文件大小，未知时为 None。
    pub size: Option<u64>,
    /// 用户是否选择下载该文件。
    pub selected: bool,
    /// HTTP 文件的覆盖区间，BT 由 libtorrent 管理。
    pub segments: Option<Vec<Segment>>,
}

impl TaskFile {
    pub(crate) fn downloaded_bytes(&self) -> Option<u64> {
        self.segments.as_ref().map(|segments| {
            segments
                .iter()
                .filter(|segment| segment.status == SegmentStatus::Downloaded)
                .map(|segment| segment.end.saturating_sub(segment.start))
                .sum()
        })
    }

    /// 保留原始文件索引，物理路径在可定位时由任务提供。
    pub fn snapshot(&self, task_id: &str) -> TaskFileFfi {
        TaskFileFfi {
            index: Some(self.index),
            name: self
                .relative_path
                .file_name()
                .unwrap_or_default()
                .to_string_lossy()
                .into_owned(),
            path: self.relative_path.clone(),
            full_path: None,
            size: self.size,
            downloaded: self.downloaded_bytes(),
            selected: Some(self.selected),
            is_directory: false,
            task_id: Some(task_id.to_owned()),
            segments: self.segments.clone(),
        }
    }
}

/// HTTP 文件的半开区间，区间末尾偏移不包含在内。
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct Segment {
    /// 起始字节偏移。
    pub start: u64,
    /// 下一段的起始字节偏移。
    pub end: u64,
    /// 该区间是否已经下载。
    pub status: SegmentStatus,
}

/// 续传只消费持久化为 Downloaded 的区间。
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum SegmentStatus {
    Pending,
    Downloaded,
}

/// HTTP 用实体校验信息复用分片。BT 保存原始 resume 数据。
#[derive(Clone, Default)]
pub(crate) struct TaskExtents {
    /// HTTP 强 ETag，保留原始响应头字节。
    pub http_etag: Option<Vec<u8>>,
    /// 检查点对应的资源大小。
    pub http_content_length: Option<u64>,
    /// libtorrent 序列化后的恢复数据。
    pub bt_resume_blob: Option<Vec<u8>>,
    /// BT 混合种子的 v1 别名。
    pub btih: Option<String>,
}

/// 补齐待下载空隙，合并相邻已下载区间。
pub(crate) fn cover(size: u64, mut ranges: Vec<Range<u64>>) -> Vec<Segment> {
    ranges.sort_unstable_by_key(|r| r.start);
    let mut segments: Vec<Segment> = Vec::new();
    let mut offset = 0;
    for range in ranges {
        let end = range.end.min(size);
        if range.start >= end || end <= offset {
            continue;
        }
        if range.start > offset {
            segments.push(Segment {
                start: offset,
                end: range.start,
                status: SegmentStatus::Pending,
            });
        }
        if let Some(last) = segments
            .last_mut()
            .filter(|s| s.status == SegmentStatus::Downloaded)
        {
            last.end = end;
        } else {
            segments.push(Segment {
                start: range.start,
                end,
                status: SegmentStatus::Downloaded,
            });
        }
        offset = end;
    }
    if offset < size {
        segments.push(Segment {
            start: offset,
            end: size,
            status: SegmentStatus::Pending,
        });
    }
    segments
}
