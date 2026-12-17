//! App 任务与文件的只读传输结构。
use crate::{
    config::Config,
    http::parts::HttpPart,
    task::{Protocol, Segment, SnapshotKind, Status, Task, TaskFile},
};
use serde::Serialize;
use std::path::PathBuf;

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
    pub http_parts: Vec<HttpPart>,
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

impl TaskFile {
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

impl Task {
    pub(crate) fn file_snapshot(&self, file: &TaskFile) -> TaskFileFfi {
        let mut result = file.snapshot(&self.task_id);
        result.full_path = self.file_path(file);
        if self.protocol == Protocol::Http
            && (self.status == Status::Downloading || result.downloaded.is_none())
        {
            result.downloaded = Some(self.total_done);
        }
        result
    }

    /// 生成独立于任务生命周期的快照。
    pub(crate) fn snapshot(&self, kind: SnapshotKind, config: &Config) -> TaskFfi {
        let files = if kind == SnapshotKind::Detail {
            self.files
                .iter()
                .map(|file| self.file_snapshot(file))
                .collect()
        } else {
            Vec::new()
        };
        TaskFfi {
            app_id: self.client_id.clone(),
            task_id: self.task_id.clone(),
            name: self.name.clone(),
            save_path: self.directory.clone(),
            magnet_url: self.magnet_url.clone(),
            torrent_path: self
                .torrent_path
                .as_ref()
                .and_then(|path| path.resolve(config)),
            protocol: self.protocol,
            status: self.status.code(),
            total_size: self.total_size,
            downloaded: self.total_done,
            last_error: self.message.clone(),
            download_rate: self.rate,
            upload_rate: if self.status == Status::Downloading {
                self.upload_rate
            } else {
                None
            },
            http_parts: self.http_parts.snapshot(),
            max_download_rate: self.max_rate,
            max_upload_rate: self.max_upload_rate,
            download_rate_history: self.download_rate_history.clone(),
            upload_rate_history: self.upload_rate_history.clone(),
            created_at: self.created_at,
            modified_at: self.modified_at,
            completed_at: self.completed_at,
            is_directory: self.protocol == Protocol::Torrent && self.files.len() > 1,
            deleted: kind == SnapshotKind::Deleted,
            files,
        }
    }
}
