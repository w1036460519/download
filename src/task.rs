//! 协议共享的任务模型。
mod file;
mod history;
mod status;
pub(crate) use file::{Segment, SegmentStatus, TaskExtents, TaskFile, cover};
pub(crate) use status::Status;

use crate::{config::Config, http::Checkpoint};
use serde::{Deserialize, Serialize};
use std::{
    path::{Path, PathBuf},
    time::{SystemTime, UNIX_EPOCH},
};

/// 同步停止作业后要执行的操作。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum StopAction {
    Pause,
    Delete,
}

/// 控制是否附带文件详情或标记为删除事件。
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum SnapshotKind {
    List,
    Detail,
    Deleted,
}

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

/// 与数据库唯一键一致。HTTP 从添加时就用规范化的 URL，BT 统一为小写。
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(crate) struct TaskKey {
    pub client_id: String,
    pub protocol: Protocol,
    pub task_id: String,
}

impl TaskKey {
    pub fn new(client_id: &str, protocol: Protocol, id: &str) -> Self {
        let task_id = match protocol {
            Protocol::Torrent => id.to_ascii_lowercase(),
            Protocol::Http => reqwest::Url::parse(id)
                .map(String::from)
                .unwrap_or_else(|_| id.into()),
        };
        Self {
            client_id: client_id.into(),
            protocol,
            task_id,
        }
    }
}

pub(crate) fn task_key(task: &Task) -> TaskKey {
    TaskKey {
        client_id: task.client_id.clone(),
        protocol: task.protocol,
        task_id: task.task_id.clone(),
    }
}
pub(crate) fn is_infohash(id: &str) -> bool {
    matches!(id.len(), 40 | 64) && id.bytes().all(|byte| byte.is_ascii_hexdigit())
}

/// 验证存储的子路径只含普通路径分量。
pub(crate) fn valid_relative(path: &Path) -> bool {
    !path.as_os_str().is_empty()
        && path
            .components()
            .all(|part| matches!(part, std::path::Component::Normal(_)))
}

/// 返回当前 Unix 时间戳，单位为毫秒。
pub(crate) fn now() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

/// SQLite 中 torrent_path 保存的相对定位信息。
#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
pub(crate) struct TorrentLocation {
    /// 已归档种子固定使用 document，沿用已有数据库格式。
    sandbox_torrent_path: String,
    /// 固定种子目录 torrent。
    wrapper_path: String,
    /// 归档的种子文件名，格式为 `<infohash>.torrent`。
    file_path: String,
}

impl TorrentLocation {
    pub(crate) fn new(infohash: &str) -> Self {
        Self {
            sandbox_torrent_path: "document".into(),
            wrapper_path: "torrent".into(),
            file_path: format!("{infohash}.torrent"),
        }
    }

    /// 把持久化路径定位到当前 Documents，拒绝不合法的组合。
    pub(crate) fn resolve(&self, config: &Config) -> Option<PathBuf> {
        self.resolve_in_documents(config.documents_dir()?)
    }

    pub(crate) fn resolve_in_documents(&self, documents: &std::path::Path) -> Option<PathBuf> {
        if self.sandbox_torrent_path != "document"
            || self.wrapper_path != "torrent"
            || !self
                .file_path
                .strip_suffix(".torrent")
                .is_some_and(is_infohash)
        {
            return None;
        }
        Some(documents.join(&self.wrapper_path).join(&self.file_path))
    }
}

/// BT 路径只在首次取得元数据后分配。数据库沿用 NULL、空串和目录名三种表示。
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum WrapperPath {
    Pending,
    Original,
    Wrapped(PathBuf),
}

impl WrapperPath {
    pub fn from_db(path: Option<String>) -> Self {
        match path {
            None => Self::Pending,
            Some(name) if name.is_empty() => Self::Original,
            Some(name) => Self::Wrapped(name.into()),
        }
    }

    pub fn as_db(&self) -> Option<&Path> {
        match self {
            Self::Pending => None,
            Self::Original => Some(Path::new("")),
            Self::Wrapped(path) => Some(path),
        }
    }

    pub fn pending(&self) -> bool {
        matches!(self, Self::Pending)
    }

    pub fn wrapped(&self) -> bool {
        matches!(self, Self::Wrapped(_))
    }
}

/// 内存任务。加载时将保存目录与可选的包装目录组合。
#[derive(Clone)]
pub(crate) struct Task {
    /// 对外任务标识，HTTP 为解析后的 URL，BT 为 info hash。
    pub(crate) task_id: String,
    /// 下载协议。
    pub(crate) protocol: Protocol,
    /// BT 原始磁力链接。
    pub(crate) magnet_url: Option<String>,
    /// 种子副本的持久化位置。
    pub(crate) torrent_path: Option<TorrentLocation>,
    /// 添加任务时指定的绝对保存目录，不含 BT 包装目录。
    pub(crate) save_path: PathBuf,
    /// None 表示未分配，空路径表示已分配至下载根目录，其他值是包装目录。
    pub(crate) wrapper_path: WrapperPath,
    /// 按原始文件索引保存的任务文件。
    pub(crate) files: Vec<TaskFile>,
    /// 协议专用恢复数据，与文件检查点同一事务保存。
    pub(crate) extents: TaskExtents,
    /// 按进度记录的下载和上传速率集合。
    pub(crate) download_rate_history: Vec<f64>,
    pub(crate) upload_rate_history: Vec<f64>,
    /// 历史最大上传速率。
    pub(crate) max_upload_rate: Option<f64>,
    pub(crate) upload_rate: Option<f64>,
    /// HTTP 运行时展示数据，暂停和启动时从已同步的文件区间恢复。
    pub(crate) http_parts: crate::http::parts::Parts,
    /// 创建任务的客户端标识，用于隔离任务和调度。
    pub(crate) client_id: String,
    /// 解析后的任务目录，含重名包装目录。
    pub(crate) directory: PathBuf,
    /// 展示名称，目标路径确定后使用实际文件名。
    pub(crate) name: String,
    /// 当前任务状态，供调度和 App 展示。
    pub(crate) status: Status,
    /// 创建时间，Unix 毫秒时间戳，用于排队排序。
    pub(crate) created_at: u64,
    /// 最近一次对外更新时间，单位为 Unix 毫秒。
    pub(crate) modified_at: u64,
    /// 完成时间，单位为 Unix 毫秒，初始值为 0。
    pub(crate) completed_at: u64,
    /// 探测得到的文件总字节数，未知时为 None。
    pub(crate) total_size: Option<u64>,
    /// 已下载完成的字节数，每块数据成功写入目标文件后计入。
    pub(crate) total_done: u64,
    /// BT 文件区间采集基准，重新选择文件后重置。
    pub(super) bt_piece_bytes: Option<u64>,
    /// 探测到的 HTTP Range 支持情况。
    pub(crate) supports_range: bool,
    /// 最近一次错误的提示文字。
    pub(crate) message: String,
    /// 已采样到的最高下载速率，单位为字节每秒。
    pub(crate) max_rate: f64,
    /// 删除任务时是否同时删除目标文件。
    pub(crate) delete_files: bool,
    /// 当前下载速率，单位为字节每秒，仅保存在内存中。
    pub(crate) rate: f64,
}

impl Task {
    /// 引擎返回尚未注册的任务。保存路径由管理器分配。
    pub(crate) fn draft(params: &TaskParams, protocol: Protocol, id: String, name: String) -> Self {
        let created_at = now();
        Self {
            task_id: id,
            protocol,
            magnet_url: params.magnet_url.clone(),
            torrent_path: None,
            save_path: PathBuf::new(),
            wrapper_path: WrapperPath::Pending,
            files: Vec::new(),

            extents: TaskExtents::default(),
            download_rate_history: Vec::new(),
            upload_rate_history: Vec::new(),
            max_upload_rate: None,
            upload_rate: None,
            http_parts: Default::default(),
            client_id: params.app_id.clone(),
            directory: PathBuf::new(),
            name,
            status: Status::Queued,
            created_at,
            modified_at: created_at,
            completed_at: 0,
            total_size: None,
            total_done: 0,
            bt_piece_bytes: None,
            supports_range: false,
            message: String::new(),
            max_rate: 0.0,
            rate: -1.0,
            delete_files: false,
        }
    }

    /// 未迁移的目录标识或无效包装路径不得用于文件操作。
    pub(crate) fn restore_directory(&mut self) {
        if !self.save_path.is_absolute() {
            return;
        }
        self.directory = match &self.wrapper_path {
            WrapperPath::Wrapped(path) if !valid_relative(path) => PathBuf::new(),
            WrapperPath::Wrapped(path) => self.save_path.join(path),
            WrapperPath::Pending | WrapperPath::Original => self.save_path.clone(),
        };
    }

    /// 从文件已下载区间构造引擎续传参数。
    pub(crate) fn http_checkpoint(&self) -> Option<Checkpoint> {
        if self.protocol != Protocol::Http {
            return None;
        }
        let file = self.files.first()?;
        let path = self.file_path(file)?;
        let segments = file.segments.as_ref()?;
        let size = self.extents.http_content_length?;
        let etag = self.extents.http_etag.clone()?;
        let ranges: Vec<_> = segments
            .iter()
            .filter(|s| s.status == SegmentStatus::Downloaded)
            .map(|s| s.start..s.end)
            .collect();
        let url = reqwest::Url::parse(&self.task_id).ok()?.into();
        (!ranges.is_empty()).then_some(Checkpoint {
            path,
            url,
            size,
            etag,
            ranges,
        })
    }

    /// 将已同步的 HTTP 检查点转成完整的文件覆盖区间。
    pub(crate) fn update_http_segments(&mut self, checkpoint: Option<&Checkpoint>) {
        if self.protocol != Protocol::Http {
            return;
        }
        let Some(file) = self.files.iter_mut().find(|file| file.index == 0) else {
            return;
        };
        if let Some(checkpoint) = checkpoint {
            self.total_size = Some(checkpoint.size);
            self.supports_range = true;
        }
        file.size = self.total_size;
        if let Some(checkpoint) = checkpoint {
            self.extents.http_etag = Some(checkpoint.etag.clone());
            self.extents.http_content_length = Some(checkpoint.size);
            file.segments = Some(cover(checkpoint.size, checkpoint.ranges.clone()));
        } else {
            self.extents.http_etag = None;
            self.extents.http_content_length = None;
            file.segments = if self.status == Status::Completed {
                self.total_size
                    .map(|size| cover(size, std::iter::once(0..size).collect()))
            } else {
                self.total_size.map(|size| cover(size, Vec::new()))
            };
        }
    }

    pub(crate) fn restore_parts(&self) {
        if self.protocol != Protocol::Http || !self.supports_range {
            return;
        }
        let ranges = self
            .files
            .first()
            .and_then(|f| f.segments.as_ref())
            .into_iter()
            .flatten()
            .filter(|s| s.status == SegmentStatus::Downloaded)
            .map(|s| s.start..s.end);
        self.http_parts
            .reset(self.total_size.unwrap_or_default(), ranges);
    }

    /// 汇总已持久化的文件覆盖区间。临时写入量不计入重启后的进度。
    pub(crate) fn http_total_done(&self) -> u64 {
        self.files
            .first()
            .and_then(TaskFile::downloaded_bytes)
            .unwrap_or_default()
    }

    /// 重加保留历史速度和峰值。文件区间按阈值采集，旧区间需要随本轮进度一起重置。
    pub(crate) fn reset_torrent_progress(&mut self) {
        self.transition(Status::Queued);
        self.touch();
        self.total_done = 0;
        self.bt_piece_bytes = None;

        for file in &mut self.files {
            file.segments = None;
        }
    }

    /// 只汇总当前选中文件的已校验字节，已完成文件可从持久化区间恢复。
    pub(crate) fn refresh_selected_progress(&mut self) {
        self.total_done = self.selected_bytes();
    }

    pub(crate) fn selected_bytes(&self) -> u64 {
        self.files
            .iter()
            .filter(|file| file.selected)
            .filter_map(TaskFile::downloaded_bytes)
            .sum()
    }

    /// 根据任务目录和已登记的相对文件路径构造实际路径。
    pub(crate) fn file_path(&self, file: &TaskFile) -> Option<PathBuf> {
        (!self.directory.as_os_str().is_empty() && valid_relative(&file.relative_path))
            .then(|| self.directory.join(&file.relative_path))
    }
}
