//! 任务元数据、运行路径和 App 快照。

use std::path::PathBuf;

use serde::{Deserialize, Serialize};

use super::{Config, now, valid_relative};
use crate::{
    http::Checkpoint,
    task::{
        Protocol, SegmentStatus, TaskExtents, TaskFfi, TaskFile, TaskFileFfi, TaskParams, cover,
    },
};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) enum Status {
    Downloading,
    Paused,
    Completed,
    Error,
    Queued,
    Resolving,
    Deleting,
}

impl Status {
    /// 转换为 App 使用的任务状态编号。
    pub(crate) fn code(self) -> u8 {
        match self {
            Self::Downloading => 0,
            Self::Paused => 1,
            Self::Completed => 2,
            Self::Error => 3,
            Self::Queued => 4,
            Self::Resolving => 5,
            Self::Deleting => 8,
        }
    }
}

/// SQLite 中 torrent_path 保存的相对定位信息。
#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
pub(crate) struct TorrentLocation {
    /// 已归档种子固定使用 document，沿用已有数据库格式。
    sandbox_torrent_path: String,
    /// 固定种子目录 torrent。
    wrapper_path: String,
    /// 归档的种子文件名，格式为 <infohash>.torrent。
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
                .is_some_and(super::is_infohash)
        {
            return None;
        }
        Some(documents.join(&self.wrapper_path).join(&self.file_path))
    }
}

/// 内存任务。加载时将保存目录与可选的包装目录组合。
#[derive(Clone)]
pub(crate) struct Task {
    /// 对外任务标识，HTTP 为原始 URL，BT 为 info hash。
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
    pub(crate) wrapper_path: Option<PathBuf>,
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
            wrapper_path: None,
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
    pub(super) fn restore_directory(&mut self) {
        if !self.save_path.is_absolute() {
            return;
        }
        self.directory = match &self.wrapper_path {
            Some(path) if !path.as_os_str().is_empty() && !valid_relative(path) => PathBuf::new(),
            Some(path) => self.save_path.join(path),
            None => self.save_path.clone(),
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
        (!ranges.is_empty()).then(|| Checkpoint {
            path,
            url: self.task_id.clone(),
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

    /// 前 50 格按 2% 归档，后 50 格为最近的变更。两条曲线使用相同进度和采样时刻。
    pub(crate) fn sample_history(&mut self, realtime: bool) {
        let completed = self.status == Status::Completed;
        let end = self
            .total_size
            .filter(|&size| size > 0)
            .map(|size| (u128::from(self.total_done.min(size)) * 50 / u128::from(size)) as usize);
        for (history, rate) in [
            (&mut self.download_rate_history, Some(self.rate)),
            (&mut self.upload_rate_history, self.upload_rate),
        ] {
            let Some(rate) = rate else { continue };
            if history.is_empty() && (completed || (self.total_done == 0 && rate <= 0.0)) {
                continue;
            }
            history.resize(100, -1.0);
            let (archive, recent) = history.split_at_mut(50);
            if realtime && !completed {
                recent.rotate_left(1);
                recent[49] = rate.max(0.0);
            }
            let Some(end) = end else { continue };
            // 已完成后追加文件会导致进度回退，保留实时窗口，清空超出新进度的归档。
            archive[end..].fill(-1.0);
            let start = archive[..end].iter().position(|&v| v < 0.0).unwrap_or(end);
            let value = if completed {
                recent
                    .iter()
                    .rev()
                    .copied()
                    .find(|&v| v >= 0.0)
                    .unwrap_or(rate)
            } else {
                rate
            };
            archive[start..end].fill(value);
        }
    }

    /// 重加保留历史速度和峰值。文件区间按阈值采集，旧区间需要随本轮进度一起重置。
    pub(super) fn reset_torrent_progress(&mut self) {
        self.status = Status::Queued;
        self.modified_at = now().max(self.modified_at.saturating_add(1));
        self.completed_at = 0;
        self.total_done = 0;
        self.bt_piece_bytes = None;
        self.rate = -1.0;
        self.upload_rate = None;
        self.message.clear();
        for file in &mut self.files {
            file.segments = None;
        }
    }

    /// 只汇总当前选中文件的已校验字节，已完成文件可从持久化区间恢复。
    pub(super) fn refresh_selected_progress(&mut self) {
        self.total_done = self.selected_bytes();
    }

    pub(super) fn selected_bytes(&self) -> u64 {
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

    pub(super) fn file_snapshot(&self, file: &TaskFile) -> TaskFileFfi {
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
    pub(crate) fn snapshot(&self, deleted: bool, include_files: bool, config: &Config) -> TaskFfi {
        let files = if include_files {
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
            deleted,
            files,
        }
    }
}

#[cfg(test)]
#[test]
fn history_aligns_both_series_and_truncates_after_selection_change() {
    let mut task = Task::draft(
        &TaskParams::default(),
        Protocol::Torrent,
        "id".into(),
        "file".into(),
    );
    task.status = Status::Downloading;
    task.total_size = Some(100);
    task.total_done = 87;
    task.rate = 120.0;
    task.upload_rate = Some(10.0);
    task.sample_history(true);
    assert_eq!(&task.download_rate_history[42..44], &[120.0, -1.0]);
    assert_eq!(task.upload_rate_history[99], 10.0);
    task.status = Status::Completed;
    task.total_done = 100;
    task.sample_history(false);
    assert_eq!(task.upload_rate_history[49], 10.0);
    task.status = Status::Downloading;
    task.total_size = Some(200);
    task.rate = 60.0;
    task.sample_history(true);
    assert_eq!(&task.download_rate_history[24..26], &[120.0, -1.0]);
    assert_eq!(&task.download_rate_history[98..], &[120.0, 60.0]);
    assert_eq!(task.upload_rate_history[25], -1.0);
}
