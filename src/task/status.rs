//! 任务状态和持久化、App 之间的映射。
use super::{Task, now};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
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
    /// 持久化使用固定文本，独立于 Rust 枚举名称及 App 的数字编号。
    pub fn as_db(self) -> &'static str {
        match self {
            Self::Downloading => "downloading",
            Self::Paused => "paused",
            Self::Completed => "completed",
            Self::Error => "error",
            Self::Queued => "queued",
            Self::Resolving => "resolving",
            Self::Deleting => "deleting",
        }
    }

    pub fn from_db(value: &str) -> Option<Self> {
        [
            Self::Downloading,
            Self::Paused,
            Self::Completed,
            Self::Error,
            Self::Queued,
            Self::Resolving,
            Self::Deleting,
        ]
        .into_iter()
        .find(|status| status.as_db() == value)
    }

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

impl Task {
    /// 状态切换只更新任务本身。由 Manager 决定何时提交、通知或移出内存。
    pub fn transition(&mut self, status: Status) {
        self.status = status;
        self.message.clear();
        if status == Status::Completed {
            self.completed_at = now();
            // 先归档最后一段历史，清空实时速率后将无法识别 BT 上传曲线。
            self.sample_history(false);
        } else {
            self.completed_at = 0;
        }
        self.rate = match status {
            Status::Downloading | Status::Resolving => 0.0,
            _ => -1.0,
        };
        self.upload_rate = None;
    }

    pub fn mark_failed(&mut self, message: String) {
        self.transition(Status::Error);
        self.message = message;
    }

    pub fn touch(&mut self) {
        self.modified_at = now().max(self.modified_at.saturating_add(1));
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::task::{Protocol, TaskParams};

    #[test]
    fn persistence_names_and_app_codes_are_stable() {
        for (status, name, code) in [
            (Status::Downloading, "downloading", 0),
            (Status::Paused, "paused", 1),
            (Status::Completed, "completed", 2),
            (Status::Error, "error", 3),
            (Status::Queued, "queued", 4),
            (Status::Resolving, "resolving", 5),
            (Status::Deleting, "deleting", 8),
        ] {
            assert_eq!(status.as_db(), name);
            assert_eq!(Status::from_db(name), Some(status));
            assert_eq!(status.code(), code);
        }
        assert_eq!(Status::from_db("unknown"), None);
    }

    #[test]
    fn retry_resets_error_and_rates_but_preserves_downloaded_bytes() {
        let mut task = Task::draft(
            &TaskParams::default(),
            Protocol::Torrent,
            "a".into(),
            "a".into(),
        );
        task.total_done = 123;
        task.rate = 19.0;
        task.upload_rate = Some(10.0);
        task.mark_failed("failed".into());
        assert_eq!(task.status, Status::Error);
        assert_eq!(task.message, "failed");
        assert_eq!((task.rate, task.upload_rate), (-1.0, None));
        task.transition(Status::Queued);
        assert!(task.message.is_empty());
        task.transition(Status::Resolving);
        assert_eq!(task.rate, 0.0);
        assert_eq!(task.total_done, 123);
        task.transition(Status::Completed);
        assert!(task.completed_at > 0);
        task.reset_torrent_progress();
        assert_eq!((task.completed_at, task.total_done), (0, 0));
    }
}
