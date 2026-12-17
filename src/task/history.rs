//! 速度历史只保留 50 个进度归档点和 50 个实时点。
use super::{Status, Task};

impl Task {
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
}

#[cfg(test)]
use super::{Protocol, TaskParams};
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
    task.total_done = 100;
    task.transition(Status::Completed);
    assert!(task.upload_rate.is_none());
    assert_eq!(task.upload_rate_history[49], 10.0);
    task.status = Status::Downloading;
    task.total_size = Some(200);
    task.upload_rate = Some(10.0);
    task.rate = 60.0;
    task.sample_history(true);
    assert_eq!(&task.download_rate_history[24..26], &[120.0, -1.0]);
    assert_eq!(&task.download_rate_history[98..], &[120.0, 60.0]);
    assert_eq!(task.upload_rate_history[25], -1.0);
}
