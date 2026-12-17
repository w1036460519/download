//! BT 的会话采集和状态合并。解析和恢复由 Rust 调度器推进。
use super::{Manager, SnapshotKind, Status, Task, TaskKey, TaskResult, failed, task_key};
use crate::{
    task::{Protocol, cover},
    torrent::{BtEvent, EventKind},
};
use std::{
    sync::{Arc, Mutex},
    time::Duration,
};

/// 相对上次文件采集，进度向任一方向变化严格超过 0.1 个百分点才重读位图。
fn needs_segments(sampled: u64, done: u64, wanted: u64) -> bool {
    done.abs_diff(sampled) > wanted / 1000
}

impl Manager {
    /// 一个 session 只有一个消费者，错过周期时跳过积压的 tick。
    pub(crate) fn start_bt_polling(
        manager: &Arc<Mutex<Self>>,
        runtime: &tokio::runtime::Handle,
    ) -> tokio::task::JoinHandle<()> {
        let manager = Arc::downgrade(manager);
        runtime.spawn(async move {
            let mut interval = tokio::time::interval(Duration::from_millis(500));
            interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            loop {
                interval.tick().await;
                let Some(manager) = manager.upgrade() else {
                    break;
                };
                let healthy = tokio::task::block_in_place(|| {
                    let Ok(mut manager) = manager.lock() else {
                        return false;
                    };
                    crate::logging::with_logging(|| {
                        if let Err(reason) = manager.poll_bt() {
                            tracing::warn!(%reason,"BT 事件采集失败");
                        }
                    });
                    true
                });
                if !healthy {
                    break;
                }
            }
        })
    }

    pub(super) fn poll_bt(&mut self) -> TaskResult<()> {
        // 禁用流量后句柄已移除，停止向 libtorrent 请求周期状态。
        if !self.config.network_allowed() {
            return Ok(());
        }
        let batch = self.torrent.poll()?;
        self.apply_bt_events(batch.items());
        Ok(())
    }

    pub(super) fn apply_bt_events(&mut self, events: &[BtEvent]) {
        // 直接遍历返回的集合。同批次写盘错误优先，其余事件保持原顺序。
        let errors = events.iter().filter(|e| e.kind == EventKind::Error);
        let updates = events.iter().filter(|e| e.kind != EventKind::Error);
        for event in errors.chain(updates) {
            let key = TaskKey::new(&self.config.client_id, Protocol::Torrent, &event.infohash());
            // 已完成任务可能仍在做种，分享达标后由 libtorrent 桥接层回收。
            let Some(task) = self.tasks.get(&key) else {
                continue;
            };
            // 已停止或删除中的任务不再接收旧事件，尤其不能因空文件列表重新解析元数据。
            if !matches!(task.status, Status::Resolving | Status::Downloading) {
                continue;
            }
            let result = match event.kind {
                EventKind::Error => Err(super::failed(event.message())),
                EventKind::Progress | EventKind::Completed => self.apply_bt_progress(&key, event),
            };
            if let Err(reason) = result {
                self.fail_run(&key, reason);
            }
        }
    }

    /// 只有获得并发名额后才进入解析中。恢复时优先使用已验证的归档。
    pub(super) fn start_torrent(&mut self, key: &TaskKey, mut task: Task) -> TaskResult<()> {
        if task.directory.as_os_str().is_empty() {
            return Err(failed("BT 下载目录不可用"));
        }
        if task.magnet_url.is_some()
            && let Some(documents) = self.config.documents_dir()
        {
            crate::torrent::TorrentEngine::restore_metadata(&mut task, documents);
        }
        task.transition(Status::Resolving);
        self.commit_run(task)?;
        self.advance_torrent(key)
    }

    /// 解析中的任务已占用并发名额，优先检查元数据和保存路径，不依赖原生就绪通知。
    pub(super) fn advance_active_torrents(&mut self) {
        let resolving: Vec<_> = self
            .tasks
            .values()
            .filter(|task| {
                task.client_id == self.config.client_id
                    && task.protocol == Protocol::Torrent
                    && task.status == Status::Resolving
            })
            .map(task_key)
            .collect();
        for key in resolving {
            if let Err(reason) = self.advance_torrent(&key) {
                self.fail_run(&key, reason);
            }
        }
    }

    /// 同一任务的进度与文件区间在同一事务中提交，再发布最新快照。
    pub(crate) fn flush_bt_changes(&mut self) {
        for (key, indices) in std::mem::take(&mut self.bt_changes) {
            let Some(task) = self.tasks.get(&key) else {
                continue;
            };
            // 首次同步文件时完整保存，下载中的例行采样仅写变化的区间。
            let result = if task.status == Status::Downloading {
                self.store.save_bt_progress(task, &indices)
            } else {
                self.store.save(task)
            };
            if let Err(error) = result {
                tracing::error!(%error,"保存 BT 变更失败，任务 {}",key.task_id);
                self.bt_changes.insert(key, indices);
                continue;
            }
            self.emit_task_change(task, SnapshotKind::List);
        }
    }

    /// 暂停后不保留原生句柄，下一次调度会重新校验文件。
    pub(super) fn pause_torrent(&mut self, task: Task) -> TaskResult<()> {
        self.torrent.pause(&task)?;
        let key = task_key(&task);
        self.finish_transfer(task, Some(Status::Paused))
            .inspect_err(|reason| {
                self.fail_run(&key, reason.to_string());
            })
    }

    /// 解析中的任务已占用名额。每轮调度尝试推进一次，等待元数据或切换目录时立即返回。
    pub(super) fn advance_torrent(&mut self, key: &TaskKey) -> TaskResult<()> {
        // 等待元数据和切换目录时只借用任务，避免每轮复制全部文件和区间。
        let task = &self.tasks[key];
        if !self.torrent.load(task, &self.config)? || task.files.is_empty() {
            return Ok(());
        }
        if task.wrapper_path.pending() {
            let mut planned = task.clone();
            self.prepare_torrent_path(&mut planned)?;
            self.commit_run(planned)?;
        }
        let task = &self.tasks[key];
        if self.torrent.resume(task)? {
            self.set_status(task.clone(), Status::Downloading)?;
        }
        Ok(())
    }

    /// 完成事件返回时句柄可能已被回收，直接按 Rust 已选文件的大小收尾。
    fn apply_bt_progress(&mut self, key: &TaskKey, event: &BtEvent) -> TaskResult<()> {
        let task = self.tasks.get_mut(key).expect("已匹配 BT 任务");
        if event.kind == EventKind::Progress && task.files.is_empty() {
            self.torrent.load_files(task, &self.config)?;
            if !task.wrapper_path.pending() {
                // 已确认的目录不会再次分配，补回文件后直接完整保存。
                let restored = task.clone();
                return self.commit_run(restored);
            }
            // 正常由下一轮路径分配一起保存，提前退出时也能刷入数据库。
            task.touch();
            self.bt_changes.entry(key.clone()).or_default();
            return Ok(());
        }
        if task.status != Status::Downloading {
            return Ok(());
        }
        if event.kind == EventKind::Completed {
            let mut finished = task.clone();
            finished.total_done = task.total_size.unwrap_or(event.done);
            finished.transition(Status::Completed);
            for file in finished.files.iter_mut().filter(|file| file.selected) {
                file.segments = file
                    .size
                    .map(|size| cover(size, std::iter::once(0..size).collect()));
            }
            return self.finish_transfer(finished, None);
        }

        // 原生 wanted 按 piece 计算，选择部分文件时可能大于所选文件的总大小。
        // 重启后从持久化的文件区间恢复基准，任务总进度可能比区间更靠前。
        let mut sampled = task.bt_piece_bytes.unwrap_or_else(|| task.selected_bytes());
        let previous_done = task.total_done;
        let indices = if needs_segments(sampled, event.done, event.wanted) {
            let Some(indices) = self.torrent.update_segments(task)? else {
                return Ok(());
            };
            task.refresh_selected_progress();
            sampled = event.done;
            indices
        } else {
            // 原生与选中文件的大小一致时，总进度仍按事件更新。
            if Some(event.wanted) == task.total_size {
                task.total_done = event.done;
            }
            Vec::new()
        };
        task.bt_piece_bytes = Some(sampled);
        let down = f64::from(event.down);
        let up = f64::from(event.up);

        if previous_done == task.total_done
            && indices.is_empty()
            && task.rate == down
            && task.upload_rate == Some(up)
        {
            return Ok(());
        }
        task.rate = down;
        task.upload_rate = Some(up);
        task.max_rate = task.max_rate.max(down);
        task.max_upload_rate = Some(task.max_upload_rate.unwrap_or_default().max(up));
        task.touch();
        task.sample_history(true);
        self.bt_changes
            .entry(key.clone())
            .or_default()
            .extend(indices);
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::needs_segments;

    #[test]
    fn file_sampling_requires_more_than_one_thousandth_in_either_direction() {
        let sampled = 10_000;
        for done in [9000, 9999, 10000, 10001, 10500, 11000] {
            assert!(!needs_segments(sampled, done, 1_000_000));
        }
        for done in [8999, 11001] {
            assert!(needs_segments(sampled, done, 1_000_000));
        }
        assert!(!needs_segments(sampled, 11000, 1_000_001));
        assert!(needs_segments(sampled, 11001, 1_000_001));
        assert!(needs_segments(0, 1, 500));
        assert!(!needs_segments(0, 0, 0));
    }
}
