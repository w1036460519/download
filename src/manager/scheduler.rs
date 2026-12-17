//! 负责共享名额、网络策略以及任务持久化和推送。
use super::{Manager, Protocol, SnapshotKind, Status, Task, TaskKey, TaskResult, failed, task_key};
use std::time::Duration;
use tokio::runtime::Handle;

/// 调度器可被操作提前唤醒，HTTP 进度仍按此最小间隔采集。
pub(crate) const SCHEDULE_INTERVAL: Duration = Duration::from_millis(500);

impl Manager {
    /// 收尾后再分配名额，HTTP 与 BT 共用同一个并发上限。
    pub(crate) fn schedule(&mut self, runtime: &Handle) {
        self.finish_http_runs(runtime);
        // 受限时只收尾已取消的 HTTP 作业，不再采样、上报进度或启动新任务。
        if !self.config.network_allowed() {
            return;
        }
        self.flush_http_checkpoints();
        self.confirm_http_paths();
        self.advance_active_torrents();
        self.flush_bt_changes();
        self.sample_running();

        // 探测和传输都占用任务名额，零表示不限制任务数。
        let limit = self.config.max_concurrent_downloads;
        let mut available = if limit == 0 {
            usize::MAX
        } else {
            let bt = self
                .tasks
                .values()
                .filter(|task| {
                    task.client_id == self.config.client_id
                        && task.protocol == Protocol::Torrent
                        && matches!(task.status, Status::Resolving | Status::Downloading)
                })
                .count();
            limit.saturating_sub(self.running.len() + self.stopping.len() + bt)
        };
        if available == 0 {
            return;
        }
        // 排队时只复制标识，真正获得名额后再读取文件和断点。
        let mut queued: Vec<_> = self
            .tasks
            .iter()
            // 本机 HTTP 和 BT 引擎共享名额，远程任务不参与调度。
            .filter(|(_, task)| {
                task.client_id == self.config.client_id && task.status == Status::Queued
            })
            .map(|(key, task)| (task.created_at, key.clone()))
            .collect();
        queued.sort_unstable_by(|(a, left), (b, right)| {
            (a, &left.task_id, &left.client_id, left.protocol as u8).cmp(&(
                b,
                &right.task_id,
                &right.client_id,
                right.protocol as u8,
            ))
        });
        for (_, key) in queued {
            let task = self.tasks[&key].clone();
            tracing::info!(operation="schedule_start", protocol=?task.protocol, running=self.running.len(),
                stopping=self.stopping.len(), downloaded=task.total_done, "开始调度，任务 {}", task.task_id);
            let result = match task.protocol {
                Protocol::Http => self.start_http(runtime, task),
                Protocol::Torrent => self.start_torrent(&key, task),
            };
            match result {
                Ok(()) => {
                    available -= 1;
                    if available == 0 {
                        break;
                    }
                }
                Err(error) => self.fail_run(&key, error),
            }
        }
    }

    /// 仅在网络由放行变为禁止时执行一次。用户暂停的任务不重新入队。
    pub(super) fn suspend_transfers(&mut self) -> TaskResult<()> {
        self.torrent.pause_all()?;
        for run in self.running.values_mut() {
            run.requeue();
        }
        let active: Vec<_> = self
            .tasks
            .values()
            .filter(|task| {
                task.client_id == self.config.client_id
                    && task.protocol == Protocol::Torrent
                    && matches!(task.status, Status::Resolving | Status::Downloading)
            })
            .map(task_key)
            .collect();
        tracing::info!(
            http = self.running.len(),
            bt = active.len(),
            "当前为移动网络且禁止使用流量，停止传输和进度上报，活动任务重新排队"
        );
        for key in active {
            if let Err(reason) =
                self.finish_transfer(self.tasks[&key].clone(), Some(Status::Queued))
            {
                self.fail_run(&key, reason);
            }
        }
        Ok(())
    }

    /// 正文已写完时优先保留完成状态，避免同时收到暂停而丢失结果。
    pub(super) fn finish_transfer(
        &mut self,
        mut task: Task,
        stop: Option<Status>,
    ) -> TaskResult<()> {
        if task.status != Status::Completed
            && let Some(status) = stop
        {
            task.transition(status);
        }
        self.commit_run(task)
    }

    /// 先持久化再发布，完成的任务从调度内存中移除。
    pub(super) fn commit_run(&mut self, mut task: Task) -> TaskResult<()> {
        task.touch();
        self.store.save(&task).inspect_err(|error|{
            tracing::error!(operation="save_task",status=?task.status,?error,"任务写入 SQLite 失败，任务 {}",task.task_id);
        }).map_err(failed)?;
        let key = task_key(&task);
        if self
            .tasks
            .get(&key)
            .is_none_or(|old| old.status != task.status)
        {
            tracing::info!(status = ?task.status, total_done = task.total_done, total_size = ?task.total_size, "调度状态已保存，任务 {}", task.task_id);
        }
        self.bt_changes.remove(&key);
        self.emit_task_change(&task, SnapshotKind::List);
        if task.status == Status::Completed {
            self.tasks.remove(&key);
        } else {
            self.tasks.insert(key, task);
        }
        Ok(())
    }

    /// 记录失败并保存错误状态。保存失败时仍更新内存，避免任务一直显示运行中。
    pub(crate) fn fail_run(&mut self, key: &TaskKey, error: impl std::fmt::Display) {
        let error = error.to_string();
        let Some(mut task) = self.tasks.get(key).cloned() else {
            return;
        };
        if task.protocol == Protocol::Torrent {
            // 丢弃异常句柄，用户主动重试时重新加载，避免重复返回相同的原生错误。
            if let Err(reason) = self.torrent.pause(&task) {
                tracing::error!(%reason,"清理异常 BT 任务失败，任务 {}",task.task_id);
            }
        }
        tracing::warn!(operation = "fail_run", code = 5_u8, error = %error, "任务 {}", key.task_id);
        task.mark_failed(error);
        if let Err(error) = self.commit_run(task.clone()) {
            tracing::error!(operation = "save_download_error", code = 5_u8, error = %error, "任务 {}", key.task_id);
            self.emit_task_change(&task, SnapshotKind::List);
            self.tasks.insert(key.clone(), task);
        }
    }
}
