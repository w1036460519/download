//! HTTP 作业生命周期、路径交接、断点与进度采样。

use std::{
    fs,
    path::{Path, PathBuf},
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    time::{Duration, Instant},
};

use tokio::{runtime::Handle, sync::oneshot, task::JoinHandle};
use tracing::instrument::WithSubscriber;

use super::{
    Manager, SnapshotKind, Task, TaskKey, TaskResult, failed, paths::reserve_file,
    scheduler::SCHEDULE_INTERVAL, task_key, valid_relative,
};
use crate::{
    http::{CancellationToken, Download, DownloadError, Metadata, Outcome},
    task::{Status, StopAction, TaskFile, TaskParams, cover},
};

/// 占用一个并发名额的一次运行，从探测或下载开始。
pub(crate) struct Run {
    /// 通知引擎停止，等待后台作业结束后再处理文件。
    cancel: CancellationToken,
    /// 网络策略或文件选择变更时，停止后重新排队。
    requeue: bool,
    job: JoinHandle<FinishedRun>,
    /// 首次 HTTP 下载只交接元数据和路径，响应流始终由同一作业持有。
    http_path: Option<oneshot::Receiver<HttpPathRequest>>,

    /// 同一作业只有一个待提交快照，避免慢盘下积压。
    checkpoints: tokio::sync::mpsc::Receiver<crate::http::CheckpointUpdate>,
    written: Arc<AtomicU64>,
    progress_at: Instant,
    /// 上一次测速的时间与累计写入量，独立于进度刷新。
    rate_at: Instant,
    rate_bytes: u64,
}

/// 对齐 libtorrent stat_channel::second_tick，按实际间隔换算 B/s，分别取整。
fn http_rate(previous: f64, bytes: u64, elapsed: Duration) -> f64 {
    let sample = u128::from(bytes) * 1000 / elapsed.as_millis().max(1);
    (previous.max(0.0) * 4.0 / 5.0).floor() + (sample / 5) as f64
}

struct HttpPathRequest {
    metadata: Metadata,
    reply: oneshot::Sender<TaskResult<PathBuf>>,
}

/// 一次后台作业的结果，交给管理器统一落库。
pub(crate) enum FinishedRun {
    Http(Result<Outcome, DownloadError>),
    Failed(String),
}

impl Run {
    pub(super) fn requeue(&mut self) {
        self.requeue = true;
        self.cancel();
    }

    fn cancel(&self) {
        self.cancel.cancel();
    }

    pub(crate) async fn finish(self) -> FinishedRun {
        self.job
            .await
            .unwrap_or_else(|error| FinishedRun::Failed(error.to_string()))
    }
}

/// 探测期间持有请求名额，等待路径时允许暂停、删除或关闭服务。
async fn first_download(
    engine: crate::http::HttpEngine,
    url: reqwest::Url,
    token: CancellationToken,
    send: oneshot::Sender<HttpPathRequest>,
) -> FinishedRun {
    let prepared = match engine.prepare(url.clone(), &token).await {
        Ok(prepared) => prepared,
        Err(error) => return FinishedRun::Http(Err(error)),
    };
    let (reply, path) = oneshot::channel();
    let request = HttpPathRequest {
        metadata: prepared.metadata.clone(),
        reply,
    };
    if send.send(request).is_err() {
        return FinishedRun::Failed("HTTP 路径请求已关闭".into());
    }
    let result = tokio::select! {
        biased;
        _ = token.cancelled() => return FinishedRun::Http(Ok(Outcome::Paused {checkpoint: None})),
        result = path => result,
    };
    let path = match result {
        Ok(Ok(path)) => path,
        Ok(Err(error)) => return FinishedRun::Failed(error.to_string()),
        Err(_) => return FinishedRun::Failed("HTTP 路径确认已关闭".into()),
    };
    let request = Download {
        url,
        path,
        checkpoint: None,
    };
    FinishedRun::Http(engine.transfer(request, token, prepared).await)
}

impl Manager {
    pub(super) fn finish_http_runs(&mut self, runtime: &Handle) {
        // 先收集已经结束的任务键，再移出运行记录并处理结果。
        let finished: Vec<_> = self
            .running
            .iter()
            .filter(|(_, run)| run.job.is_finished())
            .map(|(key, _)| key.clone())
            .collect();
        for key in finished {
            let run = self.running.remove(&key).expect("运行记录存在");
            // 小文件可能在首次定时采样前写完，使用本次实际新增字节和运行时长。
            if !run.requeue
                && let Some(task) = self.tasks.get_mut(&key)
                && task.status == Status::Downloading
                && task.download_rate_history.is_empty()
            {
                let bytes = run.written.load(Ordering::Relaxed);
                if bytes > run.rate_bytes {
                    task.rate = http_rate(task.rate, bytes - run.rate_bytes, run.rate_at.elapsed());
                    task.max_rate = task.max_rate.max(task.rate);
                    task.total_done = bytes;
                    task.sample_history(true);
                }
            }
            let requeue = run.requeue;
            let finished = runtime.block_on(run.finish());
            if let Err(error) = self.apply_run(&key, finished, requeue.then_some(Status::Queued)) {
                self.fail_run(&key, error);
            }
        }
    }

    /// 已有路径的任务重新校验资源，首次下载等管理器确认保存位置。
    pub(super) fn start_http(&mut self, runtime: &Handle, task: Task) -> TaskResult<()> {
        let key = task_key(&task);
        let url = reqwest::Url::parse(&task.task_id).map_err(failed)?;
        let previous = task.total_done;
        let written = Arc::new(AtomicU64::new(previous));
        let (sender, checkpoints) = tokio::sync::mpsc::channel(1);
        let engine = self.engine.tracking(
            written.clone(),
            task.http_parts.clone(),
            self.config.max_retries,
            sender,
        );
        let cancel = CancellationToken::new();
        let token = cancel.clone();
        let (job, http_path) = if let Some(file) = task.files.first() {
            let path = task
                .file_path(file)
                .ok_or_else(|| failed("HTTP 任务路径无效"))?;
            let request = Download {
                url,
                path,
                checkpoint: task.http_checkpoint(),
            };
            self.set_status(task, Status::Downloading)?;
            let job = runtime.spawn(
                async move {
                    // 探测失败时文件还未打开，不应丢弃之前同步过的断点。
                    match engine.prepare(request.url.clone(), &token).await {
                        Ok(prepared) => {
                            FinishedRun::Http(engine.transfer(request, token, prepared).await)
                        }
                        Err(DownloadError::Cancelled) => FinishedRun::Http(Ok(Outcome::Paused {
                            checkpoint: request.checkpoint,
                        })),
                        Err(error) => FinishedRun::Failed(error.diagnostic()),
                    }
                }
                .with_subscriber(crate::logging::dispatch()),
            );
            (job, None)
        } else {
            self.set_status(task, Status::Resolving)?;
            let (send, receive) = oneshot::channel();
            let job = runtime.spawn(
                first_download(engine, url, token, send)
                    .with_subscriber(crate::logging::dispatch()),
            );
            (job, Some(receive))
        };
        let started = Instant::now();
        self.running.insert(
            key,
            Run {
                cancel,
                requeue: false,
                job,
                http_path,
                checkpoints,

                written,
                progress_at: started,
                rate_at: started,
                rate_bytes: previous,
            },
        );
        Ok(())
    }

    /// 周期断点按已同步的字节入库，内存进度仍使用实时采样。清除操作需要回执。
    pub(super) fn flush_http_checkpoints(&mut self) {
        use crate::http::CheckpointUpdate;
        for (key, run) in &mut self.running {
            let Ok(update) = run.checkpoints.try_recv() else {
                continue;
            };
            let Some(task) = self.tasks.get_mut(key) else {
                continue;
            };
            let (checkpoint, reply) = match update {
                CheckpointUpdate::Save(cp) => (Some(cp), None),
                CheckpointUpdate::Clear(reply) => (None, Some(reply)),
            };
            // 只有 HTTP 的单个文件及其恢复信息参与本次写入。提交失败保留上一版断点。
            let mut saved = task.clone();
            saved.update_http_segments(checkpoint.as_ref());
            saved.total_done = saved.http_total_done();
            let result = self.store.save(&saved);
            match &result {
                Ok(()) => {
                    task.extents = saved.extents;
                    task.files = saved.files;
                    task.total_size = saved.total_size;
                    task.supports_range = saved.supports_range;
                }
                Err(error) => tracing::error!(%error,"保存 HTTP 断点失败，任务 {}",key.task_id),
            }
            if let Some(reply) = reply {
                let _ = reply.send(result.map_err(|e| e.to_string()));
            }
        }
    }

    pub(super) fn confirm_http_paths(&mut self) {
        let requests: Vec<_> = self
            .running
            .iter_mut()
            .filter_map(|(key, run)| {
                if run.cancel.is_cancelled() {
                    return None;
                }
                let request = run.http_path.as_mut()?.try_recv().ok()?;
                run.http_path = None;
                // 首次下载从确认保存路径开始计时，排除元数据探测等待。
                run.rate_at = Instant::now();
                run.progress_at = run.rate_at;
                Some((key.clone(), request))
            })
            .collect();
        for (key, request) in requests {
            let task = self.tasks[&key].clone();
            let result = self.prepare_transfer(task, request.metadata);
            if let Err(reason) = &result {
                tracing::error!(operation="http_reserve", %reason, "确认下载路径失败，任务 {}",key.task_id);
            }
            if request.reply.send(result).is_err() {
                tracing::warn!(
                    operation = "http_reserve",
                    "路径确认时下载作业已退出，任务 {}",
                    key.task_id
                );
            }
        }
    }

    /// 创建占位文件并持久化路径，成功后才允许写入正文。
    fn prepare_transfer(&mut self, mut task: Task, metadata: Metadata) -> TaskResult<PathBuf> {
        let name = Path::new(&metadata.file_name);
        if task.directory.as_os_str().is_empty()
            || !valid_relative(name)
            || name.components().count() != 1
        {
            return Err(failed("下载目录或文件名称无效"));
        }
        self.check_download_root(&task.directory)?;
        let path = reserve_file(&task.directory, name, |path| {
            self.download_path_reserved(path)
        })
        .map_err(failed)?;
        let relative_path = PathBuf::from(path.file_name().expect("已预留文件名"));
        task.name = relative_path.to_string_lossy().into_owned();
        tracing::info!(file_name = %task.name, size = ?metadata.size, supports_range = metadata.supports_range, "探测完成，已预留目标文件，任务 {}", task.task_id);
        task.total_size = metadata.size;
        task.supports_range = metadata.supports_range;
        task.files = vec![TaskFile {
            index: 0,
            relative_path,
            size: metadata.size,
            selected: true,
            segments: metadata.size.map(|size| cover(size, Vec::new())),
        }];
        task.transition(Status::Downloading);
        if let Err(error) = self.commit_run(task) {
            if let Err(cleanup) = fs::remove_file(&path) {
                tracing::warn!(%cleanup, path = %path.display(), "清理 HTTP 占位文件失败");
            }
            return Err(error);
        }
        Ok(path)
    }

    pub(super) fn sample_running(&mut self) {
        for (key, run) in &mut self.running {
            if run.requeue || run.http_path.is_some() {
                continue;
            }
            let at = Instant::now();
            if at.duration_since(run.progress_at) < SCHEDULE_INTERVAL {
                continue;
            }
            let Some(task) = self.tasks.get_mut(key) else {
                continue;
            };
            let bytes = run.written.load(Ordering::Relaxed);
            run.progress_at = at;
            let elapsed = at.duration_since(run.rate_at);
            let reset = bytes < task.total_done;
            let rate = if reset || elapsed >= Duration::from_secs(1) {
                let delta = bytes.saturating_sub(run.rate_bytes);
                run.rate_at = at;
                run.rate_bytes = bytes;
                if reset {
                    // 续传回退到从头下载时，清空旧速率。
                    0.0
                } else {
                    http_rate(task.rate, delta, elapsed)
                }
            } else {
                task.rate
            };
            if task.total_done == bytes && task.rate == rate {
                continue;
            }
            task.rate = rate;
            task.max_rate = task.max_rate.max(rate);
            task.total_done = bytes;
            task.touch();
            // 首个测速周期之前只更新进度，避免给短任务记录虚假的零速。
            if task.status == Status::Downloading
                && (rate > 0.0 || !task.download_rate_history.is_empty())
            {
                task.sample_history(true);
            }
            if let Some(sink) = &self.task_events {
                sink(task.snapshot(SnapshotKind::List, &self.config));
            }
        }
    }

    /// 暂停或删除时取出运行记录并发出取消，由调用方在管理器锁外等待。
    pub(crate) fn take_run(
        &mut self,
        params: &TaskParams,
        action: StopAction,
    ) -> TaskResult<Option<(TaskKey, Run)>> {
        let key = self.operation_key(params)?;
        Ok(self.running.remove(&key).map(|run| {
            // 仅等待 HTTP 退出时需要对其他调用标记删除中，不写入数据库。
            if action == StopAction::Delete
                && let Some(task) = self.tasks.get_mut(&key)
            {
                task.transition(Status::Deleting);
            }
            run.cancel();
            self.stopping.insert(key.clone());
            (key, run)
        }))
    }

    /// 退出服务时取消所有作业，等待它们返回后再保存各自的断点。
    pub(crate) fn drain_runs(&mut self) -> Vec<(TaskKey, Run)> {
        self.running
            .drain()
            .inspect(|(_, run)| run.cancel())
            .collect()
    }

    /// 合并后台结果和管理器采样的历史数据，再提交最终状态。
    pub(crate) fn apply_run(
        &mut self,
        key: &TaskKey,
        finished: FinishedRun,
        stop: Option<Status>,
    ) -> TaskResult<()> {
        self.stopping.remove(key);
        // 删除只等待写盘退出，不能再发布暂停、完成或错误。
        let Some(current) = self
            .tasks
            .get(key)
            .filter(|task| task.status != Status::Deleting)
            .cloned()
        else {
            return Ok(());
        };
        match finished {
            FinishedRun::Http(result) => {
                let mut task = current;
                match result {
                    Ok(Outcome::Completed { bytes }) => {
                        task.total_done = bytes;
                        // 原先大小未知时，不根据最后一帧的速率反推全部历史。
                        task.transition(Status::Completed);
                        task.total_size = Some(bytes);
                        task.update_http_segments(None);
                    }
                    Ok(Outcome::Paused { checkpoint }) => {
                        task.transition(Status::Paused);
                        task.update_http_segments(checkpoint.as_ref());
                    }
                    Err(error) => {
                        // 只采用本轮引擎明确返回的、已同步的区间。
                        task.mark_failed(error.diagnostic());
                        tracing::warn!(%error, "HTTP 下载失败，任务 {}", task.task_id);
                        task.update_http_segments(error.checkpoint());
                    }
                }
                if task.total_size.is_some_and(crate::http::parts::multiple) {
                    task.supports_range = !task.http_parts.snapshot().is_empty();
                }
                task.total_done = task.http_total_done();
                task.restore_parts();
                self.finish_transfer(task, stop)
            }
            FinishedRun::Failed(message) => {
                if let Some(status) = stop {
                    tracing::warn!(%message, "作业停止时发生异常，任务 {}", key.task_id);
                    self.set_status(current, status)
                } else {
                    Err(failed(message))
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{
        io::{Read, Write},
        net::TcpListener,
        time::Duration,
    };

    #[tokio::test]
    async fn cancel_while_waiting_for_http_path_releases_request() {
        let server = TcpListener::bind("127.0.0.1:0").unwrap();
        let url = format!("http://{}/fixture", server.local_addr().unwrap())
            .parse()
            .unwrap();
        let serving = std::thread::spawn(move || {
            let (mut socket, _) = server.accept().unwrap();
            let mut request = [0; 2048];
            assert!(socket.read(&mut request).unwrap() > 0);
            socket
                .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 3\r\n\r\nabc")
                .unwrap();
        });
        let engine = crate::http::HttpEngine::new(1).unwrap();
        let cancel = CancellationToken::new();
        let (send, receive) = oneshot::channel();
        let job = tokio::spawn(first_download(engine, url, cancel.clone(), send));
        let request = tokio::time::timeout(Duration::from_secs(3), receive)
            .await
            .unwrap()
            .unwrap();
        cancel.cancel();
        let result = tokio::time::timeout(Duration::from_secs(2), job)
            .await
            .unwrap()
            .unwrap();
        assert!(matches!(
            result,
            FinishedRun::Http(Ok(Outcome::Paused { checkpoint: None }))
        ));
        assert!(request.reply.is_closed());
        serving.join().unwrap();
    }

    #[test]
    fn http_rate_matches_libtorrent_ticks() {
        let second = Duration::from_secs(1);
        assert_eq!(http_rate(0.0, 1000, second), 200.0);
        assert_eq!(http_rate(1000.0, 0, second), 800.0);
        assert_eq!(http_rate(800.0, 2000, second), 1040.0);
        assert_eq!(http_rate(1000.0, 1500, Duration::from_millis(1500)), 1000.0);
        assert_eq!(http_rate(1.0, 4, second), 0.0);
        assert_eq!(http_rate(-1.0, 250, Duration::from_millis(500)), 100.0);
    }
}
