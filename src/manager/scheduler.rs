//! 调度器

use std::{
    fs::{self, OpenOptions},
    io::ErrorKind,
    path::{Path, PathBuf},
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    time::{Duration, Instant},
};

use tokio::{runtime::Handle, sync::oneshot, task::JoinHandle};
use tracing::instrument::WithSubscriber;

use super::{Manager, Task, TaskKey, TaskResult, failed, now, task_key, valid_relative};
use crate::{
    http::{CancellationToken, Download, DownloadError, Metadata, Outcome},
    manager::task::Status,
    task::{Protocol, TaskFile, cover},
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

    written: Arc<AtomicU64>,
    previous: u64,
    sampled_at: Instant,
    history_at: Option<Instant>,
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
        Ok(Err((_, error))) => return FinishedRun::Failed(error),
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
    /// 任务调度
    pub(crate) fn schedule(&mut self, runtime: &Handle) {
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
                let elapsed = run.sampled_at.elapsed().as_secs_f64();
                if bytes > run.previous && elapsed > 0.0 {
                    task.rate = (bytes - run.previous) as f64 / elapsed;
                    task.max_rate = task.max_rate.max(task.rate);
                    task.total_done = bytes;
                    task.sample_history(true);
                }
            }
            let requeue = run.requeue;
            let finished = runtime.block_on(run.finish());
            if let Err((_, error)) =
                self.apply_run(&key, finished, requeue.then_some(Status::Queued))
            {
                self.fail_run(&key, error);
            }
        }
        // 受限时只收尾已取消的 HTTP 作业，不再采样、上报进度或启动新任务。
        if !self.config.network_allowed() {
            return;
        }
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
            (a, &left.2, &left.0, left.1 as u8).cmp(&(b, &right.2, &right.0, right.1 as u8))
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
                Err((_, error)) => self.fail_run(&key, error),
            }
        }
    }

    /// 已有路径的任务重新校验资源，首次下载等管理器确认保存位置。
    fn start_http(&mut self, runtime: &Handle, task: Task) -> TaskResult<()> {
        let key = task_key(&task);
        let url = reqwest::Url::parse(&task.task_id).map_err(failed)?;
        let previous = task.total_done;
        let written = Arc::new(AtomicU64::new(previous));
        let engine = self.engine.tracking(
            written.clone(),
            task.http_parts.clone(),
            self.config.max_retries,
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
        self.running.insert(
            key,
            Run {
                cancel,
                requeue: false,
                job,
                http_path,

                written,
                previous,
                sampled_at: Instant::now(),
                history_at: None,
            },
        );
        Ok(())
    }

    /// 只有获得并发名额后才进入解析中。恢复时优先使用已验证的归档。
    fn start_torrent(&mut self, key: &TaskKey, mut task: Task) -> TaskResult<()> {
        if task.directory.as_os_str().is_empty() {
            return Err(failed("BT 下载目录不可用"));
        }
        if task.magnet_url.is_some()
            && let Some(documents) = self.config.documents_dir()
        {
            crate::torrent::TorrentEngine::restore_metadata(&mut task, documents);
        }
        task.status = Status::Resolving;
        task.message.clear();
        task.rate = 0.0;
        task.upload_rate = None;
        self.commit_run(task)?;
        self.advance_torrent(key)
    }

    /// 解析中的任务已占用并发名额，优先检查元数据和保存路径，不依赖原生就绪通知。
    fn advance_active_torrents(&mut self) {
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
            if let Err((_, reason)) = self.advance_torrent(&key) {
                self.fail_run(&key, reason);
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
            if let Err((_, reason)) =
                self.finish_transfer(self.tasks[&key].clone(), Some(Status::Queued))
            {
                self.fail_run(&key, reason);
            }
        }
        Ok(())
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
                tracing::error!(%error,"保存 BT 变更失败，任务 {}",key.2);
                self.bt_changes.insert(key, indices);
                continue;
            }
            self.emit_task_change(task, false);
        }
    }

    /// 暂停后不保留原生句柄，下一次调度会重新校验文件。
    pub(super) fn pause_torrent(&mut self, task: Task) -> TaskResult<()> {
        self.torrent.pause(&task)?;
        let key = task_key(&task);
        self.finish_transfer(task, Some(Status::Paused))
            .inspect_err(|(_, reason)| {
                self.fail_run(&key, reason.clone());
            })
    }

    /// 首次确认下载路径。之后重新调度继续使用已持久化的目录。
    pub(super) fn prepare_torrent_path(&self, task: &mut Task) -> TaskResult<()> {
        if task.directory.as_os_str().is_empty() {
            return Err(failed("下载目录不可用"));
        }
        self.check_download_root(&task.directory)?;
        let mut roots = Vec::new();
        for file in &task.files {
            if !valid_relative(&file.relative_path) {
                return Err(failed("种子文件路径无效"));
            }
            let root = file.relative_path.components().next().expect("已验证路径");
            roots.push(root.as_os_str());
        }
        if roots.is_empty() {
            return Err(failed("种子没有可下载文件"));
        }
        roots.sort_unstable();
        roots.dedup();

        let mut conflict = false;
        for root in roots {
            let path = task.directory.join(root);
            if path_entry_exists(&path).map_err(failed)? || self.download_path_reserved(&path) {
                tracing::info!(path = %path.display(), "BT 目标路径冲突，任务 {}", task.task_id);
                conflict = true;
                break;
            }
        }
        if conflict {
            let name = Path::new(&task.name);
            let base = if valid_relative(name) && name.components().count() == 1 {
                if task.files.len() == 1 && task.files[0].relative_path.components().count() == 1 {
                    name.file_stem()
                        .unwrap_or(name.as_os_str())
                        .to_string_lossy()
                } else {
                    name.as_os_str().to_string_lossy()
                }
            } else {
                task.task_id.as_str().into()
            };
            for index in 1_u64.. {
                let wrapper = PathBuf::from(format!("{base} ({index})"));
                let path = task.directory.join(&wrapper);
                if path_entry_exists(&path).map_err(failed)? || self.download_path_reserved(&path) {
                    continue;
                }
                task.directory = path;
                task.wrapper_path = Some(wrapper);
                break;
            }
        } else {
            task.wrapper_path = Some(PathBuf::new());
        }
        tracing::info!(path = %task.directory.display(), "BT 下载路径已分配，任务 {}", task.task_id);
        Ok(())
    }

    /// 父目录已被占用时，给子文件追加编号也无法解决冲突。
    fn check_download_root(&self, directory: &Path) -> TaskResult<()> {
        if self.tasks.values().any(|other| {
            other.client_id == self.config.client_id
                && !other.directory.as_os_str().is_empty()
                && other
                    .wrapper_path
                    .as_ref()
                    .is_some_and(|p| !p.as_os_str().is_empty())
                && directory.starts_with(&other.directory)
        }) {
            return Err(super::input("所选目录位于其他未完成任务的包装目录内"));
        }
        Ok(())
    }

    /// 数据库已确认但尚未写盘的文件或包装目录也占用候选路径。
    fn download_path_reserved(&self, path: &Path) -> bool {
        let overlaps = |saved: &Path| saved.starts_with(path) || path.starts_with(saved);
        self.tasks.values().any(|other| {
            if other.client_id != self.config.client_id
                || other.directory.as_os_str().is_empty()
                || (other.protocol == Protocol::Torrent && other.wrapper_path.is_none())
            {
                return false;
            }
            other.wrapper_path.as_ref().is_some_and(|wrapper| {
                !wrapper.as_os_str().is_empty() && overlaps(&other.directory)
            }) || other
                .files
                .iter()
                .any(|file| other.file_path(file).is_some_and(|saved| overlaps(&saved)))
        })
    }

    fn confirm_http_paths(&mut self) {
        let requests: Vec<_> = self
            .running
            .iter_mut()
            .filter_map(|(key, run)| {
                if run.cancel.is_cancelled() {
                    return None;
                }
                let request = run.http_path.as_mut()?.try_recv().ok()?;
                run.http_path = None;
                Some((key.clone(), request))
            })
            .collect();
        for (key, request) in requests {
            let task = self.tasks[&key].clone();
            let result = self.prepare_transfer(task, request.metadata);
            if let Err((_, reason)) = &result {
                tracing::error!(operation="http_reserve", %reason, "确认下载路径失败，任务 {}",key.2);
            }
            if request.reply.send(result).is_err() {
                tracing::warn!(
                    operation = "http_reserve",
                    "路径确认时下载作业已退出，任务 {}",
                    key.2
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
        task.status = Status::Downloading;
        task.rate = 0.0;
        if let Err(error) = self.commit_run(task) {
            if let Err(cleanup) = fs::remove_file(&path) {
                tracing::warn!(%cleanup, path = %path.display(), "清理 HTTP 占位文件失败");
            }
            return Err(error);
        }
        Ok(path)
    }

    fn sample_running(&mut self) {
        for (key, run) in &mut self.running {
            if run.requeue || run.http_path.is_some() {
                continue;
            }
            let Run {
                written,
                previous,
                sampled_at,
                ..
            } = run;
            let elapsed = sampled_at.elapsed().as_secs_f64();
            if elapsed < 0.25 {
                continue;
            }
            let Some(task) = self.tasks.get_mut(key) else {
                continue;
            };
            let bytes = written.load(Ordering::Relaxed);
            let rate = bytes.saturating_sub(*previous) as f64 / elapsed;
            *previous = bytes;
            *sampled_at = Instant::now();
            if task.total_done == bytes && task.rate == rate {
                continue;
            }
            task.rate = rate;
            task.max_rate = task.max_rate.max(rate);
            task.total_done = bytes;
            task.modified_at = now().max(task.modified_at.saturating_add(1));
            if task.status == Status::Downloading {
                let realtime = run
                    .history_at
                    .is_none_or(|at| at.elapsed() >= Duration::from_millis(500));
                task.sample_history(realtime);
                if realtime && !task.download_rate_history.is_empty() {
                    run.history_at = Some(Instant::now());
                }
            }
            if let Some(sink) = &self.task_events {
                sink(task.snapshot(false, false, &self.config));
            }
        }
    }

    /// 暂停或删除时取出运行记录并发出取消，由调用方在管理器锁外等待。
    pub(crate) fn take_run(
        &mut self,
        params: &crate::task::TaskParams,
        delete: bool,
    ) -> TaskResult<Option<(TaskKey, Run)>> {
        let key = self.operation_key(params)?;
        Ok(self.running.remove(&key).map(|run| {
            // 仅等待 HTTP 退出时需要对其他调用标记删除中，不写入数据库。
            if delete && let Some(task) = self.tasks.get_mut(&key) {
                task.status = Status::Deleting;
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
                        task.status = Status::Completed;
                        if task.total_size.is_some() {
                            task.total_done = bytes;
                            task.sample_history(false);
                        }
                        task.total_size = Some(bytes);
                        task.update_http_segments(None);
                    }
                    Ok(Outcome::Paused { checkpoint }) => {
                        task.status = Status::Paused;
                        if let Some(checkpoint) = &checkpoint {
                            task.total_size = Some(checkpoint.size);
                        }
                        task.update_http_segments(checkpoint.as_ref());
                    }
                    Err(error) => {
                        // 失败时文件可能已被重写，不能继续使用旧断点。
                        task.status = Status::Error;
                        task.message = error.diagnostic();
                        tracing::warn!(%error, "HTTP 下载失败，任务 {}", task.task_id);
                        task.update_http_segments(None);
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
                    tracing::warn!(%message, "作业停止时发生异常，任务 {}", key.2);
                    self.set_status(current, status)
                } else {
                    Err(failed(message))
                }
            }
        }
    }

    /// 正文已写完时优先保留完成状态，避免同时收到暂停而丢失结果。
    pub(super) fn finish_transfer(
        &mut self,
        mut task: Task,
        stop: Option<Status>,
    ) -> TaskResult<()> {
        if task.status == Status::Completed {
            task.completed_at = now();
            // HTTP 在填充未知文件大小之前归档。没有进度刻度时保留实时曲线。
            if task.protocol == Protocol::Torrent {
                task.sample_history(false);
            }
        } else if let Some(status) = stop {
            task.status = status;
            task.message.clear();
        }
        task.rate = -1.0;
        task.upload_rate = None;
        self.commit_run(task)
    }

    /// 先持久化再发布，完成的任务从调度内存中移除。
    pub(super) fn commit_run(&mut self, mut task: Task) -> TaskResult<()> {
        task.modified_at = now().max(task.modified_at.saturating_add(1));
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
        self.emit_task_change(&task, false);
        if task.status == Status::Completed {
            self.tasks.remove(&key);
        } else {
            self.tasks.insert(key, task);
        }
        Ok(())
    }

    /// 记录失败并保存错误状态。保存失败时仍更新内存，避免任务一直显示运行中。
    pub(crate) fn fail_run(&mut self, key: &TaskKey, error: String) {
        let Some(mut task) = self.tasks.get(key).cloned() else {
            return;
        };
        if task.protocol == Protocol::Torrent {
            // 丢弃异常句柄，用户主动重试时重新加载，避免重复返回相同的原生错误。
            if let Err((_, reason)) = self.torrent.pause(&task) {
                tracing::error!(%reason,"清理异常 BT 任务失败，任务 {}",task.task_id);
            }
            task.upload_rate = None;
        }
        task.status = Status::Error;
        task.rate = -1.0;
        tracing::warn!(operation = "fail_run", code = 5_u8, error = %error, "任务 {}", key.2);
        task.message = error;
        if let Err((_, error)) = self.commit_run(task.clone()) {
            tracing::error!(operation = "save_download_error", code = 5_u8, error = %error, "任务 {}", key.2);
            self.emit_task_change(&task, false);
            self.tasks.insert(key.clone(), task);
        }
    }
}

fn path_entry_exists(path: &Path) -> std::io::Result<bool> {
    match fs::symlink_metadata(path) {
        Ok(_) => Ok(true),
        Err(error) if error.kind() == ErrorKind::NotFound => Ok(false),
        Err(error) => Err(error),
    }
}

/// 用独占创建预留文件名，重名时追加编号，避免覆盖已有文件。
fn reserve_file(
    directory: &Path,
    name: &Path,
    reserved: impl Fn(&Path) -> bool,
) -> std::io::Result<PathBuf> {
    fs::create_dir_all(directory)?;
    let stem = name.file_stem().unwrap_or_default().to_string_lossy();
    let extension = name
        .extension()
        .map(|extension| format!(".{}", extension.to_string_lossy()))
        .unwrap_or_default();
    for index in 0..u32::MAX {
        let path = if index == 0 {
            directory.join(name)
        } else {
            directory.join(format!("{stem} ({index}){extension}"))
        };
        if reserved(&path) {
            continue;
        }
        match OpenOptions::new().write(true).create_new(true).open(&path) {
            Ok(_) => return Ok(path),
            Err(error) if error.kind() == ErrorKind::AlreadyExists => {}
            Err(error) => return Err(error),
        }
    }
    Err(std::io::Error::new(
        ErrorKind::AlreadyExists,
        "无法分配下载文件名",
    ))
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
}
