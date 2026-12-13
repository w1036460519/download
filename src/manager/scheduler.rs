//! 调度器

use std::{
    fs::{self, OpenOptions},
    io::ErrorKind,
    path::{Path, PathBuf},
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, Ordering},
    },
    time::{Duration, Instant},
};

use tokio::{runtime::Handle, sync::oneshot, task::JoinHandle};
use tracing::instrument::WithSubscriber;

use super::{Manager, Task, TaskKey, TaskResult, failed, now, task_key, valid_relative};
use crate::{
    http::{CancellationToken, Download, DownloadError, Metadata, Outcome},
    manager::task::{Status, TorrentLocation},
    task::{Protocol, TaskFile, cover},
    torrent::{LiveTorrent, TorrentPathRequest, TorrentPlan, TorrentSource},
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
    torrent_progress: Option<Arc<Mutex<LiveTorrent>>>,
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
    Torrent {
        result: TaskResult<bool>,
        selected: Vec<u32>,
        done: u64,
    },
    Failed(String),
}

impl Run {
    pub(super) fn requeue(&mut self) {
        self.requeue = true;
        self.cancel();
    }

    fn cancel(&self) {
        // 与正文放行共用锁，停止信号和放行有明确顺序。
        let _activation = self
            .torrent_progress
            .as_ref()
            .map(|live| live.lock().unwrap_or_else(|error| error.into_inner()));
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
    /// 仅在当前为移动网络时检查移动网络下载开关。
    fn network_allowed(&self) -> bool {
        self.config.network_type != 2 || self.config.allow_mobile_data
    }

    /// 任务调度
    pub(crate) fn schedule(&mut self, runtime: &Handle) {
        // 处理网络策略
        if !self.network_allowed() {
            for (key, run) in &mut self.running {
                if !run.requeue {
                    tracing::info!(
                        "网络策略限制下载，正在停止任务下载并重新排队，移动网络：{}，允许使用移动网络：{}，任务 {}",
                        if self.config.network_type == 2 {
                            "是"
                        } else {
                            "否"
                        },
                        if self.config.allow_mobile_data {
                            "允许"
                        } else {
                            "不允许"
                        },
                        key.2
                    );
                    run.requeue();
                }
            }
        }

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
            if run.torrent_progress.is_none()
                && !run.requeue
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
        self.confirm_http_paths();
        self.confirm_torrent_paths();
        self.sample_running();

        if !self.network_allowed() {
            return;
        }
        // 探测和传输都占用任务名额，零表示不限制任务数。
        let limit = self.config.max_concurrent_downloads;
        let mut available = if limit == 0 {
            usize::MAX
        } else {
            limit.saturating_sub(self.running.len() + self.stopping.len())
        };
        if available == 0 {
            return;
        }
        // 排队时只复制标识，真正获得名额后再读取文件和断点。
        let mut queued: Vec<_> = self
            .tasks
            .iter()
            .filter(|(_, task)| task.status == Status::Queued)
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
                Protocol::Torrent => self.start_torrent(runtime, task),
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
                torrent_progress: None,
                written,
                previous,
                sampled_at: Instant::now(),
                history_at: None,
            },
        );
        Ok(())
    }

    /// BT 和 HTTP 共享运行记录、并发名额和停止流程。
    fn start_torrent(&mut self, runtime: &Handle, mut task: Task) -> TaskResult<()> {
        if task.directory.as_os_str().is_empty() {
            return Err(failed("下载目录未解析"));
        }
        let key = task_key(&task);
        let download = self.torrent.start_task()?;
        let needs_metadata = task.magnet_url.is_some() || task.wrapper_path.is_none();
        if task.magnet_url.is_some()
            && let Some(documents) = self.config.documents_dir()
        {
            // 磁力任务恢复时重新核对归档，缺失或损坏时回到元数据探测。
            crate::torrent::TorrentEngine::restore_metadata(&mut task, documents);
        }
        let source = if let Some(location) = &task.torrent_path {
            let seed = location
                .resolve(&self.config)
                .ok_or_else(|| failed("无法定位归档种子"))?;
            if task.wrapper_path.is_none() {
                self.prepare_torrent_path(&mut task)?;
            }
            task.status = Status::Downloading;
            TorrentSource::Seed(seed)
        } else {
            let archive = TorrentLocation::new(&task.task_id)
                .resolve(&self.config)
                .ok_or_else(|| failed("无法定位磁力元数据归档目录"))?;
            task.status = Status::Resolving;
            TorrentSource::Magnet { archive }
        };
        task.message.clear();
        task.rate = 0.0;
        let previous = task.total_done;
        let mut plan = TorrentPlan::from(&task);
        if needs_metadata {
            self.commit_run(task)?;
        } else {
            self.set_status(task, Status::Downloading)?;
        }
        let written = Arc::new(AtomicU64::new(previous));
        let progress = Arc::clone(&written);
        let torrent_progress = Arc::new(Mutex::new(LiveTorrent::default()));
        let live = Arc::clone(&torrent_progress);
        let cancel = CancellationToken::new();
        let token = cancel.clone();
        let job = runtime.spawn(
            async move {
                let result = download
                    .run(&mut plan, token, progress.clone(), live, source)
                    .await;
                FinishedRun::Torrent {
                    result,
                    selected: plan.selected,
                    done: progress.load(Ordering::Relaxed),
                }
            }
            .with_subscriber(crate::logging::dispatch()),
        );
        self.running.insert(
            key,
            Run {
                cancel,
                requeue: false,
                http_path: None,
                job,
                torrent_progress: Some(torrent_progress),
                written,
                previous,
                sampled_at: Instant::now(),
                history_at: None,
            },
        );
        Ok(())
    }

    /// 先为文件清单分配落盘路径，再由调用方落库并启动正文下载。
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
            !other.directory.as_os_str().is_empty()
                && other.wrapper_path.as_ref().is_some_and(|p| !p.as_os_str().is_empty())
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
            if other.directory.as_os_str().is_empty()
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

    /// 接收磁力元数据，先持久化文件与路径，再允许原句柄切换存储。
    fn confirm_torrent_paths(&mut self) {
        let requests: Vec<_> = self
            .running
            .iter()
            .filter_map(|(key, run)| {
                if run.cancel.is_cancelled() {
                    return None;
                }
                let live = run.torrent_progress.as_ref()?;
                let mut live = live.lock().unwrap_or_else(|error| error.into_inner());
                live.path_request
                    .take()
                    .map(|request| (key.clone(), request))
            })
            .collect();
        for (
            key,
            TorrentPathRequest {
                name,
                files,
                archived,
                reply,
            },
        ) in requests
        {
            if reply.is_closed() {
                continue;
            }
            let result = (|| {
                let mut task = self
                    .tasks
                    .get(&key)
                    .cloned()
                    .ok_or_else(|| failed("磁力任务不存在"))?;
                // 恢复时保留数据库中的选中文件及其分片。
                if task.files.is_empty() {
                    task.name = name;
                    task.files = files;
                    task.total_size = Some(
                        task.files
                            .iter()
                            .filter(|f| f.selected)
                            .filter_map(|f| f.size)
                            .sum(),
                    );
                }
                if archived {
                    task.torrent_path = Some(TorrentLocation::new(&task.task_id));
                }
                if task.wrapper_path.is_none() {
                    self.prepare_torrent_path(&mut task)?;
                }
                let plan = TorrentPlan::from(&task);
                self.commit_run(task)?;
                Ok(plan)
            })();
            let _ = reply.send(result);
        }
    }

    /// 每个任务至少间隔 250 毫秒采样。实时进度只更新内存并推送给 App。
    fn sample_running(&mut self) {
        for (key, run) in &mut self.running {
            if run.requeue || run.http_path.is_some() {
                continue;
            }
            let Run {
                torrent_progress,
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
            let mut rate = bytes.saturating_sub(*previous) as f64 / elapsed;
            let mut upload = None;
            *previous = bytes;
            *sampled_at = Instant::now();
            let mut state_changed = false;
            if let Some(live) = torrent_progress {
                let mut live = live.lock().unwrap_or_else(|error| error.into_inner());
                // BT 校验旧文件也会增加完成字节数，实际传输速率以 libtorrent 为准。
                let (down, up) = live.rates.unwrap_or_default();
                rate = down;
                upload = Some(up);
                if let Some(files) = live.file_progress.take() {
                    task.bt_file_progress = files;
                }
                if std::mem::take(&mut live.started) {
                    task.status = Status::Downloading;
                    state_changed = true;
                }
            }
            if task.total_done == bytes
                && task.rate == rate
                && task.upload_rate == upload
                && !state_changed
            {
                continue;
            }
            task.rate = rate;
            task.upload_rate = upload;
            if let Some(up) = upload {
                task.max_upload_rate = Some(task.max_upload_rate.unwrap_or_default().max(up));
            }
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
    ) -> TaskResult<Option<(TaskKey, Run)>> {
        let key = self.operation_key(params)?;
        Ok(self.running.remove(&key).map(|run| {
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
        let Some(current) = self.tasks.get(key).cloned() else {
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
            FinishedRun::Torrent {
                result,
                selected,
                done,
            } => {
                let mut task = current;
                // 运行期间可能重新添加了同一任务，旧作业不能替新选择宣告完成。
                let changed = task
                    .files
                    .iter()
                    .filter(|f| f.selected)
                    .map(|f| f.index)
                    .ne(selected);
                if changed {
                    task.status = Status::Queued;
                    task.refresh_selected_progress();
                } else {
                    task.total_done = done;
                    match result {
                        Ok(true) => {
                            task.status = Status::Completed;
                            task.bt_file_progress.clear();
                            for file in task.files.iter_mut().filter(|file| file.selected) {
                                file.segments = file
                                    .size
                                    .map(|size| cover(size, std::iter::once(0..size).collect()));
                            }
                        }
                        Ok(false) => task.status = Status::Paused,
                        Err((_, error)) => {
                            tracing::warn!(%error, "BT 下载失败，任务 {}", task.task_id);
                            task.status = Status::Error;
                            task.message = error;
                        }
                    }
                }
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
    fn finish_transfer(&mut self, mut task: Task, stop: Option<Status>) -> TaskResult<()> {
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
        self.commit_run(task)
    }

    /// 先持久化再发布，完成的任务从调度内存中移除。
    fn commit_run(&mut self, mut task: Task) -> TaskResult<()> {
        task.modified_at = now().max(task.modified_at.saturating_add(1));
        self.store.save(&task).inspect_err(|error|{
            tracing::error!(operation="save_task",status=?task.status,?error,"任务写入 SQLite 失败，任务 {}",task.task_id);
        }).map_err(failed)?;
        let key = task_key(&task);
        if self.tasks.get(&key).is_none_or(|old| old.status != task.status) {
            tracing::info!(status = ?task.status, total_done = task.total_done, total_size = ?task.total_size, "调度状态已保存，任务 {}", task.task_id);
        }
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
        task.status = Status::Error;
        task.rate = -1.0;
        tracing::warn!(operation = "schedule_download", code = 5_u8, error = %error, "任务 {}", key.2);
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
