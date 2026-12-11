//! 调度器

use std::{
    fs::{self, OpenOptions},
    io::ErrorKind,
    path::{Path, PathBuf},
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, Ordering},
    },
    time::Instant,
};

use tokio::{runtime::Handle, task::JoinHandle};
use tracing::instrument::WithSubscriber;

use super::{Manager, Task, TaskKey, TaskResult, failed, now, task_key, valid_relative};
use crate::{
    http::{CancellationToken, DownloadError, Metadata},
    manager::task::{Status, TorrentLocation},
    task::{Protocol, TaskFile, cover},
    torrent::LiveTorrent,
};

/// 占用一个并发名额的一次运行，从探测或下载开始。
pub(crate) struct Run {
    /// 通知引擎停止，等待后台作业结束后再处理文件。
    cancel: CancellationToken,
    /// 网络策略造成的停止，结束后回队列等待网络恢复。
    requeue: bool,
    stage: Stage,
}

/// 探测拿到文件元数据后，调度器才预留路径并启动传输。
enum Stage {
    Probe(JoinHandle<Result<Metadata, DownloadError>>),
    Download {
        job: JoinHandle<Task>,
        torrent_progress: Option<Arc<Mutex<LiveTorrent>>>,
        /// 下载线程更新的累计写盘字节数。
        written: Arc<AtomicU64>,
        /// 上次采样的累计字节数，用于计算本次速率。
        previous: u64,
        /// 使用单调时钟量取采样间隔。
        sampled_at: Instant,
    },
}

/// 一次后台作业的结果，交给管理器统一落库。
pub(crate) enum FinishedRun {
    Probe(Result<Metadata, DownloadError>),
    Download(Task),
    Failed(String),
}

impl Run {
    fn cancel(&self) {
        self.cancel.cancel();
    }

    /// 调度轮询只检查句柄状态，避免等待还在执行的网络请求。
    fn is_finished(&self) -> bool {
        match &self.stage {
            Stage::Probe(job) => job.is_finished(),
            Stage::Download { job, .. } => job.is_finished(),
        }
    }

    /// 收回后台句柄并等待结果，后台作业 panic 也会返回失败信息。
    pub(crate) async fn finish(self) -> FinishedRun {
        match self.stage {
            Stage::Probe(job) => match job.await {
                Ok(result) => FinishedRun::Probe(result),
                Err(error) => FinishedRun::Failed(error.to_string()),
            },
            Stage::Download { job, .. } => match job.await {
                Ok(task) => FinishedRun::Download(task),
                Err(error) => FinishedRun::Failed(error.to_string()),
            },
        }
    }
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
                    run.requeue = true;
                    run.cancel();
                }
            }
        }

        // 先收集已经结束的任务键，再移出运行记录并处理结果。
        let finished: Vec<_> = self
            .running
            .iter()
            .filter(|(_, run)| run.is_finished())
            .map(|(key, _)| key.clone())
            .collect();
        for key in finished {
            let run = self.running.remove(&key).expect("运行记录存在");
            let requeue = run.requeue;
            let finished = runtime.block_on(run.finish());
            if let Err((_, error)) =
                self.apply_run(runtime, &key, finished, requeue.then_some(Status::Queued))
            {
                self.fail_run(&key, error);
            }
        }
        self.sample_running();

        if !self.network_allowed() {
            return;
        }
        // 探测和传输都占用任务名额，零表示不限制任务数。
        let limit = self.config.max_concurrent_downloads;
        let mut available = if limit == 0 {
            usize::MAX
        } else {
            limit.saturating_sub(self.running.len())
        };
        if available == 0 {
            return;
        }
        let mut queued: Vec<_> = self
            .tasks
            .values()
            .filter(|task| task.status == Status::Queued)
            .collect();
        // 按创建时间调度，同一时间用任务 ID 稳定排序。
        queued.sort_by(|left, right| {
            (left.created_at, &left.task_id).cmp(&(right.created_at, &right.task_id))
        });
        let queued: Vec<_> = queued.into_iter().cloned().collect();
        for task in queued {
            let key = task_key(&task);
            let result = match task.protocol {
                Protocol::Http if task.files.is_empty() => self.start_probe(runtime, task),
                Protocol::Http => self.start_transfer(runtime, task),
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

    /// http 探测
    fn start_probe(&mut self, runtime: &Handle, mut task: Task) -> TaskResult<()> {
        let key = task_key(&task);
        let url = reqwest::Url::parse(&task.task_id).map_err(failed)?;
        let engine = self.engine.clone();
        let cancel = CancellationToken::new();
        let token = cancel.clone();
        task.status = Status::Resolving;
        self.commit_run(task)?;
        let job = runtime.spawn(
            async move { engine.probe(url, &token).await }
                .with_subscriber(crate::logging::dispatch()),
        );
        self.running.insert(
            key,
            Run {
                cancel,
                requeue: false,
                stage: Stage::Probe(job),
            },
        );
        Ok(())
    }

    /// http 下载
    fn start_transfer(&mut self, runtime: &Handle, mut task: Task) -> TaskResult<()> {
        let key = task_key(&task);
        let written = Arc::new(AtomicU64::new(task.total_done));
        let engine = self
            .engine
            .tracking(Arc::clone(&written), self.config.max_retries);
        let cancel = CancellationToken::new();
        let token = cancel.clone();
        task.status = Status::Downloading;
        task.message.clear();
        task.rate = 0.0;
        self.commit_run(task.clone())?;
        let previous = task.total_done;
        let job = runtime.spawn(
            async move {
                if let Err(error) = engine.download_task(&mut task, token).await {
                    // 失败前可能已覆盖原文件，旧断点不能继续当作有效数据。
                    task.status = Status::Error;
                    task.message = error.to_string();
                    tracing::warn!(operation = "http_transfer", code = 5_u8, error = %task.message, "任务 {}", task.task_id);
                    task.update_http_segments(None);
                    task.total_done = 0;
                }
                task
            }
            .with_subscriber(crate::logging::dispatch()),
        );
        self.running.insert(
            key,
            Run {
                cancel,
                requeue: false,
                stage: Stage::Download {
                    job,
                    torrent_progress: None,
                    written,
                    previous,
                    sampled_at: Instant::now(),
                },
            },
        );
        Ok(())
    }

    /// BT 和 HTTP 共享运行记录、并发名额和停止流程。
    fn start_torrent(&mut self, runtime: &Handle, mut task: Task) -> TaskResult<()> {
        if task.directory.as_os_str().is_empty() {
            return Err(failed("BT 下载目录未解析"));
        }
        let key = task_key(&task);
        let download = self.torrent.start_task()?;
        if task.resolved_torrent_path.is_none() {
            // 归档写成功但任务还没落库时，重启可以从已校验的种子恢复。
            let location = TorrentLocation::new(&task.task_id);
            if let Some(path) = location.resolve(&self.config).filter(|path| path.is_file()) {
                let params = crate::task::TaskParams {
                    app_id: task.client_id.clone(),
                    task_id: Some(task.task_id.clone()),
                    torrent_path: Some(path.clone()),
                    ..Default::default()
                };
                match crate::torrent::TorrentEngine::parse_task(&params) {
                    Ok(parsed) => {
                        task.name = parsed.name;
                        task.files = parsed.files;
                        task.total_size = parsed.total_size;
                        task.resolved_torrent_path = Some(path);
                        task.torrent_path = Some(location);
                        tracing::info!("已恢复归档的磁力元数据，任务 {}", task.task_id);
                    }
                    Err((_, error)) => {
                        tracing::warn!(%error, "磁力元数据归档不可用，将重新解析，任务 {}", task.task_id)
                    }
                }
            }
        }
        let archive = if task.resolved_torrent_path.is_none() {
            let path = TorrentLocation::new(&task.task_id)
                .resolve(&self.config)
                .ok_or_else(|| failed("无法定位磁力元数据归档目录"))?;
            task.status = Status::Resolving;
            Some(path)
        } else {
            if task.wrapper_path.is_none() {
                self.prepare_torrent_path(&mut task)?;
            }
            task.status = Status::Downloading;
            None
        };
        task.message.clear();
        task.rate = 0.0;
        self.commit_run(task.clone())?;
        let previous = task.total_done;
        let written = Arc::new(AtomicU64::new(previous));
        let progress = Arc::clone(&written);
        let torrent_progress = Arc::new(Mutex::new(LiveTorrent::default()));
        let live = Arc::clone(&torrent_progress);
        let cancel = CancellationToken::new();
        let token = cancel.clone();
        let job = runtime.spawn(
            async move {
                if let Err((_, error)) = download
                    .run(&mut task, token, progress, live, archive)
                    .await
                {
                    tracing::warn!(%error, "BT 下载失败，任务 {}", task.task_id);
                    task.status = Status::Error;
                    task.message = error;
                }
                task
            }
            .with_subscriber(crate::logging::dispatch()),
        );
        self.running.insert(
            key,
            Run {
                cancel,
                requeue: false,
                stage: Stage::Download {
                    job,
                    torrent_progress: Some(torrent_progress),
                    written,
                    previous,
                    sampled_at: Instant::now(),
                },
            },
        );
        Ok(())
    }

    /// 先为文件清单分配落盘路径，再由调用方落库并启动正文下载。
    fn prepare_torrent_path(&self, task: &mut Task) -> TaskResult<()> {
        fs::create_dir_all(&task.directory).map_err(failed)?;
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
            let exists = path_entry_exists(&path).map_err(failed)?;
            let reserved = self.tasks.values().any(|other| {
                other.wrapper_path.is_some()
                    && other.files.iter().any(|file| {
                        other
                            .file_path(file)
                            .is_some_and(|saved| saved.starts_with(&path))
                    })
            });
            if exists || reserved {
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
            let marker = crate::torrent::owner_marker(task);
            let owner = crate::torrent::directory_owner(task);
            for index in 1_u64.. {
                let wrapper = PathBuf::from(format!("{base} ({index})"));
                let path = task.directory.join(&wrapper);
                match fs::create_dir(&path) {
                    Ok(()) => {
                        if let Err(error) = fs::write(path.join(&marker), &owner) {
                            let _ = fs::remove_dir(&path);
                            return Err(failed(error));
                        }
                    }
                    Err(error) if error.kind() == ErrorKind::AlreadyExists => {
                        // 落库前中断时，认领本任务已经创建的目录。
                        if !fs::symlink_metadata(&path).is_ok_and(|meta| meta.is_dir())
                            || fs::read(path.join(&marker)).as_deref().ok()
                                != Some(owner.as_bytes())
                        {
                            continue;
                        }
                    }
                    Err(error) => return Err(failed(error)),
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

    /// 按探测结果预留目标文件，启动失败时清理刚预留的空文件。
    fn prepare_transfer(
        &mut self,
        runtime: &Handle,
        mut task: Task,
        metadata: Metadata,
    ) -> TaskResult<()> {
        let name = Path::new(&metadata.file_name);
        if task.directory.as_os_str().is_empty()
            || !valid_relative(name)
            || name.components().count() != 1
        {
            return Err(failed("下载目录或文件名称无效"));
        }
        let path = reserve_file(&task.directory, name).map_err(failed)?;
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
        if let Err(error) = self.start_transfer(runtime, task) {
            let _ = fs::remove_file(path);
            return Err(error);
        }
        Ok(())
    }

    /// 每个任务至少间隔 250 毫秒采样。实时进度只更新内存并推送给 App。
    fn sample_running(&mut self) {
        for (key, run) in &mut self.running {
            let Stage::Download {
                torrent_progress,
                written,
                previous,
                sampled_at,
                ..
            } = &mut run.stage
            else {
                continue;
            };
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
            if let Some(live) = torrent_progress {
                if let Some(files) = live
                    .lock()
                    .unwrap_or_else(|error| error.into_inner())
                    .file_progress
                    .take()
                {
                    task.bt_file_progress = files;
                }
            }
            if task.total_done == bytes && task.rate == rate {
                continue;
            }
            task.rate = rate;
            task.max_rate = task.max_rate.max(rate);
            task.total_done = bytes;
            task.modified_at = now().max(task.modified_at.saturating_add(1));
            task.sample_history(rate);
            if let Some(sink) = &self.task_events {
                sink(task.snapshot(false, false));
            }
        }
    }

    /// 暂停或删除时取出运行记录并发出取消，由调用方在管理器锁外等待。
    pub(crate) fn take_run(
        &mut self,
        params: &crate::task::TaskParams,
    ) -> TaskResult<Option<(TaskKey, Run)>> {
        let key = task_key(&self.require_task(params)?);
        Ok(self.running.remove(&key).map(|run| {
            run.cancel();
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
        runtime: &Handle,
        key: &TaskKey,
        finished: FinishedRun,
        stop: Option<Status>,
    ) -> TaskResult<()> {
        let Some(current) = self.tasks.get(key).cloned() else {
            return Ok(());
        };
        match finished {
            FinishedRun::Probe(result) => {
                if let Some(status) = stop {
                    return self.commit_run(Task { status, ..current });
                }
                self.prepare_transfer(runtime, current, result.map_err(failed)?)
            }
            FinishedRun::Download(mut task) => {
                task.download_rate_history = current.download_rate_history;
                task.max_rate = current.max_rate;
                task.modified_at = current.modified_at;
                task.rate = -1.0;
                // 如果传输已完成，保留完成状态。否则按本次停止原因决定状态。
                if task.status == Status::Completed {
                    task.completed_at = now();
                    task.sample_history(current.rate.max(0.0));
                } else if let Some(status) = stop {
                    task.status = status;
                    task.message.clear();
                }
                self.commit_run(task)
            }
            FinishedRun::Failed(message) => Err(failed(message)),
        }
    }

    /// 先持久化再发布，完成的任务从调度内存中移除。
    fn commit_run(&mut self, mut task: Task) -> TaskResult<()> {
        task.modified_at = now().max(task.modified_at.saturating_add(1));
        self.store.save(&task).map_err(failed)?;
        tracing::info!(status = ?task.status, total_done = task.total_done, total_size = ?task.total_size, "调度状态已保存，任务 {}", task.task_id);
        let key = task_key(&task);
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
fn reserve_file(directory: &Path, name: &Path) -> std::io::Result<PathBuf> {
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
