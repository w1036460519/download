//! 调度器独占任务状态。下载线程只返回结果和写入字节数。

use std::{
    collections::HashMap,
    fs,
    io::{self, Write},
    path::{Path, PathBuf},
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    thread,
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use tokio::{
    sync::{mpsc, oneshot},
    task::JoinSet,
};

use crate::http::{CancellationToken, Checkpoint, Download, DownloadError, HttpEngine, Outcome};

pub(crate) type Reply = Result<Value, (u8, String)>;
pub(crate) fn input(message: impl Into<String>) -> (u8, String) {
    (3, message.into())
}
fn failed(error: impl std::fmt::Display) -> (u8, String) {
    (5, error.to_string())
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
enum Status {
    Downloading,
    Paused,
    Completed,
    Error,
    Queued,
    Resolving,
    Deleting,
}

impl Status {
    fn code(self) -> u8 {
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

#[derive(Clone, Serialize, Deserialize)]
struct Task {
    url: String,
    client_id: String,
    directory: PathBuf,
    path: Option<PathBuf>,
    name: String,
    status: Status,
    created_at: u64,
    modified_at: u64,
    completed_at: u64,
    total_size: Option<u64>,
    written: u64,
    supports_range: bool,
    checkpoint: Option<Checkpoint>,
    message: String,
    max_rate: f64,
    #[serde(default)]
    delete_files: bool,
    #[serde(skip)]
    rate: f64,
}

impl Task {
    fn snapshot(&self, deleted: bool, include_files: bool) -> Value {
        let ext = Path::new(&self.name)
            .extension()
            .and_then(|ext| ext.to_str())
            .unwrap_or("");
        let size = self
            .total_size
            .and_then(|v| i64::try_from(v).ok())
            .unwrap_or(-1);
        let mut value = json!({
            "task_id": self.url, "url": self.url, "client_id": self.client_id, "task_protocol": 0,
            "name": self.name, "save_path": self.directory, "ext": ext, "file_type": false,
            "is_remote": false, "status": self.status.code(), "message": self.message,
            "total_size": size, "total_done": self.written, "download_rate": self.rate,
            "upload_rate": -1, "max_download_rate": self.max_rate, "max_upload_rate": -1,
            "created_at": self.created_at, "modified_at": self.modified_at, "completed_at": self.completed_at,
            "is_delete": deleted, "support_range": u8::from(self.supports_range),
        });
        if include_files {
            value["files"] = match &self.path {
                Some(path) => json!([{
                    "file_index": 0, "name": self.name, "path": self.name, "full_path": path,
                    "total_size": size, "total_done": self.written, "extension": ext, "prioritize": 4,
                    "task_id": self.url, "is_dir": false, "is_delete": false,
                    "progress": if self.status == Status::Completed { 1.0 } else {
                        self.total_size.filter(|n| *n > 0).map_or(0.0, |n| self.written as f64 / n as f64)
                    },
                }]),
                None => json!([]),
            };
        }
        value
    }
}

#[derive(Clone, Deserialize)]
#[serde(default)]
struct Config {
    client_id: String,
    work_dir: PathBuf,
    save_path: PathBuf,
    max_concurrent_downloads: usize,
    dl_rate_limit: u64,
    default_parts: usize,
    max_retries: u32,
    network_type: u8,
    allow_mobile_data: bool,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            client_id: String::new(),
            work_dir: PathBuf::new(),
            save_path: PathBuf::new(),
            max_concurrent_downloads: 5,
            dl_rate_limit: 0,
            default_parts: 10,
            max_retries: 2,
            network_type: 1,
            allow_mobile_data: false,
        }
    }
}

impl Config {
    fn allows_downloads(&self) -> bool {
        self.network_type != 0 && (self.network_type != 2 || self.allow_mobile_data)
    }

    fn update(&mut self, raw: &Value) -> Result<(), (u8, String)> {
        let object = raw
            .as_object()
            .ok_or_else(|| input("配置需要是 JSON 对象"))?;
        if object
            .get("client_id")
            .is_some_and(|value| value.as_str() != Some(&self.client_id))
        {
            return Err(input("运行期间不能更换客户端标识"));
        }
        let mut next = self.clone();
        macro_rules! update {
            ($($key:ident),+) => {$(
                if let Some(value) = object.get(stringify!($key)) {
                    next.$key = serde_json::from_value(value.clone()).map_err(input_value)?;
                }
            )+};
        }
        update!(
            save_path,
            max_concurrent_downloads,
            dl_rate_limit,
            default_parts,
            max_retries,
            network_type,
            allow_mobile_data
        );
        *self = next;
        Ok(())
    }
}

fn input_value(error: serde_json::Error) -> (u8, String) {
    input(error.to_string())
}

#[derive(Clone, Copy)]
pub(crate) enum Action {
    Config,
    Add,
    Pause,
    Resume,
    Delete,
    List,
    Get,
    Shutdown,
}

pub(crate) struct Command {
    pub action: Action,
    pub data: Value,
    pub reply: oneshot::Sender<Reply>,
}

pub(crate) struct Service {
    pub sender: mpsc::UnboundedSender<Command>,
    pub worker: thread::JoinHandle<()>,
}

impl Service {
    pub fn start(raw: Value) -> Result<Self, (u8, String)> {
        let config: Config = serde_json::from_value(raw).map_err(input_value)?;
        if config.client_id.is_empty() || config.work_dir.as_os_str().is_empty() {
            return Err(input("client_id 和 work_dir 不能为空"));
        }
        let (sender, receiver) = mpsc::unbounded_channel();
        let (ready, started) = std::sync::mpsc::sync_channel(1);
        let worker = thread::Builder::new()
            .name("download-manager".into())
            .spawn(move || {
                let runtime = tokio::runtime::Builder::new_multi_thread()
                    .enable_all()
                    .build()
                    .map_err(failed);
                let runtime = match runtime {
                    Ok(runtime) => runtime,
                    Err(error) => {
                        let _ = ready.send(Err(error));
                        return;
                    }
                };
                let _entered = runtime.enter();
                match Manager::new(config) {
                    Ok(manager) => {
                        let _ = ready.send(Ok(()));
                        runtime.block_on(manager.run(receiver));
                    }
                    Err(error) => {
                        let _ = ready.send(Err(error));
                    }
                }
            })
            .map_err(failed)?;
        match started.recv().map_err(failed)? {
            Ok(()) => Ok(Self { sender, worker }),
            Err(error) => {
                let _ = worker.join();
                Err(error)
            }
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Stop {
    Pause,
    Requeue,
    Delete,
}

struct Active {
    cancel: CancellationToken,
    written: Arc<AtomicU64>,
    previous: u64,
    generation: u64,
    stop: Option<Stop>,
}

enum Event {
    Prepared {
        id: String,
        generation: u64,
        name: String,
        size: Option<u64>,
        ranges: bool,
        reply: oneshot::Sender<Result<Option<PathBuf>, String>>,
    },
    Finished {
        id: String,
        generation: u64,
        result: Result<Outcome, String>,
    },
}

struct Manager {
    config: Config,
    tasks: HashMap<String, Task>,
    active: HashMap<String, Active>,
    engine: HttpEngine,
    store: PathBuf,
    generation: u64,
    sample_at: Instant,
}

impl Manager {
    fn new(config: Config) -> Result<Self, (u8, String)> {
        fs::create_dir_all(&config.work_dir).map_err(failed)?;
        let store = config.work_dir.join("rust-http-tasks.json");
        let mut tasks: HashMap<String, Task> = match fs::read(&store) {
            Ok(contents) => serde_json::from_slice(&contents).map_err(failed)?,
            Err(error) if error.kind() == io::ErrorKind::NotFound => HashMap::new(),
            Err(error) => return Err(failed(error)),
        };
        for task in tasks.values_mut() {
            match task.status {
                Status::Downloading | Status::Resolving => {
                    // 运行中断且未收到同步结果，下次从头校验和下载。
                    task.status = Status::Queued;
                    task.written = 0;
                    task.checkpoint = None;
                }
                Status::Deleting => {
                    // 重启后保留原来的删除选项，调度器重新执行清理。
                }
                _ => {}
            }
        }
        let engine = HttpEngine::managed(32).map_err(failed)?;
        engine.set_rate(config.dl_rate_limit);
        Ok(Self {
            config,
            tasks,
            active: HashMap::new(),
            engine,
            store,
            generation: 0,
            sample_at: Instant::now(),
        })
    }

    fn save(&self) -> io::Result<()> {
        let temporary = self.store.with_extension("tmp");
        let mut file = fs::File::create(&temporary)?;
        serde_json::to_writer(&mut file, &self.tasks)?;
        file.flush()?;
        file.sync_all()?;
        drop(file);
        fs::rename(temporary, &self.store)
    }

    fn publish(&mut self, id: &str) {
        if let Some(task) = self.tasks.get_mut(id) {
            task.modified_at = now().max(task.modified_at.saturating_add(1));
            crate::ffi::publish(&task.snapshot(false, false));
        }
    }

    fn command(&mut self, action: Action, data: Value) -> Reply {
        if matches!(action, Action::Config) {
            self.config.update(&data)?;
            self.engine.set_rate(self.config.dl_rate_limit);
            return Ok(Value::Null);
        }
        if matches!(action, Action::List) {
            let mut tasks: Vec<_> = self
                .tasks
                .values()
                .filter(|task| task.client_id == self.config.client_id)
                .collect();
            tasks.sort_by_key(|task| std::cmp::Reverse(task.created_at));
            return Ok(Value::Array(
                tasks
                    .into_iter()
                    .map(|task| task.snapshot(false, false))
                    .collect(),
            ));
        }
        if data
            .get("protocol")
            .is_some_and(|protocol| protocol.as_i64() != Some(0))
        {
            return Err(failed("当前 Rust 版仅支持 HTTP 下载"));
        }
        if data
            .get("client_id")
            .is_some_and(|client| client.as_str() != Some(&self.config.client_id))
        {
            return Err(input("客户端标识不匹配"));
        }
        let id = data
            .get("url")
            .or_else(|| data.get("task_id"))
            .and_then(Value::as_str)
            .ok_or_else(|| input("缺少任务地址"))?;
        if matches!(action, Action::Add) && !self.tasks.contains_key(id) {
            let url = reqwest::Url::parse(id).map_err(|error| input(error.to_string()))?;
            if !matches!(url.scheme(), "http" | "https") {
                return Err(input("仅支持 HTTP 和 HTTPS"));
            }
            let directory = data
                .get("save_path")
                .and_then(Value::as_str)
                .filter(|path| !path.is_empty())
                .map_or_else(|| self.config.save_path.clone(), PathBuf::from);
            if directory.as_os_str().is_empty() {
                return Err(input("缺少下载目录"));
            }
            let name = url
                .path_segments()
                .and_then(|mut segments| segments.next_back())
                .filter(|name| !name.is_empty())
                .unwrap_or("download")
                .to_owned();
            let created_at = now();
            self.tasks.insert(
                id.into(),
                Task {
                    url: id.into(),
                    client_id: self.config.client_id.clone(),
                    directory,
                    path: None,
                    name,
                    status: Status::Queued,
                    created_at,
                    modified_at: created_at,
                    completed_at: 0,
                    total_size: None,
                    written: 0,
                    supports_range: false,
                    checkpoint: None,
                    message: String::new(),
                    max_rate: 0.0,
                    rate: -1.0,
                    delete_files: false,
                },
            );
            if let Err(error) = self.save() {
                self.tasks.remove(id);
                return Err(failed(error));
            }
            self.publish(id);
            return Ok(Value::Null);
        }
        let task = self
            .tasks
            .get_mut(id)
            .filter(|task| task.client_id == self.config.client_id)
            .ok_or_else(|| failed("任务不存在"))?;
        if matches!(action, Action::Get) {
            return Ok(task.snapshot(false, true));
        }
        if task.status == Status::Deleting {
            return if matches!(action, Action::Add) {
                Err(failed("任务正在删除"))
            } else {
                Ok(Value::Null)
            };
        }
        let previous = task.clone();
        let stop = match action {
            Action::Add | Action::Resume
                if !matches!(
                    task.status,
                    Status::Completed | Status::Downloading | Status::Resolving
                ) =>
            {
                task.status = Status::Queued;
                task.message.clear();
                self.active
                    .get(id)
                    .and_then(|active| active.stop)
                    .map(|_| Stop::Requeue)
            }
            Action::Pause if task.status != Status::Completed => {
                task.status = Status::Paused;
                Some(Stop::Pause)
            }
            Action::Delete => {
                task.status = Status::Deleting;
                task.delete_files = data
                    .get("delete_files")
                    .and_then(Value::as_bool)
                    .unwrap_or(false);
                Some(Stop::Delete)
            }
            _ => return Ok(Value::Null),
        };
        if let Err(error) = self.save() {
            self.tasks.insert(id.into(), previous);
            return Err(failed(error));
        }
        if let Some(stop) = stop
            && let Some(active) = self.active.get_mut(id)
        {
            active.stop = Some(stop);
            active.cancel.cancel();
        }
        self.publish(id);
        Ok(Value::Null)
    }

    fn schedule(
        &mut self,
        events: &mpsc::UnboundedSender<Event>,
        workers: &mut JoinSet<()>,
        stopping: bool,
    ) {
        let deletions: Vec<_> = self
            .tasks
            .iter()
            .filter(|(id, task)| task.status == Status::Deleting && !self.active.contains_key(*id))
            .map(|(id, _)| id.clone())
            .collect();
        for id in deletions {
            self.remove(&id);
        }
        let limit = if stopping || !self.config.allows_downloads() {
            0
        } else {
            self.config.max_concurrent_downloads
        };
        let mut running: Vec<_> = self
            .active
            .iter_mut()
            .filter(|(_, run)| run.stop.is_none())
            .collect();
        running.sort_by_key(|(id, _)| std::cmp::Reverse(self.tasks[*id].created_at));
        let excess = running.len().saturating_sub(limit);
        for (_, run) in running.into_iter().take(excess) {
            run.stop = Some(Stop::Requeue);
            run.cancel.cancel();
        }
        if self.active.len() >= limit {
            return;
        }
        let mut queued: Vec<_> = self
            .tasks
            .iter()
            .filter(|(id, task)| {
                task.status == Status::Queued
                    && task.client_id == self.config.client_id
                    && !self.active.contains_key(*id)
            })
            .map(|(id, task)| (task.created_at, id.clone()))
            .collect();
        queued.sort();
        for (_, id) in queued.into_iter().take(limit - self.active.len()) {
            self.launch(id, events.clone(), workers);
        }
    }

    fn launch(
        &mut self,
        id: String,
        events: mpsc::UnboundedSender<Event>,
        workers: &mut JoinSet<()>,
    ) {
        let task = self.tasks.get_mut(&id).expect("已排队任务");
        task.status = Status::Resolving;
        let mut task = task.clone();
        self.generation += 1;
        let generation = self.generation;
        let written = Arc::new(AtomicU64::new(task.written));
        let cancel = CancellationToken::new();
        self.active.insert(
            id.clone(),
            Active {
                cancel: cancel.clone(),
                written: written.clone(),
                previous: task.written,
                generation,
                stop: None,
            },
        );
        self.publish(&id);
        let engine =
            self.engine
                .tracking(written, self.config.default_parts, self.config.max_retries);
        workers.spawn(async move {
            // 独立监视内部任务，确保 panic 也可以归还调度名额。
            let finished_id = id.clone();
            let finished_events = events.clone();
            let result = tokio::spawn(async move {
                let url = reqwest::Url::parse(&task.url).map_err(|error| error.to_string())?;
                let metadata = match engine.probe(url.clone(), &cancel).await {
                    Ok(metadata) => metadata,
                    Err(DownloadError::Cancelled) => {
                        return Ok(Outcome::Paused {
                            checkpoint: task.checkpoint.take(),
                        });
                    }
                    Err(error) => return Err(error.to_string()),
                };
                let (reply, response) = oneshot::channel();
                events
                    .send(Event::Prepared {
                        id,
                        generation,
                        name: metadata.file_name,
                        size: metadata.size,
                        ranges: metadata.supports_range,
                        reply,
                    })
                    .map_err(|_| "调度器已关闭".to_owned())?;
                let Some(path) = response.await.map_err(|_| "调度器已关闭".to_owned())??
                else {
                    return Ok(Outcome::Paused {
                        checkpoint: task.checkpoint,
                    });
                };
                engine
                    .download(
                        Download {
                            url,
                            path,
                            checkpoint: task.checkpoint,
                        },
                        cancel,
                    )
                    .await
                    .map_err(|error| error.to_string())
            })
            .await
            .unwrap_or_else(|error| Err(error.to_string()));
            let _ = finished_events.send(Event::Finished {
                id: finished_id,
                generation,
                result,
            });
        });
    }

    fn prepared(
        &mut self,
        id: &str,
        name: String,
        size: Option<u64>,
        ranges: bool,
    ) -> Result<PathBuf, String> {
        let task = self.tasks.get_mut(id).expect("运行中的任务");
        let path = match &task.path {
            Some(path) => path.clone(),
            None => {
                let path = reserve(&task.directory, &name).map_err(|err| err.to_string())?;
                task.name = path
                    .file_name()
                    .unwrap_or_default()
                    .to_string_lossy()
                    .into_owned();
                task.path = Some(path.clone());
                path
            }
        };
        task.total_size = size;
        task.supports_range = ranges;
        if task.status == Status::Resolving {
            task.status = Status::Downloading;
        }
        self.save().map_err(|error| error.to_string())?;
        self.publish(id);
        Ok(path)
    }

    fn event(&mut self, event: Event) {
        match event {
            Event::Prepared {
                id,
                generation,
                name,
                size,
                ranges,
                reply,
            } => {
                if self
                    .active
                    .get(&id)
                    .is_some_and(|run| run.generation == generation)
                {
                    let result = if self.active[&id].cancel.is_cancelled() {
                        Ok(None)
                    } else {
                        self.prepared(&id, name, size, ranges).map(Some)
                    };
                    let _ = reply.send(result);
                }
            }
            Event::Finished {
                id,
                generation,
                result,
            } => {
                if self
                    .active
                    .get(&id)
                    .is_none_or(|run| run.generation != generation)
                {
                    return;
                }
                let run = self.active.remove(&id).expect("当前运行");
                let task = self.tasks.get_mut(&id).expect("当前任务");
                task.written = run.written.load(Ordering::Relaxed);
                task.rate = -1.0;
                task.checkpoint = None;
                if run.stop == Some(Stop::Delete) {
                    self.remove(&id);
                    return;
                }
                match result {
                    Ok(Outcome::Completed { bytes }) => {
                        task.status = Status::Completed;
                        task.completed_at = now();
                        task.written = bytes;
                        task.total_size = Some(bytes);
                    }
                    Ok(Outcome::Paused { checkpoint }) => {
                        task.checkpoint = checkpoint;
                        task.status = if run.stop == Some(Stop::Requeue) {
                            Status::Queued
                        } else {
                            Status::Paused
                        };
                    }
                    Err(error) => {
                        task.status = Status::Error;
                        task.message = error;
                    }
                }
                if let Err(error) = self.save() {
                    if let Some(task) = self.tasks.get_mut(&id) {
                        task.status = Status::Error;
                        task.message = format!("保存任务失败: {error}");
                    }
                }
                self.publish(&id);
            }
        }
    }

    fn remove(&mut self, id: &str) {
        let mut task = self.tasks.remove(id).expect("待删除任务");
        let removal = (|| -> io::Result<()> {
            if task.delete_files
                && let Some(path) = &task.path
            {
                match fs::remove_file(path) {
                    Ok(()) => {}
                    Err(error) if error.kind() == io::ErrorKind::NotFound => {}
                    Err(error) => return Err(error),
                }
            }
            self.save()
        })();
        match removal {
            Ok(()) => crate::ffi::publish(&task.snapshot(true, false)),
            Err(error) => {
                task.status = Status::Error;
                task.message = format!("删除任务失败: {error}");
                self.tasks.insert(id.into(), task);
                self.publish(id);
            }
        }
    }

    fn sample(&mut self) {
        let seconds = self.sample_at.elapsed().as_secs_f64().max(0.001);
        self.sample_at = Instant::now();
        let mut changed = Vec::new();
        for (id, run) in &mut self.active {
            let task = self.tasks.get_mut(id).expect("当前任务");
            if task.status != Status::Downloading {
                continue;
            }
            let bytes = run.written.load(Ordering::Relaxed);
            let rate = bytes.saturating_sub(run.previous) as f64 / seconds;
            run.previous = bytes;
            if bytes != task.written || rate != task.rate {
                task.written = bytes;
                task.rate = rate;
                task.max_rate = task.max_rate.max(rate);
                changed.push(id.clone());
            }
        }
        for id in changed {
            self.publish(&id);
        }
    }

    async fn run(mut self, mut commands: mpsc::UnboundedReceiver<Command>) {
        let (event_sender, mut events) = mpsc::unbounded_channel();
        let mut workers = JoinSet::new();
        let mut tick = tokio::time::interval(Duration::from_millis(400));
        let mut stopping = false;
        loop {
            self.schedule(&event_sender, &mut workers, stopping);
            if stopping && workers.is_empty() && self.active.is_empty() {
                break;
            }
            tokio::select! {
                command = commands.recv(), if !stopping => {
                    if let Some(command) = command {
                        stopping = matches!(command.action, Action::Shutdown);
                        let answer = if stopping { Ok(Value::Null) } else { self.command(command.action, command.data) };
                        let _ = command.reply.send(answer);
                    } else { stopping = true; }
                }
                Some(event) = events.recv() => self.event(event),
                _ = workers.join_next(), if !workers.is_empty() => {}
                _ = tick.tick() => self.sample(),
            }
        }
    }
}

fn reserve(directory: &Path, name: &str) -> io::Result<PathBuf> {
    fs::create_dir_all(directory)?;
    let directory = fs::canonicalize(directory)?;
    let base = Path::new(name);
    let stem = base
        .file_stem()
        .and_then(|s| s.to_str())
        .unwrap_or("download");
    let extension = base
        .extension()
        .and_then(|s| s.to_str())
        .map(|s| format!(".{s}"))
        .unwrap_or_default();
    for index in 0..10_000 {
        let path = directory.join(if index == 0 {
            name.to_owned()
        } else {
            format!("{stem} ({index}){extension}")
        });
        match fs::OpenOptions::new()
            .create_new(true)
            .write(true)
            .open(&path)
        {
            Ok(_) => return Ok(path),
            Err(error) if error.kind() == io::ErrorKind::AlreadyExists => {}
            Err(error) => return Err(error),
        }
    }
    Err(io::Error::new(
        io::ErrorKind::AlreadyExists,
        "找不到可用的文件名",
    ))
}

fn now() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}
