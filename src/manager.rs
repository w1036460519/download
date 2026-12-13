//! 管理下载任务、持久化和引擎操作。

use std::{
    collections::HashMap,
    fs,
    io::Write,
    path::{Path, PathBuf},
    time::{SystemTime, UNIX_EPOCH},
};

use crate::http::HttpEngine;

use crate::{
    task::{Protocol, TaskFfi, TaskFileFfi, TaskParams},
    torrent::TorrentEngine,
};

pub(crate) mod scheduler;
mod store;
pub(crate) mod task;
use store::TaskStore;
use task::{Status, Task, TorrentLocation};

pub(crate) type TaskResult<T> = Result<T, (u8, String)>;
/// 构造参数错误，供 C ABI 返回给调用方。
pub(crate) fn input(message: impl Into<String>) -> (u8, String) {
    (3, message.into())
}
/// 将内部错误转换为 C ABI 使用的失败原因和文本。
pub(crate) fn failed(error: impl std::fmt::Display) -> (u8, String) {
    (5, error.to_string())
}

/// Rust 服务运行配置，document_path 只用于应用数据和种子归档。
#[derive(Clone, serde::Deserialize)]
pub(crate) struct Config {
    pub client_id: String,
    pub document_path: PathBuf,
    /// 最大同时下载数
    pub max_concurrent_downloads: usize,
    pub dl_rate_limit: u64,
    pub max_retries: u32,
    pub network_type: u8,
    pub allow_mobile_data: bool,
}

impl Config {
    pub(crate) fn documents_dir(&self) -> Option<&Path> {
        self.document_path
            .is_absolute()
            .then_some(self.document_path.as_path())
    }

    fn work_dir(&self) -> TaskResult<PathBuf> {
        self.documents_dir()
            .map(|path| path.join("application"))
            .ok_or_else(|| input("缺少绝对 Documents 路径"))
    }

    /// 检查调用配置，供调度接入时使用同一套参数。
    fn validate(&self) -> TaskResult<()> {
        self.work_dir()?;
        if self.client_id.is_empty() || self.network_type > 2 {
            return Err(input("App 标识或网络类型无效"));
        }
        Ok(())
    }
}

/// 与数据库唯一键保持一致，重启加载多个 App 时同名任务可以共存。
pub(crate) type TaskKey = (String, Protocol, String);

fn task_key(task: &Task) -> TaskKey {
    (task.client_id.clone(), task.protocol, task.task_id.clone())
}

/// 独占任务状态、引擎和数据库连接。
pub(crate) struct Manager {
    config: Config,
    tasks: HashMap<TaskKey, Task>,
    engine: HttpEngine,
    torrent: TorrentEngine,
    store: TaskStore,
    task_events: Option<Box<dyn Fn(TaskFfi) + Send>>,
    running: HashMap<TaskKey, scheduler::Run>,
    /// 同步操作在锁外等待引擎退出期间，仍然占用任务名额。
    stopping: std::collections::HashSet<TaskKey>,
}

impl Manager {
    /// 读取持久化任务、恢复中断状态并初始化 HTTP 引擎。
    pub fn new(config: Config) -> Result<Self, (u8, String)> {
        config.validate()?;
        let work_dir = config.work_dir()?;
        let db_directory = work_dir.join("db");
        fs::create_dir_all(&db_directory).map_err(failed)?;
        fs::create_dir_all(work_dir.join("logs")).map_err(failed)?;
        let mut store = TaskStore::open(&db_directory).map_err(failed)?;
        store
            .prepare_paths(&config.document_path, cfg!(target_os = "ios"))
            .map_err(failed)?;
        let mut tasks = HashMap::new();
        let mut requeued = 0;
        for mut task in store.load(None, Some(false), None).map_err(failed)? {
            if task.status == Status::Deleting {
                // 上次可能只删除了部分文件，不在启动时自动删除同名新文件。
                task.status = Status::Error;
                task.message = "上次删除未完成，请重新删除任务".into();
                store.save_status(&task).map_err(failed)?;
            } else if matches!(task.status, Status::Downloading | Status::Resolving) {
                task.status = Status::Queued;
                if task.protocol == Protocol::Http {
                    task.total_done = task.http_total_done();
                }
                store.save(&task).map_err(failed)?;
                requeued += 1;
            }
            tasks.insert(task_key(&task), task);
        }
        let engine = HttpEngine::new(32).map_err(failed)?;
        engine.set_rate(config.dl_rate_limit);
        let mut torrent = TorrentEngine::default();
        torrent.set_rate(config.dl_rate_limit);
        tracing::info!(
            unfinished = tasks.len(),
            requeued,
            network_type = config.network_type,
            allow_mobile_data = config.allow_mobile_data,
            max_retries = config.max_retries,
            max_downloads = config.max_concurrent_downloads,
            bytes_per_second = config.dl_rate_limit,
            "任务管理器已加载未完成任务"
        );
        Ok(Self {
            config,
            tasks,
            engine,
            torrent,
            store,
            task_events: None,
            running: HashMap::new(),
            stopping: Default::default(),
        })
    }

    pub fn set_task_events(&mut self, sink: Option<Box<dyn Fn(TaskFfi) + Send>>) {
        self.task_events = sink;
    }

    fn emit_task_change(&self, task: &Task, deleted: bool) {
        if let Some(sink) = &self.task_events {
            sink(task.snapshot(deleted, false, &self.config));
        }
    }

    /// 应用完整配置，保持工作目录与 App 归属固定。
    pub fn configure(&mut self, config: Config) -> TaskResult<()> {
        config.validate()?;
        if self.config.client_id != config.client_id
            || self.config.documents_dir() != config.documents_dir()
        {
            return Err(input("运行期间不能更换 App 标识或工作目录"));
        }
        self.engine.set_rate(config.dl_rate_limit);
        self.torrent.set_rate(config.dl_rate_limit);
        tracing::info!(
            network_type = config.network_type,
            allow_mobile_data = config.allow_mobile_data,
            max_retries = config.max_retries,
            max_downloads = config.max_concurrent_downloads,
            bytes_per_second = config.dl_rate_limit,
            "下载限制已应用"
        );
        self.config = config;
        Ok(())
    }

    /// 按创建时间倒序返回任务快照。
    pub fn list_tasks(&self) -> TaskResult<Vec<TaskFfi>> {
        let mut tasks: Vec<_> = self
            .tasks
            .values()
            .map(|task| task.snapshot(false, false, &self.config))
            .collect();
        for task in self.store.load(None, Some(true), None).map_err(failed)? {
            if !self.tasks.contains_key(&task_key(&task)) {
                tasks.push(task.snapshot(false, false, &self.config));
            }
        }
        tasks.sort_by_key(|task| std::cmp::Reverse(task.created_at));
        Ok(tasks)
    }

    /// 枚举实际存在的目录项，并附加当前内存任务对应的文件进度。
    pub fn get_files(&self, directory: &Path) -> TaskResult<Vec<TaskFileFfi>> {
        if directory.as_os_str().is_empty() {
            return Err(input("目录不能为空"));
        }
        let canonical_directory = fs::canonicalize(directory).map_err(failed)?;
        let mut task_files = HashMap::new();
        let mut canonical_roots = HashMap::new();
        for task in self
            .tasks
            .values()
            .filter(|task| task.status != Status::Completed)
        {
            if task.directory.as_os_str().is_empty() {
                continue;
            }
            let root = canonical_roots
                .entry(&task.directory)
                .or_insert_with(|| fs::canonicalize(&task.directory).ok());
            let Some(root) = root.as_ref() else {
                continue;
            };
            for file in &task.files {
                if !valid_relative(&file.relative_path) {
                    continue;
                }
                let normalized = root.join(&file.relative_path);
                if normalized.parent() == Some(canonical_directory.as_path()) {
                    task_files.insert(normalized, (task, file));
                }
            }
        }

        let mut files = Vec::new();
        for entry in fs::read_dir(directory).map_err(failed)? {
            let entry = entry.map_err(failed)?;
            let kind = entry.file_type().map_err(failed)?;
            if !kind.is_file() && !kind.is_dir() {
                continue;
            }
            let name = entry.file_name();
            // 隐藏 libtorrent 分片目录，保留同名普通文件。
            if kind.is_dir() && name == ".bt" {
                continue;
            }
            let full_path = entry.path();
            let size = if kind.is_dir() {
                Some(0)
            } else {
                entry.metadata().ok().map(|metadata| metadata.len())
            };
            let normalized = canonical_directory.join(&name);
            let mut result = match task_files.get(&normalized).filter(|_| kind.is_file()) {
                Some((task, file)) => task.file_snapshot(file),
                None => TaskFileFfi {
                    index: None,
                    name: name.to_string_lossy().into_owned(),
                    path: PathBuf::from(&name),
                    full_path: None,
                    size: None,
                    downloaded: None,
                    selected: None,
                    is_directory: kind.is_dir(),
                    task_id: None,
                    segments: None,
                },
            };
            result.full_path = Some(full_path);
            result.size = result.size.or(size);
            files.push(result);
        }
        Ok(files)
    }

    /// 校验请求并复制 HTTP 引擎引用，实际解析由调用者在锁外执行。
    pub fn prepare_parse(
        &self,
        params: TaskParams,
    ) -> TaskResult<impl FnOnce() -> TaskResult<(Task, Option<PathBuf>)> + use<>> {
        let protocol = self.protocol(&params)?;
        let http = (protocol == Protocol::Http).then(|| self.engine.clone());
        let documents = self.config.documents_dir().map(Path::to_path_buf);
        Ok(move || match http {
            None => {
                let mut task = TorrentEngine::parse_task(&params)?;
                if params.torrent_path.is_none()
                    && let Some(documents) = documents.as_deref()
                {
                    TorrentEngine::restore_metadata(&mut task, documents);
                }
                let archive = task
                    .torrent_path
                    .as_ref()
                    .and_then(|location| location.resolve_in_documents(documents.as_deref()?));
                Ok((task, archive))
            }
            Some(engine) => {
                let runtime = tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                    .map_err(failed)?;
                runtime
                    .block_on(engine.parse_task(&params))
                    .map(|task| (task, None))
                    .map_err(failed)
            }
        })
    }

    /// 返回任务详情，包含任务文件。
    pub fn get_task(&self, params: TaskParams) -> TaskResult<TaskFfi> {
        Ok(self
            .require_task(&params)?
            .snapshot(false, true, &self.config))
    }

    /// 暂停引擎中的任务，并保存暂停状态。
    pub fn pause_task(&mut self, params: TaskParams) -> TaskResult<()> {
        let task = self.require_task(&params)?;
        match task.status {
            Status::Deleting => Err(failed("任务正在删除")),
            Status::Completed | Status::Paused => Ok(()),
            _ => self.set_status(task, Status::Paused),
        }
    }

    /// 继续任务时恢复为队列中，等待调度。
    pub fn resume_task(&mut self, params: TaskParams) -> TaskResult<()> {
        let task = self.require_task(&params)?;
        match task.status {
            Status::Deleting => Err(failed("任务正在删除")),
            Status::Completed | Status::Queued | Status::Downloading | Status::Resolving => Ok(()),
            _ => self.set_status(task, Status::Queued),
        }
    }

    /// 操作锁使用任务的主标识，磁力链接的别名也会落到同一把锁。
    pub(crate) fn operation_key(&self, params: &TaskParams) -> TaskResult<TaskKey> {
        let protocol = self.protocol(params)?;
        let id = params
            .task_id
            .as_deref()
            .ok_or_else(|| input("缺少任务标识"))?;
        let key = (
            params.app_id.clone(),
            protocol,
            if protocol == Protocol::Torrent {
                id.to_ascii_lowercase()
            } else {
                id.to_owned()
            },
        );
        if self.tasks.contains_key(&key) {
            return Ok(key);
        }
        // 混合种子的另一种哈希和已完成任务需要进一步查找。
        self.require_task(params).map(|task| task_key(&task))
    }

    fn require_task(&self, params: &TaskParams) -> TaskResult<Task> {
        let protocol = self.protocol(params)?;
        let id = params
            .task_id
            .as_deref()
            .ok_or_else(|| input("缺少任务标识"))?;
        self.find_task(&params.app_id, protocol, id)?
            .ok_or_else(|| failed("任务不存在"))
    }

    /// 仅提交任务新状态，磁盘保存失败时保留原内存记录。
    fn set_status(&mut self, mut task: Task, status: Status) -> TaskResult<()> {
        let previous = task.status;

        task.status = status;
        task.message.clear();
        task.modified_at = now().max(task.modified_at.saturating_add(1));
        self.store.save_status(&task).map_err(failed)?;
        tracing::info!(?previous, ?status, "任务状态已保存，任务 {}", task.task_id);
        let id = task_key(&task);
        self.tasks.insert(id.clone(), task);
        self.emit_task_change(&self.tasks[&id], false);
        Ok(())
    }

    /// 删除在当前调用内完成，重复发起时允许继续清理上次未完成的记录。
    pub fn delete_task(&mut self, params: TaskParams) -> TaskResult<()> {
        let mut task = self.require_task(&params)?;
        let delete_files = params.delete_files;
        let id = task_key(&task);
        // 写入删除意图，文件已删而数据库提交失败时，允许重试完成清理。
        task.delete_files = delete_files;
        task.status = Status::Deleting;
        task.modified_at = now().max(task.modified_at.saturating_add(1));
        self.store.save_status(&task).map_err(failed)?;
        self.tasks.insert(id.clone(), task.clone());
        tracing::info!(delete_files, "开始清理任务，任务 {}", task.task_id);
        if delete_files && let Err(error) = Self::delete_files(&task) {
            task.status = Status::Error;
            task.message = error.1.clone();
            match self.store.save_status(&task) {
                Ok(()) => {
                    self.tasks.insert(id.clone(), task);
                }
                Err(save_error) => {
                    tracing::error!(error = %save_error, "保存删除失败状态时出错")
                }
            }
            tracing::warn!(error = %error.1, "引擎清理任务失败，任务 {}", id.2);
            self.emit_task_change(&self.tasks[&id], false);
            return Err(error);
        }
        if let Err(error) = self.store.delete(&task) {
            tracing::error!(%error, "删除任务记录失败，任务 {}", task.task_id);
            self.emit_task_change(&task, false);
            return Err(failed(error));
        }
        self.tasks.remove(&id);
        self.emit_task_change(&task, true);
        tracing::info!(delete_files, "任务删除完成，任务 {}", task.task_id);
        Ok(())
    }

    /// 只有明确要求清理物理文件时才调用引擎。
    fn delete_files(task: &Task) -> TaskResult<()> {
        match task.protocol {
            Protocol::Http => {
                let Some(file) = task.files.first() else {
                    return Ok(());
                };
                let path = task
                    .file_path(file)
                    .ok_or_else(|| failed("任务的保存目录未解析或文件路径无效"))?;
                HttpEngine::delete_file(&path).map_err(failed)
            }
            Protocol::Torrent => TorrentEngine::delete_files(task),
        }
    }

    /// 校验调用方传入的标识，协议可由解析来源或任务标识推断。
    fn protocol(&self, params: &TaskParams) -> TaskResult<Protocol> {
        if params.app_id.trim().is_empty() {
            return Err(input("缺少 App 标识"));
        }
        Ok(params.protocol.unwrap_or_else(|| {
            if params.magnet_url.is_some()
                || params.torrent_path.is_some()
                || params.task_id.as_deref().is_some_and(is_infohash)
            {
                Protocol::Torrent
            } else {
                Protocol::Http
            }
        }))
    }

    /// 按调用方指定的 client_id 查找。引擎内部查找时传本机配置的 client_id。
    fn find_task(&self, client_id: &str, protocol: Protocol, id: &str) -> TaskResult<Option<Task>> {
        let id = if protocol == Protocol::Torrent {
            id.to_ascii_lowercase()
        } else {
            id.to_owned()
        };
        let key = (client_id.to_owned(), protocol, id);
        if let Some(task) = self.tasks.get(&key) {
            return Ok(Some(task.clone()));
        }
        if protocol == Protocol::Torrent
            && let Some(task) = self.tasks.values().find(|task| {
                task.client_id == key.0
                    && task.protocol == protocol
                    && task.extents.btih.as_deref() == Some(key.2.as_str())
            })
        {
            return Ok(Some(task.clone()));
        }
        let task = self
            .store
            .load(Some(&key.0), None, Some((protocol, &key.2)))
            .map_err(failed)?
            .into_iter()
            .next();
        Ok(task)
    }

    /// 添加新任务或更新同一任务的文件选择。保存成功后才注册和发布。
    pub fn add_task(&mut self, params: TaskParams) -> TaskResult<()> {
        let protocol = self.protocol(&params)?;
        let directory = params
            .save_path
            .as_ref()
            .filter(|path| path.is_absolute())
            .ok_or_else(|| input("添加任务必须指定绝对下载目录"))?;
        let (mut parsed, seed) = match protocol {
            Protocol::Torrent => TorrentEngine::parse_source(&params)?,
            Protocol::Http => (HttpEngine::draft_task(&params).map_err(failed)?, None),
        };
        if protocol == Protocol::Torrent
            && seed.is_none()
            && let Some(documents) = self.config.documents_dir()
        {
            TorrentEngine::restore_metadata(&mut parsed, documents);
        }
        let seed_hash = parsed.task_id.clone();
        let existing = match self.find_task(&params.app_id, protocol, &parsed.task_id)? {
            Some(task) => Some(task),
            None => match parsed.extents.btih.as_deref() {
                Some(alias) => self.find_task(&params.app_id, protocol, alias)?,
                None => None,
            },
        };
        if let Some(mut current) = existing {
            if self.stopping.contains(&task_key(&current)) {
                return Err(failed("任务正在停止"));
            }
            if current.status == Status::Deleting {
                return Err(failed("任务正在删除"));
            }
            let mut changed = false;
            if protocol == Protocol::Torrent {
                let mut updated = current.clone();
                if updated.files.is_empty() && !parsed.files.is_empty() {
                    updated.name = parsed.name;
                    updated.total_size = parsed.total_size;
                    updated.files = parsed.files;
                }
                if updated.torrent_path.is_none() && parsed.torrent_path.is_some() {
                    updated.torrent_path = parsed.torrent_path;
                }
                if let Some(selection) = params.file_selection.as_deref() {
                    Self::select_files(&mut updated, selection)?;
                }
                updated.magnet_url = params.magnet_url.or(updated.magnet_url);
                updated.extents.btih = if updated.task_id != parsed.task_id {
                    Some(parsed.task_id)
                } else {
                    parsed.extents.btih.or(updated.extents.btih)
                };
                if updated.wrapper_path.is_none() && !updated.files.is_empty() {
                    self.prepare_torrent_path(&mut updated)?;
                }
                changed = updated.wrapper_path != current.wrapper_path
                    || updated.name != current.name
                    || updated.total_size != current.total_size
                    || updated.files != current.files
                    || updated.magnet_url != current.magnet_url
                    || updated.extents.btih != current.extents.btih
                    || updated.torrent_path != current.torrent_path
                    || (seed.is_some()
                        && current.torrent_path.as_ref()
                            != Some(&TorrentLocation::new(&seed_hash)));
                if changed {
                    updated.modified_at = now().max(updated.modified_at.saturating_add(1));
                }
                if changed || seed.is_some() {
                    self.save_added_task(&mut updated, seed.map(|bytes| (seed_hash, bytes)))?;
                    // 文件选择改变时先停止旧作业，回收后按最新索引重新调度。
                    if updated.files != current.files
                        && let Some(run) = self.running.get_mut(&task_key(&updated))
                    {
                        run.requeue();
                    }
                    if updated.status != Status::Completed {
                        self.tasks.insert(task_key(&updated), updated.clone());
                    }
                    current = updated;
                }
            }
            if changed {
                self.emit_task_change(&current, false);
                tracing::info!(?protocol, "已有任务已更新，任务 {}", current.task_id);
            } else {
                tracing::debug!(?protocol, "任务已经存在，任务 {}", current.task_id);
            }
            return Ok(());
        }

        let mut task = parsed;
        let id = task_key(&task);
        task.save_path = directory.clone();
        task.directory = directory.clone();
        if protocol == Protocol::Torrent
            && let Some(selection) = params.file_selection.as_deref()
        {
            Self::select_files(&mut task, selection)?;
        }
        if protocol == Protocol::Torrent && !task.files.is_empty() {
            self.prepare_torrent_path(&mut task)?;
        }
        self.save_added_task(&mut task, seed.map(|bytes| (seed_hash, bytes)))?;
        tracing::info!(?protocol, status = ?task.status, files = task.files.len(), "新任务已保存，任务 {}", task.task_id);
        self.tasks.insert(id.clone(), task);
        self.emit_task_change(&self.tasks[&id], false);
        Ok(())
    }

    /// 先归档验证过的种子，再提交任务。提交失败时回收本次新建的副本。
    fn save_added_task(
        &mut self,
        task: &mut Task,
        seed: Option<(String, Vec<u8>)>,
    ) -> Result<(), (u8, String)> {
        let mut new_seed = None;
        if let Some((hash, bytes)) = seed {
            let location = TorrentLocation::new(&hash);
            let path = location
                .resolve(&self.config)
                .ok_or_else(|| input("Documents 目录未配置"))?;
            let directory = path.parent().ok_or_else(|| input("种子归档目录无效"))?;
            fs::create_dir_all(directory).map_err(failed)?;
            let existing = path.try_exists().map_err(failed)?;
            let mut temporary = tempfile::NamedTempFile::new_in(directory).map_err(failed)?;
            temporary.write_all(&bytes).map_err(failed)?;
            temporary.as_file().sync_all().map_err(failed)?;
            temporary.persist(&path).map_err(failed)?;
            if !existing {
                new_seed = Some(path.clone());
            }
            task.torrent_path = Some(location);
        }
        if let Err(error) = self.store.save(task) {
            if let Some(path) = new_seed {
                let _ = fs::remove_file(path);
            }
            return Err(failed(error));
        }
        Ok(())
    }

    /// 使用原始文件索引更新全量选择，计算实际待下载大小。
    fn select_files(task: &mut Task, indices: &[u32]) -> Result<(), (u8, String)> {
        let selected: std::collections::HashSet<_> = indices.iter().copied().collect();
        if !selected.is_empty()
            && task
                .files
                .iter()
                .filter(|f| selected.contains(&f.index))
                .count()
                != selected.len()
        {
            return Err(input("所选文件索引不存在"));
        }
        let mut added = false;
        let mut changed = false;
        for file in &mut task.files {
            let next = selected.is_empty() || selected.contains(&file.index);
            changed |= next != file.selected;
            added |= next && !file.selected;
            file.selected = next;
        }
        if !changed {
            return Ok(());
        }
        if !task.files.is_empty() {
            task.total_size = Some(
                task.files
                    .iter()
                    .filter(|file| file.selected)
                    .filter_map(|file| file.size)
                    .sum(),
            );
        }
        task.refresh_selected_progress();
        if added && task.status == Status::Completed {
            task.status = Status::Queued;
            task.completed_at = 0;
        }
        Ok(())
    }
}

fn is_infohash(id: &str) -> bool {
    matches!(id.len(), 40 | 64) && id.bytes().all(|byte| byte.is_ascii_hexdigit())
}

/// 验证存储的子路径只含普通路径分量。
fn valid_relative(path: &Path) -> bool {
    !path.as_os_str().is_empty()
        && path
            .components()
            .all(|part| matches!(part, std::path::Component::Normal(_)))
}

/// 返回当前 Unix 时间戳，单位为毫秒。
fn now() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::{Value, json};

    #[test]
    fn directory_listing_associates_only_matching_unfinished_files() {
        use crate::task::{SegmentStatus, TaskFile, cover};

        let temp = tempfile::tempdir().unwrap();
        let downloads = temp.path().join("download");
        let other = downloads.join("other");
        fs::create_dir_all(&other).unwrap();
        fs::write(downloads.join("same.bin"), [0; 100]).unwrap();
        fs::write(other.join("same.bin"), [0; 10]).unwrap();
        fs::write(downloads.join("finished.bin"), [0; 5]).unwrap();
        let config = Config {
            client_id: "fixture".into(),
            document_path: temp.path().to_path_buf(),
            max_concurrent_downloads: 5,
            dl_rate_limit: 0,
            max_retries: 2,
            network_type: 1,
            allow_mobile_data: false,
        };
        {
            let mut manager = Manager::new(config.clone()).unwrap();
            for (name, status) in [
                ("same.bin", Status::Paused),
                ("finished.bin", Status::Completed),
            ] {
                let id = format!("https://example.test/{name}");
                let mut task = HttpEngine::draft_task(&TaskParams {
                    app_id: "another-app".into(),
                    task_id: Some(id),
                    ..TaskParams::default()
                })
                .unwrap();
                task.status = status;
                task.save_path = temp.path().join("download");
                task.total_size = Some(100);
                task.files.push(TaskFile {
                    index: 0,
                    relative_path: name.into(),
                    size: Some(100),
                    selected: true,
                    segments: Some(cover(100, vec![0..30, 60..80])),
                });
                manager.store.save(&task).unwrap();
            }
        }

        let manager = Manager::new(config).unwrap();
        fs::create_dir(downloads.join(".bt")).unwrap();
        fs::write(downloads.join(".bt.txt"), []).unwrap();
        let listing = manager.get_files(&downloads).unwrap();
        assert!(!listing.iter().any(|file| file.name == ".bt"));
        assert!(listing.iter().any(|file| file.name == ".bt.txt"));
        let active = listing.iter().find(|file| file.name == "same.bin").unwrap();
        assert_eq!(
            active.task_id.as_deref(),
            Some("https://example.test/same.bin")
        );
        assert_eq!(active.size, Some(100));
        assert_eq!(active.downloaded, Some(50));
        assert_eq!(
            active.segments.as_ref().unwrap()[3].status,
            SegmentStatus::Pending
        );
        let completed = listing
            .iter()
            .find(|file| file.name == "finished.bin")
            .unwrap();
        assert!(completed.task_id.is_none());
        assert_eq!(completed.size, Some(5));
        let unrelated = manager.get_files(&other).unwrap().pop().unwrap();
        assert!(unrelated.task_id.is_none());
        assert_eq!(unrelated.size, Some(10));
    }

    #[test]
    fn task_save_path_is_required_and_survives_restart() {
        let temp = tempfile::tempdir().unwrap();
        let config = Config {
            client_id: "fixture".into(),
            document_path: temp.path().to_owned(),
            max_concurrent_downloads: 1,
            dl_rate_limit: 0,
            max_retries: 0,
            network_type: 1,
            allow_mobile_data: false,
        };
        let chosen = temp.path().join("chosen");
        let mut manager = Manager::new(config.clone()).unwrap();
        let mut params: TaskParams = serde_json::from_str(
            r#"{"app_id":"fixture","protocol":"http","task_id":"https://example.test/a"}"#,
        )
        .unwrap();
        assert!(manager.add_task(params.clone()).is_err());
        params.save_path = Some("relative".into());
        assert!(manager.add_task(params.clone()).is_err());
        params.save_path = Some(chosen.clone());
        manager.add_task(params.clone()).unwrap();
        let mut next = params.clone();
        next.task_id = Some("https://example.test/b".into());
        next.save_path = Some(temp.path().join("download"));
        manager.add_task(next.clone()).unwrap();
        drop(manager);
        let manager = Manager::new(config).unwrap();
        assert_eq!(manager.require_task(&params).unwrap().directory, chosen);
        assert_eq!(
            manager.require_task(&next).unwrap().directory,
            temp.path().join("download")
        );
    }

    #[test]
    fn interrupted_deletion_can_be_retried_after_restart() {
        let temp = tempfile::tempdir().unwrap();
        let config = Config {
            client_id: "fixture".into(),
            document_path: temp.path().to_owned(),
            max_concurrent_downloads: 1,
            dl_rate_limit: 0,
            max_retries: 0,
            network_type: 1,
            allow_mobile_data: false,
        };
        let params = TaskParams {
            app_id: config.client_id.clone(),
            save_path: Some(temp.path().join("download")),
            protocol: Some(Protocol::Http),
            task_id: Some("https://example.test/interrupted".into()),
            ..Default::default()
        };
        let mut manager = Manager::new(config.clone()).unwrap();
        manager.add_task(params.clone()).unwrap();
        let mut task = manager.require_task(&params).unwrap();
        task.status = Status::Deleting;
        manager.store.save_status(&task).unwrap();
        drop(manager);
        let mut manager = Manager::new(config).unwrap();
        assert_eq!(manager.require_task(&params).unwrap().status, Status::Error);
        manager.delete_task(params.clone()).unwrap();
        assert!(manager.require_task(&params).is_err());
    }

    #[test]
    fn startup_only_keeps_unfinished_tasks_in_memory() {
        let temp = tempfile::tempdir().unwrap();
        let config = Config {
            client_id: "fixture".into(),
            document_path: temp.path().to_path_buf(),
            max_concurrent_downloads: 5,
            dl_rate_limit: 0,
            max_retries: 2,
            network_type: 1,
            allow_mobile_data: false,
        };
        let params = |id: &str| TaskParams {
            app_id: config.client_id.clone(),
            save_path: Some(temp.path().join("download")),
            protocol: Some(Protocol::Http),
            task_id: Some(id.to_owned()),
            ..TaskParams::default()
        };
        let finished = "https://example.test/finished";
        let active = "https://example.test/active";
        {
            let mut manager = Manager::new(config.clone()).unwrap();
            manager.add_task(params(active)).unwrap();
            let mut task = HttpEngine::draft_task(&params(finished)).unwrap();
            task.status = Status::Completed;
            task.save_path = temp.path().join("download");
            manager.store.save(&task).unwrap();
            let mut independent = HttpEngine::draft_task(&TaskParams {
                app_id: "another-app".into(),
                ..params(active)
            })
            .unwrap();
            independent.status = Status::Paused;
            independent.save_path = temp.path().join("download");
            manager.store.save(&independent).unwrap();
            independent.task_id = "https://example.test/another-completed".into();
            independent.status = Status::Completed;
            manager.store.save(&independent).unwrap();
        }

        let mut manager = Manager::new(config.clone()).unwrap();
        assert_eq!(manager.tasks.len(), 2);
        assert_eq!(
            manager.get_task(params(active)).unwrap().status,
            Status::Queued.code()
        );
        let local = manager
            .find_task(&manager.config.client_id, Protocol::Http, active)
            .unwrap()
            .unwrap();
        assert_eq!(local.status, Status::Queued);
        let foreign = TaskParams {
            app_id: "another-app".into(),
            ..params(active)
        };
        assert_eq!(
            manager.get_task(foreign.clone()).unwrap().status,
            Status::Paused.code()
        );
        manager.resume_task(foreign.clone()).unwrap();
        assert_eq!(
            manager.get_task(foreign).unwrap().status,
            Status::Queued.code()
        );
        let foreign_completed = TaskParams {
            app_id: "another-app".into(),
            ..params("https://example.test/another-completed")
        };
        assert_eq!(
            manager.get_task(foreign_completed).unwrap().status,
            Status::Completed.code()
        );
        let listing = manager.list_tasks().unwrap();
        assert_eq!(listing.len(), 4);
        assert_eq!(
            listing
                .iter()
                .filter(|task| task.app_id == "another-app")
                .count(),
            2
        );
        let detail = manager.get_task(params(finished)).unwrap();
        assert_eq!(detail.status, Status::Completed.code());
        manager.add_task(params(finished)).unwrap();
        assert_eq!(
            manager.get_task(params(finished)).unwrap().status,
            Status::Completed.code()
        );
        assert!(!manager.tasks.values().any(|task| task.task_id == finished));
        manager.delete_task(params(finished)).unwrap();
        assert!(manager.get_task(params(finished)).is_err());
        assert_eq!(manager.list_tasks().unwrap().len(), 3);
    }

    /// 验证原始文件索引、文件选择、重复添加和入队持久化。
    #[test]
    fn parsed_torrent_is_saved_and_queued_once() {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path();
        let documents = root.join("Documents");
        fs::create_dir_all(root).unwrap();
        let payload = b"d4:infod5:filesld6:lengthi1e4:pathl5:a.txteed4:attr1:p6:lengthi31e4:pathl4:.pad2:31eed6:lengthi2e4:pathl5:b.txteee4:name7:example12:piece lengthi64e6:pieces20:00000000000000000000ee";
        let parsed = TorrentEngine::parse_bytes(&TaskParams::default(), payload, false).unwrap();
        let id = parsed.task_id;
        assert_eq!(
            parsed
                .files
                .iter()
                .map(|file| file.index)
                .collect::<Vec<_>>(),
            vec![0, 2]
        );
        let relative = format!("torrent/{id}.torrent");
        let source = root.join("picked.torrent");
        fs::write(&source, payload).unwrap();
        let mut config = Config {
            client_id: "fixture".into(),
            document_path: documents.clone(),
            max_concurrent_downloads: 5,
            dl_rate_limit: 0,
            max_retries: 2,
            network_type: 1,
            allow_mobile_data: false,
        };
        let mut manager = Manager::new(config.clone()).unwrap();
        let identity = TaskParams {
            save_path: Some(documents.join("download")),
            app_id: "fixture".into(),
            protocol: Some(Protocol::Torrent),
            task_id: Some(id.clone()),
            ..TaskParams::default()
        };
        let params = TaskParams {
            torrent_path: Some(source.clone()),
            file_selection: Some(vec![2]),
            ..identity.clone()
        };
        assert!(
            manager
                .add_task(TaskParams {
                    task_id: Some("a".repeat(40)),
                    ..params.clone()
                })
                .is_err()
        );
        assert!(!documents.join("torrent").exists());
        manager.add_task(params.clone()).unwrap();
        let added = manager.get_task(identity.clone()).unwrap();
        assert_eq!(added.status, 4);
        assert_eq!(added.total_size, Some(2));
        assert_eq!(fs::read(documents.join(&relative)).unwrap(), payload);
        // 旧作业只下载了索引 0，当前选择已变成索引 2，不可标记为完成。
        let key = manager.operation_key(&identity).unwrap();
        manager
            .apply_run(
                &key,
                scheduler::FinishedRun::Torrent {
                    result: Ok(true),
                    selected: vec![0],
                    done: 1,
                },
                None,
            )
            .unwrap();
        let current = &manager.tasks[&key];
        assert_eq!(current.status, Status::Queued);
        assert!(!current.files[0].selected && current.files[1].selected);
        assert_eq!(current.total_done, 0);
        let mut choice = current.clone();
        choice.bt_file_progress = vec![1, 0, 1];
        Manager::select_files(&mut choice, &[0, 2]).unwrap();
        assert_eq!((choice.total_size, choice.total_done), (Some(3), 2));
        Manager::select_files(&mut choice, &[2]).unwrap();
        assert_eq!((choice.total_size, choice.total_done), (Some(2), 1));
        manager.pause_task(params.clone()).unwrap();
        let updated_seed = [b"d8:announce8:http://x".as_slice(), &payload[1..]].concat();
        fs::write(&source, &updated_seed).unwrap();
        manager.add_task(params).unwrap();
        assert_eq!(manager.get_task(identity.clone()).unwrap().status, 1);
        assert_eq!(fs::read(documents.join(&relative)).unwrap(), updated_seed);
        fs::remove_file(&source).unwrap();
        let magnet = format!("magnet:?xt=urn:btih:{id}");
        manager
            .add_task(TaskParams {
                magnet_url: Some(magnet),
                ..identity.clone()
            })
            .unwrap();
        assert_eq!(manager.tasks.len(), 1);
        manager.resume_task(identity.clone()).unwrap();
        drop(manager);
        let db = rusqlite::Connection::open(config.work_dir().unwrap().join("db/tasks.sqlite3"))
            .unwrap();
        let saved: String = db
            .query_row("SELECT torrent_path FROM tasks", [], |row| row.get(0))
            .unwrap();
        assert_eq!(
            serde_json::from_str::<Value>(&saved).unwrap(),
            json!({
                "sandbox_torrent_path": "document", "wrapper_path": "torrent", "file_path": format!("{id}.torrent"),
            })
        );
        drop(db);
        let moved_documents = root.join("Moved Documents");
        fs::rename(&documents, &moved_documents).unwrap();
        config.document_path = moved_documents.clone();
        TaskStore::open(&moved_documents.join("application/db"))
            .unwrap()
            .prepare_paths(&moved_documents, true)
            .unwrap();
        let mut manager = Manager::new(config.clone()).unwrap();
        let task = &manager.tasks[&(String::from("fixture"), Protocol::Torrent, id.clone())];
        assert_eq!(task.status, Status::Queued);
        assert_eq!(task.files[1].index, 2);
        assert_eq!(task.directory, moved_documents.join("download"));
        let resolved = task
            .torrent_path
            .as_ref()
            .unwrap()
            .resolve(&manager.config)
            .unwrap();
        assert_eq!(resolved, moved_documents.join(&relative));
        assert_eq!(
            TorrentEngine::parse_task(&TaskParams {
                torrent_path: Some(resolved.clone()),
                ..Default::default()
            })
            .unwrap()
            .task_id,
            id
        );
        manager
            .delete_task(TaskParams {
                delete_files: true,
                ..identity.clone()
            })
            .unwrap();
        assert!(manager.tasks.is_empty());
        let chosen = root.join("Custom Download");
        let magnet = TaskParams {
            save_path: Some(chosen.clone()),
            magnet_url: Some(format!("magnet:?xt=urn:btih:{id}")),
            ..identity.clone()
        };
        let (preview, archive) = manager.prepare_parse(magnet.clone()).unwrap()().unwrap();
        assert_eq!(preview.files.len(), 2);
        assert_eq!(archive, Some(moved_documents.join(&relative)));
        manager.add_task(magnet.clone()).unwrap();
        let added = manager.require_task(&identity).unwrap();
        assert_eq!(added.directory, chosen);
        assert_eq!(
            added
                .torrent_path
                .as_ref()
                .and_then(|location| location.resolve(&manager.config)),
            Some(moved_documents.join(&relative))
        );

        fs::write(moved_documents.join(&relative), b"invalid seed").unwrap();
        let (preview, archive) = manager.prepare_parse(magnet).unwrap()().unwrap();
        assert!(preview.files.is_empty());
        assert!(archive.is_none());
        assert!(!moved_documents.join(&relative).exists());
    }
}
