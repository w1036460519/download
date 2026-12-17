//! 管理下载任务、持久化和引擎操作。

use std::{
    collections::HashMap,
    fs,
    io::Write,
    path::{Path, PathBuf},
};

use crate::{
    config::Config,
    error::{TaskError, TaskResult, failed, input},
    http::HttpEngine,
    storage::TaskStore,
    task::{
        Protocol, SnapshotKind, Status, Task, TaskKey, TaskParams, TorrentLocation, is_infohash,
        task_key, valid_relative,
    },
    torrent::TorrentEngine,
    transfer::{TaskFfi, TaskFileFfi},
};

mod bt;
mod files;
mod http;
mod paths;
pub(crate) mod scheduler;

/// 独占任务状态、引擎和数据库连接。
pub(crate) struct Manager {
    config: Config,
    tasks: HashMap<TaskKey, Task>,
    engine: HttpEngine,
    torrent: TorrentEngine,
    store: TaskStore,
    task_events: Option<Box<dyn Fn(TaskFfi) + Send>>,
    /// 仅 HTTP 下载需要后台作业。
    running: HashMap<TaskKey, http::Run>,
    /// 等待调度器提交的 BT 变更，按任务合并本轮发生变化的文件索引。
    bt_changes: HashMap<TaskKey, std::collections::HashSet<u32>>,
    /// 同步操作在锁外等待引擎退出期间，仍然占用任务名额。
    stopping: std::collections::HashSet<TaskKey>,
}

impl Manager {
    /// 读取持久化任务、恢复中断状态并初始化 HTTP 引擎。
    pub fn new(config: Config) -> TaskResult<Self> {
        config.validate()?;
        let work_dir = config.work_dir()?;
        let db_directory = work_dir.join("db");
        fs::create_dir_all(&db_directory).map_err(failed)?;
        fs::create_dir_all(work_dir.join("logs")).map_err(failed)?;
        let mut store = TaskStore::open(&db_directory).map_err(failed)?;
        store
            .prepare_paths(
                &config.document_path,
                cfg!(target_os = "ios"),
                &config.client_id,
            )
            .map_err(failed)?;
        let mut tasks = HashMap::new();
        let mut requeued = 0;
        for mut task in store.load_unfinished().map_err(failed)? {
            // 其他客户端的状态只供查询，本机不能恢复、清理或调度远程任务。
            if task.client_id != config.client_id {
                tasks.insert(task_key(&task), task);
                continue;
            }
            if matches!(task.status, Status::Downloading | Status::Resolving) {
                task.transition(Status::Queued);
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
        let torrent = TorrentEngine::default();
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
            bt_changes: HashMap::new(),
            stopping: Default::default(),
        })
    }

    pub fn set_task_events(&mut self, sink: Option<Box<dyn Fn(TaskFfi) + Send>>) {
        self.task_events = sink;
    }

    fn emit_task_change(&self, task: &Task, kind: SnapshotKind) {
        if let Some(sink) = &self.task_events {
            sink(task.snapshot(kind, &self.config));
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
        if self.config.dl_rate_limit != config.dl_rate_limit
            || self.config.seed_ratio_limit != config.seed_ratio_limit
        {
            self.torrent.configure(&config)?;
        }
        if self.config.network_allowed() && !config.network_allowed() {
            self.suspend_transfers()?;
        }
        self.engine.set_rate(config.dl_rate_limit);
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
            .map(|task| task.snapshot(SnapshotKind::List, &self.config))
            .collect();
        for (task, multiple_files) in self.store.list_completed().map_err(failed)? {
            if !self.tasks.contains_key(&task_key(&task)) {
                let mut summary = task.snapshot(SnapshotKind::List, &self.config);
                summary.is_directory = task.protocol == Protocol::Torrent && multiple_files;
                tasks.push(summary);
            }
        }
        tasks.sort_by_key(|task| std::cmp::Reverse(task.created_at));
        Ok(tasks)
    }

    /// 校验请求并复制 HTTP 引擎引用，实际解析由调用者在锁外执行。
    pub fn prepare_parse(
        &self,
        params: TaskParams,
    ) -> TaskResult<impl FnOnce() -> TaskResult<(Task, Option<PathBuf>)> + use<>> {
        self.require_local(&params.app_id)?;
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
        let key = self.request_key(&params)?;
        // 内存中的任务直接生成快照，避免先复制一次所有文件及其区间。
        if let Some(task) = self.tasks.get(&key) {
            return Ok(task.snapshot(SnapshotKind::Detail, &self.config));
        }
        let task = self
            .store
            .find_task(&key)
            .map_err(failed)?
            .ok_or(TaskError::NotFound)?;
        Ok(task.snapshot(SnapshotKind::Detail, &self.config))
    }

    /// 暂停引擎中的任务，并保存暂停状态。
    pub fn pause_task(&mut self, params: TaskParams) -> TaskResult<()> {
        self.require_local(&params.app_id)?;
        let task = self.require_task(&params)?;
        match task.status {
            Status::Deleting => Err(failed("任务正在删除")),
            Status::Completed | Status::Paused => Ok(()),
            _ if task.protocol == Protocol::Torrent => self.pause_torrent(task),
            _ => self.set_status(task, Status::Paused),
        }
    }

    /// 继续任务时恢复为队列中，等待调度。
    pub fn resume_task(&mut self, params: TaskParams) -> TaskResult<()> {
        self.require_local(&params.app_id)?;
        let task = self.require_task(&params)?;
        match task.status {
            Status::Deleting => Err(failed("任务正在删除")),
            Status::Completed | Status::Queued | Status::Downloading | Status::Resolving => Ok(()),
            _ => self.set_status(task, Status::Queued),
        }
    }

    /// 旧库若有两个等价 URL，仍允许按列表中的原始 ID 单独操作冲突记录。
    fn lookup_key(&self, client_id: &str, protocol: Protocol, id: &str) -> TaskResult<TaskKey> {
        let key = TaskKey::new(client_id, protocol, id);
        if protocol == Protocol::Http && key.task_id != id {
            let original = TaskKey {
                client_id: client_id.into(),
                protocol,
                task_id: id.into(),
            };
            if self.tasks.contains_key(&original)
                || self.store.contains(&original).map_err(failed)?
            {
                return Ok(original);
            }
        }
        Ok(key)
    }

    fn request_key(&self, params: &TaskParams) -> TaskResult<TaskKey> {
        let protocol = self.protocol(params)?;
        let id = params
            .task_id
            .as_deref()
            .ok_or_else(|| input("缺少任务标识"))?;
        self.lookup_key(&params.app_id, protocol, id)
    }

    /// 操作锁与任务使用同一个标识，已完成的任务可能只在数据库中。
    pub(crate) fn operation_key(&self, params: &TaskParams) -> TaskResult<TaskKey> {
        self.require_local(&params.app_id)?;
        let key = self.request_key(params)?;
        if self.tasks.contains_key(&key) || self.store.contains(&key).map_err(failed)? {
            Ok(key)
        } else {
            Err(TaskError::NotFound)
        }
    }

    /// 修改前取一份独立任务，持久化成功后再替换内存中的版本。
    fn require_task(&self, params: &TaskParams) -> TaskResult<Task> {
        let key = self.request_key(params)?;
        self.find_task(&key)?.ok_or(TaskError::NotFound)
    }

    /// 仅提交任务新状态，磁盘保存失败时保留原内存记录。
    fn set_status(&mut self, mut task: Task, status: Status) -> TaskResult<()> {
        let previous = task.status;

        task.transition(status);
        task.touch();
        self.store.save_status(&task).map_err(failed)?;
        tracing::info!(?previous, ?status, "任务状态已保存，任务 {}", task.task_id);
        let id = task_key(&task);
        self.tasks.insert(id.clone(), task);
        self.emit_task_change(&self.tasks[&id], SnapshotKind::List);
        Ok(())
    }

    /// 引擎接受删除请求后只通知一次删除，不等待 BT 的物理文件清理事件。
    pub fn delete_task(&mut self, params: TaskParams) -> TaskResult<()> {
        self.require_local(&params.app_id)?;
        let mut task = self.require_task(&params)?;
        let key = task_key(&task);
        task.delete_files = params.delete_files;
        let result = match task.protocol {
            Protocol::Torrent => self.torrent.delete(&task, &self.config),
            Protocol::Http if task.delete_files => Self::delete_http_file(&task),
            Protocol::Http => Ok(()),
        };
        if let Err(error) = result {
            self.fail_run(&key, error.to_string());
            return Err(error);
        }
        if let Err(error) = self.store.delete(&task) {
            tracing::warn!(%error, "删除任务记录失败，任务 {}", task.task_id);
        }
        self.bt_changes.remove(&key);
        self.tasks.remove(&key);
        task.transition(Status::Deleting);
        task.touch();
        self.emit_task_change(&task, SnapshotKind::Deleted);
        tracing::info!(
            delete_files = task.delete_files,
            "任务删除完成，任务 {}",
            task.task_id
        );
        Ok(())
    }

    fn delete_http_file(task: &Task) -> TaskResult<()> {
        let Some(file) = task.files.first() else {
            return Ok(());
        };
        let path = task
            .file_path(file)
            .ok_or_else(|| failed("任务的保存目录未解析或文件路径无效"))?;
        HttpEngine::delete_file(&path).map_err(failed)
    }

    /// 远程引擎接入前只允许查看其他客户端的任务。
    fn require_local(&self, client_id: &str) -> TaskResult<()> {
        if client_id.is_empty() {
            return Err(input("缺少 App 标识"));
        }
        if client_id != self.config.client_id {
            return Err(input("暂不支持操作其他客户端的任务"));
        }
        Ok(())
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
    fn find_task(&self, key: &TaskKey) -> TaskResult<Option<Task>> {
        if let Some(task) = self.tasks.get(key) {
            return Ok(Some(task.clone()));
        }
        self.store.find_task(key).map_err(failed)
    }

    /// 添加新任务或更新同一任务的文件选择。保存成功后才注册和发布。
    pub fn add_task(&mut self, params: TaskParams) -> TaskResult<()> {
        self.require_local(&params.app_id)?;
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
        // 只用解析后的任务标识查重和注册，重定向不改变任务身份。
        let key = task_key(&parsed);
        if let Some(mut updated) = self.find_task(&key)? {
            if self.stopping.contains(&key) || updated.status == Status::Deleting {
                return Err(failed("任务正在停止或删除"));
            }
            if protocol == Protocol::Http {
                return Ok(());
            }

            // 同一 infohash 只保留一条任务。先验证新的来源和文件选择，再停止原任务。
            if updated.files.is_empty() && !parsed.files.is_empty() {
                updated.name = parsed.name;
                updated.total_size = parsed.total_size;
                updated.files = parsed.files;
            }
            updated.torrent_path = parsed.torrent_path.or(updated.torrent_path);
            updated.magnet_url = params.magnet_url.or(updated.magnet_url);
            if let Some(selection) = params.file_selection.as_deref() {
                Self::select_files(&mut updated, selection)?;
            }
            if updated.wrapper_path.pending() && !updated.files.is_empty() {
                self.prepare_torrent_path(&mut updated)?;
            }
            // 包括已暂停和已完成但仍在做种的任务。不要把旧进度推给新一轮下载。
            let previous = updated.status;
            self.torrent.pause(&updated)?;
            self.bt_changes.remove(&key);
            updated.reset_torrent_progress();
            if let Err(error) = self.save_added_task(&mut updated, seed) {
                if matches!(previous, Status::Resolving | Status::Downloading) {
                    self.fail_run(&key, error.to_string());
                }
                return Err(error);
            }
            self.tasks.insert(key.clone(), updated);
            self.emit_task_change(&self.tasks[&key], SnapshotKind::List);
            tracing::info!("已重新添加 BT 任务，保留已有文件，任务 {}", key.task_id);
            return Ok(());
        }

        let mut task = parsed;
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
        self.save_added_task(&mut task, seed)?;
        tracing::info!(?protocol, status = ?task.status, files = task.files.len(), "新任务已保存，任务 {}", task.task_id);
        self.tasks.insert(key.clone(), task);
        self.emit_task_change(&self.tasks[&key], SnapshotKind::List);
        Ok(())
    }

    /// 先归档验证过的种子，再提交任务。提交失败时回收本次新建的副本。
    fn save_added_task(&mut self, task: &mut Task, seed: Option<Vec<u8>>) -> TaskResult<()> {
        let mut new_seed = None;
        if let Some(bytes) = seed {
            let location = TorrentLocation::new(&task.task_id);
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
    fn select_files(task: &mut Task, indices: &[u32]) -> TaskResult<()> {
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
        for file in &mut task.files {
            file.selected = selected.is_empty() || selected.contains(&file.index);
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
        task.bt_piece_bytes = None;
        task.refresh_selected_progress();
        Ok(())
    }
}

#[cfg(test)]
mod tests;
