//! 使用 libtorrent 解析种子和磁力链接，转换为 Rust 自有任务。
use std::{
    ffi::{CStr, CString, c_char, c_void},
    fs,
    path::PathBuf,
    ptr::NonNull,
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, Ordering},
    },
    time::{Duration, Instant},
};

use crate::{
    http::CancellationToken,
    manager::{TaskResult, failed, input, task::Task},
    task::{Protocol, TaskFile, TaskParams},
};

#[repr(C)]
struct FileView {
    path: *const c_char,
    size: u64,
    index: u32,
}

unsafe extern "C" {
    fn dw_bt_open(error: *mut c_char, capacity: usize) -> *mut c_void;
    fn dw_bt_close(session: *mut c_void);
    fn dw_bt_add(
        session: *mut c_void,
        source: *const c_char,
        magnet: bool,
        magnet_hint: *const c_char,
        directory: *const c_char,
        selected: *const u32,
        count: usize,
        error: *mut c_char,
        capacity: usize,
    ) -> *mut c_void;
    fn dw_bt_poll(
        torrent: *mut c_void,
        result: *mut NativeStatus,
        metadata: *mut *mut c_void,
        error: *mut c_char,
        capacity: usize,
    ) -> i32;
    fn dw_bt_metadata_bytes(metadata: *const c_void, size: *mut usize) -> *const u8;
    fn dw_bt_file_progress(torrent: *mut c_void, bytes: *mut u64, count: usize) -> i32;
    fn dw_bt_move(
        session: *mut c_void,
        torrent: *mut c_void,
        path: *const c_char,
        error: *mut c_char,
        capacity: usize,
    ) -> i32;
    fn dw_bt_move_result(
        session: *mut c_void,
        torrent: *mut c_void,
        error: *mut c_char,
        capacity: usize,
    ) -> i32;
    fn dw_bt_enable_download(
        torrent: *mut c_void,
        selected: *const u32,
        count: usize,
        error: *mut c_char,
        capacity: usize,
    ) -> i32;
    fn dw_bt_tracker_error(
        session: *mut c_void,
        torrent: *mut c_void,
        code: *mut c_char,
        capacity: usize,
    ) -> i32;
    fn dw_bt_remove(session: *mut c_void, torrent: *mut c_void) -> i32;
    fn dw_bt_rate(session: *mut c_void, rate: i32);
    fn dw_torrent_parse(
        data: *const u8,
        size: usize,
        magnet: bool,
        error: *mut c_char,
        capacity: usize,
    ) -> *mut c_void;
    fn dw_torrent_id(metadata: *const c_void) -> *const c_char;
    fn dw_torrent_v1(metadata: *const c_void) -> *const c_char;
    fn dw_torrent_name(metadata: *const c_void) -> *const c_char;
    fn dw_torrent_file_count(metadata: *const c_void) -> usize;
    fn dw_torrent_file(metadata: *const c_void, index: usize) -> FileView;
    fn dw_torrent_free(metadata: *mut c_void);
}

/// 原生元数据只在转换期间存活。路径和名称在释放前复制到 Rust。
struct Metadata(NonNull<c_void>);

impl Drop for Metadata {
    fn drop(&mut self) {
        unsafe { dw_torrent_free(self.0.as_ptr()) };
    }
}

#[derive(Default)]
pub(crate) struct LiveTorrent {
    pub(crate) rates: Option<(f64, f64)>,
    pub(crate) file_progress: Option<Vec<u64>>,
    pub(crate) path_request: Option<TorrentPathRequest>,
    pub(crate) started: bool,
}

/// 引擎只接收本次运行所需的路径和文件索引，任务记录由 Manager 维护。
pub(crate) struct TorrentPlan {
    pub task_id: String,
    magnet_url: Option<String>,
    directory: PathBuf,
    wrapped: bool,
    pub selected: Vec<u32>,
    last_index: Option<u32>,
    empty: bool,
}

impl From<&Task> for TorrentPlan {
    fn from(task: &Task) -> Self {
        Self {
            task_id: task.task_id.clone(),
            magnet_url: task.magnet_url.clone(),
            directory: task.directory.clone(),
            wrapped: task
                .wrapper_path
                .as_ref()
                .is_some_and(|path| !path.as_os_str().is_empty()),
            selected: task
                .files
                .iter()
                .filter(|file| file.selected)
                .map(|file| file.index)
                .collect(),
            last_index: task.files.iter().map(|file| file.index).max(),
            empty: task.total_size == Some(0),
        }
    }
}

pub(crate) struct TorrentPathRequest {
    pub name: String,
    pub files: Vec<TaskFile>,
    pub archived: bool,
    pub reply: tokio::sync::oneshot::Sender<TaskResult<TorrentPlan>>,
}

#[derive(Default)]
#[repr(C)]
struct NativeStatus {
    done: u64,
    wanted: u64,
    stage: i32,
    peers: i32,
    seeds: i32,
    download_rate: i32,
    upload_rate: i32,
}

impl NativeStatus {
    fn stage_name(&self) -> &'static str {
        match self.stage {
            1 => "校验文件",
            2 => "等待元数据",
            3 => "下载",
            4 => "完成",
            _ => "等待",
        }
    }
}

struct Session(NonNull<c_void>);
// libtorrent 的 session API 支持跨线程调用，Arc 确保会话晚于所有作业销毁。
unsafe impl Send for Session {}
unsafe impl Sync for Session {}

impl Drop for Session {
    fn drop(&mut self) {
        unsafe { dw_bt_close(self.0.as_ptr()) };
    }
}

struct ActiveTorrent {
    session: Arc<Session>,
    handle: Option<NonNull<c_void>>,
}

// 句柄只由一个下载作业持有，可在 Tokio 工作线程之间移动。
unsafe impl Send for ActiveTorrent {}

impl ActiveTorrent {
    fn as_ptr(&self) -> *mut c_void {
        self.handle.expect("运行中的 BT 作业持有句柄").as_ptr()
    }

    fn remove(&mut self) -> i32 {
        self.handle.take().map_or(0, |handle| unsafe {
            dw_bt_remove(self.session.0.as_ptr(), handle.as_ptr())
        })
    }
}

impl Drop for ActiveTorrent {
    fn drop(&mut self) {
        self.remove();
    }
}

pub(crate) struct TorrentDownload {
    session: Arc<Session>,
}

pub(crate) enum TorrentSource {
    Seed(PathBuf),
    Magnet { archive: PathBuf },
}

impl TorrentDownload {
    pub(crate) async fn run(
        self,
        task: &mut TorrentPlan,
        cancel: CancellationToken,
        written: Arc<AtomicU64>,
        live: Arc<Mutex<LiveTorrent>>,
        source: TorrentSource,
    ) -> TaskResult<bool> {
        if cancel.is_cancelled() {
            return Ok(false);
        }
        let (source, archive) = match &source {
            TorrentSource::Seed(path) => (path.to_str(), None),
            TorrentSource::Magnet { archive } => {
                (task.magnet_url.as_deref(), Some(archive.as_path()))
            }
        };
        let magnet = archive.is_some();
        let source =
            CString::new(source.ok_or_else(|| input("缺少可用的 BT 下载来源"))?).map_err(failed)?;
        let hint = task
            .magnet_url
            .as_deref()
            .and_then(|url| CString::new(url).ok());
        // 磁力任务先使用配置的保存路径，元数据到达后再确认是否需要包装目录。
        let root = task.directory.as_path();
        fs::create_dir_all(root).map_err(failed)?;
        if task.wrapped && !fs::symlink_metadata(root).map_err(failed)?.is_dir() {
            return Err(failed("BT 包装目录已被替换"));
        }
        let directory = CString::new(
            root.to_str()
                .ok_or_else(|| input("BT 下载目录无法转为 UTF-8"))?,
        )
        .map_err(failed)?;
        let selected = task.selected.clone();
        tracing::info!(
            source = if magnet { "magnet" } else { "torrent" },
            selected_files = selected.len(),
            "正在加入 libtorrent 会话，任务 {}",
            task.task_id
        );
        let mut error = [0; 512];
        // 添加种子和移除任务可能等待 native 会话，放到阻塞线程。
        let mut active = tokio::task::spawn_blocking(move || {
            let handle = unsafe {
                dw_bt_add(
                    self.session.0.as_ptr(),
                    source.as_ptr(),
                    magnet,
                    hint.as_ref().map_or(std::ptr::null(), |hint| hint.as_ptr()),
                    directory.as_ptr(),
                    selected.as_ptr(),
                    selected.len(),
                    error.as_mut_ptr(),
                    error.len(),
                )
            };
            let handle = NonNull::new(handle).ok_or_else(|| native_failure(&error))?;
            Ok::<_, (u8, String)>(ActiveTorrent {
                session: self.session,
                handle: Some(handle),
            })
        })
        .await
        .map_err(failed)??;

        tracing::info!("已加入 libtorrent 会话，任务 {}", task.task_id);
        let result = Self::poll(task, &cancel, &written, &live, &mut active, archive).await;
        let cleanup = tokio::task::spawn_blocking(move || active.remove())
            .await
            .map_err(failed)?;
        match cleanup {
            0 => tracing::info!(
                done = written.load(Ordering::Relaxed),
                "BT 作业已从会话移除，任务 {}",
                task.task_id
            ),
            1 => tracing::warn!(
                done = written.load(Ordering::Relaxed),
                "未收到 BT 暂停确认，已请求移除作业，任务 {}",
                task.task_id
            ),
            _ => {
                tracing::error!("BT 作业移除失败，任务 {}", task.task_id);
                return result.and(Err(failed("BT 作业移除失败")));
            }
        }
        result
    }

    async fn poll(
        task: &mut TorrentPlan,
        cancel: &CancellationToken,
        written: &AtomicU64,
        live: &Mutex<LiveTorrent>,
        active: &mut ActiveTorrent,
        mut archive: Option<&std::path::Path>,
    ) -> TaskResult<bool> {
        let mut last_stage = None;
        // 按错误码分别限频，避免多个 Tracker 交替失败时刷屏。
        let mut tracker_reports = std::collections::HashMap::<String, Instant>::new();
        let report_interval = Duration::from_secs(300);
        let mut last_report = Instant::now();
        let mut last_sample = None;
        let mut previous_progress = Vec::new();
        loop {
            let mut status = NativeStatus::default();
            let state;
            let mut metadata_ready = None;
            {
                let mut files = std::ptr::null_mut();
                let mut error = [0; 512];
                state = unsafe {
                    dw_bt_poll(
                        active.as_ptr(),
                        &mut status,
                        if archive.is_some() {
                            &mut files
                        } else {
                            std::ptr::null_mut()
                        },
                        error.as_mut_ptr(),
                        error.len(),
                    )
                };
                if state < 0 {
                    return Err(native_failure(&error));
                }
                if let Some(files) = NonNull::new(files) {
                    let files = Metadata(files);
                    let archive = archive.expect("磁力探测拥有归档路径");
                    let name = read_string(unsafe { dw_torrent_name(files.0.as_ptr()) });
                    let archived = archive_metadata(&files, archive);
                    metadata_ready = Some((name, read_files(&files), archived.is_ok()));
                    match archived {
                        Ok(()) => {
                            tracing::info!("磁力元数据已归档，任务 {}", task.task_id);
                        }
                        Err((_, error)) => {
                            tracing::warn!(%error, "磁力元数据归档失败，本次下载继续，任务 {}", task.task_id);
                        }
                    }
                }
            }
            if let Some((name, files, archived)) = metadata_ready {
                let (reply, confirmed) = tokio::sync::oneshot::channel();
                live.lock()
                    .unwrap_or_else(|error| error.into_inner())
                    .path_request = Some(TorrentPathRequest {
                    name,
                    files,
                    archived,
                    reply,
                });
                let planned = tokio::select! {
                    biased;
                    _ = cancel.cancelled() => return Ok(false),
                    result = confirmed => result.map_err(failed)??,
                };
                if planned.directory != task.directory
                    && !Self::reset_save_path(&planned, cancel, active).await?
                {
                    return Ok(false);
                }
                *task = planned;
                if !Self::activate_download(task, cancel, live, active)? {
                    return Ok(false);
                }
                archive = None;
                continue;
            }
            let mut tracker_code = [0; 96];
            let failures = unsafe {
                dw_bt_tracker_error(
                    active.session.0.as_ptr(),
                    active.as_ptr(),
                    tracker_code.as_mut_ptr(),
                    tracker_code.len(),
                )
            };
            if failures > 0 {
                let code = read_string(tracker_code.as_ptr());
                if tracker_reports
                    .get(&code)
                    .is_none_or(|last| last.elapsed() >= report_interval)
                {
                    tracing::warn!(%code, failures, "BT Tracker 请求失败，任务 {}", task.task_id);
                    tracker_reports.insert(code, Instant::now());
                }
            }

            live.lock().unwrap_or_else(|e| e.into_inner()).rates = Some((
                f64::from(status.download_rate.max(0)),
                f64::from(status.upload_rate.max(0)),
            ));
            written.store(status.done, Ordering::Relaxed);
            if last_stage != Some(status.stage) || last_report.elapsed() >= report_interval {
                tracing::info!(
                    stage = status.stage_name(),
                    peers = status.peers,
                    seeds = status.seeds,
                    downloaded = status.done,
                    total = status.wanted,
                    bytes_per_second = status.download_rate,
                    upload_bytes_per_second = status.upload_rate,
                    "BT 状态，任务 {}",
                    task.task_id
                );
                last_stage = Some(status.stage);
                last_report = Instant::now();
            }
            if state == 1
                && last_sample
                    .is_none_or(|sample: Instant| sample.elapsed() >= Duration::from_secs(1))
            {
                last_sample = Some(Instant::now());
                if let Some(last) = task.last_index {
                    let mut bytes = vec![0; last as usize + 1];
                    let sampled = unsafe {
                        dw_bt_file_progress(active.as_ptr(), bytes.as_mut_ptr(), bytes.len())
                    };
                    if sampled == 0 && bytes != previous_progress {
                        previous_progress = bytes.clone();
                        live.lock()
                            .unwrap_or_else(|error| error.into_inner())
                            .file_progress = Some(bytes);
                    }
                }
            }
            if state == 2 && archive.is_none() && (status.wanted != 0 || task.empty) {
                return Ok(true);
            }
            tokio::select! {
                _ = cancel.cancelled() => {
                    tracing::info!("收到 BT 停止信号，任务 {}", task.task_id);
                    return Ok(false);
                },
                _ = tokio::time::sleep(Duration::from_millis(250)) => {}
            }
        }
    }

    /// 仅在重名时变更路径，等待 libtorrent 确认后再允许正文下载。
    async fn reset_save_path(
        task: &TorrentPlan,
        cancel: &CancellationToken,
        active: &mut ActiveTorrent,
    ) -> TaskResult<bool> {
        if cancel.is_cancelled() {
            return Ok(false);
        }
        let path = CString::new(
            task.directory
                .to_str()
                .ok_or_else(|| input("BT 下载目录无法转为 UTF-8"))?,
        )
        .map_err(failed)?;
        let mut error = [0; 512];
        if unsafe {
            dw_bt_move(
                active.session.0.as_ptr(),
                active.as_ptr(),
                path.as_ptr(),
                error.as_mut_ptr(),
                error.len(),
            )
        } < 0
        {
            return Err(native_failure(&error));
        }
        tracing::info!(path = %task.directory.display(), "正在切换 BT 下载路径，任务 {}", task.task_id);
        let deadline = Instant::now() + Duration::from_secs(15);
        loop {
            if cancel.is_cancelled() {
                return Ok(false);
            }
            match unsafe {
                dw_bt_move_result(
                    active.session.0.as_ptr(),
                    active.as_ptr(),
                    error.as_mut_ptr(),
                    error.len(),
                )
            } {
                -1 => return Err(native_failure(&error)),
                1 => break,
                _ if Instant::now() >= deadline => return Err(failed("等待 BT 下载路径切换超时")),
                _ => {}
            }
            tokio::select! {
                _ = cancel.cancelled() => return Ok(false),
                _ = tokio::time::sleep(Duration::from_millis(50)) => {}
            }
        }
        Ok(true)
    }

    fn activate_download(
        task: &TorrentPlan,
        cancel: &CancellationToken,
        live: &Mutex<LiveTorrent>,
        active: &mut ActiveTorrent,
    ) -> TaskResult<bool> {
        let mut error = [0; 512];
        let mut activation = live.lock().unwrap_or_else(|error| error.into_inner());
        if cancel.is_cancelled() {
            return Ok(false);
        }
        let selected = &task.selected;
        if unsafe {
            dw_bt_enable_download(
                active.as_ptr(),
                selected.as_ptr(),
                selected.len(),
                error.as_mut_ptr(),
                error.len(),
            )
        } < 0
        {
            return Err(native_failure(&error));
        }
        activation.started = true;
        tracing::info!("BT 下载路径已确认，已放行正文，任务 {}", task.task_id);
        Ok(true)
    }
}

fn archive_metadata(metadata: &Metadata, archive: &std::path::Path) -> TaskResult<()> {
    let mut length = 0;
    let bytes = unsafe { dw_bt_metadata_bytes(metadata.0.as_ptr(), &mut length) };
    if length == 0 {
        return Err(failed("未取得可归档的磁力元数据"));
    }
    let bytes = unsafe { std::slice::from_raw_parts(bytes, length) };
    let directory = archive.parent().ok_or_else(|| failed("种子归档目录无效"))?;
    fs::create_dir_all(directory).map_err(failed)?;
    let mut temporary = tempfile::NamedTempFile::new_in(directory).map_err(failed)?;
    std::io::Write::write_all(&mut temporary, bytes).map_err(failed)?;
    temporary.as_file().sync_all().map_err(failed)?;
    temporary.persist(archive).map_err(failed)?;
    Ok(())
}

fn native_failure(error: &[c_char]) -> (u8, String) {
    failed(read_string(error.as_ptr()))
}

fn read_string(value: *const c_char) -> String {
    unsafe { CStr::from_ptr(value) }
        .to_string_lossy()
        .into_owned()
}

fn read_files(metadata: &Metadata) -> Vec<TaskFile> {
    let ptr = metadata.0.as_ptr();
    (0..unsafe { dw_torrent_file_count(ptr) })
        .map(|index| {
            let file = unsafe { dw_torrent_file(ptr, index) };
            TaskFile {
                index: file.index,
                relative_path: PathBuf::from(read_string(file.path)),
                size: Some(file.size),
                selected: true,
                segments: None,
            }
        })
        .collect()
}

#[derive(Default)]
pub(crate) struct TorrentEngine {
    session: Option<Arc<Session>>,
    download_rate_limit: u64,
}

impl TorrentEngine {
    pub fn set_rate(&mut self, download_rate_limit: u64) {
        self.download_rate_limit = download_rate_limit;
        if let Some(session) = &self.session {
            unsafe { dw_bt_rate(session.0.as_ptr(), self.native_rate()) };
        }
    }

    fn native_rate(&self) -> i32 {
        self.download_rate_limit.min(i32::MAX as u64) as i32
    }

    /// 在首个 BT 任务调度时创建共享会话。
    pub(crate) fn start_task(&mut self) -> TaskResult<TorrentDownload> {
        if self.session.is_none() {
            let mut error = [0; 512];
            let session = unsafe { dw_bt_open(error.as_mut_ptr(), error.len()) };
            let session = NonNull::new(session).ok_or_else(|| native_failure(&error))?;
            unsafe { dw_bt_rate(session.as_ptr(), self.native_rate()) };
            self.session = Some(Arc::new(Session(session)));
        }
        Ok(TorrentDownload {
            session: self.session.as_ref().expect("BT 会话已初始化").clone(),
        })
    }

    /// 预览阶段读取种子或磁力链接，返回完整任务结构。
    pub fn parse_task(params: &TaskParams) -> TaskResult<Task> {
        Self::parse_source(params).map(|(task, _)| task)
    }

    /// 添加阶段归档实际解析过的同一份种子字节。
    pub fn parse_source(params: &TaskParams) -> TaskResult<(Task, Option<Vec<u8>>)> {
        match (&params.torrent_path, &params.magnet_url) {
            (Some(path), None) if path.is_absolute() => {
                let bytes =
                    fs::read(path).map_err(|error| (5, format!("读取torrent文件失败：{error}")))?;
                Ok((Self::parse_bytes(params, &bytes, false)?, Some(bytes)))
            }
            (Some(_), None) => Err(input("种子源路径必须为绝对路径")),
            (None, Some(magnet)) => Ok((Self::parse_bytes(params, magnet.as_bytes(), true)?, None)),
            _ => Err(input("请提供磁力链接或种子文件")),
        }
    }

    /// 通过磁力的 infohash 查找归档，校验内容后复用元数据，保留原任务标识。
    pub(crate) fn restore_metadata(task: &mut Task, documents: &std::path::Path) {
        use crate::manager::task::TorrentLocation;

        let primary = TorrentLocation::new(&task.task_id);
        let alternate = task.extents.btih.as_deref().map(TorrentLocation::new);
        let previous = task
            .torrent_path
            .take()
            .filter(|location| *location != primary && Some(location) != alternate.as_ref());
        for location in [previous, Some(primary), alternate].into_iter().flatten() {
            let Some(path) = location.resolve_in_documents(documents) else {
                continue;
            };
            if !path.is_file() {
                continue;
            }
            let params = TaskParams {
                app_id: task.client_id.clone(),
                task_id: Some(task.task_id.clone()),
                torrent_path: Some(path.clone()),
                ..Default::default()
            };
            match Self::parse_task(&params) {
                Ok(parsed) if !parsed.files.is_empty() => {
                    if task.files.is_empty() {
                        task.files = parsed.files;
                        task.name = parsed.name;
                        task.total_size = parsed.total_size;
                    }
                    if task.extents.btih.is_none() {
                        task.extents.btih = if task.task_id == parsed.task_id {
                            parsed.extents.btih
                        } else {
                            Some(parsed.task_id)
                        };
                    }
                    task.torrent_path = Some(location);
                    tracing::info!("已复用归档种子，任务 {}", task.task_id);
                    return;
                }
                Ok(_) => tracing::warn!("归档种子无文件，任务 {}", task.task_id),
                Err((_, error)) => {
                    tracing::warn!(%error, "归档种子不可用，将通过磁力解析，任务 {}", task.task_id);
                }
            }
            match remove_file_if_present(&path) {
                Ok(()) => {
                    tracing::info!(path = %path.display(), "已清理无效归档，任务 {}", task.task_id)
                }
                Err((_, error)) => {
                    tracing::warn!(%error, path = %path.display(), "清理无效归档失败，任务 {}", task.task_id)
                }
            }
        }
    }

    pub(super) fn parse_bytes(params: &TaskParams, bytes: &[u8], magnet: bool) -> TaskResult<Task> {
        let mut error = [0; 512];
        let metadata = unsafe {
            dw_torrent_parse(
                bytes.as_ptr(),
                bytes.len(),
                magnet,
                error.as_mut_ptr(),
                error.len(),
            )
        };
        let metadata = Metadata(NonNull::new(metadata).ok_or_else(|| {
            let reason = unsafe { CStr::from_ptr(error.as_ptr()) }.to_string_lossy();
            input(format!("libtorrent 解析失败：{reason}"))
        })?);
        let ptr = metadata.0.as_ptr();
        let id = read_string(unsafe { dw_torrent_id(ptr) });
        let v1 = read_string(unsafe { dw_torrent_v1(ptr) });
        if let Some(expected) = &params.task_id
            && !id.eq_ignore_ascii_case(expected)
            && !v1.eq_ignore_ascii_case(expected)
        {
            return Err(input("种子或磁力链接与预览时的 infohash 不一致"));
        }
        let name = read_string(unsafe { dw_torrent_name(ptr) });
        let name = if name.is_empty() { id.clone() } else { name };
        let mut task = Task::draft(params, Protocol::Torrent, id, name);
        task.extents.btih = (!v1.is_empty()).then_some(v1);
        task.files = read_files(&metadata);
        task.total_size =
            (!task.files.is_empty()).then(|| task.files.iter().filter_map(|file| file.size).sum());
        tracing::info!(magnet, files = task.files.len(), size = ?task.total_size, "libtorrent 解析完成，任务 {}", task.task_id);
        Ok(task)
    }

    /// 停止正文作业后，只清理任务的文件及空目录。
    pub fn delete_files(task: &Task) -> TaskResult<()> {
        if task.wrapper_path.is_none() {
            return Ok(());
        }
        if task.directory.as_os_str().is_empty() {
            return Err(input("BT 下载目录未解析"));
        }
        if task
            .wrapper_path
            .as_ref()
            .is_some_and(|path| !path.as_os_str().is_empty())
            && fs::symlink_metadata(&task.directory).is_ok_and(|metadata| !metadata.is_dir())
        {
            return Err(failed("BT 包装目录已被替换"));
        }
        for file in task.files.iter().filter(|file| file.selected) {
            let Some(path) = task.file_path(file) else {
                continue;
            };
            // 不沿种子路径中的符号链接删除文件。
            if path
                .ancestors()
                .skip(1)
                .take_while(|parent| *parent != task.directory)
                .any(|parent| fs::symlink_metadata(parent).is_ok_and(|meta| !meta.is_dir()))
            {
                continue;
            }
            remove_file_if_present(&path)?;
            for parent in path
                .ancestors()
                .skip(1)
                .take_while(|parent| *parent != task.directory)
            {
                let _ = fs::remove_dir(parent);
            }
        }
        if task
            .wrapper_path
            .as_ref()
            .is_some_and(|path| !path.as_os_str().is_empty())
        {
            let _ = fs::remove_dir(&task.directory);
        }
        Ok(())
    }
}

fn remove_file_if_present(path: &std::path::Path) -> TaskResult<()> {
    match fs::remove_file(path) {
        Ok(()) => Ok(()),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(error) => Err(failed(error)),
    }
}
