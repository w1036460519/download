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
    manager::{
        TaskResult, failed, input,
        task::{Status, Task},
    },
    task::{EngineControl, Protocol, TaskFile, TaskParams, cover},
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
    fn dw_bt_file_progress(torrent: *mut c_void, bytes: *mut u64, count: usize) -> i32;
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
    pub(crate) metadata: Option<(String, Vec<TaskFile>)>,
    pub(crate) file_progress: Option<Vec<u64>>,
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

impl TorrentDownload {
    pub(crate) async fn run(
        self,
        task: &mut Task,
        cancel: CancellationToken,
        written: Arc<AtomicU64>,
        live: Arc<Mutex<LiveTorrent>>,
    ) -> TaskResult<()> {
        if cancel.is_cancelled() {
            return Ok(());
        }
        let magnet = task.resolved_torrent_path.is_none();
        let source = if let Some(path) = &task.resolved_torrent_path {
            path.to_str()
        } else {
            task.magnet_url.as_deref()
        }
        .ok_or_else(|| input("缺少可用的 BT 下载来源"))?;
        let source = CString::new(source).map_err(failed)?;
        let directory = CString::new(
            task.directory
                .to_str()
                .ok_or_else(|| input("BT 下载目录无法转为 UTF-8"))?,
        )
        .map_err(failed)?;
        let selected: Vec<_> = task
            .files
            .iter()
            .filter(|file| file.selected)
            .map(|file| file.index)
            .collect();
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
        let result = Self::poll(task, &cancel, &written, &live, &mut active).await;
        let cleanup = tokio::task::spawn_blocking(move || active.remove())
            .await
            .map_err(failed)?;
        match cleanup {
            0 => tracing::info!(
                done = task.total_done,
                "BT 作业已从会话移除，任务 {}",
                task.task_id
            ),
            1 => tracing::warn!(
                done = task.total_done,
                "未收到 BT 暂停确认，已请求移除作业，任务 {}",
                task.task_id
            ),
            _ => tracing::error!("BT 作业移除失败，任务 {}", task.task_id),
        }
        result
    }

    async fn poll(
        task: &mut Task,
        cancel: &CancellationToken,
        written: &AtomicU64,
        live: &Mutex<LiveTorrent>,
        active: &mut ActiveTorrent,
    ) -> TaskResult<()> {
        let mut last_stage = None;
        let mut last_tracker_error = None;
        let mut last_report = Instant::now();
        let mut last_sample = None;
        loop {
            let mut status = NativeStatus::default();
            let state;
            {
                let mut files = std::ptr::null_mut();
                let mut error = [0; 512];
                state = unsafe {
                    dw_bt_poll(
                        active.as_ptr(),
                        &mut status,
                        if task.files.is_empty() {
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
                    let name = read_string(unsafe { dw_torrent_name(files.0.as_ptr()) });
                    task.name = name;
                    task.files = read_files(&files);
                    live.lock()
                        .unwrap_or_else(|error| error.into_inner())
                        .metadata = Some((task.name.clone(), task.files.clone()));
                    tracing::info!(
                        files = task.files.len(),
                        "已获取 BT 元数据，任务 {}",
                        task.task_id
                    );
                }
            }
            if state > 0 {
                task.status = Status::Downloading;
                task.total_size = Some(
                    task.files
                        .iter()
                        .filter(|file| file.selected)
                        .filter_map(|file| file.size)
                        .sum(),
                );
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
                if last_tracker_error.as_ref() != Some(&code) || (failures as u32).is_power_of_two()
                {
                    tracing::warn!(%code, failures, "BT Tracker 请求失败，任务 {}", task.task_id);
                }
                last_tracker_error = Some(code);
            }
            task.total_done = status.done;
            written.store(status.done, Ordering::Relaxed);
            if last_stage != Some(status.stage) || last_report.elapsed() >= Duration::from_secs(60)
            {
                tracing::info!(
                    stage = status.stage_name(),
                    peers = status.peers,
                    seeds = status.seeds,
                    downloaded = status.done,
                    total = status.wanted,
                    bytes_per_second = status.download_rate,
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
                if let Some(last) = task.files.iter().map(|file| file.index).max() {
                    let mut bytes = vec![0; last as usize + 1];
                    let sampled = unsafe {
                        dw_bt_file_progress(active.as_ptr(), bytes.as_mut_ptr(), bytes.len())
                    };
                    if sampled == 0 && bytes != task.bt_file_progress {
                        task.bt_file_progress = bytes.clone();
                        live.lock()
                            .unwrap_or_else(|error| error.into_inner())
                            .file_progress = Some(bytes);
                    }
                }
            }
            if state == 2 {
                for file in task.files.iter_mut().filter(|file| file.selected) {
                    file.segments = file.size.map(|size| cover(size, vec![0..size]));
                }
                task.bt_file_progress.clear();
                task.status = Status::Completed;
                return Ok(());
            }
            tokio::select! {
                _ = cancel.cancelled() => {
                    tracing::info!("收到 BT 停止信号，任务 {}", task.task_id);
                    return Ok(());
                },
                _ = tokio::time::sleep(Duration::from_millis(250)) => {}
            }
        }
    }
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
                    fs::read(path).map_err(|error| (5, format!("读取种子文件失败：{error}")))?;
                Ok((Self::parse_bytes(params, &bytes, false)?, Some(bytes)))
            }
            (Some(_), None) => Err(input("种子源路径必须为绝对路径")),
            (None, Some(magnet)) => Ok((Self::parse_bytes(params, magnet.as_bytes(), true)?, None)),
            _ => Err(input("请提供磁力链接或种子文件")),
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

    /// 调度器停止作业并收回句柄后，才允许删除其专用下载目录。
    pub fn control(task: &Task, action: EngineControl) -> TaskResult<()> {
        if matches!(action, EngineControl::Delete { delete_files: true })
            && task.wrapper_path.is_some()
        {
            if task.directory.as_os_str().is_empty() {
                return Err(input("BT 下载目录未解析"));
            }
            match fs::remove_dir_all(&task.directory) {
                Ok(()) => {}
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                Err(error) => return Err(failed(error)),
            }
        }
        Ok(())
    }
}
