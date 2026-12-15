//! BT 引擎负责解析下载来源、控制原生会话，并将事件和文件进度转换为 Rust 数据。
use std::{
    ffi::{CStr, CString, c_char, c_void},
    fs,
    path::PathBuf,
    ptr::NonNull,
};

use crate::{
    manager::{TaskResult, failed, input, task::Task},
    task::{Protocol, TaskFile, TaskParams},
};

/// 解析和按 infohash 查询共用的返回值。独占 owner，不能复制。
#[repr(C)]
struct LibTorrentTask {
    /// 任务的十六进制 infohash，读取磁力元数据时沿用已有任务 ID。
    id: *const c_char,
    /// 种子名称或磁力链接中的显示名称，可能为空。
    name: *const c_char,
    /// 已排除填充文件的连续数组。
    files: *const LibTorrentTaskFile,
    file_count: usize,
    /// 可供归档的磁力元数据，长度为零时不可解引用。
    torrent: *const u8,
    torrent_size: usize,
    /// C++ 分配的存储对象，空指针表示调用失败。
    owner: *mut c_void,
}

#[repr(C)]
struct LibTorrentTaskFile {
    /// 相对于任务保存目录的路径，字符串由原生元数据持有。
    path: *const c_char,
    /// 文件大小，单位为字节。
    size: u64,
    /// 种子中的原始文件编号，跳过填充文件后可能不连续。
    index: u32,
}

/// 与 C++ StopMode 对齐。暂停和重加只移除句柄，用户删除才清理文件。
#[derive(Clone, Copy)]
#[repr(u8)]
enum StopMode {
    Pause = 0,
    DeletePartfile = 1,
    DeleteFiles = 2,
}

unsafe extern "C" {
    // 创建 session
    fn lib_bt_open(ratio: i32, error: *mut c_char, capacity: usize) -> *mut c_void;

    // 释放 session
    fn lib_bt_close(session: *mut c_void);

    // 向 session 中添加任务
    fn lib_bt_load(
        engine: *mut c_void,
        infohash: *const c_char,
        source: *const c_char,
        magnet: bool,
        hint: *const c_char,
        directory: *const c_char,
        error: *mut c_char,
        capacity: usize,
    ) -> i32;

    // 继续任务
    fn lib_bt_resume(
        engine: *mut c_void,
        infohash: *const c_char,
        directory: *const c_char,
        selected: *const u32,
        count: usize,
        error: *mut c_char,
        capacity: usize,
    ) -> i32;

    // 按 infohash 获取任务名称、文件列表和可归档的种子字节。
    fn lib_task_file(
        engine: *mut c_void,
        infohash: *const c_char,
        error: *mut c_char,
        capacity: usize,
    ) -> LibTorrentTask;
    // 读取每个文件已经校验的字节区间。
    fn lib_bt_file_segments(
        engine: *mut c_void,
        hash: *const c_char,
        result: *mut Batch<FileRange>,
        error: *mut c_char,
        capacity: usize,
    ) -> i32;
    // 按任务标识停止，返回 0 表示没有可操作的原生存储。
    fn lib_bt_stop(
        engine: *mut c_void,
        infohash: *const c_char,
        mode: StopMode,
        directory: *const c_char,
        error: *mut c_char,
        capacity: usize,
    ) -> i32;
    // 没有可操作的句柄时只清理该任务的跨文件分片。
    fn lib_bt_remove_partfile(
        directory: *const c_char,
        infohash: *const c_char,
        archive: *const c_char,
        error: *mut c_char,
        capacity: usize,
    ) -> i32;
    fn lib_bt_pause_all(engine: *mut c_void, error: *mut c_char, capacity: usize) -> i32;
    // 获取一批已到达的事件。
    fn lib_bt_poll(
        engine: *mut c_void,
        result: *mut Batch<BtEvent>,
        error: *mut c_char,
        capacity: usize,
    ) -> i32;
    // 更新上下行速率上限和分享倍率。
    fn lib_bt_configure(
        engine: *mut c_void,
        rate: i32,
        ratio: i32,
        error: *mut c_char,
        capacity: usize,
    ) -> i32;
    // 解析磁力链接或种子原文，返回完整任务信息。
    fn lib_torrent_parse(
        data: *const u8,
        size: usize,
        magnet: bool,
        restore_v2: bool,
        error: *mut c_char,
        capacity: usize,
    ) -> LibTorrentTask;
    fn lib_torrent_free(owner: *mut c_void);
}

impl Drop for LibTorrentTask {
    fn drop(&mut self) {
        if !self.owner.is_null() {
            unsafe { lib_torrent_free(self.owner) };
        }
    }
}

/// 本次查询返回的只读集合。持有期间可以继续操作 session，离开作用域时由 C++ 释放。
#[repr(C)]
pub(crate) struct Batch<T> {
    /// 原生数组的首地址，空批次允许为空指针。
    data: *const T,
    /// 数组元素个数。
    count: usize,
    /// 持有数组的 C++ vector，释放时要传回这个指针。
    owner: *mut c_void,
    /// 由 C++ 提供的释放函数，空批次无需释放。
    release: Option<unsafe extern "C" fn(*mut c_void)>,
}

impl<T> Batch<T> {
    /// 构造空的输出参数，交给原生函数填充。
    fn empty() -> Self {
        Self {
            data: std::ptr::null(),
            count: 0,
            owner: std::ptr::null_mut(),
            release: None,
        }
    }

    /// 借用批次中的数据，不复制数组。
    pub fn items(&self) -> &[T] {
        // 即使长度为零，from_raw_parts 也要求指针非空。
        if self.count == 0 {
            return &[];
        }
        // 原生 vector 已移交给本批次，切片不能超过 self 的生命周期。
        unsafe { std::slice::from_raw_parts(self.data, self.count) }
    }
}

impl<T> Drop for Batch<T> {
    fn drop(&mut self) {
        if let Some(release) = self.release {
            unsafe { release(self.owner) };
        }
    }
}

/// 与原生 EventKind 和 BtEvent 一一对应，批次内没有指向 libtorrent 的指针。
#[derive(Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub(crate) enum EventKind {
    /// 更新进度和速率，任务状态由 Rust 调度器推进。
    Progress = 0,
    /// 已选内容下载完成，句柄可能仍在做种。
    Completed = 1,
    /// 阻止任务继续执行的错误。
    Error = 2,
}

#[derive(Clone, Copy)]
#[repr(C)]
pub(crate) struct BtEvent {
    /// 40 位 v1 或 64 位 v2 十六进制字符串，末尾预留空字符。
    infohash: [c_char; 65],
    /// 错误消息缓冲区，仅在错误事件中读取。
    error: [c_char; 512],
    /// 事件类型，与 C++ 枚举值一致。
    pub kind: EventKind,
    /// 已选内容中已完成的字节数。
    pub done: u64,
    /// 已选内容的总字节数。
    pub wanted: u64,
    /// 下载有效数据速率，单位为字节每秒。
    pub down: i32,
    /// 上传有效数据速率，单位为字节每秒。
    pub up: i32,
}

impl BtEvent {
    /// 原生层提供以空字符结尾的十六进制 infohash。
    pub fn infohash(&self) -> String {
        read_string(self.infohash.as_ptr())
    }

    /// 把原生错误消息复制为 Rust 字符串。
    pub fn message(&self) -> String {
        read_string(self.error.as_ptr())
    }
}

#[repr(C)]
struct FileRange {
    /// 区间所属文件在种子中的原始编号。
    index: u32,
    /// 文件内起始字节偏移，包含该位置。
    start: u64,
    /// 文件内结束字节偏移，不包含该位置。
    end: u64,
}

/// 根据已校验区间更新文件进度，只返回需要持久化的文件编号。
fn apply_ranges(files: &mut [TaskFile], ranges: &[FileRange]) -> Vec<u32> {
    let mut changed = Vec::new();
    // 文件和区间按原始编号升序排列，共用一个迭代器即可顺序匹配。
    let mut ranges = ranges.iter().peekable();
    for file in files {
        let Some(size) = file.size else { continue };
        let mut downloaded = Vec::new();
        while let Some(range) = ranges.next_if(|r| r.index <= file.index) {
            if range.index == file.index {
                downloaded.push(range.start..range.end);
            }
        }
        // 原生层只返回已校验的区间，空隙由 cover 补成待下载区间。
        let segments = crate::task::cover(size, downloaded);
        if file.segments.as_ref() != Some(&segments) {
            file.segments = Some(segments);
            changed.push(file.index);
        }
    }
    changed
}

/// 将任务 ID 转为以空字符结尾的 C 字符串。
fn native_infohash(task: &Task) -> TaskResult<CString> {
    CString::new(task.task_id.as_str()).map_err(failed)
}

/// 校验最终保存目录，防止包装目录被替换为文件或符号链接。
fn directory(task: &Task) -> TaskResult<CString> {
    let root = &task.directory;
    if !root.is_absolute() {
        return Err(input("BT 下载目录无效"));
    }
    if task
        .wrapper_path
        .as_ref()
        .is_some_and(|p| !p.as_os_str().is_empty())
        && fs::symlink_metadata(root).is_ok_and(|m| !m.is_dir())
    {
        return Err(failed("BT 包装目录已被替换"));
    }
    CString::new(root.to_str().ok_or_else(|| input("BT 目录不是 UTF-8"))?).map_err(failed)
}

/// FFI 返回负数表示失败，零表示继续等待，正数表示操作已完成。
fn checked(call: impl FnOnce(*mut c_char, usize) -> i32) -> TaskResult<bool> {
    let mut error = [0; 512];
    match call(error.as_mut_ptr(), error.len()) {
        n if n < 0 => Err(native_failure(&error)),
        n => Ok(n > 0),
    }
}

/// 把磁力元数据保存为种子文件，供下次加载任务时复用。
fn archive_metadata(metadata: &LibTorrentTask, archive: &std::path::Path) -> TaskResult<()> {
    if metadata.torrent_size == 0 {
        return Err(failed("未取得可归档的磁力元数据"));
    }
    // 写盘期间 metadata 持有种子原文，无需再复制一份。
    let bytes = unsafe { std::slice::from_raw_parts(metadata.torrent, metadata.torrent_size) };
    let directory = archive.parent().ok_or_else(|| failed("种子归档目录无效"))?;
    fs::create_dir_all(directory).map_err(failed)?;
    // 在目标目录写完临时文件再替换归档，避免下次读到半份种子。
    let mut temporary = tempfile::NamedTempFile::new_in(directory).map_err(failed)?;
    std::io::Write::write_all(&mut temporary, bytes).map_err(failed)?;
    temporary.as_file().sync_all().map_err(failed)?;
    temporary.persist(archive).map_err(failed)?;
    Ok(())
}

/// 把原生错误缓冲区转换为任务错误。
fn native_failure(error: &[c_char]) -> (u8, String) {
    failed(read_string(error.as_ptr()))
}

/// 复制有效的 C 字符串，遇到无效 UTF-8 时使用替代字符。
fn read_string(value: *const c_char) -> String {
    unsafe { CStr::from_ptr(value) }
        .to_string_lossy()
        .into_owned()
}

/// 复制原生文件列表，默认全选，保留种子中的原始编号。
fn read_files(metadata: &LibTorrentTask) -> Vec<TaskFile> {
    // 磁力预览可能只有 infohash，空数组的指针不能用于构造切片。
    if metadata.file_count == 0 {
        return Vec::new();
    }
    let files = unsafe { std::slice::from_raw_parts(metadata.files, metadata.file_count) };
    files
        .iter()
        .map(|file| TaskFile {
            index: file.index,
            relative_path: PathBuf::from(read_string(file.path)),
            size: Some(file.size),
            selected: true,
            segments: None,
        })
        .collect()
}

/// 只持有原生引擎，所有任务句柄和切换目录的异步结果归 C++ 管理。
#[derive(Default)]
pub(crate) struct TorrentEngine {
    /// 首次调度前为 None，引擎销毁时释放会话。
    engine: Option<NonNull<c_void>>,
}

// 所有访问均由 Manager 独占串行执行，不允许多线程共享裸指针。
unsafe impl Send for TorrentEngine {}

impl Drop for TorrentEngine {
    fn drop(&mut self) {
        if let Some(engine) = self.engine.take() {
            unsafe { lib_bt_close(engine.as_ptr()) };
        }
    }
}

impl TorrentEngine {
    /// 首次调度才初始化原生引擎。新建任务本轮只获取元数据，不放行正文。
    pub(crate) fn load(
        &mut self,
        task: &Task,
        config: &crate::manager::Config,
    ) -> TaskResult<bool> {
        if self.engine.is_none() {
            let mut error = [0; 512];
            let ptr =
                unsafe { lib_bt_open(config.seed_ratio_limit, error.as_mut_ptr(), error.len()) };
            self.engine = Some(NonNull::new(ptr).ok_or_else(|| native_failure(&error))?);
            self.configure(config)?;
        }
        let infohash = native_infohash(task)?;
        let root = directory(task)?;
        // 优先加载归档种子，否则用磁力链接获取元数据。
        let seed = task.torrent_path.as_ref().and_then(|p| p.resolve(config));
        let magnet = seed.is_none();
        let source = seed
            .as_deref()
            .and_then(std::path::Path::to_str)
            .or(task.magnet_url.as_deref())
            .ok_or_else(|| input("缺少 BT 下载来源"))?;
        let source = CString::new(source).map_err(failed)?;
        // 使用归档种子时，原磁力链接仍可提供 peer 地址。
        let hint = task
            .magnet_url
            .as_deref()
            .map(CString::new)
            .transpose()
            .map_err(failed)?;
        checked(|err, len| unsafe {
            lib_bt_load(
                self.ptr(),
                infohash.as_ptr(),
                source.as_ptr(),
                magnet,
                hint.as_ref().map_or(std::ptr::null(), |url| url.as_ptr()),
                root.as_ptr(),
                err,
                len,
            )
        })
    }

    /// 取得已创建的会话指针，仅在 load 初始化后使用。
    fn ptr(&self) -> *mut c_void {
        self.engine.expect("已加载 BT 引擎").as_ptr()
    }

    /// 收到 Progress 且文件列表为空时，按 infohash 读取文件并按需归档种子。
    pub(crate) fn load_files(
        &self,
        task: &mut Task,
        config: &crate::manager::Config,
    ) -> TaskResult<()> {
        use crate::manager::task::TorrentLocation;
        let infohash = native_infohash(task)?;
        let mut error = [0; 512];
        let meta = unsafe {
            lib_task_file(
                self.ptr(),
                infohash.as_ptr(),
                error.as_mut_ptr(),
                error.len(),
            )
        };
        if meta.owner.is_null() {
            return Err(native_failure(&error));
        }
        if meta.file_count == 0 {
            return Err(failed("种子没有可下载文件"));
        }
        task.name = read_string(meta.name);
        task.files = read_files(&meta);
        task.total_size = Some(task.files.iter().filter_map(|f| f.size).sum());
        if task.torrent_path.is_some() {
            return Ok(());
        }
        let location = TorrentLocation::new(&task.task_id);
        let path = location
            .resolve(config)
            .ok_or_else(|| input("种子归档目录无效"))?;
        match archive_metadata(&meta, &path) {
            Ok(()) => task.torrent_path = Some(location),
            Err((_, error)) => {
                tracing::warn!(%error,"磁力元数据归档失败，本次下载继续，任务 {}",task.task_id)
            }
        }
        Ok(())
    }

    /// 仅在最终路径已持久化后调用。路径切换尚未完成时返回 false。
    pub(crate) fn resume(&self, task: &Task) -> TaskResult<bool> {
        let infohash = native_infohash(task)?;
        let root = directory(task)?;
        let selected: Vec<_> = task
            .files
            .iter()
            .filter(|f| f.selected)
            .map(|f| f.index)
            .collect();
        // 包装路径为 None 表示尚未判重，空路径表示已确认无需包装。
        if selected.is_empty() || task.wrapper_path.is_none() {
            return Err(input("BT 文件或路径未确认"));
        }
        checked(|err, len| unsafe {
            lib_bt_resume(
                self.ptr(),
                infohash.as_ptr(),
                root.as_ptr(),
                selected.as_ptr(),
                selected.len(),
                err,
                len,
            )
        })
    }

    /// None 表示暂时取不到位图，Some 中的列表为空表示文件进度没有变化。
    pub(crate) fn update_segments(&self, task: &mut Task) -> TaskResult<Option<Vec<u32>>> {
        let hash = native_infohash(task)?;
        let mut ranges = Batch::empty();
        if !checked(|err, len| unsafe {
            lib_bt_file_segments(self.ptr(), hash.as_ptr(), &mut ranges, err, len)
        })? {
            return Ok(None);
        }
        Ok(Some(apply_ranges(&mut task.files, ranges.items())))
    }

    /// 暂停并移除句柄，保留正文与分片。下次调度重新加载并校验已有数据。
    pub(crate) fn pause(&self, task: &Task) -> TaskResult<()> {
        self.stop(task, StopMode::Pause, None).map(|_| ())
    }

    /// 禁止移动网络时也要移除正在做种的已完成任务。
    pub(crate) fn pause_all(&self) -> TaskResult<()> {
        if let Some(engine) = self.engine {
            checked(|err, len| unsafe { lib_bt_pause_all(engine.as_ptr(), err, len) })?;
        }
        Ok(())
    }

    /// 删除请求提交成功即返回，不订阅文件删除通知。
    pub(crate) fn delete(&self, task: &Task, config: &crate::manager::Config) -> TaskResult<()> {
        let mode = if task.delete_files {
            StopMode::DeleteFiles
        } else {
            StopMode::DeletePartfile
        };
        // 未判重的磁力任务没有自己的保存路径，不能把初始目录交给原生层删除。
        let root = task
            .wrapper_path
            .as_ref()
            .and_then(|_| directory(task).ok());
        if self.stop(task, mode, root.as_ref())? {
            return Ok(());
        }

        // 暂停、重启或做种结束后没有句柄，无需为清理文件而重建任务。
        if let Some(directory) = root {
            let archive = task
                .torrent_path
                .as_ref()
                .and_then(|p| p.resolve(config))
                .and_then(|p| CString::new(p.to_str()?).ok());
            let infohash = native_infohash(task)?;
            if let Err((_, reason)) = checked(|err, len| unsafe {
                lib_bt_remove_partfile(
                    directory.as_ptr(),
                    infohash.as_ptr(),
                    archive
                        .as_ref()
                        .map_or(std::ptr::null(), |path| path.as_ptr()),
                    err,
                    len,
                )
            }) {
                tracing::warn!(%reason, "BT 分片清理未完成，任务 {}", task.task_id);
            }
        }
        if task.delete_files
            && let Err((_, reason)) = Self::delete_files(task)
        {
            tracing::warn!(%reason, "BT 文件清理未完成，任务 {}", task.task_id);
        }
        Ok(())
    }

    fn stop(&self, task: &Task, mode: StopMode, root: Option<&CString>) -> TaskResult<bool> {
        let Some(engine) = self.engine else {
            return Ok(false);
        };
        let infohash = native_infohash(task)?;
        checked(|err, len| unsafe {
            lib_bt_stop(
                engine.as_ptr(),
                infohash.as_ptr(),
                mode,
                root.map_or(std::ptr::null(), |path| path.as_ptr()),
                err,
                len,
            )
        })
    }

    /// 每轮从 session 取一次事件，所有记录共用同一批次。
    pub(crate) fn poll(&self) -> TaskResult<Batch<BtEvent>> {
        let mut batch = Batch::empty();
        if let Some(engine) = self.engine {
            checked(|err, len| unsafe { lib_bt_poll(engine.as_ptr(), &mut batch, err, len) })?;
        }
        Ok(batch)
    }

    /// 会话尚未创建时，首次调度会直接读取最新配置。
    pub(crate) fn configure(&self, config: &crate::manager::Config) -> TaskResult<()> {
        if let Some(engine) = self.engine {
            checked(|err, len| unsafe {
                lib_bt_configure(
                    engine.as_ptr(),
                    config.dl_rate_limit.min(i32::MAX as u64) as i32,
                    config.seed_ratio_limit,
                    err,
                    len,
                )
            })?;
        }
        Ok(())
    }

    /// 预览阶段读取种子或磁力链接，返回完整任务结构。
    pub fn parse_task(params: &TaskParams) -> TaskResult<Task> {
        Self::parse_source(params).map(|(task, _)| task)
    }

    /// 返回任务及解析过的种子原文，供添加时归档。磁力链接暂时没有种子原文。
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
        let previous = task
            .torrent_path
            .take()
            .filter(|location| *location != primary);
        // 先尝试已记录的归档，再尝试按当前任务 ID 命名的归档。
        for location in previous.into_iter().chain(std::iter::once(primary)) {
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

    /// 解析种子字节或磁力链接，并核对预览阶段传入的任务 ID。
    pub(super) fn parse_bytes(params: &TaskParams, bytes: &[u8], magnet: bool) -> TaskResult<Task> {
        // 首次解析优先 v1。App 从 v2 磁力预览切换到归档文件时，仍需校验原 v2 ID。
        let restore_v2 = !magnet && params.task_id.as_ref().is_some_and(|id| id.len() == 64);
        let mut error = [0; 512];
        let metadata = unsafe {
            lib_torrent_parse(
                bytes.as_ptr(),
                bytes.len(),
                magnet,
                restore_v2,
                error.as_mut_ptr(),
                error.len(),
            )
        };
        if metadata.owner.is_null() {
            return Err(input(format!(
                "libtorrent 解析失败：{}",
                read_string(error.as_ptr())
            )));
        }
        let id = read_string(metadata.id);
        if let Some(expected) = &params.task_id
            && !id.eq_ignore_ascii_case(expected)
        {
            return Err(input("种子或磁力链接与预览时的 infohash 不一致"));
        }
        let name = read_string(metadata.name);
        let name = if name.is_empty() { id.clone() } else { name };
        let mut task = Task::draft(params, Protocol::Torrent, id, name);
        task.files = read_files(&metadata);
        task.total_size =
            (!task.files.is_empty()).then(|| task.files.iter().filter_map(|file| file.size).sum());
        tracing::info!(magnet, files = task.files.len(), size = ?task.total_size, "libtorrent 解析完成，任务 {}", task.task_id);
        Ok(task)
    }

    /// 停止正文作业后，只清理任务的文件及空目录。
    fn delete_files(task: &Task) -> TaskResult<()> {
        // 未确认保存路径时，目录下的同名文件可能属于其他任务。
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
            // 从内向外尝试删除空目录，保留下载根目录和非空目录。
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

/// 文件已经不存在时也视为清理成功。
fn remove_file_if_present(path: &std::path::Path) -> TaskResult<()> {
    match fs::remove_file(path) {
        Ok(()) => Ok(()),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(error) => Err(failed(error)),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn file_array_preserves_indices_across_padding() {
        // 中间的填充文件占用编号 1，Rust 只应拿到两个真实文件。
        let seed = concat!(
            "d4:infod5:filesl",
            "d6:lengthi4096e4:pathl1:aee",
            "d4:attr1:p6:lengthi12288e4:pathl4:.pad5:12288ee",
            "d6:lengthi1e4:pathl1:bee",
            "e4:name4:pair12:piece lengthi16384e6:pieces40:",
            "1234567890123456789012345678901234567890ee"
        );
        let task =
            TorrentEngine::parse_bytes(&TaskParams::default(), seed.as_bytes(), false).unwrap();
        // 此时原生结果已释放，路径和名称仍可由 Rust 独立读取。
        assert_eq!(task.name, "pair");
        assert_eq!(task.total_size, Some(4097));
        assert_eq!(task.files.len(), 2);
        assert_eq!(task.files[0].index, 0);
        assert_eq!(task.files[1].index, 2);
        assert!(task.files[0].relative_path.ends_with("a"));
        assert!(task.files[1].relative_path.ends_with("b"));
    }

    #[test]
    fn magnet_without_files_is_distinct_from_parse_failure() {
        let params = TaskParams::default();
        let magnet = b"magnet:?xt=urn:btih:2091747a16babfbfd87a6e557d96f3004767cf6b";
        let task = TorrentEngine::parse_bytes(&params, magnet, true).unwrap();
        assert!(task.files.is_empty());
        assert_eq!(task.total_size, None);
        assert!(TorrentEngine::parse_bytes(&params, b"invalid", false).is_err());
    }
}
