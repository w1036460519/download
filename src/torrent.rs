//! 使用 libtorrent 解析种子和磁力链接，转换为 Rust 自有任务。
use std::{
    ffi::{CStr, c_char, c_void},
    fs,
    path::PathBuf,
    ptr::NonNull,
};

use crate::{
    manager::{TaskResult, input, task::Task},
    task::{EngineControl, Protocol, TaskFile, TaskParams},
};

#[repr(C)]
struct FileView {
    path: *const c_char,
    size: u64,
    index: u32,
}

unsafe extern "C" {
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
pub(crate) struct TorrentEngine {
    // 当前只解析元数据。启动 libtorrent session 时使用这里保存的配置。
    max_downloads: usize,
    download_rate_limit: u64,
}

impl TorrentEngine {
    pub fn set_limits(&mut self, max_downloads: usize, download_rate_limit: u64) {
        self.max_downloads = max_downloads;
        self.download_rate_limit = download_rate_limit;
    }

    #[allow(dead_code)] // 接入 libtorrent session 后读取现有配置。
    pub fn limits(&self) -> (usize, u64) {
        (self.max_downloads, self.download_rate_limit)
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
        let read_string = |value| {
            unsafe { CStr::from_ptr(value) }
                .to_string_lossy()
                .into_owned()
        };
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
        for index in 0..unsafe { dw_torrent_file_count(ptr) } {
            let file = unsafe { dw_torrent_file(ptr, index) };
            let relative_path = PathBuf::from(read_string(file.path));
            task.files.push(TaskFile {
                index: file.index,
                relative_path,
                size: Some(file.size),
                selected: true,
                segments: None,
            });
        }
        task.total_size =
            (!task.files.is_empty()).then(|| task.files.iter().filter_map(|file| file.size).sum());
        Ok(task)
    }

    /// 任务调度接入前没有运行中的 session，控制由管理器同步保存。
    pub fn control(_id: &str, _action: EngineControl) -> TaskResult<()> {
        Ok(())
    }
}
