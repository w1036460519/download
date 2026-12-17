//! 与 C++ 对齐的 ABI、原生内存所有权和借用边界。
use std::ffi::{CStr, c_char, c_void};

/// 解析和按 infohash 查询共用的返回值。独占 owner，不能复制。
#[repr(C)]
pub(super) struct LibTorrentTask {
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
pub(super) struct LibTorrentTaskFile {
    /// 相对于任务保存目录的路径，字符串由原生元数据持有。
    path: *const c_char,
    /// 文件大小，单位为字节。
    pub(super) size: u64,
    /// 种子中的原始文件编号，跳过填充文件后可能不连续。
    pub(super) index: u32,
}

/// 与 C++ StopMode 对齐。暂停和重加只移除句柄，用户删除才清理文件。
#[derive(Clone, Copy)]
#[repr(u8)]
pub(super) enum StopMode {
    Pause = 0,
    DeletePartfile = 1,
    DeleteFiles = 2,
}

unsafe extern "C" {
    // 创建 session
    pub(super) fn lib_bt_open(ratio: i32, error: *mut c_char, capacity: usize) -> *mut c_void;

    // 释放 session
    pub(super) fn lib_bt_close(session: *mut c_void);

    // 向 session 中添加任务
    pub(super) fn lib_bt_load(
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
    pub(super) fn lib_bt_resume(
        engine: *mut c_void,
        infohash: *const c_char,
        directory: *const c_char,
        selected: *const u32,
        count: usize,
        error: *mut c_char,
        capacity: usize,
    ) -> i32;

    // 按 infohash 获取任务名称、文件列表和可归档的种子字节。
    pub(super) fn lib_task_file(
        engine: *mut c_void,
        infohash: *const c_char,
        error: *mut c_char,
        capacity: usize,
    ) -> LibTorrentTask;
    // 读取每个文件已经校验的字节区间。
    pub(super) fn lib_bt_file_segments(
        engine: *mut c_void,
        hash: *const c_char,
        result: *mut Batch<FileRange>,
        error: *mut c_char,
        capacity: usize,
    ) -> i32;
    // 按任务标识停止，返回 0 表示没有可操作的原生存储。
    pub(super) fn lib_bt_stop(
        engine: *mut c_void,
        infohash: *const c_char,
        mode: StopMode,
        directory: *const c_char,
        error: *mut c_char,
        capacity: usize,
    ) -> i32;
    // 没有可操作的句柄时只清理该任务的跨文件分片。
    pub(super) fn lib_bt_remove_partfile(
        directory: *const c_char,
        infohash: *const c_char,
        archive: *const c_char,
        error: *mut c_char,
        capacity: usize,
    ) -> i32;
    pub(super) fn lib_bt_pause_all(engine: *mut c_void, error: *mut c_char, capacity: usize)
    -> i32;
    // 获取一批已到达的事件。
    pub(super) fn lib_bt_poll(
        engine: *mut c_void,
        result: *mut Batch<BtEvent>,
        error: *mut c_char,
        capacity: usize,
    ) -> i32;
    // 更新上下行速率上限和分享倍率。
    pub(super) fn lib_bt_configure(
        engine: *mut c_void,
        rate: i32,
        ratio: i32,
        error: *mut c_char,
        capacity: usize,
    ) -> i32;
    // 解析磁力链接或种子原文，返回完整任务信息。
    pub(super) fn lib_torrent_parse(
        data: *const u8,
        size: usize,
        magnet: bool,
        restore_v2: bool,
        error: *mut c_char,
        capacity: usize,
    ) -> LibTorrentTask;
    pub(super) fn lib_torrent_free(owner: *mut c_void);
}

impl Drop for LibTorrentTask {
    fn drop(&mut self) {
        if !self.owner.is_null() {
            // SAFETY: owner 来自原生任务，当前对象独占且仅在 Drop 中归还一次。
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
    pub(super) fn empty() -> Self {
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
        // SAFETY: 原生 vector 已移交给本批次，切片不能超过 self 的生命周期。
        unsafe { std::slice::from_raw_parts(self.data, self.count) }
    }
}

impl<T> Drop for Batch<T> {
    fn drop(&mut self) {
        if let Some(release) = self.release {
            // SAFETY: release 与 owner 由同一次调用成对提供，批次不可复制。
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
        buffer_string(&self.infohash)
    }

    /// 把原生错误消息复制为 Rust 字符串。
    pub fn message(&self) -> String {
        buffer_string(&self.error)
    }
}

#[repr(C)]
pub(super) struct FileRange {
    /// 区间所属文件在种子中的原始编号。
    pub(super) index: u32,
    /// 文件内起始字节偏移，包含该位置。
    pub(super) start: u64,
    /// 文件内结束字节偏移，不包含该位置。
    pub(super) end: u64,
}

/// 按固定缓冲区长度读取，错误消息即使被截断也不会越界。
pub(super) fn buffer_string(buffer: &[c_char]) -> String {
    // SAFETY: c_char 和 u8 的大小和对齐相同，切片借用期间缓冲区只读。
    let bytes = unsafe { std::slice::from_raw_parts(buffer.as_ptr().cast::<u8>(), buffer.len()) };
    String::from_utf8_lossy(bytes.split(|&b| b == 0).next().unwrap_or_default()).into_owned()
}

impl LibTorrentTask {
    pub(super) fn is_valid(&self) -> bool {
        !self.owner.is_null()
    }

    pub(super) fn id(&self) -> String {
        assert!(self.is_valid());
        // SAFETY: 成功时 id 是 owner 持有的以 NUL 结尾的字符串。
        unsafe { CStr::from_ptr(self.id) }
            .to_string_lossy()
            .into_owned()
    }

    pub(super) fn name(&self) -> String {
        assert!(self.is_valid());
        // SAFETY: name 来自 owner 的 std::string，即使名称为空也有终止符。
        unsafe { CStr::from_ptr(self.name) }
            .to_string_lossy()
            .into_owned()
    }

    pub(super) fn files(&self) -> &[LibTorrentTaskFile] {
        if self.file_count == 0 {
            return &[];
        }
        // SAFETY: 非空文件数组由 owner 持有，借用期间原生端不会修改或释放。
        unsafe { std::slice::from_raw_parts(self.files, self.file_count) }
    }

    pub(super) fn torrent(&self) -> &[u8] {
        if self.torrent_size == 0 {
            return &[];
        }
        // SAFETY: 非空归档字节由 owner 持有，切片生命周期受 self 限制。
        unsafe { std::slice::from_raw_parts(self.torrent, self.torrent_size) }
    }
}

impl LibTorrentTaskFile {
    pub(super) fn path(&self) -> String {
        // SAFETY: 文件项只通过任务借用，原生路径字符串在借用期间有效。
        unsafe { CStr::from_ptr(self.path) }
            .to_string_lossy()
            .into_owned()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn buffers_are_bounded_even_without_a_terminator() {
        assert_eq!(buffer_string(&[]), "");
        assert_eq!(buffer_string(&[97, 98, 0, 99]), "ab");
        assert_eq!(buffer_string(&[97, 98, 99]), "abc");
        assert_eq!(buffer_string(&[0xff_u8 as c_char]), "�");
    }
}
