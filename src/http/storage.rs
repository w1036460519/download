//! 在 Tokio 阻塞线程中完成本地文件操作。

use std::{
    fs::{File, OpenOptions},
    io::{self, Seek, SeekFrom, Write},
    path::PathBuf,
    sync::{Arc, Mutex},
};

use super::DownloadError;

// 同一文件的 seek 与 write 必须持有同一把锁。
pub(super) type SharedFile = Arc<Mutex<File>>;

/// 在阻塞线程打开或创建目标文件，按需清空已有内容。
pub(super) async fn open_file(path: PathBuf, truncate: bool) -> Result<SharedFile, DownloadError> {
    let target = path.clone();
    let file = tokio::task::spawn_blocking(move || {
        OpenOptions::new()
            .write(true)
            .create(true)
            .truncate(truncate)
            .open(target)
    })
    .await?.inspect_err(|error|{
        tracing::error!(operation="http_open",path=%path.display(),truncate,?error,"打开下载文件失败");
    })?;
    tracing::info!(operation="http_open",path=%path.display(),truncate,"打开下载文件");
    Ok(Arc::new(Mutex::new(file)))
}

/// 在阻塞线程同步文件内容和元数据，供完成或暂停时确认写入结果。
pub(super) async fn sync_file(file: SharedFile) -> Result<(), DownloadError> {
    tokio::task::spawn_blocking(move || file.lock().expect("输出文件锁").sync_all()).await??;
    Ok(())
}

/// 在阻塞线程写盘，调用方等这块写完再读取下一块正文。
pub(super) async fn write_at(
    file: &SharedFile,
    position: u64,
    chunk: impl AsRef<[u8]> + Send + 'static,
) -> Result<(), DownloadError> {
    let file = file.clone();
    tokio::task::spawn_blocking(move || -> io::Result<()> {
        let mut f = file.lock().expect("输出文件锁");
        f.seek(SeekFrom::Start(position))?;
        f.write_all(chunk.as_ref())
    })
    .await??;
    Ok(())
}
