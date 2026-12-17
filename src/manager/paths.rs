//! 在同一个目录中为 HTTP 和 BT 预留不冲突的下载路径。
use super::{Manager, Protocol, Task, TaskResult, failed, valid_relative};
use std::{
    fs::{self, OpenOptions},
    io::ErrorKind,
    path::{Path, PathBuf},
};

impl Manager {
    /// 首次确认下载路径。之后重新调度继续使用已持久化的目录。
    pub(super) fn prepare_torrent_path(&self, task: &mut Task) -> TaskResult<()> {
        if task.directory.as_os_str().is_empty() {
            return Err(failed("下载目录不可用"));
        }
        self.check_download_root(&task.directory)?;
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
            if path_entry_exists(&path).map_err(failed)? || self.download_path_reserved(&path) {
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
            for index in 1_u64.. {
                let wrapper = PathBuf::from(format!("{base} ({index})"));
                let path = task.directory.join(&wrapper);
                if path_entry_exists(&path).map_err(failed)? || self.download_path_reserved(&path) {
                    continue;
                }
                task.directory = path;
                task.wrapper_path = crate::task::WrapperPath::Wrapped(wrapper);
                break;
            }
        } else {
            task.wrapper_path = crate::task::WrapperPath::Original;
        }
        tracing::info!(path = %task.directory.display(), "BT 下载路径已分配，任务 {}", task.task_id);
        Ok(())
    }

    /// 父目录已被占用时，给子文件追加编号也无法解决冲突。
    pub(super) fn check_download_root(&self, directory: &Path) -> TaskResult<()> {
        if self.tasks.values().any(|other| {
            other.client_id == self.config.client_id
                && !other.directory.as_os_str().is_empty()
                && other.wrapper_path.wrapped()
                && directory.starts_with(&other.directory)
        }) {
            return Err(super::input("所选目录位于其他未完成任务的包装目录内"));
        }
        Ok(())
    }

    /// 数据库已确认但尚未写盘的文件或包装目录也占用候选路径。
    pub(super) fn download_path_reserved(&self, path: &Path) -> bool {
        let overlaps = |saved: &Path| saved.starts_with(path) || path.starts_with(saved);
        self.tasks.values().any(|other| {
            if other.client_id != self.config.client_id
                || other.directory.as_os_str().is_empty()
                || (other.protocol == Protocol::Torrent && other.wrapper_path.pending())
            {
                return false;
            }
            (other.wrapper_path.wrapped() && overlaps(&other.directory))
                || other
                    .files
                    .iter()
                    .any(|file| other.file_path(file).is_some_and(|saved| overlaps(&saved)))
        })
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
pub(super) fn reserve_file(
    directory: &Path,
    name: &Path,
    reserved: impl Fn(&Path) -> bool,
) -> std::io::Result<PathBuf> {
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
        if reserved(&path) {
            continue;
        }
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
