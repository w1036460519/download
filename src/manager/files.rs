//! 文件系统列表与本机任务进度的关联。
use super::{Manager, Status, TaskFileFfi, TaskResult, failed, input, valid_relative};
use std::{
    collections::HashMap,
    fs,
    path::{Path, PathBuf},
};

impl Manager {
    /// 枚举实际存在的目录项，并附加当前内存任务对应的文件进度。
    pub fn get_files(&self, directory: &Path) -> TaskResult<Vec<TaskFileFfi>> {
        if directory.as_os_str().is_empty() {
            return Err(input("目录不能为空"));
        }
        let canonical_directory = fs::canonicalize(directory).map_err(failed)?;
        let mut task_files = HashMap::new();
        let mut canonical_roots = HashMap::new();
        for task in self.tasks.values().filter(|task| {
            task.client_id == self.config.client_id
                && !matches!(task.status, Status::Completed | Status::Deleting)
        }) {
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
}
