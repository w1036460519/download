//! SQLite 存储由管理线程独占。每个任务及其子记录在同一事务保存。

use std::path::Path;

use rusqlite::{Connection, OptionalExtension, Row, Transaction, params};

use super::{
    Task,
    task::{Status, TorrentLocation},
};
use crate::task::{Protocol, TaskExtents, TaskFile};

type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;

/// 管理任务、文件和协议扩展的存储连接。
pub(super) struct TaskStore(Connection);

impl TaskStore {
    /// 打开任务数据库并初始化表。
    pub fn open(work_dir: &Path) -> Result<Self> {
        let mut db = Connection::open(work_dir.join("tasks.sqlite3"))?;
        db.execute_batch("PRAGMA foreign_keys = ON;")?;
        let version: u32 = db.pragma_query_value(None, "user_version", |row| row.get(0))?;
        if version > 2 {
            return Err("任务数据库版本高于当前程序支持的版本".into());
        }
        if version < 2 {
            let tx = db.transaction()?;
            if version == 1 {
                tx.execute_batch("ALTER TABLE tasks RENAME COLUMN sandbox_save_path TO save_path")?;
            } else {
                tx.execute_batch(include_str!("schema.sql"))?;
            }
            tx.pragma_update(None, "user_version", 2)?;
            tx.commit()?;
        }
        Ok(Self(db))
    }

    /// 旧版默认目录使用 document。iOS 的全部下载都保存在当前容器的固定目录。
    pub(super) fn prepare_paths(&self, documents: &Path, ios: bool, client_id: &str) -> Result<()> {
        let path = documents.join("download");
        let sql = if ios {
            "UPDATE tasks SET save_path = ?1 WHERE app_id = ?2 AND save_path <> ?1"
        } else {
            "UPDATE tasks SET save_path = ?1 WHERE app_id = ?2 AND save_path = 'document'"
        };
        self.0
            .execute(sql, params![path.to_string_lossy(), client_id])?;
        Ok(())
    }

    /// 查询任务及其文件和续传数据。App 标识为空时加载所有 App。
    pub fn load(
        &self,
        app_id: Option<&str>,
        completed: Option<bool>,
        identity: Option<(Protocol, &str)>,
    ) -> Result<Vec<Task>> {
        let protocol = identity.map(|(protocol, _)| protocol as u8);
        let id = identity.map(|(_, id)| id);
        let mut stmt = self.0.prepare(
            "SELECT id, task_id, app_id, protocol, magnet_url, torrent_path, name,
                    save_path, wrapper_path, status, total_size, total_done,
                    supports_range, download_rate_history, upload_rate_history,
                    max_download_rate, max_upload_rate, created_at, updated_at, completed_at,
                    last_error, delete_files
             FROM tasks AS t WHERE (?1 IS NULL OR app_id=?1)
               AND (?2 IS NULL OR (status = ?3) = ?2)
               AND (?4 IS NULL OR (protocol = ?4 AND task_id = ?5))",
        )?;
        let mut files = self.0.prepare(
            "SELECT file_index, relative_path, size, selected, segments
             FROM task_files WHERE task_id=?1 ORDER BY file_index",
        )?;
        let mut extents = self.0.prepare(
            "SELECT format_version, http_etag, http_content_length, bt_resume_blob
             FROM task_extents WHERE task_id=?1",
        )?;
        let mut rows = stmt.query(params![
            app_id,
            completed,
            serde_json::to_string(&Status::Completed)?,
            protocol,
            id
        ])?;
        let mut tasks = Vec::new();
        while let Some(row) = rows.next()? {
            let row_id: i64 = row.get(0)?;
            let protocol = match row.get::<_, u8>(3)? {
                0 => Protocol::Http,
                1 => Protocol::Torrent,
                _ => return Err("未知下载协议".into()),
            };
            let mut task = Task {
                task_id: row.get(1)?,
                client_id: row.get(2)?,
                protocol,
                magnet_url: row.get(4)?,
                torrent_path: row
                    .get::<_, Option<String>>(5)?
                    .as_deref()
                    .map(serde_json::from_str::<TorrentLocation>)
                    .transpose()?,
                name: row.get(6)?,
                save_path: row.get::<_, String>(7)?.into(),
                wrapper_path: row.get::<_, Option<String>>(8)?.map(Into::into),
                status: parse_json(row, 9)?,
                total_size: optional_u64(row, 10)?,
                total_done: read_u64(row, 11)?,
                bt_piece_bytes: None,
                supports_range: row.get(12)?,
                download_rate_history: parse_json(row, 13)?,
                upload_rate_history: parse_json(row, 14)?,
                max_rate: row.get(15)?,
                max_upload_rate: row.get(16)?,
                created_at: read_u64(row, 17)?,
                modified_at: read_u64(row, 18)?,
                completed_at: read_u64(row, 19)?,
                message: row.get(20)?,
                delete_files: row.get(21)?,
                directory: Default::default(),
                files: Vec::new(),

                extents: TaskExtents::default(),
                rate: -1.0,
                upload_rate: None,
                http_parts: Default::default(),
            };
            task.restore_directory();
            let mut file_rows = files.query([row_id])?;
            while let Some(file) = file_rows.next()? {
                let segments: Option<String> = file.get(4)?;
                task.files.push(TaskFile {
                    index: file.get(0)?,
                    relative_path: file.get::<_, String>(1)?.into(),
                    size: optional_u64(file, 2)?,
                    selected: file.get(3)?,
                    segments: segments.as_deref().map(serde_json::from_str).transpose()?,
                });
            }
            if let Some((version, record)) = extents
                .query_row([row_id], |row| {
                    Ok((
                        row.get::<_, u32>(0)?,
                        TaskExtents {
                            http_etag: row.get(1)?,
                            http_content_length: optional_u64(row, 2)?,
                            bt_resume_blob: row.get(3)?,
                        },
                    ))
                })
                .optional()?
            {
                if version != 1 {
                    return Err("不支持的任务恢复数据版本".into());
                }
                task.extents = record;
            }
            // 旧版前 1000 格为进度采样，最后 50 格为归档，不能直接截取前 100 格。
            for history in [
                &mut task.download_rate_history,
                &mut task.upload_rate_history,
            ] {
                if history.len() == 1050 {
                    let mut points = history.split_off(1000);
                    let end = history.iter().rposition(|&v| v >= 0.0).map_or(0, |i| i + 1);
                    let recent = &history[end.saturating_sub(50)..end];
                    points.resize(100 - recent.len(), -1.0);
                    points.extend_from_slice(recent);
                    *history = points;
                }
            }
            task.restore_parts();
            tasks.push(task);
        }
        Ok(tasks)
    }

    /// 新增或更新一个任务及其子记录。
    pub fn save(&mut self, task: &Task) -> Result<()> {
        let tx = self.0.transaction()?;
        Self::write(&tx, task)?;
        tx.commit()?;
        Ok(())
    }

    /// 进度采样不删除重建文件表。仅更新区间发生变化的文件。
    pub fn save_bt_progress(
        &mut self,
        task: &Task,
        indices: &std::collections::HashSet<u32>,
    ) -> Result<()> {
        let tx = self.0.transaction()?;
        let id: i64 = tx.query_row(
            "UPDATE tasks SET total_done=?1, updated_at=?2, download_rate_history=?3,
             upload_rate_history=?4, max_download_rate=?5, max_upload_rate=?6
             WHERE app_id=?7 AND protocol=?8 AND task_id=?9 RETURNING id",
            params![
                i64::try_from(task.total_done)?,
                i64::try_from(task.modified_at)?,
                serde_json::to_string(&task.download_rate_history)?,
                serde_json::to_string(&task.upload_rate_history)?,
                task.max_rate,
                task.max_upload_rate,
                task.client_id,
                task.protocol as u8,
                task.task_id
            ],
            |row| row.get(0),
        )?;
        if !indices.is_empty() {
            let mut update = tx.prepare_cached(
                "UPDATE task_files SET segments=?1 WHERE task_id=?2 AND file_index=?3",
            )?;
            for index in indices {
                let pos = task
                    .files
                    .binary_search_by_key(index, |f| f.index)
                    .map_err(|_| "BT 文件索引不存在")?;
                if update.execute(params![
                    serde_json::to_string(&task.files[pos].segments)?,
                    id,
                    index
                ])? != 1
                {
                    return Err("保存 BT 区间时文件不存在".into());
                }
            }
        }
        tx.commit()?;
        Ok(())
    }

    /// 纯状态切换不重写文件列表和断点。
    pub fn save_status(&self, task: &Task) -> Result<()> {
        let changed = self.0.execute(
            "UPDATE tasks SET status=?1, updated_at=?2, last_error=?3, delete_files=?4
             WHERE app_id=?5 AND protocol=?6 AND task_id=?7",
            params![
                serde_json::to_string(&task.status)?,
                i64::try_from(task.modified_at)?,
                task.message,
                task.delete_files,
                task.client_id,
                task.protocol as u8,
                task.task_id
            ],
        )?;
        if changed != 1 {
            return Err("更新状态时任务不存在".into());
        }
        Ok(())
    }

    /// 删除数据库记录，外键级联清理文件和协议扩展。
    pub fn delete(&self, task: &Task) -> Result<()> {
        self.0.execute(
            "DELETE FROM tasks WHERE app_id=?1 AND protocol=?2 AND task_id=?3",
            params![task.client_id, task.protocol as u8, task.task_id],
        )?;
        Ok(())
    }

    /// 写入同一份任务快照，保证资源校验字段和区间一起提交。
    fn write(tx: &Transaction<'_>, task: &Task) -> Result<()> {
        let row_id: i64 = tx.query_row(
            "INSERT INTO tasks (app_id, protocol, task_id, magnet_url, torrent_path, name,
             save_path, wrapper_path, status, total_size, total_done, supports_range,
             download_rate_history, upload_rate_history, max_download_rate, max_upload_rate,
             created_at, updated_at, completed_at, last_error, delete_files)
             VALUES (?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,?13,?14,?15,?16,?17,?18,?19,?20,?21)
             ON CONFLICT(app_id, protocol, task_id) DO UPDATE SET
               magnet_url=excluded.magnet_url, torrent_path=excluded.torrent_path, name=excluded.name,
               save_path=excluded.save_path, wrapper_path=excluded.wrapper_path,
               status=excluded.status, total_size=excluded.total_size, total_done=excluded.total_done,
               supports_range=excluded.supports_range, download_rate_history=excluded.download_rate_history,
               upload_rate_history=excluded.upload_rate_history, max_download_rate=excluded.max_download_rate,
               max_upload_rate=excluded.max_upload_rate, updated_at=excluded.updated_at,
               completed_at=excluded.completed_at, last_error=excluded.last_error, delete_files=excluded.delete_files
             RETURNING id",
            params![task.client_id, task.protocol as u8, task.task_id, task.magnet_url,
                task.torrent_path.as_ref().map(serde_json::to_string).transpose()?, task.name,
                task.save_path.to_string_lossy(), task.wrapper_path.as_deref().map(Path::to_string_lossy),
                serde_json::to_string(&task.status)?, task.total_size.map(i64::try_from).transpose()?, i64::try_from(task.total_done)?, task.supports_range,
                serde_json::to_string(&task.download_rate_history)?, serde_json::to_string(&task.upload_rate_history)?,
                task.max_rate, task.max_upload_rate, i64::try_from(task.created_at)?, i64::try_from(task.modified_at)?, i64::try_from(task.completed_at)?,
                task.message, task.delete_files],
            |row| row.get(0),
        )?;
        tx.execute("DELETE FROM task_files WHERE task_id=?1", [row_id])?;
        let mut insert = tx.prepare_cached(
            "INSERT INTO task_files (task_id,file_index,relative_path,size,selected,segments)
             VALUES (?1,?2,?3,?4,?5,?6)",
        )?;
        // HTTP 当前只有一个文件。BT 文件列表按原始索引整体保存。
        for file in &task.files {
            let segments = file
                .segments
                .as_ref()
                .map(serde_json::to_string)
                .transpose()?;
            insert.execute(params![
                row_id,
                file.index,
                file.relative_path.to_string_lossy(),
                file.size.map(i64::try_from).transpose()?,
                file.selected,
                segments
            ])?;
        }
        let ext = &task.extents;
        if ext.http_etag.is_some() || ext.bt_resume_blob.is_some() {
            tx.execute(
                "INSERT INTO task_extents (task_id,format_version,http_etag,
                 http_content_length,bt_resume_blob,updated_at) VALUES (?1,1,?2,?3,?4,?5)
                 ON CONFLICT(task_id) DO UPDATE SET format_version=excluded.format_version,
                 http_etag=excluded.http_etag,
                 http_content_length=excluded.http_content_length,bt_resume_blob=excluded.bt_resume_blob,
                 updated_at=excluded.updated_at",
                params![row_id, ext.http_etag, ext.http_content_length.map(i64::try_from).transpose()?,
                    ext.bt_resume_blob, i64::try_from(task.modified_at)?],
            )?;
        } else {
            tx.execute("DELETE FROM task_extents WHERE task_id=?1", [row_id])?;
        }
        Ok(())
    }
}

/// SQLite 的 INTEGER 是有符号整数，拒绝损坏记录中的负数。
fn read_u64(row: &Row<'_>, index: usize) -> rusqlite::Result<u64> {
    let value: i64 = row.get(index)?;
    u64::try_from(value).map_err(|_| rusqlite::Error::IntegralValueOutOfRange(index, value))
}

/// 未知大小保存为 NULL，已知大小使用同样的整数校验。
fn optional_u64(row: &Row<'_>, index: usize) -> rusqlite::Result<Option<u64>> {
    row.get::<_, Option<i64>>(index)?
        .map(|value| {
            u64::try_from(value).map_err(|_| rusqlite::Error::IntegralValueOutOfRange(index, value))
        })
        .transpose()
}

/// 读取以 JSON 保存的状态或速率数组。
fn parse_json<T: serde::de::DeserializeOwned>(row: &Row<'_>, index: usize) -> Result<T> {
    Ok(serde_json::from_str(&row.get::<_, String>(index)?)?)
}

#[cfg(test)]
mod tests {
    use super::*;

    use crate::{
        http::Checkpoint,
        task::{SegmentStatus, TaskParams},
    };

    #[test]
    fn upgrade_preserves_custom_paths_and_rebases_ios_before_loading() {
        let temp = tempfile::tempdir().unwrap();
        let documents = temp.path().join("Documents");
        let custom = temp.path().join("chosen");
        let db = Connection::open(temp.path().join("tasks.sqlite3")).unwrap();
        db.execute_batch(
            "CREATE TABLE tasks (sandbox_save_path TEXT NOT NULL, app_id TEXT NOT NULL DEFAULT 'test');
            PRAGMA user_version = 1;
            INSERT INTO tasks(sandbox_save_path) VALUES ('document');",
        )
        .unwrap();
        db.execute(
            "INSERT INTO tasks(sandbox_save_path) VALUES (?1)",
            [custom.to_str().unwrap()],
        )
        .unwrap();
        drop(db);
        let store = TaskStore::open(temp.path()).unwrap();
        store.prepare_paths(&documents, false, "test").unwrap();
        let read = || {
            store
                .0
                .prepare("SELECT save_path FROM tasks ORDER BY rowid")
                .unwrap()
                .query_map([], |row| row.get::<_, String>(0))
                .unwrap()
                .map(|s| std::path::PathBuf::from(s.unwrap()))
                .collect::<Vec<_>>()
        };
        assert_eq!(read(), vec![documents.join("download"), custom]);
        let moved = temp.path().join("new/Documents");
        store.prepare_paths(&moved, true, "test").unwrap();
        assert_eq!(read(), vec![moved.join("download"); 2]);
    }

    #[test]
    fn persists_segments_rebases_paths_and_cascades_delete() {
        let temp = tempfile::tempdir().unwrap();
        let work = temp.path();
        let new_documents = work.join("new/documents");

        let url = "https://example.test/sample";
        let mut task = Task::draft(
            &TaskParams {
                app_id: "test".into(),
                ..Default::default()
            },
            Protocol::Http,
            url.into(),
            "a.bin".into(),
        );
        task.save_path = "document".into();
        task.wrapper_path = Some("a (2)".into());
        task.total_size = Some(100);
        task.supports_range = true;
        task.files.push(TaskFile {
            index: 0,
            relative_path: "a.bin".into(),
            size: Some(100),
            selected: true,
            segments: None,
        });
        task.update_http_segments(Some(&Checkpoint {
            path: work.join("a.bin"),
            url: url.into(),
            size: 100,
            etag: b"\"1\"".to_vec(),
            ranges: vec![0..30, 60..80],
        }));
        let mut db = TaskStore::open(work).unwrap();
        task.total_done = task.http_total_done();
        db.save(&task).unwrap();
        // 单独保存状态时，即便传入的快照没有文件，也不能清空原有断点。
        task.files.clear();
        task.status = Status::Paused;
        db.save_status(&task).unwrap();
        drop(db);

        let db = TaskStore::open(work).unwrap();
        db.prepare_paths(&new_documents, true, "test").unwrap();
        let task = db.load(Some("test"), None, None).unwrap().pop().unwrap();
        assert_eq!(task.status, Status::Paused);
        assert_eq!(task.total_done, 50);
        let target = new_documents.join("download/a (2)/a.bin");
        assert_eq!(task.file_path(&task.files[0]), Some(target.clone()));
        let Checkpoint { path, ranges, .. } = task.http_checkpoint().unwrap();
        assert_eq!(path, target);
        assert_eq!(ranges, vec![0..30, 60..80]);
        let segments = task.files[0].segments.as_ref().unwrap();
        assert_eq!(segments.len(), 4);
        assert_eq!(segments[3].status, SegmentStatus::Pending);
        assert!(
            db.load(Some("different-app"), None, None)
                .unwrap()
                .is_empty()
        );

        db.delete(&task).unwrap();
        for table in ["tasks", "task_files", "task_extents"] {
            let count: u32 =
                db.0.query_row(&format!("SELECT count(*) FROM {table}"), [], |r| r.get(0))
                    .unwrap();
            assert_eq!(count, 0);
        }
        drop(db);
        assert!(
            TaskStore::open(work)
                .unwrap()
                .load(Some("test"), None, None)
                .unwrap()
                .is_empty()
        );
    }
}

#[cfg(test)]
#[test]
fn paused_http_parts_survive_database_reopen() {
    use crate::{http::Checkpoint, task::TaskParams};
    let temp = tempfile::tempdir().unwrap();
    let mb = 1024 * 1024;
    let mut task = Task::draft(
        &TaskParams::default(),
        Protocol::Http,
        "https://example.test/a".into(),
        "a".into(),
    );
    task.status = Status::Paused;
    task.supports_range = true;
    task.total_size = Some(10 * mb);
    task.files.push(TaskFile {
        index: 0,
        relative_path: "a".into(),
        size: task.total_size,
        selected: true,
        segments: None,
    });
    let checkpoint = Checkpoint {
        path: "a".into(),
        url: task.task_id.clone(),
        size: 10 * mb,
        etag: b"\"a\"".to_vec(),
        ranges: vec![0..mb, 3 * mb..6 * mb, 9 * mb..10 * mb],
    };
    task.http_parts.reset(10 * mb, []);
    for range in &checkpoint.ranges {
        task.http_parts.record(range.clone());
    }
    let bytes = |t: &Task| {
        t.http_parts
            .snapshot()
            .iter()
            .map(|p| p.downloaded)
            .collect::<Vec<_>>()
    };
    assert_eq!(bytes(&task), [2 * mb, 2 * mb, mb]);
    task.update_http_segments(Some(&checkpoint));
    task.total_done = task.http_total_done();
    task.restore_parts();
    assert_eq!(bytes(&task), [2 * mb, 2 * mb, mb]);
    TaskStore::open(temp.path()).unwrap().save(&task).unwrap();
    let db = TaskStore::open(temp.path()).unwrap();
    let loaded = db.load(None, Some(false), None).unwrap().remove(0);
    assert_eq!(loaded.status, Status::Paused);
    assert_eq!(bytes(&loaded), bytes(&task));
    assert_eq!(loaded.total_done, 5 * mb);
}
