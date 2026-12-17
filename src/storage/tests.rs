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
        "CREATE TABLE tasks (id INTEGER PRIMARY KEY, status TEXT DEFAULT 'Queued', protocol INTEGER DEFAULT 1, task_id TEXT, sandbox_save_path TEXT NOT NULL, app_id TEXT NOT NULL DEFAULT 'test');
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
    task.wrapper_path = crate::task::WrapperPath::Wrapped("a (2)".into());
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
    task.transition(Status::Paused);
    db.save_status(&task).unwrap();
    drop(db);

    let db = TaskStore::open(work).unwrap();
    db.prepare_paths(&new_documents, true, "test").unwrap();
    let task = db
        .find_task(&TaskKey::new("test", Protocol::Http, url))
        .unwrap()
        .unwrap();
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
        db.find_task(&TaskKey::new("different-app", Protocol::Http, url))
            .unwrap()
            .is_none()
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
            .find_task(&TaskKey::new("test", Protocol::Http, url))
            .unwrap()
            .is_none()
    );
}

#[test]
fn paused_http_parts_survive_database_reopen() {
    let temp = tempfile::tempdir().unwrap();
    let mb = 1024 * 1024;
    let mut task = Task::draft(
        &TaskParams::default(),
        Protocol::Http,
        "https://example.test/a".into(),
        "a".into(),
    );
    task.transition(Status::Paused);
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
    let loaded = db.load_unfinished().unwrap().remove(0);
    assert_eq!(loaded.status, Status::Paused);
    assert_eq!(bytes(&loaded), bytes(&task));
    assert_eq!(loaded.total_done, 5 * mb);
}

fn sample(id: &str) -> Task {
    Task::draft(
        &TaskParams {
            app_id: "demo".into(),
            ..TaskParams::default()
        },
        Protocol::Http,
        id.into(),
        "sample".into(),
    )
}

#[test]
fn v2_upgrade_keeps_children_and_distinct_colliding_records() {
    let tmp = tempfile::tempdir().unwrap();
    let mut db = TaskStore::open(tmp.path()).unwrap();
    let original = "https://EXAMPLE.org:443/中文.zip";
    let duplicate = "https://Example.org/other";
    for url in [original, duplicate, "https://example.org/other"] {
        let mut task = sample(url);
        task.files.push(TaskFile {
            index: 0,
            relative_path: "data.bin".into(),
            size: Some(2),
            selected: true,
            segments: None,
        });
        db.save(&task).unwrap();
    }
    db.0.execute("UPDATE tasks SET status=?1", ["\"Downloading\""])
        .unwrap();
    db.0.pragma_update(None, "user_version", 2).unwrap();
    drop(db);
    let db = TaskStore::open(tmp.path()).unwrap();
    let restored = db.load_unfinished().unwrap();
    assert_eq!(restored.len(), 3);
    assert!(
        restored
            .iter()
            .all(|t| t.files.len() == 1 && t.status == Status::Downloading)
    );
    assert!(restored.iter().any(|t| t.task_id == duplicate));
    assert!(
        restored
            .iter()
            .any(|t| t.task_id == "https://example.org/%E4%B8%AD%E6%96%87.zip")
    );
    assert_eq!(
        db.0.pragma_query_value(None, "user_version", |r| r.get::<_, i64>(0))
            .unwrap(),
        3
    );
}

#[test]
fn completed_list_does_not_load_file_segments_or_extents() {
    let tmp = tempfile::tempdir().unwrap();
    let mut db = TaskStore::open(tmp.path()).unwrap();
    let mut task = sample("https://example.org/docs");
    task.transition(Status::Completed);
    task.protocol = Protocol::Torrent;
    for index in [0, 3] {
        task.files.push(TaskFile {
            index,
            relative_path: format!("{index}.bin").into(),
            size: Some(10),
            selected: true,
            segments: None,
        });
    }
    db.save(&task).unwrap();
    db.0.execute("UPDATE task_files SET segments='bad-json'", [])
        .unwrap();
    assert!(db.load_unfinished().unwrap().is_empty());
    let list = db.list_completed().unwrap();
    assert_eq!(list.len(), 1);
    assert!(list[0].1 && list[0].0.files.is_empty());
    assert!(db.find_task(&crate::task::task_key(&task)).is_err());
}

#[test]
fn batch_load_keeps_sparse_indices_extents_and_paths_separate_by_client() {
    use crate::task::WrapperPath;
    let tmp = tempfile::tempdir().unwrap();
    let mut db = TaskStore::open(tmp.path()).unwrap();
    let id = "0123456789abcdef0123456789abcdef01234567";
    for (client, wrapper, value) in [
        ("local", WrapperPath::Original, 1),
        ("remote", WrapperPath::Wrapped("sample (1)".into()), 2),
        ("pending", WrapperPath::Pending, 3),
    ] {
        let mut task = sample(id);
        task.protocol = Protocol::Torrent;
        task.client_id = client.into();
        task.save_path = tmp.path().into();
        task.wrapper_path = wrapper;
        task.extents.bt_resume_blob = Some(vec![value]);
        for index in [11, 0, 3] {
            task.files.push(TaskFile {
                index,
                relative_path: format!("{client}/{index}").into(),
                size: Some(4),
                selected: index != 3,
                segments: None,
            });
        }
        db.save(&task).unwrap();
    }
    drop(db);
    let db = TaskStore::open(tmp.path()).unwrap();
    let tasks = db.load_unfinished().unwrap();
    assert_eq!(tasks.len(), 3);
    for task in tasks {
        let (wrapper, value) = match task.client_id.as_str() {
            "local" => (WrapperPath::Original, 1),
            "remote" => (WrapperPath::Wrapped("sample (1)".into()), 2),
            "pending" => (WrapperPath::Pending, 3),
            _ => panic!("未知客户端"),
        };
        assert_eq!(task.wrapper_path, wrapper);
        assert_eq!(task.extents.bt_resume_blob, Some(vec![value]));
        assert_eq!(
            task.files.iter().map(|f| f.index).collect::<Vec<_>>(),
            [0, 3, 11]
        );
        assert!(!task.files[1].selected);
        assert!(
            task.files
                .iter()
                .all(|f| f.relative_path.starts_with(&task.client_id))
        );
    }
}

#[test]
fn failed_increment_rolls_back_total_and_missing_segments_stay_null() {
    let tmp = tempfile::tempdir().unwrap();
    let mut store = TaskStore::open(tmp.path()).unwrap();
    let mut task = sample("0123456789abcdef0123456789abcdef01234567");
    task.protocol = Protocol::Torrent;
    task.files.push(TaskFile {
        index: 7,
        relative_path: "demo".into(),
        size: Some(5),
        selected: true,
        segments: None,
    });
    let key = crate::task::task_key(&task);
    store.save(&task).unwrap();
    task.total_done = 4;
    assert!(store.save_bt_progress(&task, &[9].into()).is_err());
    assert_eq!(store.find_task(&key).unwrap().unwrap().total_done, 0);
    task.total_done = 0;
    store.save_bt_progress(&task, &[7].into()).unwrap();
    let absent: bool = store
        .0
        .query_row("SELECT segments IS NULL FROM task_files", [], |row| {
            row.get(0)
        })
        .unwrap();
    assert!(absent);
    store
        .0
        .execute("UPDATE task_files SET segments='null'", [])
        .unwrap();
    assert!(
        store.find_task(&key).unwrap().unwrap().files[0]
            .segments
            .is_none()
    );
}

#[test]
fn failed_migration_preserves_both_version_and_task_ids() {
    let tmp = tempfile::tempdir().unwrap();
    let mut store = TaskStore::open(tmp.path()).unwrap();
    let id = "https://EXAMPLE.org:443/data";
    store.save(&sample(id)).unwrap();
    store
        .0
        .execute_batch(
            "PRAGMA user_version = 2;
        UPDATE tasks SET status='Queued';
        CREATE TRIGGER reject_upgrade BEFORE UPDATE OF task_id ON tasks
        BEGIN SELECT RAISE(ABORT, 'simulate error'); END;",
        )
        .unwrap();
    drop(store);
    assert!(TaskStore::open(tmp.path()).is_err());
    let db = Connection::open(tmp.path().join("tasks.sqlite3")).unwrap();
    assert_eq!(
        db.pragma_query_value(None, "user_version", |row| row.get::<_, u32>(0))
            .unwrap(),
        2
    );
    let (saved, status): (String, String) = db
        .query_row("SELECT task_id,status FROM tasks", [], |r| {
            Ok((r.get(0)?, r.get(1)?))
        })
        .unwrap();
    assert_eq!(saved, id);
    assert_eq!(status, "Queued");
}
