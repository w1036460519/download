use super::*;
use serde_json::{Value, json};

/// 无外部 Peer 的本地种子，手动推进周期，避免依赖定时器。
fn bt_fixture(root: &Path) -> (Manager, TaskParams, TaskKey, PathBuf) {
    let mut manager = Manager::new(Config {
        client_id: "fixture".into(),
        document_path: root.to_owned(),
        max_concurrent_downloads: 1,
        seed_ratio_limit: 0,
        dl_rate_limit: 0,
        max_retries: 0,
        network_type: 1,
        allow_mobile_data: false,
    })
    .unwrap();
    let seed = root.join("fixture.torrent");
    // 唯一分片的内容是 hello。
    let mut bytes =
        b"d4:infod6:lengthi5e4:name8:test.bin12:piece lengthi16384e6:pieces20:".to_vec();
    bytes.extend_from_slice(&[
        0xaa, 0xf4, 0xc6, 0x1d, 0xdc, 0xc5, 0xe8, 0xa2, 0xda, 0xbe, 0xde, 0x0f, 0x3b, 0x48, 0x2c,
        0xd9, 0xae, 0xa9, 0x43, 0x4d,
    ]);
    bytes.extend_from_slice(b"ee");
    fs::write(&seed, bytes).unwrap();
    let downloads = root.join("download");
    fs::create_dir_all(&downloads).unwrap();
    fs::write(downloads.join("test.bin"), b"original").unwrap();
    let mut params = TaskParams {
        app_id: "fixture".into(),
        protocol: Some(Protocol::Torrent),
        torrent_path: Some(seed),
        save_path: Some(downloads),
        ..Default::default()
    };
    let id = TorrentEngine::parse_task(&params).unwrap().task_id;
    params.task_id = Some(id.clone());
    manager.add_task(params.clone()).unwrap();
    let key = manager.operation_key(&params).unwrap();
    (
        manager,
        params,
        key,
        root.join("torrent").join(format!("{id}.torrent")),
    )
}

#[test]
fn bt_verified_piece_spans_files_and_survives_restart() {
    check_split_piece(None, 16384);
    check_split_piece(Some(vec![1]), 12288);
    check_split_piece(Some(vec![0]), 4096);
}

fn check_split_piece(selection: Option<Vec<u32>>, expected: u64) {
    let tmp = tempfile::tempdir().unwrap();
    let (mut manager, old, _, _) = bt_fixture(tmp.path());
    manager.delete_task(old).unwrap();
    let config = manager.config.clone();
    let root = tmp.path().join("download");
    let source = tmp.path().join("split.torrent");
    // 第一片跨两个文件，第二片故意损坏，确保只统计已通过校验的字节。
    let mut seed=b"d4:infod5:filesld6:lengthi4096e4:pathl1:aeed6:lengthi28672e4:pathl1:beee4:name4:pair12:piece lengthi16384e6:pieces40:".to_vec();
    let hash: [u8; 20] = [
        25, 229, 220, 52, 237, 167, 156, 163, 238, 115, 134, 11, 97, 182, 97, 133, 20, 155, 111,
        180,
    ];
    seed.extend(hash);
    seed.extend(hash);
    seed.extend(b"ee");
    fs::write(&source, seed).unwrap();
    let mut params = TaskParams {
        app_id: "fixture".into(),
        protocol: Some(Protocol::Torrent),
        torrent_path: Some(source),
        save_path: Some(root.clone()),
        file_selection: selection,
        ..Default::default()
    };
    params.task_id = Some(TorrentEngine::parse_task(&params).unwrap().task_id);
    manager.add_task(params.clone()).unwrap();
    let key = manager.operation_key(&params).unwrap();
    fs::create_dir_all(root.join("pair")).unwrap();
    fs::write(root.join("pair/a"), vec![1; 4096]).unwrap();
    let mut second = vec![1; 28672];
    second[12288..].fill(0);
    fs::write(root.join("pair/b"), second).unwrap();
    let runtime = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();
    manager.schedule(runtime.handle());
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
    manager.schedule(runtime.handle());
    // 只选第一个文件时，已校验的 16 KiB 包含未选字节。句柄回收后仍应按 4 KiB 完成。
    if expected == 4096 {
        while manager.tasks.contains_key(&key) {
            assert!(std::time::Instant::now() < deadline);
            manager.poll_bt().unwrap();
            std::thread::sleep(std::time::Duration::from_millis(20));
        }
        let task = manager.require_task(&params).unwrap();
        assert_eq!(task.status, Status::Completed);
        assert_eq!(task.total_done, expected);
        assert_eq!(task.files[0].downloaded_bytes(), Some(expected));
        return;
    }
    while manager.tasks[&key].total_done == 0 {
        manager.poll_bt().unwrap();
        assert!(
            std::time::Instant::now() < deadline,
            "{:?}",
            manager.tasks[&key].status
        );
        std::thread::sleep(std::time::Duration::from_millis(20));
    }
    assert!(manager.bt_changes.contains_key(&key));
    manager.schedule(runtime.handle());
    assert!(manager.bt_changes.is_empty());
    if expected == 12288 {
        manager.pause_task(params.clone()).unwrap();
        manager.poll_bt().unwrap();
        assert_eq!(manager.tasks[&key].status, Status::Paused);
    }
    drop(manager);
    let manager = Manager::new(config).unwrap();
    let task = &manager.tasks[&key];
    assert_eq!(task.total_done, expected);
    assert_eq!(task.files[0].downloaded_bytes(), Some(4096));
    assert_eq!(
        task.files[1].segments,
        Some(crate::task::cover(
            28672,
            std::iter::once(0..12288).collect()
        ))
    );
}

#[test]
fn hybrid_prefers_v1_and_restores_v2_only_magnet() {
    // 单文件混合种子，内容为 hello。两个 ID 分别是 info 字典的 SHA-1 和 SHA-256。
    let v1 = "2091747a16babfbfd87a6e557d96f3004767cf6b";
    let v2 = "a254892eb3f316d3aee827b6656756e7b5123f39d1155ef0c3bce633baed555e";
    let mut bytes = b"d4:infod9:file treed8:test.bind0:d6:lengthi5e11:pieces root32:".to_vec();
    bytes.extend_from_slice(&[
        44, 242, 77, 186, 95, 176, 163, 14, 38, 232, 59, 42, 197, 185, 226, 158, 27, 22, 30, 92,
        31, 167, 66, 94, 115, 4, 51, 98, 147, 139, 152, 36,
    ]);
    bytes.extend_from_slice(
        b"eee6:lengthi5e12:meta versioni2e4:name8:test.bin12:piece lengthi16384e6:pieces20:",
    );
    bytes.extend_from_slice(&[
        170, 244, 198, 29, 220, 197, 232, 162, 218, 190, 222, 15, 59, 72, 44, 217, 174, 169, 67, 77,
    ]);
    bytes.extend_from_slice(b"e12:piece layersdee");
    let parsed = TorrentEngine::parse_bytes(&TaskParams::default(), &bytes, false).unwrap();
    assert_eq!(parsed.task_id, v1);
    let mut params = TaskParams {
        app_id: "fixture".into(),
        protocol: Some(Protocol::Torrent),
        magnet_url: Some(format!("magnet:?xt=urn:btmh:1220{v2}&xt=urn:btih:{v1}")),
        ..Default::default()
    };
    assert_eq!(TorrentEngine::parse_task(&params).unwrap().task_id, v1);

    let tmp = tempfile::tempdir().unwrap();
    let (mut manager, old, _, _) = bt_fixture(tmp.path());
    manager.delete_task(old).unwrap();
    let archive = tmp.path().join("torrent").join(format!("{v2}.torrent"));
    fs::write(&archive, bytes).unwrap();
    params.magnet_url = Some(format!("magnet:?xt=urn:btmh:1220{v2}"));
    params.save_path = Some(tmp.path().join("download"));
    params.task_id = Some(v2.into());
    let from_archive = TaskParams {
        magnet_url: None,
        torrent_path: Some(archive.clone()),
        ..params.clone()
    };
    assert_eq!(
        TorrentEngine::parse_task(&from_archive).unwrap().task_id,
        v2
    );
    manager.add_task(params.clone()).unwrap();
    let task = manager.require_task(&params).unwrap();
    assert_eq!(task.task_id, v2);
    assert_eq!(task.files.len(), 1);
    assert!(archive.exists());
    let engine = &mut manager.torrent;
    assert!(!engine.load(&task, &manager.config).unwrap());
    // 添加成功后无需放行正文即可获得进度通知。
    let first = wait_bt_batch(engine, crate::torrent::EventKind::Progress);
    assert!(first.items().iter().any(|event| event.infohash() == v2));
    assert!(engine.resume(&task).unwrap());
    let events = wait_bt_batch(engine, crate::torrent::EventKind::Progress);
    assert!(events.items().iter().any(|event| event.infohash() == v2));
    assert!(!events.items().iter().any(|event| event.infohash() == v1));
    // 另一个哈希的暂停操作不能移除当前任务的句柄。
    engine.pause(&parsed).unwrap();
    assert!(engine.load(&task, &manager.config).unwrap());
    assert!(engine.resume(&task).unwrap());
    engine.pause(&task).unwrap();
    assert!(!engine.resume(&task).unwrap());
    assert!(!engine.load(&task, &manager.config).unwrap());
    assert!(engine.resume(&task).unwrap());
}

fn wait_bt_batch(
    engine: &TorrentEngine,
    kind: crate::torrent::EventKind,
) -> crate::torrent::Batch<crate::torrent::BtEvent> {
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
    loop {
        let batch = engine.poll().unwrap();
        if batch.items().iter().any(|event| event.kind == kind) {
            return batch;
        }
        assert!(std::time::Instant::now() < deadline, "未收到预期 BT 事件");
        std::thread::sleep(std::time::Duration::from_millis(20));
    }
}

#[test]
fn bt_event_ignores_another_client_after_local_task_leaves_memory() {
    let tmp = tempfile::tempdir().unwrap();
    let (mut manager, _, key, _) = bt_fixture(tmp.path());
    let runtime = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();
    let mut other = manager.tasks[&key].clone();
    other.client_id = "another-app".into();
    other.created_at = 0;
    other.files.clear();
    let other_key = task_key(&other);
    manager.tasks.insert(other_key.clone(), other);
    manager.schedule(runtime.handle());
    assert_eq!(manager.tasks[&key].status, Status::Resolving);
    assert_eq!(manager.tasks[&other_key].status, Status::Queued);
    let remote = TaskParams {
        app_id: other_key.client_id.clone(),
        task_id: Some(other_key.task_id.clone()),
        protocol: Some(Protocol::Torrent),
        ..Default::default()
    };
    assert!(manager.pause_task(remote.clone()).is_err());
    assert!(manager.delete_task(remote).is_err());
    assert!(
        manager
            .torrent
            .load(&manager.tasks[&key], &manager.config)
            .unwrap()
    );
    // 会话仍在，延迟到达的事件不能写入其他 client 的同名任务。
    manager.tasks.remove(&key);
    let batch = wait_bt_batch(&manager.torrent, crate::torrent::EventKind::Progress);
    manager.apply_bt_events(batch.items());
    assert!(manager.tasks[&other_key].files.is_empty());
    assert!(manager.bt_changes.is_empty());
}

#[test]
fn bt_initial_progress_loads_missing_files_before_resume() {
    let tmp = tempfile::tempdir().unwrap();
    let (mut manager, _, key, _) = bt_fixture(tmp.path());
    let runtime = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();
    manager.schedule(runtime.handle());
    // 只消费添加后的 Progress，不再通过调度器请求补发。
    let task = manager.tasks.get_mut(&key).unwrap();
    task.files.clear();
    task.total_size = None;
    manager.store.save(task).unwrap();
    assert_eq!(manager.tasks[&key].status, Status::Resolving);
    assert!(manager.tasks[&key].files.is_empty());
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
    while manager.tasks[&key].files.is_empty() {
        assert!(std::time::Instant::now() < deadline);
        manager.poll_bt().unwrap();
        std::thread::sleep(std::time::Duration::from_millis(20));
    }
    assert_eq!(manager.tasks[&key].total_size, Some(5));
    assert_eq!(
        manager.tasks[&key].files[0].relative_path,
        Path::new("test.bin")
    );
    manager.schedule(runtime.handle());
    assert_eq!(manager.tasks[&key].status, Status::Downloading);
    let saved = manager.store.find_task(&key).unwrap().unwrap();
    assert!(saved.files == manager.tasks[&key].files);
    assert_eq!(saved.total_size, Some(5));
}

#[test]
fn bt_batch_survives_next_poll_and_session_drop() {
    let tmp = tempfile::tempdir().unwrap();
    let (mut manager, _, key, _) = bt_fixture(tmp.path());
    let engine = &mut manager.torrent;
    assert!(engine.poll().unwrap().items().is_empty());
    engine.load(&manager.tasks[&key], &manager.config).unwrap();
    assert!(engine.resume(&manager.tasks[&key]).unwrap());
    let batch = wait_bt_batch(engine, crate::torrent::EventKind::Progress);
    // 后续采集和关闭会话都不能使本轮返回的数据失效。
    drop(engine.poll().unwrap());
    drop(manager);
    assert!(
        batch
            .items()
            .iter()
            .any(|event| event.infohash() == key.task_id
                && event.kind == crate::torrent::EventKind::Progress)
    );
}

#[test]
fn bt_session_reaps_only_after_completion_and_reloads_on_demand() {
    let tmp = tempfile::tempdir().unwrap();
    let (mut manager, _, key, _) = bt_fixture(tmp.path());
    // 使用已存在的完整内容触发原生校验完成，无需连接外部 Peer。
    let task = manager.tasks[&key].clone();
    fs::create_dir(&task.directory).unwrap();
    fs::write(task.directory.join("test.bin"), b"hello").unwrap();
    let engine = &mut manager.torrent;
    assert!(!engine.load(&task, &manager.config).unwrap());
    assert!(engine.load(&task, &manager.config).unwrap());
    assert!(engine.resume(&task).unwrap());
    let batch = wait_bt_batch(engine, crate::torrent::EventKind::Completed);
    let completed = batch
        .items()
        .iter()
        .find(|e| e.kind == crate::torrent::EventKind::Completed)
        .unwrap();
    // 读取到完成事件时，零倍率句柄已经移除，事件仍可独立读取。
    assert_eq!(completed.done, 5);
    assert!(completed.infohash() == task.task_id);
    assert!(!engine.load(&task, &manager.config).unwrap());
    assert!(engine.load(&task, &manager.config).unwrap());
}

#[test]
fn bt_mobile_block_removes_completed_seed_without_requeue() {
    let tmp = tempfile::tempdir().unwrap();
    let (mut manager, _, key, _) = bt_fixture(tmp.path());
    let task = manager.tasks[&key].clone();
    fs::create_dir(&task.directory).unwrap();
    fs::write(task.directory.join("test.bin"), b"hello").unwrap();
    manager.config.seed_ratio_limit = 2;
    let runtime = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
    while manager.tasks.contains_key(&key) {
        assert!(std::time::Instant::now() < deadline);
        manager.schedule(runtime.handle());
        manager.poll_bt().unwrap();
        std::thread::sleep(std::time::Duration::from_millis(20));
    }
    assert!(manager.torrent.load(&task, &manager.config).unwrap());
    let mut config = manager.config.clone();
    // 只改参数不扫描会话，禁用移动网络则需要移除所有做种句柄。
    config.seed_ratio_limit = 0;
    manager.configure(config.clone()).unwrap();
    assert!(manager.torrent.load(&task, &manager.config).unwrap());
    config.network_type = 2;
    manager.configure(config.clone()).unwrap();
    assert!(!manager.torrent.resume(&task).unwrap());
    config.network_type = 1;
    manager.configure(config).unwrap();
    manager.schedule(runtime.handle());
    assert!(!manager.torrent.resume(&task).unwrap());
    assert!(!manager.tasks.contains_key(&key));
}

#[test]
fn bt_existing_file_finishes_without_waiting_for_another_alert() {
    let tmp = tempfile::tempdir().unwrap();
    let (mut manager, params, key, _) = bt_fixture(tmp.path());
    let directory = &manager.tasks[&key].directory;
    fs::create_dir(directory).unwrap();
    fs::write(directory.join("test.bin"), b"hello").unwrap();
    // 手动采集，模拟校验通知早于任务进入下载中。
    let runtime = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
    while manager.tasks.contains_key(&key) {
        assert!(std::time::Instant::now() < deadline);
        manager.schedule(runtime.handle());
        manager.poll_bt().unwrap();
        std::thread::sleep(std::time::Duration::from_millis(20));
    }
    assert_eq!(
        manager.require_task(&params).unwrap().status,
        Status::Completed
    );
    // 用磁力链接重加已经完成的种子。保留数据，只重置本次进度。
    manager
        .add_task(TaskParams {
            magnet_url: Some(format!("magnet:?xt=urn:btih:{}", key.task_id)),
            torrent_path: None,
            ..params.clone()
        })
        .unwrap();
    let task = &manager.tasks[&key];
    assert_eq!(manager.list_tasks().unwrap().len(), 1);
    assert_eq!(
        (task.status, task.total_done, task.completed_at),
        (Status::Queued, 0, 0)
    );
    assert!(task.files[0].segments.is_none());
    assert_eq!(fs::read(task.directory.join("test.bin")).unwrap(), b"hello");
    let dir = task.directory.clone();
    let config = manager.config.clone();
    drop(manager);
    let manager = Manager::new(config).unwrap();
    assert_eq!(manager.tasks[&key].directory, dir);
    assert_eq!(manager.tasks[&key].total_done, 0);
}

#[test]
fn bt_delete_leaves_other_tasks_errors_for_poller() {
    let tmp = tempfile::tempdir().unwrap();
    let (mut manager, mut remove, key, archive) = bt_fixture(tmp.path());
    // 只改种子中的文件名，生成另一个独立的 infohash。
    let mut bytes = fs::read(archive).unwrap();
    let name = bytes.windows(8).position(|v| v == b"test.bin").unwrap();
    bytes[name..name + 8].copy_from_slice(b"next.bin");
    let path = tmp.path().join("next.torrent");
    fs::write(&path, bytes).unwrap();
    remove.torrent_path = Some(path);
    remove.task_id = None;
    remove.task_id = Some(TorrentEngine::parse_task(&remove).unwrap().task_id);
    manager.add_task(remove.clone()).unwrap();
    let removed_key = manager.operation_key(&remove).unwrap();
    manager.config.max_concurrent_downloads = 2;
    let runtime = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();
    manager.schedule(runtime.handle());
    assert_eq!(manager.tasks[&removed_key].status, Status::Resolving);
    let task = manager.tasks.get_mut(&key).unwrap();
    task.directory = task.save_path.join("test.bin/blocked");
    assert!(!manager.torrent.resume(task).unwrap());
    // 未启动周期采集时删除也应直接成功，并且不能消费另一个任务的错误。
    remove.delete_files = true;
    manager.delete_task(remove).unwrap();
    assert!(!manager.tasks.contains_key(&removed_key));
    assert_eq!(manager.tasks[&key].status, Status::Resolving);
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(4);
    while manager.tasks[&key].status == Status::Resolving {
        assert!(std::time::Instant::now() < deadline);
        manager.poll_bt().unwrap();
        std::thread::sleep(std::time::Duration::from_millis(10));
    }
    assert_eq!(manager.tasks[&key].status, Status::Error);
    assert!(manager.tasks[&key].message.contains("切换 BT 保存路径失败"));
}

#[test]
fn bt_move_failure_stops_scheduling_until_manual_retry() {
    let tmp = tempfile::tempdir().unwrap();
    let (manager, params, key, _) = bt_fixture(tmp.path());
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_time()
        .build()
        .unwrap();
    let shared = std::sync::Arc::new(std::sync::Mutex::new(manager));
    let poller = Manager::start_bt_polling(&shared, runtime.handle());
    let original = {
        let mut guard = shared.lock().unwrap();
        let manager = &mut *guard;
        manager.schedule(runtime.handle());
        let task = manager.tasks.get_mut(&key).unwrap();
        let original = task.directory.clone();
        // test.bin 是普通文件，在它下面建目录会触发真正的 storage_moved_failed_alert。
        task.directory = task.save_path.join("test.bin/blocked");
        assert!(!manager.torrent.resume(task).unwrap());
        assert!(!manager.torrent.resume(task).unwrap());
        original
    };
    // 停止调用 schedule，验证路径错误由BT 周期采集独立处理。
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(4);
    while shared.lock().unwrap().tasks[&key].status == Status::Resolving {
        assert!(
            std::time::Instant::now() < deadline,
            "没有接收到路径切换失败通知"
        );
        std::thread::sleep(std::time::Duration::from_millis(30));
    }
    let mut manager = shared.lock().unwrap();
    assert_eq!(manager.tasks[&key].status, Status::Error);
    assert!(manager.tasks[&key].message.contains("切换 BT 保存路径失败"));
    manager.tasks.get_mut(&key).unwrap().directory = original;
    manager.schedule(runtime.handle());
    assert_eq!(manager.tasks[&key].status, Status::Error);
    // 重复请求产生的迟到错误不应影响重建的句柄。
    manager.resume_task(params).unwrap();
    manager.schedule(runtime.handle());
    manager.schedule(runtime.handle());
    manager.poll_bt().unwrap();
    drop(manager);
    std::thread::sleep(std::time::Duration::from_millis(100));
    assert_eq!(
        shared.lock().unwrap().tasks[&key].status,
        Status::Downloading
    );
    poller.abort();
}

#[test]
fn bt_file_cleanup_failure_does_not_restore_deleted_task() {
    let tmp = tempfile::tempdir().unwrap();
    let (mut manager, mut params, key, _) = bt_fixture(tmp.path());
    // 模拟包装目录被替换。不能删除替换后的文件，也不能让已删除任务重新出现。
    let directory = manager.tasks[&key].directory.clone();
    fs::write(&directory, b"unrelated").unwrap();
    params.delete_files = true;
    manager.delete_task(params.clone()).unwrap();
    assert!(!manager.tasks.contains_key(&key));
    assert!(manager.require_task(&params).is_err());
    assert_eq!(fs::read(directory).unwrap(), b"unrelated");
}

#[test]
fn bt_pause_reloads_handle_and_reuses_confirmed_wrapper() {
    let tmp = tempfile::tempdir().unwrap();
    let (mut manager, params, key, archive) = bt_fixture(tmp.path());
    let runtime = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();
    manager.schedule(runtime.handle());
    assert_eq!(manager.tasks[&key].status, Status::Resolving);
    manager.schedule(runtime.handle());
    assert_eq!(manager.tasks[&key].status, Status::Downloading);
    manager.pause_task(params.clone()).unwrap();
    assert_eq!(manager.tasks[&key].status, Status::Paused);
    assert!(archive.is_file());
    assert!(!manager.torrent.resume(&manager.tasks[&key]).unwrap());
    manager.resume_task(params.clone()).unwrap();
    assert_eq!(manager.tasks[&key].status, Status::Queued);
    manager.schedule(runtime.handle());
    assert_eq!(manager.tasks[&key].status, Status::Resolving);
    manager.schedule(runtime.handle());
    assert_eq!(manager.tasks[&key].status, Status::Downloading);
    assert_eq!(
        manager.tasks[&key].directory,
        tmp.path().join("download/test (1)")
    );
    let (sender, receiver) = std::sync::mpsc::channel();
    manager.set_task_events(Some(Box::new(move |task| {
        sender.send(task.status).unwrap()
    })));
    let mut config = manager.config.clone();
    config.network_type = 2;
    manager.configure(config.clone()).unwrap();
    assert_eq!(receiver.try_recv().unwrap(), Status::Queued.code());
    manager.poll_bt().unwrap();
    manager.schedule(runtime.handle());
    assert!(receiver.try_recv().is_err());
    assert_eq!(manager.tasks[&key].status, Status::Queued);
    assert!(!manager.torrent.resume(&manager.tasks[&key]).unwrap());
    config.allow_mobile_data = true;
    manager.configure(config).unwrap();
    manager.schedule(runtime.handle());
    assert_eq!(manager.tasks[&key].status, Status::Resolving);
    manager.schedule(runtime.handle());
    assert_eq!(manager.tasks[&key].status, Status::Downloading);
    assert_eq!(receiver.try_recv().unwrap(), Status::Resolving.code());
    assert_eq!(receiver.try_recv().unwrap(), Status::Downloading.code());
    manager
        .delete_task(TaskParams {
            delete_files: true,
            ..params
        })
        .unwrap();
    assert_eq!(
        fs::read(tmp.path().join("download/test.bin")).unwrap(),
        b"original"
    );
}

#[test]
fn bt_readd_replaces_a_running_handle_only_after_validation() {
    let tmp = tempfile::tempdir().unwrap();
    let (mut manager, params, key, _) = bt_fixture(tmp.path());
    let runtime = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();
    manager.schedule(runtime.handle());
    manager.schedule(runtime.handle());
    let previous = manager.tasks[&key].clone();
    let mut magnet = TaskParams {
        torrent_path: None,
        magnet_url: Some(format!("magnet:?xt=urn:btih:{}", key.task_id)),
        file_selection: Some(vec![999]),
        ..params.clone()
    };
    assert!(manager.add_task(magnet.clone()).is_err());
    assert_eq!(manager.tasks[&key].status, Status::Downloading);
    assert!(manager.torrent.load(&previous, &manager.config).unwrap());

    // 重加时保留历史统计，只重置本轮进度和即时速度。
    let active = manager.tasks.get_mut(&key).unwrap();
    active.total_done = 3;
    active.rate = 42.0;
    active.max_rate = 100.0;
    active.upload_rate = Some(10.0);
    active.max_upload_rate = Some(20.0);
    active.sample_history(true);
    magnet.file_selection = None;
    manager.add_task(magnet).unwrap();
    let queued = &manager.tasks[&key];
    assert_eq!(queued.status, Status::Queued);
    assert_eq!(
        (queued.total_done, queued.rate, queued.upload_rate),
        (0, -1.0, None)
    );
    assert_eq!(
        (queued.max_rate, queued.max_upload_rate),
        (100.0, Some(20.0))
    );
    assert_eq!(queued.download_rate_history.last(), Some(&42.0));
    assert_eq!(queued.upload_rate_history.last(), Some(&10.0));
    assert!(!manager.torrent.resume(&previous).unwrap());
    manager.schedule(runtime.handle());
    manager.poll_bt().unwrap();
    manager.schedule(runtime.handle());
    assert_eq!(manager.tasks[&key].status, Status::Downloading);
    assert_eq!(manager.tasks[&key].directory, previous.directory);
    assert_eq!(manager.list_tasks().unwrap().len(), 1);
}

#[test]
fn bt_default_delete_only_removes_its_partfile() {
    for paused in [false, true] {
        let tmp = tempfile::tempdir().unwrap();
        let (mut manager, params, key, _) = bt_fixture(tmp.path());
        let runtime = tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap();
        let dir = manager.tasks[&key].directory.clone();
        fs::create_dir_all(dir.join(".bt")).unwrap();
        let payload = dir.join("test.bin");
        fs::write(&payload, b"hello").unwrap();
        manager.schedule(runtime.handle());
        manager.schedule(runtime.handle());
        let part = dir.join(format!(".bt/.{}.parts", key.task_id));
        let other = dir.join(".bt/.unrelated.parts");
        fs::write(&part, b"part").unwrap();
        fs::write(&other, b"other").unwrap();
        if paused {
            manager.pause_task(params.clone()).unwrap();
            assert!(part.is_file());
        }
        manager.delete_task(params.clone()).unwrap();
        assert!(manager.require_task(&params).is_err());
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
        while part.exists() {
            assert!(std::time::Instant::now() < deadline, "paused={paused}");
            std::thread::sleep(std::time::Duration::from_millis(20));
        }
        assert_eq!(fs::read(&payload).unwrap(), b"hello");
        assert_eq!(fs::read(&other).unwrap(), b"other");
    }
}

#[test]
fn bt_delete_ignores_late_progress() {
    let tmp = tempfile::tempdir().unwrap();
    let (mut manager, params, key, _) = bt_fixture(tmp.path());
    let runtime = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();
    manager.schedule(runtime.handle());
    manager.schedule(runtime.handle());
    let batch = wait_bt_batch(&manager.torrent, crate::torrent::EventKind::Progress);
    manager.delete_task(params.clone()).unwrap();
    manager.apply_bt_events(batch.items());
    assert!(manager.require_task(&params).is_err());
    assert!(manager.list_tasks().unwrap().is_empty());
    assert!(!manager.bt_changes.contains_key(&key));
    assert!(
        manager.store.load_unfinished().unwrap().is_empty()
            && manager.store.list_completed().unwrap().is_empty()
    );
}

#[test]
fn bt_failed_load_frees_slot_and_waits_for_manual_retry() {
    let tmp = tempfile::tempdir().unwrap();
    let (mut manager, params, key, archive) = bt_fixture(tmp.path());
    let runtime = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();
    let bytes = fs::read(&archive).unwrap();
    fs::write(&archive, b"invalid").unwrap();
    manager.schedule(runtime.handle());
    assert_eq!(manager.tasks[&key].status, Status::Error);
    fs::write(&archive, bytes).unwrap();
    let id = "b".repeat(40);
    let second = TaskParams {
        task_id: Some(id.clone()),
        torrent_path: None,
        magnet_url: Some(format!("magnet:?xt=urn:btih:{id}")),
        ..params.clone()
    };
    manager.add_task(second.clone()).unwrap();
    let other = manager.operation_key(&second).unwrap();
    manager.schedule(runtime.handle());
    assert_eq!(manager.tasks[&key].status, Status::Error);
    assert_eq!(manager.tasks[&other].status, Status::Resolving);
    manager.resume_task(params).unwrap();
    manager.schedule(runtime.handle());
    assert_eq!(manager.tasks[&key].status, Status::Queued);
    manager.pause_task(second.clone()).unwrap();
    manager.schedule(runtime.handle());
    assert_eq!(manager.tasks[&key].status, Status::Resolving);
    manager.schedule(runtime.handle());
    assert_eq!(manager.tasks[&key].status, Status::Downloading);
    manager.delete_task(second).unwrap();
}

#[test]
fn directory_listing_associates_only_matching_unfinished_files() {
    use crate::task::{SegmentStatus, TaskFile, cover};

    let temp = tempfile::tempdir().unwrap();
    let downloads = temp.path().join("download");
    let other = downloads.join("other");
    fs::create_dir_all(&other).unwrap();
    fs::write(downloads.join("same.bin"), [0; 100]).unwrap();
    fs::write(other.join("same.bin"), [0; 10]).unwrap();
    fs::write(downloads.join("finished.bin"), [0; 5]).unwrap();
    let config = Config {
        client_id: "fixture".into(),
        document_path: temp.path().to_path_buf(),
        max_concurrent_downloads: 5,
        seed_ratio_limit: 0,
        dl_rate_limit: 0,
        max_retries: 2,
        network_type: 1,
        allow_mobile_data: false,
    };
    {
        let mut manager = Manager::new(config.clone()).unwrap();
        for (name, status) in [
            ("same.bin", Status::Paused),
            ("finished.bin", Status::Completed),
            ("remote.bin", Status::Downloading),
        ] {
            let id = format!("https://example.test/{name}");
            let mut task = HttpEngine::draft_task(&TaskParams {
                app_id: if name == "remote.bin" {
                    "another-app".into()
                } else {
                    config.client_id.clone()
                },
                task_id: Some(id),
                ..TaskParams::default()
            })
            .unwrap();
            task.status = status;
            task.save_path = temp.path().join("download");
            task.total_size = Some(100);
            task.files.push(TaskFile {
                index: 0,
                relative_path: name.into(),
                size: Some(100),
                selected: true,
                segments: Some(cover(100, vec![0..30, 60..80])),
            });
            manager.store.save(&task).unwrap();
        }
    }

    let manager = Manager::new(config).unwrap();
    // 不应把另一客户端的同名下载关联到本地文件。
    fs::write(downloads.join("remote.bin"), [0; 7]).unwrap();
    fs::create_dir(downloads.join(".bt")).unwrap();
    fs::write(downloads.join(".bt.txt"), []).unwrap();
    let listing = manager.get_files(&downloads).unwrap();
    assert!(!listing.iter().any(|file| file.name == ".bt"));
    assert!(listing.iter().any(|file| file.name == ".bt.txt"));
    let active = listing.iter().find(|file| file.name == "same.bin").unwrap();
    assert_eq!(
        active.task_id.as_deref(),
        Some("https://example.test/same.bin")
    );
    assert_eq!(active.size, Some(100));
    assert_eq!(active.downloaded, Some(50));
    assert_eq!(
        active.segments.as_ref().unwrap()[3].status,
        SegmentStatus::Pending
    );
    let completed = listing
        .iter()
        .find(|file| file.name == "finished.bin")
        .unwrap();
    assert!(completed.task_id.is_none());
    assert_eq!(completed.size, Some(5));
    let remote = listing
        .iter()
        .find(|file| file.name == "remote.bin")
        .unwrap();
    assert!(remote.task_id.is_none());
    assert_eq!(remote.size, Some(7));
    assert_eq!(
        manager
            .find_task(&TaskKey::new(
                "another-app",
                Protocol::Http,
                "https://example.test/remote.bin"
            ))
            .unwrap()
            .unwrap()
            .status,
        Status::Downloading
    );
    let unrelated = manager.get_files(&other).unwrap().pop().unwrap();
    assert!(unrelated.task_id.is_none());
    assert_eq!(unrelated.size, Some(10));
}

#[test]
fn task_save_path_is_required_and_survives_restart() {
    let temp = tempfile::tempdir().unwrap();
    let config = Config {
        client_id: "fixture".into(),
        document_path: temp.path().to_owned(),
        max_concurrent_downloads: 1,
        seed_ratio_limit: 0,
        dl_rate_limit: 0,
        max_retries: 0,
        network_type: 1,
        allow_mobile_data: false,
    };
    let chosen = temp.path().join("chosen");
    let mut manager = Manager::new(config.clone()).unwrap();
    let mut params: TaskParams = serde_json::from_str(
        r#"{"app_id":"fixture","protocol":"http","task_id":"https://example.test/a"}"#,
    )
    .unwrap();
    assert!(manager.add_task(params.clone()).is_err());
    params.save_path = Some("relative".into());
    assert!(manager.add_task(params.clone()).is_err());
    params.save_path = Some(chosen.clone());
    manager.add_task(params.clone()).unwrap();
    let mut next = params.clone();
    next.task_id = Some("https://example.test/b".into());
    next.save_path = Some(temp.path().join("download"));
    manager.add_task(next.clone()).unwrap();
    drop(manager);
    let manager = Manager::new(config).unwrap();
    assert_eq!(manager.require_task(&params).unwrap().directory, chosen);
    assert_eq!(
        manager.require_task(&next).unwrap().directory,
        temp.path().join("download")
    );
}

#[test]
fn startup_only_keeps_unfinished_tasks_in_memory() {
    let temp = tempfile::tempdir().unwrap();
    let config = Config {
        client_id: "fixture".into(),
        document_path: temp.path().to_path_buf(),
        max_concurrent_downloads: 5,
        seed_ratio_limit: 0,
        dl_rate_limit: 0,
        max_retries: 2,
        network_type: 1,
        allow_mobile_data: false,
    };
    let params = |id: &str| TaskParams {
        app_id: config.client_id.clone(),
        save_path: Some(temp.path().join("download")),
        protocol: Some(Protocol::Http),
        task_id: Some(id.to_owned()),
        ..TaskParams::default()
    };
    let finished = "https://example.test/finished";
    let active = "https://example.test/active";
    {
        let mut manager = Manager::new(config.clone()).unwrap();
        manager.add_task(params(active)).unwrap();
        let mut task = HttpEngine::draft_task(&params(finished)).unwrap();
        task.status = Status::Completed;
        task.save_path = temp.path().join("download");
        manager.store.save(&task).unwrap();
        let mut independent = HttpEngine::draft_task(&TaskParams {
            app_id: "another-app".into(),
            ..params(active)
        })
        .unwrap();
        independent.status = Status::Paused;
        independent.save_path = temp.path().join("download");
        manager.store.save(&independent).unwrap();
        independent.task_id = "https://example.test/another-completed".into();
        independent.status = Status::Completed;
        manager.store.save(&independent).unwrap();
    }

    let mut manager = Manager::new(config.clone()).unwrap();
    assert_eq!(manager.tasks.len(), 2);
    assert_eq!(
        manager.get_task(params(active)).unwrap().status,
        Status::Queued.code()
    );
    let local = manager
        .find_task(&TaskKey::new(
            &manager.config.client_id,
            Protocol::Http,
            active,
        ))
        .unwrap()
        .unwrap();
    assert_eq!(local.status, Status::Queued);
    let foreign = TaskParams {
        app_id: "another-app".into(),
        ..params(active)
    };
    assert_eq!(
        manager.get_task(foreign.clone()).unwrap().status,
        Status::Paused.code()
    );
    assert!(manager.resume_task(foreign.clone()).is_err());
    assert!(manager.pause_task(foreign.clone()).is_err());
    assert!(manager.delete_task(foreign.clone()).is_err());
    assert_eq!(
        manager.get_task(foreign).unwrap().status,
        Status::Paused.code()
    );
    let foreign_completed = TaskParams {
        app_id: "another-app".into(),
        ..params("https://example.test/another-completed")
    };
    assert_eq!(
        manager.get_task(foreign_completed).unwrap().status,
        Status::Completed.code()
    );
    let listing = manager.list_tasks().unwrap();
    assert_eq!(listing.len(), 4);
    assert_eq!(
        listing
            .iter()
            .filter(|task| task.app_id == "another-app")
            .count(),
        2
    );
    let detail = manager.get_task(params(finished)).unwrap();
    assert_eq!(detail.status, Status::Completed.code());
    manager.add_task(params(finished)).unwrap();
    assert_eq!(
        manager.get_task(params(finished)).unwrap().status,
        Status::Completed.code()
    );
    assert!(!manager.tasks.values().any(|task| task.task_id == finished));
    manager.delete_task(params(finished)).unwrap();
    assert!(manager.get_task(params(finished)).is_err());
    assert_eq!(manager.list_tasks().unwrap().len(), 3);
}

/// 验证原始文件索引、文件选择、重复添加和入队持久化。
#[test]
fn parsed_torrent_is_saved_and_queued_once() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path();
    let documents = root.join("Documents");
    fs::create_dir_all(root).unwrap();
    let payload = b"d4:infod5:filesld6:lengthi1e4:pathl5:a.txteed4:attr1:p6:lengthi31e4:pathl4:.pad2:31eed6:lengthi2e4:pathl5:b.txteee4:name7:example12:piece lengthi64e6:pieces20:00000000000000000000ee";
    let parsed = TorrentEngine::parse_bytes(&TaskParams::default(), payload, false).unwrap();
    let id = parsed.task_id;
    assert_eq!(
        parsed
            .files
            .iter()
            .map(|file| file.index)
            .collect::<Vec<_>>(),
        vec![0, 2]
    );
    let relative = format!("torrent/{id}.torrent");
    let source = root.join("picked.torrent");
    fs::write(&source, payload).unwrap();
    let mut config = Config {
        client_id: "fixture".into(),
        document_path: documents.clone(),
        max_concurrent_downloads: 5,
        seed_ratio_limit: 0,
        dl_rate_limit: 0,
        max_retries: 2,
        network_type: 1,
        allow_mobile_data: false,
    };
    let mut manager = Manager::new(config.clone()).unwrap();
    let identity = TaskParams {
        save_path: Some(documents.join("download")),
        app_id: "fixture".into(),
        protocol: Some(Protocol::Torrent),
        task_id: Some(id.clone()),
        ..TaskParams::default()
    };
    let params = TaskParams {
        torrent_path: Some(source.clone()),
        file_selection: Some(vec![2]),
        ..identity.clone()
    };
    assert!(
        manager
            .add_task(TaskParams {
                task_id: Some("a".repeat(40)),
                ..params.clone()
            })
            .is_err()
    );
    assert!(!documents.join("torrent").exists());
    manager.add_task(params.clone()).unwrap();
    let added = manager.get_task(identity.clone()).unwrap();
    assert_eq!(added.status, 4);
    assert_eq!(added.total_size, Some(2));
    assert_eq!(fs::read(documents.join(&relative)).unwrap(), payload);
    // 调度中更换选择后，旧句柄不能替新选择宣告完成。
    let key = manager.operation_key(&identity).unwrap();
    manager
        .add_task(TaskParams {
            file_selection: Some(vec![0]),
            ..params.clone()
        })
        .unwrap();
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    manager.schedule(runtime.handle());
    assert_eq!(manager.tasks[&key].status, Status::Resolving);
    manager.add_task(params.clone()).unwrap();
    let current = &manager.tasks[&key];
    assert_eq!(current.status, Status::Queued);
    assert!(!current.files[0].selected && current.files[1].selected);
    assert_eq!(current.total_done, 0);
    let mut choice = current.clone();
    for file in &mut choice.files {
        file.segments = Some(crate::task::cover(
            file.size.unwrap(),
            if file.index == 1 {
                vec![]
            } else {
                std::iter::once(0..1).collect()
            },
        ));
    }
    Manager::select_files(&mut choice, &[0, 2]).unwrap();
    assert_eq!((choice.total_size, choice.total_done), (Some(3), 2));
    Manager::select_files(&mut choice, &[2]).unwrap();
    assert_eq!((choice.total_size, choice.total_done), (Some(2), 1));
    manager.pause_task(params.clone()).unwrap();
    let updated_seed = [b"d8:announce8:http://x".as_slice(), &payload[1..]].concat();
    fs::write(&source, &updated_seed).unwrap();
    manager.add_task(params).unwrap();
    assert_eq!(
        manager.get_task(identity.clone()).unwrap().status,
        Status::Queued.code()
    );
    assert_eq!(fs::read(documents.join(&relative)).unwrap(), updated_seed);
    fs::remove_file(&source).unwrap();
    let magnet = format!("magnet:?xt=urn:btih:{id}");
    manager
        .add_task(TaskParams {
            magnet_url: Some(magnet),
            ..identity.clone()
        })
        .unwrap();
    assert_eq!(manager.tasks.len(), 1);
    manager.resume_task(identity.clone()).unwrap();
    drop(manager);
    let db =
        rusqlite::Connection::open(config.work_dir().unwrap().join("db/tasks.sqlite3")).unwrap();
    let saved: String = db
        .query_row("SELECT torrent_path FROM tasks", [], |row| row.get(0))
        .unwrap();
    assert_eq!(
        serde_json::from_str::<Value>(&saved).unwrap(),
        json!({
            "sandbox_torrent_path": "document", "wrapper_path": "torrent", "file_path": format!("{id}.torrent"),
        })
    );
    drop(db);
    let moved_documents = root.join("Moved Documents");
    fs::rename(&documents, &moved_documents).unwrap();
    config.document_path = moved_documents.clone();
    TaskStore::open(&moved_documents.join("application/db"))
        .unwrap()
        .prepare_paths(&moved_documents, true, &config.client_id)
        .unwrap();
    let mut manager = Manager::new(config.clone()).unwrap();
    let task = &manager.tasks[&TaskKey::new("fixture", Protocol::Torrent, &id)];
    assert_eq!(task.status, Status::Queued);
    assert_eq!(task.files[1].index, 2);
    assert_eq!(task.directory, moved_documents.join("download"));
    let resolved = task
        .torrent_path
        .as_ref()
        .unwrap()
        .resolve(&manager.config)
        .unwrap();
    assert_eq!(resolved, moved_documents.join(&relative));
    assert_eq!(
        TorrentEngine::parse_task(&TaskParams {
            torrent_path: Some(resolved.clone()),
            ..Default::default()
        })
        .unwrap()
        .task_id,
        id
    );
    manager
        .delete_task(TaskParams {
            delete_files: true,
            ..identity.clone()
        })
        .unwrap();
    assert!(manager.tasks.is_empty());
    let chosen = root.join("Custom Download");
    let magnet = TaskParams {
        save_path: Some(chosen.clone()),
        magnet_url: Some(format!("magnet:?xt=urn:btih:{id}")),
        ..identity.clone()
    };
    let (preview, archive) = manager.prepare_parse(magnet.clone()).unwrap()().unwrap();
    assert_eq!(preview.files.len(), 2);
    assert_eq!(archive, Some(moved_documents.join(&relative)));
    manager.add_task(magnet.clone()).unwrap();
    let added = manager.require_task(&identity).unwrap();
    assert_eq!(added.directory, chosen);
    assert_eq!(
        added
            .torrent_path
            .as_ref()
            .and_then(|location| location.resolve(&manager.config)),
        Some(moved_documents.join(&relative))
    );

    fs::write(moved_documents.join(&relative), b"invalid seed").unwrap();
    let (preview, archive) = manager.prepare_parse(magnet).unwrap()().unwrap();
    assert!(preview.files.is_empty());
    assert!(archive.is_none());
    assert!(!moved_documents.join(&relative).exists());
}
