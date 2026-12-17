use super::*;
use crate::task::Protocol;
use std::{
    fs,
    io::{BufRead, BufReader, Read, Write},
    net::{TcpListener, TcpStream},
    sync::atomic::{AtomicBool, AtomicU64, Ordering},
    time::{Duration, Instant},
};

fn response(mut socket: TcpStream, data: &[u8]) -> std::io::Result<()> {
    socket.set_nonblocking(false)?;
    socket.set_read_timeout(Some(Duration::from_secs(2)))?;
    socket.set_write_timeout(Some(Duration::from_secs(2)))?;
    let mut reader = BufReader::new(&socket);
    let mut line = String::new();
    loop {
        line.clear();
        if reader.read_line(&mut line)? == 0 || line == "\r\n" {
            break;
        }
    }
    write!(
        socket,
        "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nContent-Disposition: attachment; filename=payload.bin\r\nConnection: close\r\n\r\n",
        data.len()
    )?;
    socket.write_all(data)
}

fn wait_status(service: &Service, params: &TaskParams, status: Status) -> TaskFfi {
    wait_until(
        service,
        params,
        status,
        Instant::now() + Duration::from_secs(10),
    )
}

fn wait_until(
    service: &Service,
    params: &TaskParams,
    status: Status,
    deadline: Instant,
) -> TaskFfi {
    loop {
        let task = service.get_task(params.clone()).unwrap();
        if task.status == status.code() {
            return task;
        }
        assert!(
            Instant::now() < deadline,
            "任务状态 {}，预期 {status:?}",
            task.status
        );
        thread::sleep(Duration::from_millis(20));
    }
}

#[test]
fn http_scheduler_starts_pauses_and_resumes_without_overwriting_files() {
    let temp = tempfile::tempdir().unwrap();
    let directory = temp.path().join("download");
    fs::create_dir(&directory).unwrap();
    fs::write(directory.join("payload.bin"), b"existing").unwrap();

    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    listener.set_nonblocking(true).unwrap();
    let url = format!("http://{}/test", listener.local_addr().unwrap());
    let stop = Arc::new(AtomicBool::new(false));
    let flag = Arc::clone(&stop);
    let data = vec![73; 256 * 1024];
    let served = data.clone();
    let requests = Arc::new(AtomicU64::new(0));
    let count = requests.clone();
    let server = thread::spawn(move || {
        while !flag.load(Ordering::Relaxed) {
            match listener.accept() {
                Ok((socket, _)) => {
                    count.fetch_add(1, Ordering::Relaxed);
                    let _ = response(socket, &served);
                }
                Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                    thread::sleep(Duration::from_millis(5));
                }
                Err(error) => panic!("{error}"),
            }
        }
    });

    let mut config = Config {
        client_id: "test".into(),
        document_path: temp.path().to_owned(),
        max_concurrent_downloads: 1,
        seed_ratio_limit: 0,
        dl_rate_limit: 16 * 1024,
        max_retries: 0,
        network_type: 2,
        allow_mobile_data: false,
    };
    let params = TaskParams {
        app_id: "test".into(),
        save_path: Some(temp.path().join("download")),
        protocol: Some(Protocol::Http),
        task_id: Some(url),
        ..TaskParams::default()
    };
    let service = Service::start(config.clone(), |_| CString::default()).unwrap();
    let torrent = TaskParams {
        app_id: "test".into(),
        save_path: Some(temp.path().join("download")),
        protocol: Some(Protocol::Torrent),
        task_id: Some("0123456789012345678901234567890123456789".into()),
        magnet_url: Some("magnet:?xt=urn:btih:0123456789012345678901234567890123456789".into()),
        ..TaskParams::default()
    };
    service.add_task(params.clone()).unwrap();
    wait_status(&service, &params, Status::Queued);
    let other = TaskParams {
        task_id: Some("https://example.invalid/other".into()),
        ..params.clone()
    };
    service.add_task(other.clone()).unwrap();
    let lock = service.task_operation_lock(&params).unwrap();
    let held = lock.lock().unwrap();
    thread::scope(|scope| {
        let (finished, result) = mpsc::channel();
        let service = &service;
        let target = params.clone();
        let blocked = scope.spawn(move || service.pause_task(target));
        let target = other.clone();
        scope.spawn(move || finished.send(service.pause_task(target)).unwrap());
        let independently_paused = result.recv_timeout(Duration::from_secs(2));
        drop(held);
        independently_paused.unwrap().unwrap();
        blocked.join().unwrap().unwrap();
    });
    service.delete_task(other).unwrap();
    service.resume_task(params.clone()).unwrap();
    config.network_type = 0;
    service.configure(config.clone()).unwrap();
    let active = wait_status(&service, &params, Status::Downloading);
    assert_eq!(requests.load(Ordering::Relaxed), 1);
    // 模拟切网前 App 尚未领取的 HTTP 进度。
    let key = service
        .lock_manager()
        .unwrap()
        .operation_key(&params)
        .unwrap();
    service
        .events
        .delivery
        .lock()
        .unwrap()
        .pending
        .insert(key.clone(), active);
    config.network_type = 2;
    service.configure(config.clone()).unwrap();
    wait_status(&service, &params, Status::Queued);
    assert!(
        !service
            .events
            .delivery
            .lock()
            .unwrap()
            .pending
            .contains_key(&key)
    );
    service.pause_task(params.clone()).unwrap();
    wait_status(&service, &params, Status::Paused);

    drop(service);
    config.network_type = 1;
    config.dl_rate_limit = 0;
    let service = Service::start(config, |_| CString::default()).unwrap();
    wait_status(&service, &params, Status::Paused);
    service.resume_task(params.clone()).unwrap();
    let completed = wait_status(&service, &params, Status::Completed);
    assert_eq!(completed.downloaded, data.len() as u64);
    assert_eq!(requests.load(Ordering::Relaxed), 2);
    service.add_task(torrent.clone()).unwrap();
    wait_status(&service, &torrent, Status::Resolving);
    service.pause_task(torrent.clone()).unwrap();
    wait_status(&service, &torrent, Status::Paused);
    service.delete_task(torrent).unwrap();
    assert_eq!(
        fs::read(directory.join("payload.bin")).unwrap(),
        b"existing"
    );
    assert_eq!(fs::read(directory.join("payload (1).bin")).unwrap(), data);
    let mut remove = params.clone();
    remove.delete_files = true;
    service.delete_task(remove).unwrap();
    assert!(!directory.join("payload (1).bin").exists());
    assert!(service.get_task(params).is_err());
    stop.store(true, Ordering::Relaxed);
    server.join().unwrap();
}

#[test]
fn torrent_downloads_from_web_seed_and_removes_its_files() {
    check_torrent_storage(StorageCase::Normal);
    check_torrent_storage(StorageCase::Collision);
    check_torrent_storage(StorageCase::Sharing);
    check_torrent_storage(StorageCase::ReadOnly);
}

enum StorageCase {
    Normal,
    Collision,
    Sharing,
    ReadOnly,
}

fn check_torrent_storage(case: StorageCase) {
    let collision = matches!(case, StorageCase::Collision | StorageCase::Sharing);
    let sharing = matches!(case, StorageCase::Sharing);
    let temp = tempfile::tempdir().unwrap();
    let directory = temp.path().join("download");
    fs::create_dir(&directory).unwrap();
    let existing = directory.join("payload.bin");
    if collision {
        fs::write(&existing, b"existing").unwrap();
    }
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    listener.set_nonblocking(true).unwrap();
    let url = format!("http://{}/payload.bin", listener.local_addr().unwrap());
    let server = thread::spawn(move || {
        let deadline = Instant::now() + Duration::from_secs(5);
        while Instant::now() < deadline {
            if let Ok((mut stream, _)) = listener.accept() {
                stream
                    .set_read_timeout(Some(Duration::from_secs(2)))
                    .unwrap();
                stream.set_nonblocking(false).unwrap();
                let mut reader = BufReader::new(&stream);
                let mut line = String::new();
                if !matches!(reader.read_line(&mut line), Ok(count) if count > 0)
                    || !line.starts_with("GET /payload.bin ")
                {
                    continue;
                }
                loop {
                    line.clear();
                    if !matches!(reader.read_line(&mut line), Ok(count) if count > 0)
                        || line.trim().is_empty()
                    {
                        break;
                    }
                }
                stream.write_all(b"HTTP/1.1 206 Partial Content\r\nContent-Range: bytes 0-4/5\r\nContent-Length: 5\r\nConnection: close\r\n\r\nhello").unwrap();
                return;
            }
            thread::sleep(Duration::from_millis(10));
        }
        panic!("未收到 Web Seed 请求");
    });

    // 单个分片是 hello，pieces 字段保存其 SHA-1 原始字节。
    let mut seed =
        b"d4:infod6:lengthi5e4:name11:payload.bin12:piece lengthi16384e6:pieces20:".to_vec();
    seed.extend_from_slice(&[
        0xaa, 0xf4, 0xc6, 0x1d, 0xdc, 0xc5, 0xe8, 0xa2, 0xda, 0xbe, 0xde, 0x0f, 0x3b, 0x48, 0x2c,
        0xd9, 0xae, 0xa9, 0x43, 0x4d,
    ]);
    seed.extend(format!("e8:url-list{}:{url}e", url.len()).bytes());
    let path = temp.path().join("source.torrent");
    fs::write(&path, seed).unwrap();
    let mut config = Config {
        client_id: "test".into(),
        document_path: temp.path().to_owned(),
        max_concurrent_downloads: 1,
        seed_ratio_limit: if sharing { 3 } else { 0 },
        dl_rate_limit: 0,
        max_retries: 0,
        network_type: 2,
        allow_mobile_data: false,
    };
    let service = Service::start(config.clone(), |_| CString::default()).unwrap();
    let mut params = TaskParams {
        app_id: "test".into(),
        save_path: Some(temp.path().join("download")),
        protocol: Some(Protocol::Torrent),
        torrent_path: Some(path),
        ..TaskParams::default()
    };
    params.task_id = Some(
        crate::torrent::TorrentEngine::parse_task(&params)
            .unwrap()
            .task_id,
    );
    service.add_task(params.clone()).unwrap();
    let queued = wait_status(&service, &params, Status::Queued);
    let expected = if collision {
        let wrapper = directory.join("payload (1)");
        assert!(!wrapper.exists());
        wrapper.join("payload.bin")
    } else {
        existing.clone()
    };
    assert_eq!(queued.files[0].full_path.as_ref(), Some(&expected));
    if matches!(case, StorageCase::ReadOnly) {
        // 选定路径后模拟文件变为只读。特权用户仍可写入时跳过权限断言。
        fs::write(&expected, []).unwrap();
        let original = fs::metadata(&expected).unwrap().permissions();
        let mut readonly = original.clone();
        readonly.set_readonly(true);
        fs::set_permissions(&expected, readonly).unwrap();
        let denied = fs::OpenOptions::new().write(true).open(&expected).is_err();
        config.network_type = 1;
        service.configure(config).unwrap();
        let task = wait_status(
            &service,
            &params,
            if denied {
                Status::Error
            } else {
                Status::Completed
            },
        );
        fs::set_permissions(&expected, original).unwrap();
        if denied {
            assert!(
                task.last_error.contains("BT 文件读写失败"),
                "{}",
                task.last_error
            );
        }
        server.join().unwrap();
        return;
    }
    config.network_type = 1;
    service.configure(config.clone()).unwrap();
    let task = wait_status(&service, &params, Status::Completed);
    assert_eq!(task.downloaded, 5);
    assert_eq!(task.files[0].downloaded, Some(5));
    let path = task.files[0].full_path.as_ref().unwrap();
    assert_eq!(path, &expected);
    assert_eq!(fs::read(path).unwrap(), b"hello");
    if collision {
        assert_eq!(fs::read(&existing).unwrap(), b"existing");
        assert!(!fs::read_dir(path.parent().unwrap()).unwrap().any(|entry| {
            entry
                .unwrap()
                .file_name()
                .to_string_lossy()
                .starts_with(".download-owner-")
        }));
    }
    if sharing {
        // 做种中的任务也应提交移除请求，并只清理属于该任务的文件。
        params.delete_files = true;
        service.delete_task(params).unwrap();
        // 移除句柄成功即可返回，libtorrent 在磁盘线程删除文件。
        let deadline = Instant::now() + Duration::from_secs(5);
        while expected.exists() {
            assert!(Instant::now() < deadline);
            std::thread::sleep(Duration::from_millis(20));
        }
        assert_eq!(fs::read(&existing).unwrap(), b"existing");
        server.join().unwrap();
        return;
    }
    drop(service);
    let service = Service::start(config, |_| CString::default()).unwrap();
    let restored = service.get_task(params.clone()).unwrap();
    assert_eq!(restored.files[0].full_path.as_ref(), Some(&expected));
    params.delete_files = true;
    service.delete_task(params).unwrap();
    assert!(!path.exists());
    assert!(directory.is_dir());
    if collision {
        assert_eq!(fs::read(&existing).unwrap(), b"existing");
    }
    server.join().unwrap();
}

#[test]
fn magnet_downloads_after_metadata_even_if_archive_fails() {
    // 两个场景复用同一 infohash，顺序运行本地 Peer。
    download_magnet(true);
    download_magnet(false);
}

fn download_magnet(conflict: bool) {
    let temp = tempfile::tempdir().unwrap();
    let directory = temp.path().join("download");
    fs::create_dir(&directory).unwrap();
    if conflict {
        fs::write(directory.join("payload.bin"), b"existing").unwrap();
    }

    let mut info = b"d6:lengthi5e4:name11:payload.bin12:piece lengthi16384e6:pieces20:".to_vec();
    info.extend_from_slice(&[
        0xaa, 0xf4, 0xc6, 0x1d, 0xdc, 0xc5, 0xe8, 0xa2, 0xda, 0xbe, 0xde, 0x0f, 0x3b, 0x48, 0x2c,
        0xd9, 0xae, 0xa9, 0x43, 0x4d,
    ]);
    info.extend_from_slice(b"7:privatei1ee");
    let seed = [b"d4:info".as_slice(), &info, b"e"].concat();
    let id = crate::torrent::TorrentEngine::parse_bytes(&TaskParams::default(), &seed, false)
        .unwrap()
        .task_id;

    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    listener.set_nonblocking(true).unwrap();
    let peer = listener.local_addr().unwrap();
    // 让归档写入失败，确保下载不依赖重新读取种子文件。
    fs::write(temp.path().join("torrent"), b"not a directory").unwrap();
    let web = TcpListener::bind("127.0.0.1:0").unwrap();
    web.set_nonblocking(true).unwrap();
    let web_seed = web.local_addr().unwrap();
    // Web Seed 需要等待元数据、文件校验和重名移盘全部结束，与任务共享截止时间。
    let deadline = Instant::now() + Duration::from_secs(30);
    let web_server = thread::spawn(move || {
        while Instant::now() < deadline {
            if let Ok((mut stream, _)) = web.accept() {
                stream.set_nonblocking(false).unwrap();
                stream
                    .set_read_timeout(Some(Duration::from_secs(1)))
                    .unwrap();
                let mut reader = BufReader::new(&stream);
                let mut line = String::new();
                if !matches!(reader.read_line(&mut line), Ok(count) if count > 0) {
                    continue;
                }
                loop {
                    line.clear();
                    if !matches!(reader.read_line(&mut line), Ok(count) if count > 0)
                        || line.trim().is_empty()
                    {
                        break;
                    }
                }
                stream.write_all(b"HTTP/1.1 206 Partial Content\r\nContent-Range: bytes 0-4/5\r\nContent-Length: 5\r\nConnection: close\r\n\r\nhello").unwrap();
                return;
            }
            thread::sleep(Duration::from_millis(10));
        }
        panic!("未收到 Web Seed 正文请求");
    });
    let server = thread::spawn(move || {
        let mut stream = loop {
            match listener.accept() {
                Ok((stream, _)) => break stream,
                Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                    assert!(Instant::now() < deadline, "磁力未连接到本地 Peer");
                    thread::sleep(Duration::from_millis(10));
                }
                Err(error) => panic!("{error}"),
            }
        };
        stream.set_nonblocking(false).unwrap();
        stream
            .set_read_timeout(Some(Duration::from_secs(6)))
            .unwrap();
        let mut handshake = [0; 68];
        stream.read_exact(&mut handshake).unwrap();
        assert_eq!(&handshake[..20], b"\x13BitTorrent protocol");
        handshake[20..28].fill(0);
        handshake[25] = 0x10;
        handshake[48..].copy_from_slice(b"-TEST00-000000000001");
        stream.write_all(&handshake).unwrap();

        let metadata_extension =
            format!("d1:md11:ut_metadatai1ee13:metadata_sizei{}ee", info.len());
        send_peer_message(
            &mut stream,
            &[&[20, 0][..], metadata_extension.as_bytes()].concat(),
        );
        let mut remote_extension = 0;
        loop {
            let mut length = [0; 4];
            stream.read_exact(&mut length).unwrap();
            let length = u32::from_be_bytes(length) as usize;
            assert!(length <= 64 * 1024);
            let mut message = vec![0; length];
            stream.read_exact(&mut message).unwrap();
            if message.starts_with(&[20, 0]) {
                let key = b"11:ut_metadatai";
                if let Some(index) = message.windows(key.len()).position(|window| window == key) {
                    let id: Vec<_> = message[index + key.len()..]
                        .iter()
                        .copied()
                        .take_while(u8::is_ascii_digit)
                        .collect();
                    remote_extension = std::str::from_utf8(&id).unwrap().parse::<u8>().unwrap();
                }
            } else if message.starts_with(&[20, 1]) {
                assert_ne!(remote_extension, 0);
                let header = format!("d8:msg_typei1e5:piecei0e10:total_sizei{}ee", info.len());
                send_peer_message(
                    &mut stream,
                    &[&[20, remote_extension][..], header.as_bytes(), &info].concat(),
                );
                return;
            } else if message.first() == Some(&6) {
                panic!("取得元数据前请求了正文");
            }
        }
    });

    let config = Config {
        client_id: "test".into(),
        document_path: temp.path().to_owned(),
        max_concurrent_downloads: 1,
        seed_ratio_limit: 0,
        dl_rate_limit: 0,
        max_retries: 0,
        network_type: 1,
        allow_mobile_data: false,
    };
    let service = Service::start(config, |_| CString::default()).unwrap();
    let params = TaskParams {
        app_id: "test".into(),
        save_path: Some(temp.path().join("download")),
        protocol: Some(Protocol::Torrent),
        task_id: Some(id.clone()),
        magnet_url: Some(format!(
            "magnet:?xt=urn:btih:{id}&x.pe={peer}&ws=http://{web_seed}/payload.bin"
        )),
        ..TaskParams::default()
    };
    service.add_task(params.clone()).unwrap();
    let completed = wait_until(&service, &params, Status::Completed, deadline);
    let path = directory.join(if conflict {
        "payload (1)/payload.bin"
    } else {
        "payload.bin"
    });
    assert_eq!(completed.files[0].full_path.as_ref(), Some(&path));
    assert_eq!(fs::read(&path).unwrap(), b"hello");
    if conflict {
        assert_eq!(
            fs::read(directory.join("payload.bin")).unwrap(),
            b"existing"
        );
    }
    assert!(completed.torrent_path.is_none());
    web_server.join().unwrap();
    server.join().unwrap();
}

fn send_peer_message(stream: &mut TcpStream, message: &[u8]) {
    stream
        .write_all(&(message.len() as u32).to_be_bytes())
        .unwrap();
    stream.write_all(message).unwrap();
}

#[test]
fn poisoned_manager_rejects_new_tasks_and_shuts_down() {
    let temp = tempfile::tempdir().unwrap();
    let config = Config {
        client_id: "test".into(),
        document_path: temp.path().into(),
        max_concurrent_downloads: 1,
        seed_ratio_limit: 0,
        dl_rate_limit: 0,
        max_retries: 0,
        network_type: 1,
        allow_mobile_data: false,
    };
    let service = Service::start(config.clone(), |_| CString::default()).unwrap();
    let manager = service.manager.clone();
    let _ = std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| {
        let _lock = manager.lock().unwrap();
        panic!("模拟持锁异常");
    }));
    assert!(matches!(
        service.add_task(TaskParams::default()),
        Err(TaskError::Service(_))
    ));
    drop(manager);
    drop(service);
    let restarted = Service::start(config, |_| CString::default()).unwrap();
    assert!(restarted.list_tasks().unwrap().is_empty());
}

fn http_fixture(root: &std::path::Path, url: &str) -> (Config, TaskParams) {
    let config = Config {
        client_id: "local".into(),
        document_path: root.into(),
        max_concurrent_downloads: 1,
        seed_ratio_limit: 0,
        dl_rate_limit: 0,
        max_retries: 0,
        network_type: 1,
        allow_mobile_data: false,
    };
    let params = TaskParams {
        app_id: config.client_id.clone(),
        save_path: Some(root.join("download")),
        protocol: Some(Protocol::Http),
        task_id: Some(url.to_owned()),
        ..TaskParams::default()
    };
    (config, params)
}

#[test]
fn equivalent_http_urls_share_identity_across_operations_and_restart() {
    let tmp = tempfile::tempdir().unwrap();
    let (mut config, params) = http_fixture(tmp.path(), "https://EXAMPLE.com:443/中文.zip");
    config.network_type = 2;
    let canonical = "https://example.com/%E4%B8%AD%E6%96%87.zip";
    let normalized = TaskParams {
        task_id: Some(canonical.into()),
        ..params.clone()
    };
    let service = Service::start(config.clone(), |_| CString::default()).unwrap();
    service.add_task(params.clone()).unwrap();
    service.add_task(normalized.clone()).unwrap();
    assert_eq!(service.list_tasks().unwrap().len(), 1);
    service.pause_task(params.clone()).unwrap();
    assert_eq!(
        service.get_task(normalized.clone()).unwrap().status,
        Status::Paused.code()
    );
    drop(service);
    let service = Service::start(config, |_| CString::default()).unwrap();
    service.resume_task(normalized).unwrap();
    assert_eq!(service.get_task(params.clone()).unwrap().task_id, canonical);
    service.delete_task(params).unwrap();
    assert!(service.list_tasks().unwrap().is_empty());
}

/// 每次连接只响应一次，明确验证探测、首次请求以及恢复请求的区间。
fn range_response(listener: &TcpListener, first: usize, last: usize, data: &[u8]) -> TcpStream {
    let deadline = Instant::now() + Duration::from_secs(20);
    let mut socket = loop {
        match listener.accept() {
            Ok((socket, _)) => break socket,
            Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {
                assert!(Instant::now() < deadline, "未收到区间请求 {first}..={last}");
                thread::sleep(Duration::from_millis(10));
            }
            Err(e) => panic!("{e}"),
        }
    };
    socket.set_nonblocking(false).unwrap();
    socket
        .set_read_timeout(Some(Duration::from_secs(5)))
        .unwrap();
    let range = BufReader::new(&socket)
        .lines()
        .map_while(Result::ok)
        .take_while(|line| !line.is_empty())
        .map(|l| l.to_ascii_lowercase())
        .find(|l| l.starts_with("range:"))
        .unwrap();
    assert_eq!(range, format!("range: bytes={first}-{last}"));
    write!(socket,"HTTP/1.1 206 Partial Content\r\nContent-Range: bytes {first}-{last}/12\r\nETag: \"test\"\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",last-first+1).unwrap();
    socket.write_all(data).unwrap();
    socket
}

#[test]
fn live_checkpoint_survives_network_failure_and_restart() {
    let temp = tempfile::tempdir().unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    listener.set_nonblocking(true).unwrap();
    let url = format!("http://{}/data.bin", listener.local_addr().unwrap());
    let (config, params) = http_fixture(temp.path(), &url);
    let (disconnect, wait) = mpsc::channel();
    let server = thread::spawn(move || {
        drop(range_response(&listener, 0, 0, b"a"));
        let mut interrupted = range_response(&listener, 0, 11, b"abcdef");
        wait.recv_timeout(Duration::from_secs(20)).unwrap();
        // 最后两个字节尚未到下一个同步周期，由异常收尾保存。
        interrupted.write_all(b"gh").unwrap();
        drop(interrupted);
        drop(range_response(&listener, 0, 0, b"a"));
        drop(range_response(&listener, 8, 11, b"ijkl"));
    });
    let service = Service::start(config.clone(), |_| CString::default()).unwrap();
    service.add_task(params.clone()).unwrap();
    let key = TaskKey::new("local", Protocol::Http, &url);
    let store = crate::storage::TaskStore::open(&config.work_dir().unwrap().join("db")).unwrap();
    let deadline = Instant::now() + Duration::from_secs(16);
    loop {
        if let Some(task) = store.find_task(&key).unwrap()
            && task.total_done == 6
        {
            assert_eq!(task.status, Status::Downloading);
            assert_eq!(task.http_checkpoint().unwrap().bytes(), 6);
            break;
        }
        assert!(Instant::now() < deadline, "未在下载中持久化断点");
        thread::sleep(Duration::from_millis(50));
    }
    drop(store);
    disconnect.send(()).unwrap();
    let failed = wait_status(&service, &params, Status::Error);
    assert_eq!(failed.downloaded, 8);
    drop(service);
    let service = Service::start(config, |_| CString::default()).unwrap();
    assert_eq!(service.get_task(params.clone()).unwrap().downloaded, 8);
    service.resume_task(params.clone()).unwrap();
    let completed = wait_status(&service, &params, Status::Completed);
    assert_eq!(completed.downloaded, 12);
    assert_eq!(
        fs::read(completed.files[0].full_path.as_ref().unwrap()).unwrap(),
        b"abcdefghijkl"
    );
    server.join().unwrap();
}

#[test]
fn startup_trusts_committed_ranges_not_file_length_or_ui_bytes() {
    use crate::{
        http::Checkpoint,
        storage::TaskStore,
        task::{Task, TaskFile},
    };
    let tmp = tempfile::tempdir().unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    listener.set_nonblocking(true).unwrap();
    let url = format!("http://{}/data.bin", listener.local_addr().unwrap());
    let (mut config, params) = http_fixture(tmp.path(), &url);
    config.network_type = 2;
    let db = config.work_dir().unwrap().join("db");
    let path = params.save_path.as_ref().unwrap().join("data.bin");
    fs::create_dir_all(&db).unwrap();
    fs::create_dir_all(path.parent().unwrap()).unwrap();
    // 模拟非正常退出，文件已有最终长度，中部仍有未提交的数据。
    fs::write(&path, b"abcdXXXXijkl").unwrap();
    let mut task = Task::draft(&params, Protocol::Http, url.clone(), "data.bin".into());
    task.save_path = params.save_path.clone().unwrap();
    task.files.push(TaskFile {
        index: 0,
        relative_path: "data.bin".into(),
        size: Some(12),
        selected: true,
        segments: None,
    });
    task.transition(Status::Downloading);
    task.total_done = 11;
    task.update_http_segments(Some(&Checkpoint {
        path: path.clone(),
        url,
        etag: b"\"test\"".to_vec(),
        size: 12,
        ranges: vec![0..4, 8..12],
    }));
    TaskStore::open(&db).unwrap().save(&task).unwrap();

    let service = Service::start(config.clone(), |_| CString::default()).unwrap();
    let queued = service.get_task(params.clone()).unwrap();
    assert_eq!(
        (queued.status, queued.downloaded),
        (Status::Queued.code(), 8)
    );
    let server = thread::spawn(move || {
        drop(range_response(&listener, 0, 0, b"a"));
        drop(range_response(&listener, 4, 7, b"efgh"));
    });
    config.network_type = 1;
    service.configure(config).unwrap();
    let completed = wait_status(&service, &params, Status::Completed);
    assert_eq!(completed.downloaded, 12);
    assert_eq!(fs::read(path).unwrap(), b"abcdefghijkl");
    server.join().unwrap();
}

#[test]
fn adding_urls_preserves_signed_queries_and_rejects_invalid_sources() {
    let tmp = tempfile::tempdir().unwrap();
    let (mut config, mut params) = http_fixture(tmp.path(), "");
    config.network_type = 2;
    let service = Service::start(config, |_| CString::default()).unwrap();
    for invalid in [
        "",
        "relative/file",
        "file:///tmp/file",
        "ftp://example.org/file",
    ] {
        params.task_id = Some(invalid.into());
        assert!(service.add_task(params.clone()).is_err());
    }
    assert!(service.list_tasks().unwrap().is_empty());
    for query in ["?a=1&sig=A%2Fb+3", "?sig=A%2Fb+3&a=1", "?a=2&sig=A%2Fb+3"] {
        params.task_id = Some(format!("HTTPS://EXAMPLE.ORG:443/f{query}"));
        service.add_task(params.clone()).unwrap();
        let listed = service.get_task(params.clone()).unwrap();
        assert_eq!(listed.task_id, format!("https://example.org/f{query}"));
    }
    assert_eq!(service.list_tasks().unwrap().len(), 3);
}
