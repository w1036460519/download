use super::*;
use crate::task::Protocol;
use std::{
    collections::HashMap,
    fs,
    io::{BufRead, BufReader, Write},
    net::{TcpListener, TcpStream},
    sync::atomic::{AtomicBool, Ordering},
    time::Instant,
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
    let deadline = Instant::now() + Duration::from_secs(8);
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
    let server = thread::spawn(move || {
        while !flag.load(Ordering::Relaxed) {
            match listener.accept() {
                Ok((socket, _)) => {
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
        save_path_map: HashMap::from([("document".into(), temp.path().to_owned())]),
        default_save_key: "document".into(),
        max_concurrent_downloads: 1,
        dl_rate_limit: 16 * 1024,
        max_retries: 0,
        network_type: 2,
        allow_mobile_data: false,
    };
    let params = TaskParams {
        app_id: "test".into(),
        protocol: Some(Protocol::Http),
        task_id: Some(url),
        ..TaskParams::default()
    };
    let service = Service::start(config.clone(), |_| CString::default()).unwrap();
    let torrent = TaskParams {
        app_id: "test".into(),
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
    wait_status(&service, &params, Status::Downloading);
    service.pause_task(params.clone()).unwrap();
    wait_status(&service, &params, Status::Paused);

    drop(service);
    config.dl_rate_limit = 0;
    let service = Service::start(config, |_| CString::default()).unwrap();
    wait_status(&service, &params, Status::Paused);
    service.resume_task(params.clone()).unwrap();
    let completed = wait_status(&service, &params, Status::Completed);
    assert_eq!(completed.downloaded, data.len() as u64);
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
    check_torrent_storage(false);
    check_torrent_storage(true);
}

fn check_torrent_storage(collision: bool) {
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
    let config = Config {
        client_id: "test".into(),
        save_path_map: HashMap::from([("document".into(), temp.path().to_owned())]),
        default_save_key: "document".into(),
        max_concurrent_downloads: 1,
        dl_rate_limit: 0,
        max_retries: 0,
        network_type: 1,
        allow_mobile_data: false,
    };
    let service = Service::start(config.clone(), |_| CString::default()).unwrap();
    let mut params = TaskParams {
        app_id: "test".into(),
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
    let task = wait_status(&service, &params, Status::Completed);
    assert_eq!(task.downloaded, 5);
    assert_eq!(task.files[0].downloaded, Some(5));
    let path = task.files[0].full_path.as_ref().unwrap();
    let expected = if collision {
        directory.join("payload (1)/payload.bin")
    } else {
        existing.clone()
    };
    assert_eq!(path, &expected);
    assert_eq!(fs::read(path).unwrap(), b"hello");
    if collision {
        assert_eq!(fs::read(&existing).unwrap(), b"existing");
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
