use std::{
    fs,
    io::{BufRead, BufReader, Write},
    net::{TcpListener, TcpStream},
    sync::{Arc, Mutex},
    thread,
    time::{Duration, SystemTime, UNIX_EPOCH},
};

use download::http::{CancellationToken, Download, HttpEngine, Outcome};

fn respond(mut socket: TcpStream, data: &[u8], ranges: &Mutex<Vec<u64>>) -> std::io::Result<()> {
    let mut reader = BufReader::new(socket.try_clone()?);
    let mut line = String::new();
    reader.read_line(&mut line)?;
    let use_ranges = line.starts_with("GET /range ");
    let mut range = None;
    loop {
        line.clear();
        if reader.read_line(&mut line)? == 0 || line == "\r\n" {
            break;
        }
        if let Some(value) = line.to_ascii_lowercase().strip_prefix("range: bytes=") {
            let (start, end) = value.trim().split_once('-').unwrap();
            range = Some((
                start.parse::<usize>().unwrap(),
                end.parse::<usize>().unwrap(),
            ));
        }
    }
    if let Some((start, end)) = range.filter(|_| use_ranges) {
        ranges.lock().unwrap().push(start as u64);
        write!(
            socket,
            "HTTP/1.1 206 Partial Content\r\nConnection: close\r\nETag: \"fixture\"\r\nContent-Range: bytes {start}-{end}/{}\r\nContent-Length: {}\r\n\r\n",
            data.len(),
            end - start + 1
        )?;
        socket.write_all(&data[start..=end])?;
    } else {
        write!(
            socket,
            "HTTP/1.1 200 OK\r\nConnection: close\r\nContent-Length: {}\r\n\r\n",
            data.len()
        )?;
        socket.write_all(data)?;
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn sequential_and_ranged_pause_resume() {
    let bytes: Arc<Vec<u8>> = Arc::new(
        (0usize..9 * 1024 * 1024)
            .map(|i| ((i ^ (i >> 12)) % 251) as u8)
            .collect(),
    );
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    let ranges = Arc::new(Mutex::new(Vec::new()));
    let served = bytes.clone();
    let observed = ranges.clone();
    let server = thread::spawn(move || {
        for socket in listener.incoming().map_while(Result::ok) {
            let data = served.clone();
            let ranges = observed.clone();
            thread::spawn(move || {
                let _ = respond(socket, &data, &ranges);
            });
        }
    });

    let path = std::env::temp_dir().join(format!(
        "qingqu-http-{}-{}",
        std::process::id(),
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    fs::create_dir(&path).unwrap();
    let sequential = path.join("sequential");
    let ranged = path.join("ranged");
    let engine = HttpEngine::new(1, 4).unwrap();
    let plain = format!("http://{address}/plain").parse().unwrap();
    assert!(matches!(
        engine
            .download(
                Download {
                    url: plain,
                    path: sequential.clone(),
                    checkpoint: None
                },
                CancellationToken::new()
            )
            .await
            .unwrap(),
        Outcome::Completed { .. }
    ));
    assert_eq!(fs::read(sequential).unwrap(), *bytes);

    let url: reqwest::Url = format!("http://{address}/range").parse().unwrap();
    let token = CancellationToken::new();
    engine.set_rate(256 * 1024);
    let running = tokio::spawn({
        let (engine, url, path, token) =
            (engine.clone(), url.clone(), ranged.clone(), token.clone());
        async move {
            engine
                .download(
                    Download {
                        url,
                        path,
                        checkpoint: None,
                    },
                    token,
                )
                .await
        }
    });
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if fs::metadata(&ranged).is_ok_and(|f| f.len() > 0) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    token.cancel();
    let Outcome::Paused {
        checkpoint: Some(checkpoint),
    } = running.await.unwrap().unwrap()
    else {
        panic!("缺少续传点");
    };
    let prior = ranges.lock().unwrap().len();
    engine.set_rate(0);
    assert!(matches!(
        engine
            .download(
                Download {
                    url,
                    path: ranged.clone(),
                    checkpoint: Some(checkpoint)
                },
                CancellationToken::new()
            )
            .await
            .unwrap(),
        Outcome::Completed { .. }
    ));
    assert_eq!(fs::read(ranged).unwrap(), *bytes);
    assert!(
        ranges.lock().unwrap()[prior..]
            .iter()
            .any(|offset| offset % (4 * 1024 * 1024) != 0)
    );
    fs::remove_dir_all(path).unwrap();
    drop(server);
}

/// 在 RustRover 中单独运行这个测试。更换链接时只需修改下面的 url。
#[tokio::test(flavor = "multi_thread")]
#[ignore = "手动测试，需要连接外部下载服务器"]
async fn download_from_url() {
    let url = "https://plugins.jetbrains.com/plugin/download?rel=true&updateId=1232230";
    let dir = std::path::Path::new("/Users/wanglianjiang/Downloads/download");
    let engine = HttpEngine::new(1, 10).expect("初始化 HTTP 引擎");
    let url = url.parse::<reqwest::Url>().expect("下载地址格式错误");
    let cancel = CancellationToken::new();
    let metadata = engine.probe(url.clone(), &cancel).await.expect("探测失败");
    fs::create_dir_all(dir).expect("创建测试下载目录");
    let path = dir.join(metadata.file_name);
    fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(&path)
        .expect("创建目标文件失败，检查同名文件是否已存在");
    let job = Download {
        url,
        path: path.clone(),
        checkpoint: None,
    };

    let result = engine.download(job, cancel).await.expect("下载失败");
    let Outcome::Completed { bytes } = result else {
        panic!("下载未完成: {result:?}");
    };
    assert!(bytes > 0, "文件内容为空");
    assert_eq!(fs::metadata(&path).expect("读取下载文件大小").len(), bytes);
    println!("下载完成 {}（{bytes} 字节）", path.display());
}
