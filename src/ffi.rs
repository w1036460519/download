//! 唯一的 C ABI 入口。返回字符串和异步进度字符串由调用方释放。

use std::{
    ffi::{CStr, CString, c_char, c_void},
    panic::{AssertUnwindSafe, catch_unwind},
    path::Path,
    ptr,
    sync::Mutex,
};

use serde_json::{Value, json};
use tokio::sync::oneshot;

use crate::{
    http::{CancellationToken, HttpEngine},
    manager::{Action, Command, Reply, Service, input},
};

type Progress = extern "C" fn(*const c_char);
type Log = extern "C" fn(i32, *const c_char, *const c_char, *const c_char, i32, i64);

static SERVICE: Mutex<Option<Service>> = Mutex::new(None);
static PROGRESS: Mutex<Option<Progress>> = Mutex::new(None);
static LOG: Mutex<Option<Log>> = Mutex::new(None);

fn send(action: Action, data: Value) -> Reply {
    let sender = SERVICE
        .lock()
        .unwrap()
        .as_ref()
        .ok_or((1, "下载器未初始化".to_owned()))?
        .sender
        .clone();
    command(&sender, action, data)
}

fn command(
    sender: &tokio::sync::mpsc::UnboundedSender<Command>,
    action: Action,
    data: Value,
) -> Reply {
    let (reply, response) = oneshot::channel();
    sender
        .send(Command {
            action,
            data,
            reply,
        })
        .map_err(|_| (1, "调度器已停止".to_owned()))?;
    response
        .blocking_recv()
        .map_err(|_| (1, "调度器未返回结果".to_owned()))?
}

fn c_json(value: &Value) -> *mut c_char {
    CString::new(value.to_string()).map_or(ptr::null_mut(), CString::into_raw)
}

fn result(call: impl FnOnce() -> Reply) -> *mut c_char {
    let value = match catch_unwind(AssertUnwindSafe(call)) {
        Ok(Ok(Value::Null)) => json!({"code": 0}),
        Ok(Ok(data)) => json!({"code": 0, "data": data}),
        Ok(Err((code, message))) => json!({"code": code, "message": message}),
        Err(_) => json!({"code": 1, "message": "下载器内部异常"}),
    };
    c_json(&value)
}

unsafe fn text<'a>(value: *const c_char) -> Result<&'a str, (u8, String)> {
    if value.is_null() {
        return Err(input("参数为空"));
    }
    // 调用方提供有效的 NUL 结尾字符串，借用只在本次调用内有效。
    unsafe { CStr::from_ptr(value) }
        .to_str()
        .map_err(|error| input(error.to_string()))
}

unsafe fn input_json(value: *const c_char) -> Reply {
    serde_json::from_str(unsafe { text(value) }?).map_err(|error| input(error.to_string()))
}

pub(crate) fn publish(value: &Value) {
    let callback = *PROGRESS.lock().unwrap();
    if let Some(callback) = callback {
        let message = c_json(value);
        if !message.is_null() {
            callback(message);
        }
    }
}

fn log_error(message: &str) {
    let callback = *LOG.lock().unwrap();
    if let Some(callback) = callback
        && let Ok(message) = CString::new(message)
    {
        let timestamp = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis() as i64;
        callback(
            2,
            message.as_ptr(),
            c"".as_ptr(),
            c"".as_ptr(),
            0,
            timestamp,
        );
    } else {
        eprintln!("{message}");
    }
}

#[unsafe(no_mangle)]
pub extern "C" fn create() -> *mut c_char {
    result(|| Ok(Value::Null))
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn init(config: *const c_char) -> *mut c_char {
    result(|| {
        let config = unsafe { input_json(config) }?;
        let mut service = SERVICE.lock().unwrap();
        if service.is_none() {
            *service = Some(Service::start(config)?);
        }
        Ok(json!({"absolute_paths": true}))
    })
}

#[unsafe(no_mangle)]
pub extern "C" fn destroy() {
    let _ = catch_unwind(|| {
        let mut global = SERVICE.lock().unwrap();
        if let Some(service) = global.take() {
            let _ = command(&service.sender, Action::Shutdown, Value::Null);
            let _ = service.worker.join();
        }
        *PROGRESS.lock().unwrap() = None;
        *LOG.lock().unwrap() = None;
    });
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn release_memory(pointer: *mut c_void) {
    if !pointer.is_null() {
        // 只接受本库转移给调用方的、尚未释放的字符串。
        drop(unsafe { CString::from_raw(pointer.cast()) });
    }
}

#[unsafe(no_mangle)]
pub extern "C" fn set_progress_callback(callback: Option<Progress>) -> *mut c_char {
    result(|| {
        *PROGRESS.lock().unwrap() = callback;
        Ok(Value::Null)
    })
}

#[unsafe(no_mangle)]
pub extern "C" fn set_log_callback(callback: Option<Log>) -> *mut c_char {
    result(|| {
        *LOG.lock().unwrap() = callback;
        Ok(Value::Null)
    })
}

macro_rules! dispatch {
    ($($name:ident: $action:ident),+ $(,)?) => {$(
        #[unsafe(no_mangle)]
        pub unsafe extern "C" fn $name(params: *const c_char) -> *mut c_char {
            result(|| send(Action::$action, unsafe { input_json(params) }?))
        }
    )+};
}

dispatch!(
    set_config: Config, add_task: Add, pause_task: Pause, resume_task: Resume,
    delete_task: Delete, list_tasks: List, get_task: Get,
);

#[unsafe(no_mangle)]
pub unsafe extern "C" fn parse_http_url(url: *const c_char) -> *mut c_char {
    result(|| {
        let url =
            reqwest::Url::parse(unsafe { text(url) }?).map_err(|error| input(error.to_string()))?;
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .map_err(|error| (1, error.to_string()))?;
        let metadata = runtime
            .block_on(async {
                HttpEngine::new(1, 1)?
                    .probe(url.clone(), &CancellationToken::new())
                    .await
            })
            .map_err(|error| {
                log_error(&format!("HTTP 探测失败: {error}"));
                (5, error.to_string())
            })?;
        Ok(json!({
            "url": url.as_str(), "support_range": metadata.supports_range,
            "files": [{"file_index": 0, "name": metadata.file_name, "path": metadata.file_name, "total_size": metadata.size}]
        }))
    })
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn get_files(params: *const c_char) -> *mut c_char {
    result(|| {
        let data = unsafe { input_json(params) }?;
        let dir = data
            .get("dir_path")
            .and_then(Value::as_str)
            .filter(|p| !p.is_empty())
            .ok_or_else(|| input("目录不能为空"))?;
        let directory =
            std::fs::read_dir(Path::new(dir)).map_err(|error| (5, error.to_string()))?;
        let mut files = Vec::new();
        for entry in directory {
            let entry = entry.map_err(|error| (5, error.to_string()))?;
            let kind = entry.file_type().map_err(|error| (5, error.to_string()))?;
            if !(kind.is_dir() || kind.is_file()) {
                continue;
            }
            let path = entry.path();
            let name = entry.file_name().to_string_lossy().into_owned();
            let size = entry.metadata().map_or(0, |metadata| metadata.len());
            files.push(json!({
                "name": name, "path": name, "full_path": path, "is_dir": kind.is_dir(),
                "extension": path.extension().and_then(|v| v.to_str()).unwrap_or(""),
                "total_size": if kind.is_dir() { 0 } else { size }, "file_index": -1
            }));
        }
        Ok(Value::Array(files))
    })
}

macro_rules! unavailable {
    ($($name:ident),+ $(,)?) => {$(
        #[unsafe(no_mangle)]
        pub extern "C" fn $name(_: *const c_char) -> *mut c_char {
            result(|| Err((5, "当前 Rust 试用版暂不支持此功能".to_owned())))
        }
    )+};
}

unavailable!(
    parse_magnet,
    parse_torrent_file,
    set_file_priority,
    scan_local_file,
    save_playback_progress
);

#[cfg(test)]
mod tests {
    use super::*;
    use std::{
        io::{Read, Write},
        net::TcpListener,
        sync::atomic::{AtomicBool, Ordering},
        thread,
        time::{Duration, Instant},
    };

    static COMPLETED: AtomicBool = AtomicBool::new(false);

    extern "C" fn on_progress(message: *const c_char) {
        if let Ok(value) = unsafe { input_json(message) } {
            if value["status"] == 2 {
                COMPLETED.store(true, Ordering::Relaxed);
            }
        }
        unsafe {
            release_memory(message.cast_mut().cast());
        }
    }

    fn take(pointer: *mut c_char) -> Value {
        let value = unsafe { input_json(pointer) }.expect("ABI 返回 JSON");
        unsafe {
            release_memory(pointer.cast());
        }
        assert_eq!(value["code"], 0, "{value}");
        value["data"].clone()
    }

    fn call(function: unsafe extern "C" fn(*const c_char) -> *mut c_char, value: Value) -> Value {
        let value = CString::new(value.to_string()).unwrap();
        take(unsafe { function(value.as_ptr()) })
    }

    #[test]
    fn abi_queue_download_restart_and_delete() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let url = format!("http://{}/payload", listener.local_addr().unwrap());
        let server = thread::spawn(move || {
            for _ in 0..2 {
                let (mut socket, _) = listener.accept().unwrap();
                let mut request = Vec::new();
                while !request.ends_with(b"\r\n\r\n") {
                    let mut byte = [0];
                    socket.read_exact(&mut byte).unwrap();
                    request.push(byte[0]);
                }
                socket.write_all(b"HTTP/1.1 200 OK\r\nConnection: close\r\nContent-Length: 5\r\nContent-Disposition: attachment; filename=fixture.txt\r\n\r\nhello").unwrap();
            }
        });
        let directory =
            std::env::temp_dir().join(format!("rust-wrapper-abi-{}", std::process::id()));
        std::fs::create_dir_all(&directory).unwrap();
        let config = json!({"client_id":"test","work_dir":directory,"save_path":directory,
                            "max_concurrent_downloads":0});
        let id = json!({"task_id":url});
        take(create());
        take(set_progress_callback(Some(on_progress)));
        assert_eq!(call(init, config.clone())["absolute_paths"], true);
        call(add_task, json!({"protocol":0,"client_id":"test","url":url}));
        assert_eq!(call(get_task, id.clone())["status"], 4);
        call(pause_task, id.clone());
        assert_eq!(call(get_task, id.clone())["status"], 1);
        call(set_config, json!({"max_concurrent_downloads":1}));
        call(resume_task, id.clone());
        let deadline = Instant::now() + Duration::from_secs(5);
        while !COMPLETED.load(Ordering::Relaxed) {
            assert!(
                Instant::now() < deadline,
                "未收到完成回调: {}",
                call(get_task, id.clone())
            );
            thread::sleep(Duration::from_millis(10));
        }
        assert_eq!(
            std::fs::read(directory.join("fixture.txt")).unwrap(),
            b"hello"
        );
        destroy();
        call(init, config);
        assert_eq!(call(get_task, id.clone())["status"], 2);
        call(delete_task, json!({"task_id":url,"delete_files":true}));
        loop {
            if call(list_tasks, json!({"client_id":"test"})) == json!([]) {
                break;
            }
            assert!(Instant::now() < deadline);
            thread::sleep(Duration::from_millis(10));
        }
        assert!(!directory.join("fixture.txt").exists());
        destroy();
        server.join().unwrap();
        std::fs::remove_dir_all(directory).unwrap();
    }
}
