//! C ABI 使用 UTF-8 JSON 字符串交换数据。

mod audit;
mod types;

use std::{
    ffi::c_char,
    panic::{AssertUnwindSafe, catch_unwind},
    path::Path,
    sync::{Mutex, MutexGuard},
    time::Instant,
};

use crate::{
    manager::{Config, TaskResult, input},
    service::{Service, Wake},
    task::TaskParams,
};
use types::Response;

static SERVICE: Mutex<Option<Service>> = Mutex::new(None);

/// 新接口有独立的版本探测，加载后先检查布局再调用同名方法。
#[unsafe(no_mangle)]
pub extern "C" fn download_abi_version() -> u32 {
    4
}

fn run(
    operation: &str,
    audit_success: bool,
    call: impl FnOnce(&mut audit::Context) -> TaskResult<Response>,
) -> *mut c_char {
    let started = Instant::now();
    let mut context = audit::Context::default();
    let result = catch_unwind(AssertUnwindSafe(|| call(&mut context)))
        .unwrap_or_else(|_| Err((1, "下载器内部异常".into())));
    if audit_success || result.is_err() {
        audit::record(operation, started, &context, &result);
    }
    types::result(result)
}

fn service() -> TaskResult<MutexGuard<'static, Option<Service>>> {
    let guard = SERVICE
        .lock()
        .map_err(|_| (1, "下载服务锁异常".to_owned()))?;
    if guard.is_none() {
        return Err((1, "下载器未初始化".into()));
    }
    Ok(guard)
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn init(config: *const c_char) -> *mut c_char {
    run("init", true, |context| {
        let config: Config = unsafe { types::request(config)? };
        context.app_id = Some(config.client_id.clone());
        let mut guard = SERVICE
            .lock()
            .map_err(|_| (1, "下载服务锁异常".to_owned()))?;
        if guard.is_some() {
            return Err(input("下载器已初始化"));
        }
        if let Some(directory) = config.documents_dir() {
            audit::open(directory);
        }
        *guard = Some(Service::start(config)?);
        Ok(Response::default())
    })
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn set_config(config: *const c_char) -> *mut c_char {
    run("set_config", true, |context| {
        let config: Config = unsafe { types::request(config)? };
        context.app_id = Some(config.client_id.clone());
        service()?
            .as_mut()
            .expect("服务已初始化")
            .configure(config)?;
        Ok(Response::default())
    })
}

#[unsafe(no_mangle)]
pub extern "C" fn destroy() {
    let _ = catch_unwind(|| {
        let mut guard = SERVICE.lock().unwrap_or_else(|error| error.into_inner());
        let started = Instant::now();
        if let Some(service) = guard.take() {
            drop(service);
            audit::record("destroy", started, &audit::Context::default(), &Ok(()));
        }
        audit::close();
    });
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn release_task_result(result: *mut c_char) {
    unsafe { types::free_result(result) };
}

unsafe fn call_task(
    name: &str,
    audit_success: bool,
    params: *const c_char,
    operation: impl FnOnce(&mut Service, TaskParams) -> TaskResult<Response>,
) -> *mut c_char {
    run(name, audit_success, |context| {
        let params = unsafe { types::request(params)? };
        context.task(&params);
        let mut guard = service()?;
        let service = guard.as_mut().expect("服务已初始化");
        operation(service, params)
    })
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn add_task(params: *const c_char) -> *mut c_char {
    unsafe {
        call_task("add_task", true, params, |service, value| {
            service.add_task(value)?;
            Ok(Response::default())
        })
    }
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn pause_task(params: *const c_char) -> *mut c_char {
    unsafe {
        call_task("pause_task", true, params, |service, value| {
            service.pause_task(value)?;
            Ok(Response::default())
        })
    }
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn resume_task(params: *const c_char) -> *mut c_char {
    unsafe {
        call_task("resume_task", true, params, |service, value| {
            service.resume_task(value)?;
            Ok(Response::default())
        })
    }
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn delete_task(params: *const c_char) -> *mut c_char {
    unsafe {
        call_task("delete_task", true, params, |service, value| {
            service.delete_task(value)?;
            Ok(Response::default())
        })
    }
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn get_task(params: *const c_char) -> *mut c_char {
    unsafe {
        call_task("get_task", false, params, |service, value| {
            service.get_task(value).map(Response::task)
        })
    }
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn list_tasks(_request: *const c_char) -> *mut c_char {
    run("list_tasks", false, |_| {
        let tasks = service()?.as_ref().expect("服务已初始化").list_tasks()?;
        Ok(Response {
            tasks,
            ..Response::default()
        })
    })
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn parse_task(params: *const c_char) -> *mut c_char {
    run("parse_task", true, |context| {
        let params = unsafe { types::request(params)? };
        context.task(&params);
        let task = service()?
            .as_ref()
            .expect("服务已初始化")
            .parse_task(&params)?;
        context.set_task_id(Some(&task.task_id));
        Ok(Response {
            parsed: Some(task),
            ..Response::default()
        })
    })
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn get_files(directory: *const c_char) -> *mut c_char {
    run("get_files", false, |_| {
        #[derive(serde::Deserialize)]
        struct Request {
            directory: String,
        }
        let request: Request = unsafe { types::request(directory)? };
        let files = service()?
            .as_ref()
            .expect("服务已初始化")
            .get_files(Path::new(&request.directory))?;
        Ok(Response {
            files,
            ..Response::default()
        })
    })
}

/// 回调仅唤醒 Dart。它必须异步派发，不能在回调栈内重入 ABI。
/// 取消订阅时同时清空队列，避免关闭监听器后遗留外部指针。
#[unsafe(no_mangle)]
pub extern "C" fn set_progress_callback(callback: Option<Wake>) {
    let guard = SERVICE.lock().unwrap_or_else(|error| error.into_inner());
    if let Some(service) = guard.as_ref() {
        service.set_progress_callback(callback);
    }
}

#[unsafe(no_mangle)]
pub extern "C" fn take_task_events() -> *mut c_char {
    run("take_task_events", false, |_| {
        let guard = service()?;
        Ok(Response {
            tasks: guard.as_ref().expect("服务已初始化").take_task_events(),
            ..Response::default()
        })
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{
        ffi::{CStr, CString},
        ptr,
        sync::mpsc::{self, Sender},
        time::Duration,
    };

    static WAKES: Mutex<Option<Sender<Option<String>>>> = Mutex::new(None);
    extern "C" fn on_wake() {
        if let Some(sender) = WAKES.lock().unwrap().as_ref() {
            let _ = sender.send(std::thread::current().name().map(str::to_owned));
        }
    }

    #[test]
    fn task_operations_return_status_and_publish_changes() {
        let (sender, wakes) = mpsc::channel();
        *WAKES.lock().unwrap() = Some(sender);
        let temp = tempfile::tempdir().unwrap();
        let config = CString::new(
            serde_json::json!({
                "client_id": "test", "default_save_key": "document",
                "save_path_map": { "document": temp.path() }, "dl_rate_limit": 0,
                "max_concurrent_downloads": 5, "max_retries": 2, "network_type": 1,
                "allow_mobile_data": false
            })
            .to_string(),
        )
        .unwrap();
        let params = c"{\"app_id\":\"test\",\"task_id\":\"https://example.invalid/file\",\"protocol\":\"http\"}";
        let read = |result: *mut c_char| {
            let parsed = serde_json::from_slice::<serde_json::Value>(
                unsafe { CStr::from_ptr(result) }.to_bytes(),
            );
            unsafe { release_task_result(result) };
            parsed.unwrap()
        };
        unsafe {
            assert_eq!(read(init(config.as_ptr()))["code"], 0);
            set_progress_callback(Some(on_wake));
            for call in [
                add_task as unsafe extern "C" fn(_) -> _,
                pause_task,
                resume_task,
            ] {
                let result = read(call(params.as_ptr()));
                assert_eq!(result, serde_json::json!({"code": 0}));
            }
            let wake = wakes.recv_timeout(Duration::from_secs(2)).unwrap();
            assert_eq!(wake.as_deref(), Some("download-scheduler"));
            let events = read(take_task_events());
            let changes = events["tasks"].as_array().unwrap();
            assert_eq!(
                changes
                    .iter()
                    .map(|task| task["status"].as_u64().unwrap())
                    .collect::<Vec<_>>(),
                [4, 1, 4]
            );
            assert!(
                changes
                    .iter()
                    .all(|task| task["task_id"] == "https://example.invalid/file")
            );
            assert_eq!(read(add_task(params.as_ptr()))["code"], 0);
            assert_eq!(read(resume_task(params.as_ptr()))["code"], 0);
            assert_eq!(
                read(get_task(params.as_ptr()))["tasks"][0]["protocol"],
                "http"
            );
            assert!(wakes.try_recv().is_err());
            assert_eq!(read(take_task_events()), serde_json::json!({"code":0}));
            assert_eq!(
                read(delete_task(params.as_ptr())),
                serde_json::json!({"code":0})
            );
            assert!(wakes.recv_timeout(Duration::from_secs(2)).is_ok());
            assert_eq!(read(take_task_events())["tasks"][0]["deleted"], true);
            assert_ne!(read(get_task(params.as_ptr()))["code"], 0);
            assert_eq!(read(list_tasks(ptr::null()))["code"], 0);
            assert_eq!(read(add_task(ptr::null()))["code"], 3);
            assert_eq!(read(add_task(c"{".as_ptr()))["code"], 3);
        }
        destroy();
        let log = std::fs::read_to_string(temp.path().join("application/logs/wrapper-audit.jsonl"))
            .unwrap();
        let entries: Vec<serde_json::Value> = log
            .lines()
            .map(|line| serde_json::from_str(line).unwrap())
            .collect();
        assert!(
            entries
                .iter()
                .any(|entry| entry["operation"] == "pause_task"
                    && entry["remote_host"] == "example.invalid"
                    && entry["code"] == 0)
        );
        assert!(
            entries
                .iter()
                .any(|entry| entry["operation"] == "add_task" && entry["code"] == 3)
        );
        assert!(!log.contains("https://example.invalid/file"));
        *WAKES.lock().unwrap() = None;
    }
}
