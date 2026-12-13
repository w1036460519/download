//! C ABI 使用 UTF-8 JSON 字符串交换数据。

mod types;

use std::{
    ffi::{CString, c_char},
    panic::{AssertUnwindSafe, catch_unwind},
    path::Path,
    sync::{RwLock, RwLockReadGuard},
};

use crate::{
    logging,
    manager::{Config, TaskResult},
    service::{ProgressCallback, Service, response::ApiResponse},
    task::{TaskFfi, TaskParams},
};

// 生命周期使用写锁，普通调用共享读锁。
static SERVICE: RwLock<Option<Service>> = RwLock::new(None);

/// 新接口有独立的版本探测，加载后先检查布局再调用同名方法。
#[unsafe(no_mangle)]
pub extern "C" fn download_abi_version() -> u32 {
    8
}

fn run<T: serde::Serialize>(
    operation: &str,
    audit_success: bool,
    call: impl FnOnce() -> TaskResult<T>,
) -> *mut c_char {
    run_response(operation, audit_success, || Ok(call().into()))
}

fn run_response<T: serde::Serialize>(
    operation: &str,
    audit_success: bool,
    call: impl FnOnce() -> TaskResult<ApiResponse<T>>,
) -> *mut c_char {
    let started = std::time::Instant::now();
    let response = match catch_unwind(AssertUnwindSafe(|| logging::with_logging(call))) {
        Ok(Ok(response)) => response,
        Ok(Err(error)) => Err(error).into(),
        Err(payload) => {
            let reason = payload
                .downcast_ref::<String>()
                .map(String::as_str)
                .or_else(|| payload.downcast_ref::<&str>().copied())
                .unwrap_or("未知 panic");
            logging::with_logging(|| tracing::error!(operation, reason, "FFI 调用异常"));
            Err((1, "下载器内部异常".into())).into()
        }
    };
    logging::with_logging(|| {
        let elapsed_ms = started.elapsed().as_millis() as u64;
        if let Some((code, message)) = response.error() {
            tracing::warn!(operation, code, elapsed_ms,%message);
        } else if audit_success {
            tracing::info!(operation, elapsed_ms, code = 0_u8);
        }
    });
    types::encode(response).into_raw()
}

fn service() -> TaskResult<RwLockReadGuard<'static, Option<Service>>> {
    let guard = SERVICE
        .read()
        .map_err(|_| (1, "下载服务锁异常".to_owned()))?;
    if guard.is_none() {
        return Err((1, "下载器未初始化".into()));
    }
    Ok(guard)
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn init(config: *const c_char) -> *mut c_char {
    run("init", true, || {
        let config: Config = unsafe { types::request(config)? };
        let mut guard = SERVICE
            .write()
            .map_err(|_| (1, "下载服务锁异常".to_owned()))?;
        if let Some(service) = guard.as_ref() {
            // Flutter 热重启会重建 Dart isolate，原生服务和调度线程仍在运行。
            // 先注销旧回调并丢弃未领取的批次，避免更新配置唤醒调度后推送到旧地址。
            service.set_progress_callback(None);
            tracing::info!("重复初始化，复用下载服务并更新配置");
            return service.configure(config);
        }
        if let Some(directory) = config.documents_dir() {
            logging::open(directory);
        }
        *guard = Some(logging::with_logging(|| {
            Service::start(config, encode_task_events)
        })?);
        Ok(())
    })
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn set_config(config: *const c_char) -> *mut c_char {
    run("set_config", true, || {
        let config: Config = unsafe { types::request(config)? };
        service()?
            .as_ref()
            .expect("服务已初始化")
            .configure(config)?;
        Ok(())
    })
}

#[unsafe(no_mangle)]
pub extern "C" fn destroy() {
    let _ = catch_unwind(|| {
        let mut guard = SERVICE.write().unwrap_or_else(|error| error.into_inner());
        if let Some(service) = guard.take() {
            logging::with_logging(|| {
                drop(service);
                tracing::info!(operation = "destroy", code = 0_u8);
            });
        }
        logging::close();
    });
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn release_task_result(result: *mut c_char) {
    unsafe { types::free_result(result) };
}

unsafe fn call_task<T: serde::Serialize>(
    name: &str,
    audit_success: bool,
    params: *const c_char,
    operation: impl FnOnce(&Service, TaskParams) -> TaskResult<T>,
) -> *mut c_char {
    run(name, audit_success, || {
        let params = unsafe { types::request(params)? };
        let guard = service()?;
        let service = guard.as_ref().expect("服务已初始化");
        operation(service, params)
    })
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn add_task(params: *const c_char) -> *mut c_char {
    unsafe { call_task("add_task", true, params, Service::add_task) }
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn pause_task(params: *const c_char) -> *mut c_char {
    unsafe { call_task("pause_task", true, params, Service::pause_task) }
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn resume_task(params: *const c_char) -> *mut c_char {
    unsafe { call_task("resume_task", true, params, Service::resume_task) }
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn delete_task(params: *const c_char) -> *mut c_char {
    unsafe { call_task("delete_task", true, params, Service::delete_task) }
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn get_task(params: *const c_char) -> *mut c_char {
    unsafe { call_task("get_task", false, params, Service::get_task) }
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn list_tasks(_request: *const c_char) -> *mut c_char {
    run("list_tasks", false, || {
        let tasks = service()?.as_ref().expect("服务已初始化").list_tasks()?;
        Ok(tasks)
    })
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn parse_task(params: *const c_char) -> *mut c_char {
    run_response("parse_task", true, || {
        let params = unsafe { types::request(params)? };
        let parse = {
            let guard = service()?;
            guard
                .as_ref()
                .expect("服务已初始化")
                .prepare_parse(params)?
        };
        Ok(parse())
    })
}

#[unsafe(no_mangle)]
pub unsafe extern "C" fn get_files(directory: *const c_char) -> *mut c_char {
    run("get_files", false, || {
        #[derive(serde::Deserialize)]
        struct Request {
            directory: String,
        }
        let request: Request = unsafe { types::request(directory)? };
        let files = service()?
            .as_ref()
            .expect("服务已初始化")
            .get_files(Path::new(&request.directory))?;
        Ok(files)
    })
}

fn encode_task_events(tasks: Vec<TaskFfi>) -> CString {
    types::encode(Ok(tasks).into())
}

/// 回调必须异步执行。注销时清理还未被 App 领取的批次。
#[unsafe(no_mangle)]
pub extern "C" fn set_progress_callback(callback: Option<ProgressCallback>) {
    let guard = SERVICE.read().unwrap_or_else(|error| error.into_inner());
    if let Some(service) = guard.as_ref() {
        service.set_progress_callback(callback);
    }
}

/// 确认批次并转移原分配的所有权。返回空指针时批次已失效。
#[unsafe(no_mangle)]
pub extern "C" fn claim_task_event(batch_id: u64, json: *mut c_char) -> *mut c_char {
    let Ok(guard) = service() else {
        return std::ptr::null_mut();
    };
    guard
        .as_ref()
        .expect("服务已初始化")
        .claim_task_event(batch_id, json)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{
        ffi::{CStr, CString},
        ptr,
        sync::{
            Mutex,
            mpsc::{self, Sender},
        },
        time::Duration,
    };

    static WAKES: Mutex<Option<Sender<(u64, usize)>>> = Mutex::new(None);
    extern "C" fn on_push(id: u64, json: *mut c_char) {
        if let Some(sender) = WAKES.lock().unwrap().as_ref() {
            let _ = sender.send((id, json as usize));
        }
    }

    #[test]
    fn task_operations_return_status_and_publish_changes() {
        let (sender, wakes) = mpsc::channel();
        *WAKES.lock().unwrap() = Some(sender);
        let temp = tempfile::tempdir().unwrap();
        let config = CString::new(
            serde_json::json!({
                "client_id": "test", "document_path": temp.path(), "dl_rate_limit": 0,
                "max_concurrent_downloads": 5, "max_retries": 2, "network_type": 2,
                "allow_mobile_data": false
            })
            .to_string(),
        )
        .unwrap();
        let params = CString::new(serde_json::json!({"app_id":"test","task_id":"https://example.invalid/file","protocol":"http","save_path":temp.path().join("download")}).to_string()).unwrap();
        let read = |result: *mut c_char| {
            let parsed = serde_json::from_slice::<serde_json::Value>(
                unsafe { CStr::from_ptr(result) }.to_bytes(),
            );
            unsafe { release_task_result(result) };
            parsed.unwrap()
        };
        unsafe {
            assert_eq!(read(init(config.as_ptr()))["code"], 0);
            set_progress_callback(Some(on_push));
            let mut changes = Vec::new();
            for call in [
                add_task as unsafe extern "C" fn(_) -> _,
                pause_task,
                resume_task,
            ] {
                let result = read(call(params.as_ptr()));
                assert_eq!(
                    result,
                    serde_json::json!({"code": 0, "msg": "", "data": null})
                );
                // 每次操作后及时领取，验证单次状态变化。
                let (id, address) = wakes.recv_timeout(Duration::from_secs(2)).unwrap();
                let pointer = address as *mut c_char;
                let owned = claim_task_event(id, pointer);
                assert_eq!(owned, pointer);
                assert!(claim_task_event(id, pointer).is_null());
                changes.extend(read(owned)["data"].as_array().unwrap().iter().cloned());
            }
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
            assert_eq!(read(get_task(params.as_ptr()))["data"]["protocol"], "http");
            assert!(wakes.try_recv().is_err());
            // 第一批尚未领取时，后续多次变更合并为最新状态。
            assert_eq!(read(pause_task(params.as_ptr()))["code"], 0);
            let (id, address) = wakes.recv_timeout(Duration::from_secs(2)).unwrap();
            for call in [
                resume_task as unsafe extern "C" fn(_) -> _,
                pause_task,
                resume_task,
            ] {
                assert_eq!(read(call(params.as_ptr()))["code"], 0);
            }
            assert_eq!(
                read(claim_task_event(id, address as *mut c_char))["data"][0]["status"],
                1
            );
            let (id, address) = wakes.recv_timeout(Duration::from_secs(2)).unwrap();
            let batch = read(claim_task_event(id, address as *mut c_char));
            assert_eq!(batch["data"].as_array().unwrap().len(), 1);
            assert_eq!(batch["data"][0]["status"], 4);
            assert_eq!(
                read(delete_task(params.as_ptr())),
                serde_json::json!({"code": 0, "msg": "", "data": null})
            );
            let (id, address) = wakes.recv_timeout(Duration::from_secs(2)).unwrap();
            let pointer = address as *mut c_char;
            let owned = claim_task_event(id, pointer);
            assert_eq!(owned, pointer);
            assert_eq!(read(owned)["data"][0]["deleted"], true);

            assert_eq!(read(add_task(params.as_ptr()))["code"], 0);
            let (id, address) = wakes.recv_timeout(Duration::from_secs(2)).unwrap();
            // 模拟热重启，旧批次失效，任务保留，新订阅仍能接收变更。
            let mut updated: serde_json::Value = serde_json::from_slice(config.as_bytes()).unwrap();
            updated["max_retries"] = 3.into();
            let updated = CString::new(updated.to_string()).unwrap();
            assert_eq!(read(init(updated.as_ptr()))["code"], 0);
            assert!(claim_task_event(id, address as *mut c_char).is_null());
            assert_eq!(read(get_task(params.as_ptr()))["code"], 0);
            set_progress_callback(Some(on_push));
            assert_eq!(read(pause_task(params.as_ptr()))["code"], 0);
            let (id, address) = wakes.recv_timeout(Duration::from_secs(2)).unwrap();
            assert_eq!(
                read(claim_task_event(id, address as *mut c_char))["data"][0]["status"],
                1
            );
            set_progress_callback(None);
            assert_eq!(read(delete_task(params.as_ptr()))["code"], 0);
            assert_ne!(read(get_task(params.as_ptr()))["code"], 0);
            assert_eq!(read(list_tasks(ptr::null()))["code"], 0);
            assert_eq!(read(add_task(ptr::null()))["code"], 3);
            let invalid = read(add_task(
                c"{\"app_id\":\"test\",\"protocol\":\"https://example.invalid/raw-error\"}"
                    .as_ptr(),
            ));
            assert_eq!(invalid["code"], 3);
            assert!(invalid["data"].is_null());
            assert!(invalid["msg"].as_str().is_some_and(|msg| !msg.is_empty()));
            assert_eq!(read(list_tasks(ptr::null()))["data"], serde_json::json!([]));
        }
        destroy();
        let directory = temp.path().join("application/logs");
        let file = std::fs::read_dir(directory)
            .unwrap()
            .map(|entry| entry.unwrap())
            .find(|entry| {
                entry
                    .file_name()
                    .to_string_lossy()
                    .starts_with(logging::PREFIX)
            })
            .unwrap();
        let log = std::fs::read_to_string(file.path()).unwrap();
        let entries: Vec<serde_json::Value> = log
            .lines()
            .map(|line| serde_json::from_str(line).unwrap())
            .collect();
        assert!(
            entries
                .iter()
                .any(|entry| entry["operation"] == "pause_task" && entry["code"] == 0)
        );
        assert!(
            entries
                .iter()
                .any(|entry| entry["operation"] == "add_task" && entry["code"] == 3)
        );
        assert!(entries.iter().all(|entry| {
            let fields = entry.as_object().unwrap();
            ["app_id", "task_id", "remote_host"]
                .iter()
                .all(|field| !fields.contains_key(*field))
        }));
        assert!(entries.iter().all(|entry| {
            entry["timestamp"].as_str().is_some_and(|time| {
                chrono::NaiveDateTime::parse_from_str(time, "%Y-%m-%d %H:%M:%S").is_ok()
            })
        }));
        assert!(entries.iter().any(|entry| {
            entry["operation"] == "add_task"
                && entry["message"]
                    .as_str()
                    .is_some_and(|message| message.contains("https://example.invalid/raw-error"))
        }));
        *WAKES.lock().unwrap() = None;
    }
}
