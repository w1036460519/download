//! C ABI 使用 UTF-8 JSON 字符串交换数据。

mod types;

use std::{
    ffi::{CString, c_char},
    panic::{AssertUnwindSafe, catch_unwind},
    path::Path,
    sync::{RwLock, RwLockReadGuard},
};

use crate::{
    config::Config,
    error::{TaskError, TaskResult},
    logging,
    service::{ProgressCallback, Service, response::ApiResponse},
    task::TaskParams,
    transfer::TaskFfi,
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
            Err(TaskError::Service("下载器内部异常".into())).into()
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
        .map_err(|_| TaskError::Service("下载服务锁异常".to_owned()))?;
    if guard.is_none() {
        return Err(TaskError::Service("下载器未初始化".into()));
    }
    Ok(guard)
}

/// # Safety
/// 参数可为空指针，否则须为以 NUL 结尾的 UTF-8 JSON，调用返回前保持可读且不被修改。
#[unsafe(no_mangle)]
pub unsafe extern "C" fn init(config: *const c_char) -> *mut c_char {
    run("init", true, || {
        // SAFETY: 调用方保证非空参数在调用期间为有效 C 字符串，反序列化后不保留指针。
        let config: Config = unsafe { types::request(config)? };
        let mut guard = SERVICE
            .write()
            .map_err(|_| TaskError::Service("下载服务锁异常".to_owned()))?;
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

/// # Safety
/// 参数可为空指针，否则须为以 NUL 结尾的 UTF-8 JSON，调用返回前保持可读且不被修改。
#[unsafe(no_mangle)]
pub unsafe extern "C" fn set_config(config: *const c_char) -> *mut c_char {
    run("set_config", true, || {
        // SAFETY: 调用方保证非空参数在调用期间为有效 C 字符串，反序列化后不保留指针。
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

/// # Safety
/// 只接受空指针或本库返回的原始结果指针，调用前须已结束读取，同一个结果只能释放一次。
#[unsafe(no_mangle)]
pub unsafe extern "C" fn release_task_result(result: *mut c_char) {
    // SAFETY: 由调用方归还本库分配的结果，交给原分配器释放一次。
    unsafe { types::free_result(result) };
}

unsafe fn call_task<T: serde::Serialize>(
    name: &str,
    audit_success: bool,
    params: *const c_char,
    operation: impl FnOnce(&Service, TaskParams) -> TaskResult<T>,
) -> *mut c_char {
    run(name, audit_success, || {
        // SAFETY: 调用方保证非空参数在调用期间为有效 C 字符串，反序列化后不保留指针。
        let params = unsafe { types::request(params)? };
        let guard = service()?;
        let service = guard.as_ref().expect("服务已初始化");
        operation(service, params)
    })
}

/// # Safety
/// 参数可为空指针，否则须为以 NUL 结尾的 UTF-8 JSON，调用返回前保持可读且不被修改。
#[unsafe(no_mangle)]
pub unsafe extern "C" fn add_task(params: *const c_char) -> *mut c_char {
    // SAFETY: 沿用入口的 JSON 字符串约定，call_task 在返回前完成读取。
    unsafe { call_task("add_task", true, params, Service::add_task) }
}

/// # Safety
/// 参数可为空指针，否则须为以 NUL 结尾的 UTF-8 JSON，调用返回前保持可读且不被修改。
#[unsafe(no_mangle)]
pub unsafe extern "C" fn pause_task(params: *const c_char) -> *mut c_char {
    // SAFETY: 沿用入口的 JSON 字符串约定，call_task 在返回前完成读取。
    unsafe { call_task("pause_task", true, params, Service::pause_task) }
}

/// # Safety
/// 参数可为空指针，否则须为以 NUL 结尾的 UTF-8 JSON，调用返回前保持可读且不被修改。
#[unsafe(no_mangle)]
pub unsafe extern "C" fn resume_task(params: *const c_char) -> *mut c_char {
    // SAFETY: 沿用入口的 JSON 字符串约定，call_task 在返回前完成读取。
    unsafe { call_task("resume_task", true, params, Service::resume_task) }
}

/// # Safety
/// 参数可为空指针，否则须为以 NUL 结尾的 UTF-8 JSON，调用返回前保持可读且不被修改。
#[unsafe(no_mangle)]
pub unsafe extern "C" fn delete_task(params: *const c_char) -> *mut c_char {
    // SAFETY: 沿用入口的 JSON 字符串约定，call_task 在返回前完成读取。
    unsafe { call_task("delete_task", true, params, Service::delete_task) }
}

/// # Safety
/// 参数可为空指针，否则须为以 NUL 结尾的 UTF-8 JSON，调用返回前保持可读且不被修改。
#[unsafe(no_mangle)]
pub unsafe extern "C" fn get_task(params: *const c_char) -> *mut c_char {
    // SAFETY: 沿用入口的 JSON 字符串约定，call_task 在返回前完成读取。
    unsafe { call_task("get_task", false, params, Service::get_task) }
}

#[unsafe(no_mangle)]
pub extern "C" fn list_tasks(_request: *const c_char) -> *mut c_char {
    run("list_tasks", false, || {
        let tasks = service()?.as_ref().expect("服务已初始化").list_tasks()?;
        Ok(tasks)
    })
}

/// # Safety
/// 参数可为空指针，否则须为以 NUL 结尾的 UTF-8 JSON，调用返回前保持可读且不被修改。
#[unsafe(no_mangle)]
pub unsafe extern "C" fn parse_task(params: *const c_char) -> *mut c_char {
    run_response("parse_task", true, || {
        // SAFETY: 调用方保证非空参数在调用期间为有效 C 字符串，反序列化后不保留指针。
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

/// # Safety
/// 参数可为空指针，否则须为以 NUL 结尾的 UTF-8 JSON，调用返回前保持可读且不被修改。
#[unsafe(no_mangle)]
pub unsafe extern "C" fn get_files(directory: *const c_char) -> *mut c_char {
    run("get_files", false, || {
        #[derive(serde::Deserialize)]
        struct Request {
            directory: String,
        }
        // SAFETY: 调用方保证非空参数在调用期间为有效 C 字符串，反序列化后不保留指针。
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
mod tests;
