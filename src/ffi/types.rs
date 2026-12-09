//! JSON 协议转换。每个结果由单个 CString 持有。

use std::ffi::{CStr, CString, c_char};

use serde::{Serialize, de::DeserializeOwned};

use crate::{
    manager::{TaskResult, input, task::Task},
    task::{TaskFfi, TaskFileFfi},
};

#[derive(Default)]
pub(super) struct Response {
    pub tasks: Vec<TaskFfi>,
    pub files: Vec<TaskFileFfi>,
    pub parsed: Option<Task>,
}

impl Response {
    pub fn task(mut snapshot: TaskFfi) -> Self {
        let files = std::mem::take(&mut snapshot.files);
        Self {
            tasks: vec![snapshot],
            files,
            parsed: None,
        }
    }
}

#[derive(Default, Serialize)]
struct Envelope {
    code: u8,
    #[serde(skip_serializing_if = "String::is_empty")]
    message: String,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    tasks: Vec<TaskFfi>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    files: Vec<TaskFileFfi>,
    #[serde(skip_serializing_if = "Option::is_none")]
    parsed_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    parsed_name: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    parsed_size: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    supports_range: Option<bool>,
}

pub(super) fn result(result: TaskResult<Response>) -> *mut c_char {
    let envelope = match result {
        Ok(response) => {
            let mut envelope = Envelope {
                tasks: response.tasks,
                files: response.files,
                ..Envelope::default()
            };
            if let Some(parsed) = response.parsed {
                envelope.files.extend(
                    parsed
                        .files
                        .iter()
                        .map(|file| file.snapshot(&parsed.task_id)),
                );
                envelope.parsed_id = Some(parsed.task_id);
                envelope.parsed_name = Some(parsed.name);
                envelope.parsed_size = parsed.total_size;
                envelope.supports_range = Some(parsed.supports_range);
            }
            envelope
        }
        Err((code, message)) => Envelope {
            code,
            message,
            ..Envelope::default()
        },
    };

    serde_json::to_vec(&envelope)
        .ok()
        .and_then(|bytes| CString::new(bytes).ok())
        .unwrap_or_else(|| c"{\"code\":1,\"message\":\"JSON 结果编码失败\"}".into())
        .into_raw()
}

/// 指针须来自本库且尚未释放。
pub(super) unsafe fn free_result(result: *mut c_char) {
    if !result.is_null() {
        drop(unsafe { CString::from_raw(result) });
    }
}

/// 只在本次调用期间借用 C 字符串，反序列化结果拥有自己的数据。
pub(super) unsafe fn request<T: DeserializeOwned>(pointer: *const c_char) -> TaskResult<T> {
    if pointer.is_null() {
        return Err(input("缺少 JSON 参数"));
    }
    serde_json::from_slice(unsafe { CStr::from_ptr(pointer) }.to_bytes())
        .map_err(|error| input(format!("JSON 参数无效：{error}")))
}
