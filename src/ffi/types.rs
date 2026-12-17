//! JSON 协议转换。每个结果由单个 CString 持有。

use std::ffi::{CStr, CString, c_char};

use serde::{Serialize, de::DeserializeOwned};

use crate::{
    error::{TaskResult, input},
    service::response::ApiResponse,
};

pub(super) fn encode<T: Serialize>(envelope: ApiResponse<T>) -> CString {
    serde_json::to_vec(&envelope)
        .ok()
        .and_then(|bytes| CString::new(bytes).ok())
        .unwrap_or_else(|| c"{\"code\":1,\"msg\":\"JSON 结果编码失败\",\"data\":null}".into())
}

/// 指针须来自本库且尚未释放。
pub(super) unsafe fn free_result(result: *mut c_char) {
    if !result.is_null() {
        // SAFETY: 非空指针由 CString::into_raw 移交，只在此处回收一次。
        drop(unsafe { CString::from_raw(result) });
    }
}

/// 只在本次调用期间借用 C 字符串，反序列化结果拥有自己的数据。
pub(super) unsafe fn request<T: DeserializeOwned>(pointer: *const c_char) -> TaskResult<T> {
    if pointer.is_null() {
        return Err(input("缺少 JSON 参数"));
    }
    // SAFETY: 已排除空指针，调用方保证字符串在反序列化结束前有效。
    serde_json::from_slice(unsafe { CStr::from_ptr(pointer) }.to_bytes())
        .map_err(|error| input(format!("JSON 参数无效：{error}")))
}
