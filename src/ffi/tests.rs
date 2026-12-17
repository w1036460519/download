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
            // SAFETY: 测试只传入本库刚返回且尚未释放的结果。
            unsafe { CStr::from_ptr(result) }.to_bytes(),
        );
        // SAFETY: JSON 已被完整复制，测试不再使用此指针。
        unsafe { release_task_result(result) };
        parsed.unwrap()
    };
    // SAFETY: 所有入参都由测试持有，空指针仅用于验证缺参处理。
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
            c"{\"app_id\":\"test\",\"protocol\":\"https://example.invalid/raw-error\"}".as_ptr(),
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
