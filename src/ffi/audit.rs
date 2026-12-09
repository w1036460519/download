//! FFI 操作审计，使用一行一条的 JSON 日志。

use std::{
    fs::{File, OpenOptions},
    io::{self, Write},
    path::Path,
    sync::Mutex,
    time::{Instant, SystemTime, UNIX_EPOCH},
};

use serde::Serialize;

use crate::{manager::TaskResult, task::TaskParams};

static LOG: Mutex<Option<File>> = Mutex::new(None);

#[derive(Default)]
pub(super) struct Context {
    pub app_id: Option<String>,
    task_id: Option<String>,
    remote_host: Option<String>,
}

impl Context {
    pub fn task(&mut self, params: &TaskParams) {
        self.app_id = Some(params.app_id.clone());
        self.set_task_id(params.task_id.as_deref());
    }

    pub fn set_task_id(&mut self, id: Option<&str>) {
        let Some(id) = id else { return };
        if matches!(id.len(), 40 | 64) && id.bytes().all(|byte| byte.is_ascii_hexdigit()) {
            self.task_id = Some(id.to_owned());
        } else if let Ok(url) = reqwest::Url::parse(id) {
            self.remote_host = url.host_str().map(str::to_owned);
        }
    }
}

#[derive(Serialize)]
struct Entry<'a> {
    timestamp_ms: u128,
    elapsed_ms: u128,
    operation: &'a str,
    code: u8,
    #[serde(skip_serializing_if = "Option::is_none")]
    app_id: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    task_id: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    remote_host: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    message: Option<String>,
}

pub(super) fn open(directory: &Path) {
    let path = directory.join("application/logs/wrapper-audit.jsonl");
    let result = std::fs::create_dir_all(directory.join("application/logs"))
        .and_then(|()| OpenOptions::new().create(true).append(true).open(path));
    match result {
        Ok(file) => *LOG.lock().unwrap_or_else(|error| error.into_inner()) = Some(file),
        Err(error) => {
            let _ = writeln!(io::stderr().lock(), "[wrapper] 无法打开审计日志：{error}");
        }
    }
}

pub(super) fn close() {
    LOG.lock().unwrap_or_else(|error| error.into_inner()).take();
}

pub(super) fn record<T>(
    operation: &str,
    started: Instant,
    context: &Context,
    result: &TaskResult<T>,
) {
    let (code, message) = match result {
        Ok(_) => (0, None),
        Err((code, message)) => (*code, Some(audit_message(message))),
    };
    let entry = Entry {
        timestamp_ms: SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis(),
        elapsed_ms: started.elapsed().as_millis(),
        operation,
        code,
        app_id: context.app_id.as_deref(),
        task_id: context.task_id.as_deref(),
        remote_host: context.remote_host.as_deref(),
        message,
    };
    let Ok(mut line) = serde_json::to_vec(&entry) else {
        return;
    };
    line.push(b'\n');
    let mut log = LOG.lock().unwrap_or_else(|error| error.into_inner());
    if let Some(file) = log.as_mut()
        && file.write_all(&line).is_ok()
    {
        return;
    }
    let _ = io::stderr().lock().write_all(&line);
}

fn audit_message(message: &str) -> String {
    if message.starts_with("JSON 参数无效") {
        return "JSON 参数无效".into();
    }
    // 网络错误可能带入完整地址。日志只保留 Context 中提取的主机名。
    message
        .split_whitespace()
        .map(|piece| {
            if piece.contains("://") || piece.contains("magnet:") {
                "[地址已隐藏]"
            } else {
                piece
            }
        })
        .collect::<Vec<_>>()
        .join(" ")
}
