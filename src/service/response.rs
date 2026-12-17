//! 服务返回给 App 的响应模型。

use serde::Serialize;

use crate::{
    error::{TaskError, TaskResult},
    task::Task,
    transfer::TaskFileFfi,
};

#[derive(Serialize)]
pub(crate) struct ParsedTaskFfi {
    task_id: String,
    name: String,
    total_size: Option<u64>,
    supports_range: bool,
    files: Vec<TaskFileFfi>,
    torrent_path: Option<std::path::PathBuf>,
}

impl ParsedTaskFfi {
    pub(crate) fn new(parsed: Task, torrent_path: Option<std::path::PathBuf>) -> Self {
        let files = parsed
            .files
            .iter()
            .map(|file| file.snapshot(&parsed.task_id))
            .collect();
        Self {
            task_id: parsed.task_id,
            name: parsed.name,
            total_size: parsed.total_size,
            supports_range: parsed.supports_range,
            files,
            torrent_path,
        }
    }
}

#[derive(Serialize)]
pub(crate) struct ApiResponse<T> {
    code: u8,
    msg: String,
    data: Option<T>,
}

impl<T> From<TaskResult<T>> for ApiResponse<T> {
    fn from(result: TaskResult<T>) -> Self {
        match result {
            Ok(data) => Self {
                code: 0,
                msg: String::new(),
                data: Some(data),
            },
            Err(error) => Self {
                code: match error {
                    TaskError::Service(_) => 1,
                    TaskError::InvalidInput(_) => 3,
                    TaskError::NotFound | TaskError::Failed(_) => 5,
                },
                msg: error.to_string(),
                data: None,
            },
        }
    }
}

impl<T> ApiResponse<T> {
    pub fn error(&self) -> Option<(u8, &str)> {
        (self.code != 0).then_some((self.code, self.msg.as_str()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn errors_keep_the_app_contract() {
        for (error, code) in [
            (TaskError::Service("服务错误".into()), 1),
            (TaskError::InvalidInput("参数错误".into()), 3),
            (TaskError::Failed("操作失败".into()), 5),
            (TaskError::NotFound, 5),
        ] {
            let message = error.to_string();
            let response: ApiResponse<()> = Err(error).into();
            assert_eq!(
                serde_json::to_value(response).unwrap(),
                serde_json::json!({"code":code, "msg":message, "data":null})
            );
        }
    }
}
