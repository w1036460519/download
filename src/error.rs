//! 业务层保留错误类型，只在 API 边界映射数字错误码。
use std::fmt;

pub(crate) type TaskResult<T> = Result<T, TaskError>;

#[derive(Debug)]
pub(crate) enum TaskError {
    Service(String),
    InvalidInput(String),
    NotFound,
    Failed(String),
}

impl fmt::Display for TaskError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Service(message) | Self::InvalidInput(message) | Self::Failed(message) => {
                f.write_str(message)
            }
            Self::NotFound => f.write_str("任务不存在"),
        }
    }
}

impl std::error::Error for TaskError {}

pub(crate) fn input(message: impl Into<String>) -> TaskError {
    TaskError::InvalidInput(message.into())
}

pub(crate) fn failed(error: impl fmt::Display) -> TaskError {
    TaskError::Failed(error.to_string())
}
