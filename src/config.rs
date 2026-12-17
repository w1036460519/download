use crate::error::{TaskResult, input};
use std::path::{Path, PathBuf};

/// Rust 服务运行配置，document_path 只用于应用数据和种子归档。
#[derive(Clone, serde::Deserialize)]
pub(crate) struct Config {
    pub client_id: String,
    pub document_path: PathBuf,
    /// 最大同时下载数
    pub max_concurrent_downloads: usize,
    /// 每秒字节上限，0 表示不限速。HTTP 限制下载，BT 上传和下载各自使用该上限。
    pub dl_rate_limit: u64,
    /// 0 表示完成后不做种，未下发时保留原先的完成即停止行为。
    #[serde(default)]
    pub seed_ratio_limit: i32,
    pub max_retries: u32,
    pub network_type: u8,
    pub allow_mobile_data: bool,
}

impl Config {
    /// 仅在当前为移动网络时检查移动网络下载开关。
    pub(crate) fn network_allowed(&self) -> bool {
        self.network_type != 2 || self.allow_mobile_data
    }

    pub(crate) fn documents_dir(&self) -> Option<&Path> {
        self.document_path
            .is_absolute()
            .then_some(self.document_path.as_path())
    }

    pub(crate) fn work_dir(&self) -> TaskResult<PathBuf> {
        self.documents_dir()
            .map(|path| path.join("application"))
            .ok_or_else(|| input("缺少绝对 Documents 路径"))
    }

    /// 检查调用配置，供调度接入时使用同一套参数。
    pub(crate) fn validate(&self) -> TaskResult<()> {
        self.work_dir()?;
        if self.client_id.is_empty() || self.network_type > 2 {
            return Err(input("App 标识或网络类型无效"));
        }
        Ok(())
    }
}
