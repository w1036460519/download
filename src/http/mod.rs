//! HTTP 下载引擎。调用方分配目标路径，并在上一轮结束后启动续传。

mod protocol;
mod slots;
mod storage;
mod types;

use reqwest::{
    Client, Response, StatusCode, Url,
    header::{self, HeaderValue},
};
use std::{
    cmp::min,
    ops::Range,
    path::PathBuf,
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, Ordering},
    },
    time::{Duration, Instant},
};
use tokio::{sync::Semaphore, task::JoinSet};
use tracing::instrument::WithSubscriber;

pub use tokio_util::sync::CancellationToken;
pub use types::{Checkpoint, Download, DownloadError, Metadata, Outcome};

use self::{
    protocol::{content_range, identity},
    slots::DownloadSlots,
    storage::{SharedFile, open_file, sync_file, write_at},
};

const MIN_PART: u64 = 4 * 1024 * 1024;

/// 克隆引擎会共享客户端、并发额度和令牌桶。
#[derive(Clone)]
pub struct HttpEngine {
    client: Client,                  // HTTP 客户端。
    slots: Arc<DownloadSlots>,       // 同时下载任务额度。
    requests: Arc<Semaphore>,        // 探测、整文件和分片请求共用的并发额度。
    bucket: Arc<Mutex<Bucket>>,      // 所有下载任务共享的限速令牌桶。
    written: Option<Arc<AtomicU64>>, // 当前任务已写入文件的字节数，供任务管理器读取进度。
    retries: u32,                    // 单个分片首次请求失败后的最大重试次数。
}

// 余额允许为负，已经收到的正文会计入欠额。
struct Bucket {
    rate: u64,        // 速率
    balance: f64,     // 剩余令牌
    updated: Instant, // 补充令牌的时间
}

impl Bucket {
    /// 按经过的时间补充令牌，并把可积累的令牌限制在桶容量以内。
    fn refill(&mut self) {
        let elapsed = self.updated.elapsed().as_secs_f64();
        self.updated = Instant::now();
        self.balance =
            (self.balance + elapsed * self.rate as f64).min((self.rate as f64 / 5.0).max(16_384.0));
    }
}

impl HttpEngine {
    /// 当前尚未启动任务传输。删除时可清理已登记的 HTTP 目标文件。
    pub(crate) fn control_task(
        &self,
        action: crate::task::EngineControl,
        path: Option<&std::path::Path>,
    ) -> std::io::Result<()> {
        if let crate::task::EngineControl::Delete { delete_files: true } = action
            && let Some(path) = path
        {
            match std::fs::remove_file(path) {
                Ok(()) => {}
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                Err(error) => return Err(error),
            }
        }
        Ok(())
    }

    /// 创建引擎并分别设置下载任务数和请求数。下载任务数为零时不限。
    pub fn new(max_downloads: usize, max_requests: usize) -> Result<Self, DownloadError> {
        // 使用随库发布的公共根证书，避免 Android 依赖宿主注入 JNI。
        let provider = rustls::crypto::aws_lc_rs::default_provider();
        let roots =
            rustls::RootCertStore::from_iter(webpki_roots::TLS_SERVER_ROOTS.iter().cloned());
        let tls = rustls::ClientConfig::builder_with_provider(Arc::new(provider))
            .with_safe_default_protocol_versions()
            .expect("AWS-LC 支持默认 TLS 版本")
            .with_root_certificates(roots)
            .with_no_client_auth();
        let client = Client::builder()
            .tls_backend_preconfigured(tls)
            .connect_timeout(Duration::from_secs(60))
            .read_timeout(Duration::from_secs(120))
            .redirect(reqwest::redirect::Policy::custom(|attempt| {
                if attempt.previous().len() >= 10
                    || !matches!(attempt.url().scheme(), "http" | "https")
                {
                    attempt.error("HTTP 重定向超出限制")
                } else {
                    attempt.follow()
                }
            }))
            .build()?;
        Ok(Self {
            client,
            written: None,
            retries: 2,
            slots: Arc::new(DownloadSlots::new(max_downloads)),
            requests: Arc::new(Semaphore::new(
                max_requests.clamp(1, Semaphore::MAX_PERMITS),
            )),
            bucket: Arc::new(Mutex::new(Bucket {
                rate: 0,
                balance: 0.0,
                updated: Instant::now(),
            })),
        })
    }

    /// 更新本引擎的并发上限。降低上限时，进行中的任务继续运行。
    pub(crate) fn set_max_downloads(&self, max_downloads: usize) {
        self.slots.set_limit(max_downloads);
    }

    /// 以字节每秒设置所有 HTTP 分片的共享限速。零表示不限速。
    pub fn set_rate(&self, bytes_per_second: u64) {
        let mut bucket = self.bucket.lock().expect("令牌桶锁");
        bucket.refill();
        if bucket.rate == 0 || bytes_per_second == 0 {
            bucket.balance = 0.0;
        }
        bucket.rate = bytes_per_second;
    }

    /// 为已写入的数据扣减令牌，余额补平后才继续读取下一块。
    async fn throttle(
        &self,
        bytes: usize,
        cancel: &CancellationToken,
    ) -> Result<(), DownloadError> {
        let mut charge = bytes;
        loop {
            {
                // 锁被占用时会阻塞当前线程，无内置超时。锁中毒时 expect 会触发 panic。
                let mut bucket = self.bucket.lock().expect("令牌桶锁");
                if bucket.rate == 0 {
                    return Ok(());
                }
                bucket.refill();
                bucket.balance -= charge as f64;
                // 同一块数据只扣一次，之后只补充令牌并检查余额。
                charge = 0;
                if bucket.balance >= 0.0 {
                    return Ok(());
                }
            }
            // 离开上面的作用域后锁已释放。取消时立即退出，否则 200 毫秒后重查余额。
            tokio::select! {
                _ = cancel.cancelled() => return Err(DownloadError::Cancelled),
                _ = tokio::time::sleep(Duration::from_millis(200)) => {}
            }
        }
    }

    /// 为单个任务绑定进度计数和重试次数，共用原引擎的请求额度和限速。
    pub(crate) fn tracking(&self, written: Arc<AtomicU64>, retries: u32) -> Self {
        let mut engine = self.clone();
        engine.written = Some(written);
        engine.retries = retries;
        engine
    }

    /// 重置当前任务的已写入字节数，续传时以已有分片的字节数为起点。
    fn set_written(&self, bytes: u64) {
        if let Some(written) = &self.written {
            written.store(bytes, Ordering::Relaxed);
        }
    }

    /// 使用已保留的目标路径执行任务，将落盘结果写回任务文件的分片。
    pub(crate) async fn download_task(
        &self,
        task: &mut crate::manager::task::Task,
        cancel: CancellationToken,
    ) -> Result<(), DownloadError> {
        use crate::manager::task::Status;

        let file = task
            .files
            .first()
            .ok_or(DownloadError::InvalidResponse("HTTP 任务尚未解析文件"))?;
        let job = Download {
            url: Url::parse(&task.task_id)
                .map_err(|_| DownloadError::InvalidResponse("无效 HTTP 下载地址"))?,
            path: task
                .file_path(file)
                .ok_or(DownloadError::InvalidResponse("HTTP 任务尚未保留保存路径"))?,
            checkpoint: task.http_checkpoint(),
        };
        match self.download(job, cancel).await? {
            Outcome::Completed { bytes } => {
                task.status = Status::Completed;
                task.total_size = Some(bytes);
                task.update_http_segments(None);
            }
            Outcome::Paused { checkpoint } => {
                task.status = Status::Paused;
                if let Some(checkpoint) = &checkpoint {
                    task.total_size = Some(checkpoint.size);
                }
                task.update_http_segments(checkpoint.as_ref());
            }
        }
        task.total_done = task.http_total_done();
        Ok(())
    }

    /// 同一路径的启动、暂停和删除由调用方串行化。
    pub async fn download(
        &self,
        job: Download,
        cancel: CancellationToken,
    ) -> Result<Outcome, DownloadError> {
        let checkpoint = job.checkpoint.clone();
        match self.download_inner(job, &cancel).await {
            Err(DownloadError::Cancelled) => Ok(Outcome::Paused { checkpoint }),
            result => result,
        }
    }

    /// 探测服务端能力，选择分片或顺序下载，必要时退回整文件请求。
    async fn download_inner(
        &self,
        job: Download,
        cancel: &CancellationToken,
    ) -> Result<Outcome, DownloadError> {
        let _slot = self.slots.acquire(cancel).await?;
        let probe_permit = permit(&self.requests, cancel).await?;
        let (meta, response) = self.inspect(job.url.clone(), cancel).await?;
        if let (true, Some(size), Some(etag)) = (meta.supports_range, meta.size, meta.etag) {
            drop(probe_permit);
            let result = self.ranged(&job, size, etag, cancel).await?;
            if let Some(outcome) = result {
                return Ok(outcome);
            }
            tracing::warn!("服务端分片响应不符合预期，切换到顺序下载，任务 {}", job.url);
            let _permit = permit(&self.requests, cancel).await?;
            let response = self.send(job.url.clone(), None, None, cancel).await;
            let response = match response {
                Err(DownloadError::Cancelled) => return Ok(Outcome::Paused { checkpoint: None }),
                result => result?,
            };
            return self.sequential(&job.path, Some(response), cancel).await;
        }

        tracing::info!(size = ?meta.size, supports_range = meta.supports_range, "开始顺序下载，任务 {}", job.url);
        if let Some(response) = response {
            return self.sequential(&job.path, Some(response), cancel).await;
        }
        if meta.size == Some(0) {
            return self.sequential(&job.path, None, cancel).await;
        }
        let response = self.send(job.url.clone(), None, None, cancel).await?;
        self.sequential(&job.path, Some(response), cancel).await
    }

    /// 清空目标文件并顺序写入正文。空响应表示创建空文件，暂停时不生成续传记录。
    async fn sequential(
        &self,
        path: &PathBuf,
        response: Option<Response>,
        cancel: &CancellationToken,
    ) -> Result<Outcome, DownloadError> {
        if let Some(r) = &response {
            if r.status() != StatusCode::OK {
                return Err(DownloadError::HttpStatus(r.status()));
            }
            if !identity(r) {
                return Err(DownloadError::InvalidResponse("不支持压缩的下载正文"));
            }
        }
        if cancel.is_cancelled() {
            return Err(DownloadError::Cancelled);
        }
        let file = open_file(path.clone(), true).await?;
        self.set_written(0);
        let mut offset = 0;
        let result = if let Some(response) = response {
            let end = response.content_length();
            self.copy_body(response, &file, &mut offset, end, cancel)
                .await
        } else {
            Ok(())
        };
        sync_file(file).await?;
        match result {
            Err(DownloadError::Cancelled) => Ok(Outcome::Paused { checkpoint: None }),
            result => {
                result?;
                Ok(Outcome::Completed { bytes: offset })
            }
        }
    }

    /// 分片退出后统一同步文件，确保暂停返回的记录可以安全复用。
    async fn ranged(
        &self,
        job: &Download,
        size: u64,
        etag: HeaderValue,
        cancel: &CancellationToken,
    ) -> Result<Option<Outcome>, DownloadError> {
        let checkpoint = job.checkpoint.as_ref().filter(|c| {
            c.path == job.path
                && c.url == job.url.as_str()
                && c.size == size
                && c.etag == etag.as_bytes()
        });
        let mut completed = if let Some(c) = checkpoint {
            match tokio::fs::metadata(&job.path).await {
                Ok(file) if file.is_file() && c.ranges.iter().all(|r| r.end <= file.len()) => {
                    c.ranges.clone()
                }
                _ => Vec::new(),
            }
        } else {
            Vec::new()
        };
        if cancel.is_cancelled() {
            return Ok(Some(Outcome::Paused {
                checkpoint: job.checkpoint.clone(),
            }));
        }
        let file = open_file(job.path.clone(), completed.is_empty()).await?;
        self.set_written(completed.iter().map(|range| range.end - range.start).sum());
        let missing = missing_ranges(size, &completed, DEFAULT_PARTS);
        tracing::info!(
            size,
            pending_parts = missing.len(),
            completed_ranges = completed.len(),
            "开始分片下载，任务 {}",
            job.url
        );
        let workers_cancel = cancel.child_token();
        let mut workers = JoinSet::new();
        let part_slots = Arc::new(Semaphore::new(DEFAULT_PARTS));
        for range in missing {
            let (engine, url, etag, file, token) = (
                self.clone(),
                job.url.clone(),
                etag.clone(),
                file.clone(),
                workers_cancel.clone(),
            );
            let part_slots = part_slots.clone();
            workers.spawn(
                async move {
                    let mut offset = range.start;
                    let _slot = match permit(&part_slots, &token).await {
                        Ok(slot) => slot,
                        Err(error) => return (range.start..offset, Err(error)),
                    };
                    let result = engine
                        .fetch_range(url, range.end, size, etag, &file, &mut offset, &token)
                        .await;
                    tracing::debug!(
                        start = range.start,
                        written_end = offset,
                        end = range.end,
                        ?result,
                        "分片作业结束"
                    );
                    (range.start..offset, result)
                }
                .with_subscriber(crate::logging::dispatch()),
            );
        }
        let mut failure = None;
        let mut fallback = false;
        // 即使有分片失败，也要等其他分片结束后才能交接文件。
        while let Some(joined) = workers.join_next().await {
            match joined {
                Ok((range, result)) => {
                    if !range.is_empty() {
                        completed.push(range);
                    }
                    match result {
                        Ok(true) | Err(DownloadError::Cancelled) => {}
                        Ok(false) => {
                            fallback = true;
                            workers_cancel.cancel();
                        }
                        Err(error) => {
                            failure.get_or_insert(error);
                            workers_cancel.cancel();
                        }
                    }
                }
                Err(error) => {
                    failure.get_or_insert(error.into());
                    workers_cancel.cancel();
                }
            }
        }
        sync_file(file).await?;
        if let Some(error) = failure {
            return Err(error);
        }
        if cancel.is_cancelled() {
            completed.sort_unstable_by_key(|r| r.start);
            return Ok(Some(Outcome::Paused {
                checkpoint: if fallback {
                    None
                } else {
                    Some(Checkpoint {
                        path: job.path.clone(),
                        url: job.url.to_string(),
                        etag: etag.as_bytes().to_vec(),
                        size,
                        ranges: completed,
                    })
                },
            }));
        }
        Ok(if fallback {
            None
        } else {
            Some(Outcome::Completed { bytes: size })
        })
    }

    /// 下载单个分片。可重试错误从已写入偏移继续，返回 false 表示需要改为顺序下载。
    async fn fetch_range(
        &self,
        url: Url,
        end: u64,
        size: u64,
        etag: HeaderValue,
        file: &SharedFile,
        offset: &mut u64,
        cancel: &CancellationToken,
    ) -> Result<bool, DownloadError> {
        let _permit = permit(&self.requests, cancel).await?;
        for attempt in 0..=self.retries {
            let range = *offset..end;
            let response = self
                .send(url.clone(), Some(range.clone()), Some(etag.clone()), cancel)
                .await;
            let result = match response {
                Ok(response) => {
                    if matches!(
                        response.status(),
                        StatusCode::OK | StatusCode::RANGE_NOT_SATISFIABLE
                    ) {
                        return Ok(false);
                    }
                    if response.status() != StatusCode::PARTIAL_CONTENT {
                        return Err(DownloadError::HttpStatus(response.status()));
                    }
                    if content_range(&response) != Some((range, size))
                        || response
                            .headers()
                            .get(header::ETAG)
                            .is_some_and(|v| *v != etag)
                    {
                        return Ok(false);
                    }
                    self.copy_body(response, file, offset, Some(end), cancel)
                        .await
                }
                Err(error) => Err(error),
            };
            match result {
                Err(
                    error @ (DownloadError::Network(_)
                    | DownloadError::InvalidResponse("下载正文提前结束")),
                ) if attempt < self.retries => {
                    tracing::warn!(start = *offset, end, retry = attempt + 1, %error, "从已写入的位置重试分片，任务 {}", url);
                }
                result => return result.map(|()| true),
            }
        }
        unreachable!("循环必须返回结果")
    }

    /// 逐块读取并写入正文，更新已写入进度，再按共享速率等待。
    async fn copy_body(
        &self,
        mut response: Response,
        file: &SharedFile,
        offset: &mut u64,
        end: Option<u64>,
        cancel: &CancellationToken,
    ) -> Result<(), DownloadError> {
        while end != Some(*offset) {
            let chunk = tokio::select! {
                biased;
                _ = cancel.cancelled() => return Err(DownloadError::Cancelled),
                chunk = response.chunk() => chunk?,
            };
            let Some(chunk) = chunk else {
                return if end.is_none() {
                    Ok(())
                } else {
                    Err(DownloadError::InvalidResponse("下载正文提前结束"))
                };
            };
            let next = offset
                .checked_add(chunk.len() as u64)
                .filter(|n| end.is_none_or(|limit| *n <= limit))
                .ok_or(DownloadError::InvalidResponse("下载正文超出指定区间"))?;
            let size = chunk.len();
            write_at(file, *offset, chunk).await?;
            *offset = next;
            if let Some(written) = &self.written {
                written.fetch_add(size as u64, Ordering::Relaxed);
            }
            self.throttle(size, cancel).await?;
        }
        Ok(())
    }
}

/// 等待取得并发名额，取消优先于获取名额。
async fn permit<'a>(
    semaphore: &'a Semaphore,
    cancel: &CancellationToken,
) -> Result<tokio::sync::SemaphorePermit<'a>, DownloadError> {
    tokio::select! {
        biased;
        _ = cancel.cancelled() => Err(DownloadError::Cancelled),
        permit = semaphore.acquire() => Ok(permit.expect("引擎信号量未关闭")),
    }
}

// 从总范围中扣除已同步区间，再将缺口分为可调度的请求。
/// 从已排序的完成区间中计算缺失区间，并按分片大小拆分。
const DEFAULT_PARTS: usize = 10;

fn missing_ranges(size: u64, completed: &[Range<u64>], parts: usize) -> Vec<Range<u64>> {
    let chunk = size.div_ceil(parts as u64).max(MIN_PART);
    let mut missing = Vec::new();
    let mut offset = 0;
    for done in completed.iter().cloned().chain(std::iter::once(size..size)) {
        while offset < done.start {
            let end = min(offset.saturating_add(chunk), done.start);
            missing.push(offset..end);
            offset = end;
        }
        offset = offset.max(done.end);
    }
    missing
}
