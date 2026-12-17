//! HTTP 下载引擎。调用方分配目标路径，并在上一轮结束后启动续传。

mod checkpoint;
use checkpoint::Cursor;
pub(crate) use checkpoint::Update as CheckpointUpdate;
pub(crate) mod parts;
mod protocol;

mod storage;
mod types;

use reqwest::{
    Client, Response, StatusCode, Url,
    header::{self, HeaderValue},
};
use std::{
    cmp::min,
    ops::Range,
    path::Path,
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
    storage::{SharedFile, open_file, sync_file, write_at},
};

const MIN_PART: u64 = 4 * 1024 * 1024;

/// 探测响应和请求名额一起交给下载阶段，200 响应可直接读正文。
pub(crate) struct Prepared {
    pub metadata: Metadata,
    response: Option<Response>,
    permit: tokio::sync::OwnedSemaphorePermit,
}

enum RangeResult {
    Finished(Outcome),
    RestartSequential,
}
enum PartResult {
    Written,
    RestartSequential,
}

/// 克隆引擎会共享客户端、并发额度和令牌桶。
#[derive(Clone)]
pub struct HttpEngine {
    client: Client,             // HTTP 客户端。
    requests: Arc<Semaphore>,   // 探测、整文件和分片请求共用的并发额度。
    bucket: Arc<Mutex<Bucket>>, // 所有下载任务共享的限速令牌桶。
    parts: Option<parts::Parts>,
    checkpoints: Option<tokio::sync::mpsc::Sender<CheckpointUpdate>>,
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
    /// 下载停止后清理目标文件，允许文件已经不存在。
    pub(crate) fn delete_file(path: &std::path::Path) -> std::io::Result<()> {
        match std::fs::remove_file(path) {
            Ok(()) => {}
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => return Err(error),
        }
        Ok(())
    }

    /// 任务名额由调度器统一管理，这里仅限制并发请求数。
    pub fn new(max_requests: usize) -> Result<Self, DownloadError> {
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
                tracing::debug!(operation="http_redirect", hop=attempt.previous().len(),
                    status=attempt.status().as_u16(), from=?attempt.previous().last(),
                    to=%attempt.url(), "HTTP 重定向");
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
            parts: None,
            checkpoints: None,
            written: None,
            retries: 2,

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
    pub(crate) fn tracking(
        &self,
        written: Arc<AtomicU64>,
        parts: parts::Parts,
        retries: u32,
        checkpoints: tokio::sync::mpsc::Sender<CheckpointUpdate>,
    ) -> Self {
        let mut engine = self.clone();
        engine.written = Some(written);
        engine.parts = Some(parts);
        engine.retries = retries;
        engine.checkpoints = Some(checkpoints);
        engine
    }

    /// 重置当前任务的已写入字节数，续传时以已有分片的字节数为起点。
    fn set_written(&self, bytes: u64) {
        if let Some(written) = &self.written {
            written.store(bytes, Ordering::Relaxed);
        }
    }

    pub(crate) async fn prepare(
        &self,
        url: Url,
        cancel: &CancellationToken,
    ) -> Result<Prepared, DownloadError> {
        let permit = tokio::select! {
            biased;
            _ = cancel.cancelled() => return Err(DownloadError::Cancelled),
            permit = self.requests.clone().acquire_owned() => permit.expect("引擎信号量未关闭"),
        };
        let started = Instant::now();
        let (metadata, response) =
            self.inspect(url.clone(), cancel)
                .await
                .inspect_err(|error| {
                    if !matches!(error, DownloadError::Cancelled) {
                        tracing::warn!(operation="http_probe", %url, %error,"HTTP 探测失败");
                    }
                })?;
        tracing::info!(operation="http_probe", %url, file=%metadata.file_name, size=?metadata.size,
            supports_range=metadata.supports_range, strong_etag=metadata.etag.is_some(),
            elapsed_ms=started.elapsed().as_millis() as u64, "HTTP 探测成功");
        Ok(Prepared {
            metadata,
            response,
            permit,
        })
    }

    /// 同一路径的启动、暂停和删除由调用方串行化。
    pub async fn download(
        &self,
        job: Download,
        cancel: CancellationToken,
    ) -> Result<Outcome, DownloadError> {
        // 只有探测期间尚未接触文件，可以原样返回上次断点。
        let prepared = match self.prepare(job.url.clone(), &cancel).await {
            Ok(prepared) => prepared,
            Err(DownloadError::Cancelled) => {
                return Ok(Outcome::Paused {
                    checkpoint: job.checkpoint,
                });
            }
            Err(error) => return Err(error),
        };
        self.transfer(job, cancel, prepared).await
    }

    /// 开始传输后只有分片作业能提供有效的新断点。
    pub(crate) async fn transfer(
        &self,
        job: Download,
        cancel: CancellationToken,
        prepared: Prepared,
    ) -> Result<Outcome, DownloadError> {
        let started = Instant::now();
        let url = job.url.clone();
        let path = job.path.clone();
        let result = self.download_inner(job, &cancel, prepared).await;
        let elapsed_ms = started.elapsed().as_millis() as u64;
        match &result {
            Ok(Outcome::Completed { bytes }) => {
                tracing::info!(operation="http_complete",%url,path=%path.display(),bytes,elapsed_ms,"HTTP 文件已同步")
            }
            Ok(Outcome::Paused { checkpoint }) => {
                tracing::info!(operation="http_pause",%url,path=%path.display(),
                resumable=checkpoint.is_some(),ranges=checkpoint.as_ref().map_or(0,|c|c.ranges.len()),elapsed_ms,"HTTP 已暂停")
            }
            Err(DownloadError::Cancelled) => {
                tracing::debug!(operation="http_cancel",%url,elapsed_ms,"HTTP 传输取消")
            }
            Err(error) => {
                tracing::error!(
                    operation = "http_transfer", %url, path = %path.display(), elapsed_ms,
                    checkpoint_bytes = error.checkpoint().map(Checkpoint::bytes),
                    reason = %error.diagnostic(), "HTTP 传输失败"
                )
            }
        }
        match result {
            Err(DownloadError::Cancelled) => Ok(Outcome::Paused { checkpoint: None }),
            result => result,
        }
    }

    async fn download_inner(
        &self,
        job: Download,
        cancel: &CancellationToken,
        prepared: Prepared,
    ) -> Result<Outcome, DownloadError> {
        let Prepared {
            metadata: meta,
            response,
            permit: probe_permit,
        } = prepared;
        if let (true, Some(size), Some(etag)) = (meta.supports_range, meta.size, meta.etag) {
            drop(probe_permit);
            let result = self.ranged(&job, size, etag, cancel).await?;
            if let RangeResult::Finished(outcome) = result {
                return Ok(outcome);
            }
            tracing::warn!("服务端分片响应不符合预期，切换到顺序下载，任务 {}", job.url);
            // 即使最初没有断点，此时也可能已提交周期快照。
            checkpoint::clear(self.checkpoints.as_ref(), cancel).await?;
            let _permit = permit(&self.requests, cancel).await?;
            let response = self.send(job.url.clone(), None, None, cancel).await?;
            return self.sequential(&job.path, Some(response), cancel).await;
        }

        if job.checkpoint.is_some() {
            checkpoint::clear(self.checkpoints.as_ref(), cancel).await?;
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
        path: &Path,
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
        let file = open_file(path.to_owned(), true).await?;
        if let Some(parts) = &self.parts {
            parts.reset(0, []);
        }
        self.set_written(0);
        let expected = response.as_ref().and_then(Response::content_length);
        let cursor = Cursor::new(0, expected);
        let result = if let Some(response) = response {
            self.copy_body(response, &file, &cursor, cancel).await
        } else {
            Ok(())
        };
        let offset = cursor.position();
        sync_file(file).await.inspect_err(|error| {
            tracing::error!(operation="http_sync",path=%path.display(),offset,?error,"顺序下载同步文件失败");
        })?;
        match result {
            Err(DownloadError::Cancelled) if expected != Some(offset) => {
                Ok(Outcome::Paused { checkpoint: None })
            }
            Err(DownloadError::Cancelled) => Ok(Outcome::Completed { bytes: offset }),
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
    ) -> Result<RangeResult, DownloadError> {
        let checkpoint = job.checkpoint.as_ref().filter(|c| {
            c.path == job.path
                && c.url == job.url.as_str()
                && c.size == size
                && c.etag == etag.as_bytes()
                && c.ranges.iter().all(|r| r.start < r.end && r.end <= size)
                && c.ranges.windows(2).all(|pair| pair[0].end <= pair[1].start)
        });
        let completed = if let Some(c) = checkpoint {
            match tokio::fs::metadata(&job.path).await {
                Ok(file)
                    if file.is_file()
                        && file.len() <= size
                        && c.ranges.iter().all(|r| r.end <= file.len()) =>
                {
                    c.ranges.clone()
                }
                _ => Vec::new(),
            }
        } else {
            Vec::new()
        };
        if cancel.is_cancelled() {
            return Ok(RangeResult::Finished(Outcome::Paused {
                checkpoint: checkpoint.filter(|_| !completed.is_empty()).cloned(),
            }));
        }
        if job.checkpoint.is_some() && completed.is_empty() {
            tracing::warn!(operation="http_checkpoint",url=%job.url,path=%job.path.display(),
                metadata_matches=checkpoint.is_some(), "断点或本地文件校验未通过，将重新下载");
            checkpoint::clear(self.checkpoints.as_ref(), cancel).await?;
        }
        let file = open_file(job.path.clone(), completed.is_empty()).await?;
        if let Some(parts) = &self.parts {
            parts.reset(size, completed.iter().cloned());
        }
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
        let mut cursors = Vec::with_capacity(missing.len());
        for range in missing {
            let cursor = Arc::new(Cursor::new(range.start, Some(range.end)));
            cursors.push(cursor.clone());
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
                    let _slot = permit(&part_slots, &token).await?;
                    engine
                        .fetch_range(url, size, etag, &file, &cursor, &token)
                        .await
                }
                .with_subscriber(crate::logging::dispatch()),
            );
        }

        let snapshot = || checkpoint::snapshot(job, size, etag.as_bytes(), &completed, &cursors);
        let mut saved_bytes = completed.iter().map(|r| r.end - r.start).sum::<u64>();
        let mut timer = tokio::time::interval_at(
            tokio::time::Instant::now() + checkpoint::PERIOD,
            checkpoint::PERIOD,
        );
        timer.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        let mut failure = None;
        let mut fallback = false;
        // 即使某片失败也要等所有写入结束，才能交接文件或退回顺序下载。
        while !workers.is_empty() {
            let result = tokio::select! {
                joined = workers.join_next() => {
                    let Some(joined) = joined else { break };
                    joined.unwrap_or_else(|error| Err(error.into()))
                }
                _ = timer.tick(), if self.checkpoints.is_some() && !workers_cancel.is_cancelled() => {
                    let current = snapshot();
                    let bytes = current.bytes();
                    if bytes == saved_bytes { continue; }
                    if let Err(error) = sync_file(file.clone()).await {
                        failure = Some(error);
                        workers_cancel.cancel();
                    } else if let Some(sender) = &self.checkpoints
                        && sender.try_send(CheckpointUpdate::Save(current)).is_ok() {
                        saved_bytes = bytes;
                    }
                    continue;
                }
            };
            match result {
                Ok(PartResult::Written) | Err(DownloadError::Cancelled) => {}
                Ok(PartResult::RestartSequential) => {
                    fallback = true;
                    workers_cancel.cancel();
                }
                Err(error) => {
                    // 写盘异常优先，不能让先到达的网络错误掩盖它。
                    if failure.is_none() || !error.retryable() {
                        failure = Some(error);
                    }
                    workers_cancel.cancel();
                }
            }
        }
        sync_file(file).await.inspect_err(|error| {
            tracing::error!(operation="http_sync",path=%job.path.display(),url=%job.url,?error,"分片下载同步文件失败");
        })?;
        let checkpoint = snapshot();
        if let Some(error) = failure {
            if !fallback && error.retryable() && !checkpoint.ranges.is_empty() {
                return Err(DownloadError::Interrupted {
                    source: Box::new(error),
                    checkpoint: Box::new(checkpoint),
                });
            }
            return Err(error);
        }
        if !fallback && checkpoint.bytes() == size {
            return Ok(RangeResult::Finished(Outcome::Completed { bytes: size }));
        }
        if cancel.is_cancelled() {
            return Ok(RangeResult::Finished(Outcome::Paused {
                checkpoint: (!fallback).then_some(checkpoint),
            }));
        }
        Ok(RangeResult::RestartSequential)
    }

    /// 分片只在网络异常时重试；资源版本或范围不匹配时改为整文件请求。
    async fn fetch_range(
        &self,
        url: Url,
        size: u64,
        etag: HeaderValue,
        file: &SharedFile,
        cursor: &Cursor,
        cancel: &CancellationToken,
    ) -> Result<PartResult, DownloadError> {
        let end = cursor.end.expect("分片有明确的结束偏移");
        let _permit = permit(&self.requests, cancel).await?;
        for attempt in 0..=self.retries {
            let range = cursor.position()..end;
            let response = self
                .send(url.clone(), Some(range.clone()), Some(etag.clone()), cancel)
                .await;
            let result = match response {
                Ok(response) => {
                    if matches!(
                        response.status(),
                        StatusCode::OK | StatusCode::RANGE_NOT_SATISFIABLE
                    ) {
                        tracing::warn!(operation="http_range_fallback",%url,?range,status=response.status().as_u16(),"服务端未按区间返回数据");
                        return Ok(PartResult::RestartSequential);
                    }
                    if response.status() != StatusCode::PARTIAL_CONTENT {
                        return Err(DownloadError::HttpStatus(response.status()));
                    }
                    if content_range(&response) != Some((range.clone(), size))
                        || response
                            .headers()
                            .get(header::ETAG)
                            .is_some_and(|v| *v != etag)
                    {
                        tracing::warn!(operation="http_range_invalid",%url,?range,size,
                            received=?content_range(&response),expected_etag=?etag,received_etag=?response.headers().get(header::ETAG),"分片范围或资源版本变化");
                        return Ok(PartResult::RestartSequential);
                    }
                    self.copy_body(response, file, cursor, cancel).await
                }
                Err(error) => Err(error),
            };
            match result {
                Err(error) if attempt < self.retries && error.retryable() => {
                    tracing::warn!(start = cursor.position(), end, retry = attempt + 1, %error, "从已写入的位置重试分片，任务 {}", url);
                }
                result => return result.map(|()| PartResult::Written),
            }
        }
        unreachable!("循环必须返回结果")
    }

    /// 逐块读取并写入正文，更新已写入进度，再按共享速率等待。
    async fn copy_body(
        &self,
        mut response: Response,
        file: &SharedFile,
        cursor: &Cursor,
        cancel: &CancellationToken,
    ) -> Result<(), DownloadError> {
        let started = Instant::now();
        let first = cursor.position();
        let mut offset = first;
        let end = cursor.end;
        while end != Some(offset) {
            let chunk = tokio::select! {
                biased;
                _ = cancel.cancelled() => return Err(DownloadError::Cancelled),
                chunk = response.chunk() => chunk.inspect_err(|e| {
                    let range = format!("start={first}, offset={offset}, end_exclusive={end:?}");
                    protocol::log_network_error(e,"body",response.url(),&range,started);
                })?,
            };
            let Some(chunk) = chunk else {
                return if end.is_none() {
                    Ok(())
                } else {
                    tracing::error!(operation="http_body_short",url=%response.url(),first,offset=offset,?end,"下载正文提前结束");
                    Err(DownloadError::UnexpectedEof)
                };
            };
            let next = offset
                .checked_add(chunk.len() as u64)
                .filter(|n| end.is_none_or(|limit| *n <= limit))
                .ok_or_else(||{
                    tracing::error!(operation="http_body_overflow",url=%response.url(),offset=offset,bytes=chunk.len(),?end,"正文超出区间");
                    DownloadError::InvalidResponse("下载正文超出指定区间")
                })?;
            let size = chunk.len();
            write_at(file, offset, chunk).await.inspect_err(|error| {
                tracing::error!(operation="http_write",url=%response.url(),offset=offset,size,?end,?error,"分片写盘失败");
            })?;
            if let Some(parts) = &self.parts {
                parts.record(offset..next);
            }
            offset = next;
            cursor.advance(next);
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
