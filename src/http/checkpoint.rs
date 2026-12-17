//! 分片断点只记录连续写入成功的前缀，展示分片的累计字节数不能用来推断偏移。
use super::{CancellationToken, Checkpoint, Download, DownloadError};
use std::{
    ops::Range,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};
use tokio::sync::{mpsc, oneshot};

pub(super) const PERIOD: Duration = Duration::from_secs(5);

/// 每个请求独占写游标，采样端只读。每块写完之后才推进游标。
pub(super) struct Cursor {
    start: u64,
    pub end: Option<u64>,
    next: AtomicU64,
}

impl Cursor {
    pub fn new(start: u64, end: Option<u64>) -> Self {
        Self {
            start,
            end,
            next: AtomicU64::new(start),
        }
    }

    pub fn position(&self) -> u64 {
        self.next.load(Ordering::Relaxed)
    }

    pub fn advance(&self, end: u64) {
        self.next.store(end, Ordering::Relaxed);
    }
}

/// 在文件同步之前冻结游标。同步期间写入的额外数据留给下一次采样。
pub(super) fn snapshot(
    job: &Download,
    size: u64,
    etag: &[u8],
    previous: &[Range<u64>],
    cursors: &[Arc<Cursor>],
) -> Checkpoint {
    let mut ranges = previous.to_vec();
    ranges.extend(
        cursors
            .iter()
            .map(|c| c.start..c.position())
            .filter(|r| !r.is_empty()),
    );
    ranges.sort_unstable_by_key(|r| r.start);
    Checkpoint {
        path: job.path.clone(),
        url: job.url.to_string(),
        etag: etag.to_vec(),
        size,
        ranges,
    }
}

impl Checkpoint {
    pub(crate) fn bytes(&self) -> u64 {
        self.ranges.iter().map(|r| r.end - r.start).sum()
    }
}

/// 周期快照可延迟，清除旧断点必须等数据库提交后才能截断文件。
pub(crate) enum Update {
    Save(Checkpoint),
    Clear(oneshot::Sender<Result<(), String>>),
}

pub(super) async fn clear(
    sender: Option<&mpsc::Sender<Update>>,
    cancel: &CancellationToken,
) -> Result<(), DownloadError> {
    let Some(sender) = sender else { return Ok(()) };
    let (reply, confirmation) = oneshot::channel();
    let closed = || DownloadError::Checkpoint("断点确认通道已关闭".into());
    tokio::select! {
        biased;
        _ = cancel.cancelled() => Err(DownloadError::Cancelled),
        result = async {
            sender.send(Update::Clear(reply)).await.map_err(|_| closed())?;
            confirmation.await.map_err(|_| closed())?.map_err(DownloadError::Checkpoint)
        } => result,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::http::HttpEngine;
    use reqwest::header::HeaderValue;

    fn job(path: std::path::PathBuf) -> Download {
        Download {
            url: "http://127.0.0.1:1/data".parse().unwrap(),
            path,
            checkpoint: None,
        }
    }

    #[test]
    fn snapshots_preserve_holes_and_freeze_each_written_prefix() {
        let request = job("demo".into());
        let cursors: Vec<_> = [(0, 3), (5, 10), (12, 16)]
            .into_iter()
            .map(|(start, end)| Arc::new(Cursor::new(start, Some(end))))
            .collect();
        let previous = [3..5, 10..12];
        cursors[1].advance(8);
        cursors[0].advance(1);
        let first = snapshot(&request, 16, b"v1", &previous, &cursors);
        cursors[0].advance(3);
        cursors[2].advance(15);
        let second = snapshot(&request, 16, b"v1", &previous, &cursors);
        assert_eq!(first.ranges, [0..1, 3..5, 5..8, 10..12]);
        assert_eq!(first.bytes(), 8);
        assert_eq!(second.bytes(), 13);
        assert_eq!(
            super::super::missing_ranges(16, &second.ranges, 10),
            [8..10, 15..16]
        );
    }

    #[tokio::test]
    async fn cancellation_unblocks_a_full_checkpoint_queue() {
        let (sender, _receiver) = mpsc::channel(1);
        let (reply, _ack) = oneshot::channel();
        sender.try_send(Update::Clear(reply)).unwrap();
        let cancel = CancellationToken::new();
        let wait = clear(Some(&sender), &cancel);
        tokio::pin!(wait);
        tokio::select! {
            biased;
            _ = &mut wait => panic!("队列已满时不应报告清理成功"),
            _ = tokio::task::yield_now() => {}
        }
        cancel.cancel();
        assert!(matches!(
            tokio::time::timeout(Duration::from_secs(1), wait)
                .await
                .unwrap(),
            Err(DownloadError::Cancelled)
        ));
    }

    #[tokio::test]
    async fn lost_confirmation_never_authorizes_rewriting() {
        let (sender, mut receiver) = mpsc::channel(1);
        let cancel = CancellationToken::new();
        let (outcome, ()) = tokio::join!(clear(Some(&sender), &cancel), async {
            let Some(Update::Clear(reply)) = receiver.recv().await else {
                panic!("应请求清除断点")
            };
            drop(reply);
        });
        assert!(matches!(outcome, Err(DownloadError::Checkpoint(_))));
    }

    #[tokio::test]
    async fn changed_etag_preserves_old_file_if_sqlite_rejects_clear() {
        let temp = tempfile::tempdir().unwrap();
        let mut request = job(temp.path().join("file"));
        std::fs::write(&request.path, b"abcdefgh").unwrap();
        request.checkpoint = Some(snapshot(&request, 8, b"\"old\"", &[0..2, 5..8], &[]));
        let (sender, mut receiver) = mpsc::channel(1);
        let engine = HttpEngine::new(1).unwrap().tracking(
            Arc::new(AtomicU64::new(5)),
            Default::default(),
            0,
            sender,
        );
        let cancel = CancellationToken::new();
        let run = engine.ranged(&request, 8, HeaderValue::from_static("\"new\""), &cancel);
        tokio::pin!(run);
        let reply = tokio::select! {
            _ = &mut run => panic!("重写文件前必须先请求清除旧断点"),
            update = receiver.recv() => match update {
                Some(Update::Clear(reply)) => reply,
                _ => panic!("不应保留旧版本断点"),
            }
        };
        assert_eq!(std::fs::read(&request.path).unwrap(), b"abcdefgh");
        reply.send(Err("只读数据库".into())).unwrap();
        assert!(matches!(run.await, Err(DownloadError::Checkpoint(_))));
        assert_eq!(std::fs::read(&request.path).unwrap(), b"abcdefgh");
    }
}
