//! HTTP 引擎自己的下载并发限额，可在运行期间更新。

use std::sync::Mutex;
use tokio::sync::Notify;
use tokio_util::sync::CancellationToken;

use super::DownloadError;

pub(super) struct DownloadSlots {
    state: Mutex<State>,
    changed: Notify,
}

struct State {
    limit: usize,
    active: usize,
}

impl DownloadSlots {
    pub fn new(limit: usize) -> Self {
        Self {
            state: Mutex::new(State { limit, active: 0 }),
            changed: Notify::new(),
        }
    }

    pub fn set_limit(&self, limit: usize) {
        let mut state = self.state.lock().expect("HTTP 并发限额锁");
        if state.limit != limit {
            state.limit = limit;
            self.changed.notify_waiters();
        }
    }

    pub async fn acquire(
        &self,
        cancel: &CancellationToken,
    ) -> Result<DownloadSlot<'_>, DownloadError> {
        loop {
            // 先注册等待，再检查额度，避免错过释放或配置变更。
            let changed = self.changed.notified();
            tokio::pin!(changed);
            changed.as_mut().enable();
            {
                let mut state = self.state.lock().expect("HTTP 并发限额锁");
                if cancel.is_cancelled() {
                    return Err(DownloadError::Cancelled);
                }
                if state.limit == 0 || state.active < state.limit {
                    state.active += 1;
                    return Ok(DownloadSlot(self));
                }
            }
            tokio::select! {
                _ = cancel.cancelled() => return Err(DownloadError::Cancelled),
                _ = changed => {}
            }
        }
    }
}

pub(super) struct DownloadSlot<'a>(&'a DownloadSlots);

impl Drop for DownloadSlot<'_> {
    fn drop(&mut self) {
        self.0.state.lock().expect("HTTP 并发限额锁").active -= 1;
        self.0.changed.notify_waiters();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    #[tokio::test]
    async fn reconfigures_without_releasing_existing_downloads() {
        let slots = DownloadSlots::new(2);
        let cancel = CancellationToken::new();
        let first = slots.acquire(&cancel).await.unwrap();
        let second = slots.acquire(&cancel).await.unwrap();
        slots.set_limit(1);
        drop(first);
        let next = slots.acquire(&cancel);
        tokio::pin!(next);
        assert!(
            tokio::time::timeout(Duration::from_millis(10), &mut next)
                .await
                .is_err()
        );
        slots.set_limit(0);
        let third = tokio::time::timeout(Duration::from_secs(1), next)
            .await
            .unwrap()
            .unwrap();
        drop((second, third));
    }
}
