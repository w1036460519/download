//! 固定逻辑分片只用于展示。续传请求的边界可能变化，断点仍以文件区间为准。
use super::{DEFAULT_PARTS, MIN_PART};
use serde::Serialize;
use std::{
    ops::Range,
    sync::{Arc, Mutex},
};

pub(crate) fn multiple(size: u64) -> bool {
    size > MIN_PART
}

#[derive(Clone, Debug, Serialize)]
pub(crate) struct HttpPart {
    pub start: u64,
    pub end: u64,
    pub downloaded: u64,
}

/// 一个任务独享，网络线程与任务快照共享。锁内只有最多十个整数区间的计算。
#[derive(Clone, Default)]
pub(crate) struct Parts(Arc<Mutex<Vec<HttpPart>>>);

impl Parts {
    pub fn reset(&self, size: u64, completed: impl IntoIterator<Item = Range<u64>>) {
        let width = size.div_ceil(DEFAULT_PARTS as u64).max(MIN_PART);
        let mut parts = Vec::new();
        if size > width {
            let mut start = 0;
            while start < size {
                let end = start.saturating_add(width).min(size);
                parts.push(HttpPart {
                    start,
                    end,
                    downloaded: 0,
                });
                start = end;
            }
            for range in completed {
                Self::credit(&mut parts, range);
            }
        }
        *self.0.lock().expect("分片进度锁") = parts;
    }

    // 一个写入块可能跨越逻辑边界，只累计与每片相交的字节。
    fn credit(parts: &mut [HttpPart], range: Range<u64>) {
        for part in parts {
            part.downloaded += part
                .end
                .min(range.end)
                .saturating_sub(part.start.max(range.start));
        }
    }

    pub fn record(&self, range: Range<u64>) {
        Self::credit(&mut self.0.lock().expect("分片进度锁"), range);
    }

    pub fn snapshot(&self) -> Vec<HttpPart> {
        self.0.lock().expect("分片进度锁").clone()
    }
}
