//! 回调只借出批次地址。App 领取后才获得字符串所有权，注销回收未领取的数据。
use super::Service;
use crate::{
    task::{Status, TaskKey},
    transfer::TaskFfi,
};
use std::{
    collections::HashMap,
    ffi::{CString, c_char},
    sync::{
        Mutex,
        atomic::{AtomicU64, Ordering},
    },
};

pub(crate) type ProgressCallback = extern "C" fn(u64, *mut c_char);

static NEXT_BATCH_ID: AtomicU64 = AtomicU64::new(1);

#[derive(Default)]
pub(super) struct Delivery {
    callback: Option<ProgressCallback>,
    pub(super) pending: HashMap<TaskKey, TaskFfi>,
    in_flight: Option<(u64, CString)>,
}

#[derive(Default)]
pub(super) struct Events {
    pub(super) delivery: Mutex<Delivery>,
    // 注销等待正在发出的信号，返回后 App 可释放回调句柄。
    callback_gate: Mutex<()>,
}

impl Events {
    /// 切到受限网络后不再推送未发出的传输进度，保留排队、暂停、完成和删除通知。
    pub(super) fn discard_progress(&self) {
        let mut delivery = self.delivery.lock().unwrap_or_else(|e| e.into_inner());
        delivery.pending.retain(|_, task| {
            task.status != Status::Downloading.code() && task.status != Status::Resolving.code()
        });
    }

    pub(super) fn enqueue(&self, task: TaskFfi) -> bool {
        let mut delivery = self
            .delivery
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        if delivery.callback.is_none() {
            return false;
        }
        let needs_wake = delivery.pending.is_empty();
        // Flutter 尚未领取上一批时，每个任务只保留最后一次变动（包括删除）。
        let key = TaskKey {
            client_id: task.app_id.clone(),
            protocol: task.protocol,
            task_id: task.task_id.clone(),
        };
        delivery.pending.insert(key, task);
        needs_wake
    }

    pub(super) fn notify(&self, encode: fn(Vec<TaskFfi>) -> CString) {
        let _gate = self
            .callback_gate
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        let (callback, tasks) = {
            let mut delivery = self
                .delivery
                .lock()
                .unwrap_or_else(|error| error.into_inner());
            let Some(callback) = delivery.callback else {
                return;
            };
            if delivery.pending.is_empty() || delivery.in_flight.is_some() {
                return;
            }
            (
                callback,
                delivery
                    .pending
                    .drain()
                    .map(|(_, task)| task)
                    .collect::<Vec<_>>(),
            )
        };
        let task_count = tasks.len();
        let json = encode(tasks);
        let id = NEXT_BATCH_ID.fetch_add(1, Ordering::Relaxed);
        let pointer = json.as_ptr().cast_mut();
        self.delivery
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .in_flight = Some((id, json));
        tracing::debug!(task_count, "向 App 推送任务变更");
        callback(id, pointer);
    }
}

impl Service {
    pub fn set_progress_callback(&self, callback: Option<ProgressCallback>) {
        let _gate = self
            .events
            .callback_gate
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        let mut delivery = self
            .events
            .delivery
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        tracing::debug!(registered = callback.is_some(), "更新 App 任务回调");
        *delivery = Delivery {
            callback,
            ..Delivery::default()
        };
    }

    /// App 持有批次后可以拷贝并使用统一释放入口。注销会丢弃未领取的批次。
    pub fn claim_task_event(&self, id: u64, pointer: *mut c_char) -> *mut c_char {
        let mut delivery = self
            .events
            .delivery
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        if !delivery
            .in_flight
            .as_ref()
            .is_some_and(|(batch, json)| *batch == id && json.as_ptr().cast_mut() == pointer)
        {
            return std::ptr::null_mut();
        }
        let (_, json) = delivery.in_flight.take().expect("批次已校验");
        let owned = json.into_raw();
        let needs_wake = !delivery.pending.is_empty();
        drop(delivery);
        if needs_wake {
            self.wake_scheduler();
        }
        owned
    }
}
