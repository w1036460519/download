//! 管理下载服务的生命周期和后台任务变更通知。

pub(crate) mod response;

use response::{ApiResponse, ParsedTaskFfi};

use std::{
    collections::HashMap,
    ffi::{CString, c_char},
    path::Path,
    sync::{
        Arc, Mutex, Weak,
        atomic::{AtomicU64, Ordering},
        mpsc,
    },
    thread,
    time::Duration,
};

use crate::{
    manager::{Config, Manager, TaskKey, TaskResult, failed, task::Status},
    task::{TaskFfi, TaskFileFfi, TaskParams},
};

pub(crate) type ProgressCallback = extern "C" fn(u64, *mut c_char);

static NEXT_BATCH_ID: AtomicU64 = AtomicU64::new(1);

#[derive(Default)]
struct Delivery {
    callback: Option<ProgressCallback>,
    pending: HashMap<TaskKey, TaskFfi>,
    in_flight: Option<(u64, CString)>,
}

#[derive(Default)]
struct Events {
    delivery: Mutex<Delivery>,
    // 注销等待正在发出的信号，返回后 App 可释放回调句柄。
    callback_gate: Mutex<()>,
}

impl Events {
    fn enqueue(&self, task: TaskFfi) -> bool {
        let mut delivery = self
            .delivery
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        if delivery.callback.is_none() {
            return false;
        }
        let needs_wake = delivery.pending.is_empty();
        // Flutter 尚未领取上一批时，每个任务只保留最后一次变动（包括删除）。
        let key = (task.app_id.clone(), task.protocol, task.task_id.clone());
        delivery.pending.insert(key, task);
        needs_wake
    }

    fn notify(&self, encode: fn(Vec<TaskFfi>) -> CString) {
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

/// 已初始化的同步服务，以及独立的调度线程。
pub(crate) struct Service {
    manager: Arc<Mutex<Manager>>,
    task_locks: Mutex<HashMap<TaskKey, Weak<Mutex<()>>>>,
    runtime: tokio::runtime::Runtime,
    wake: Option<mpsc::SyncSender<()>>,
    events: Arc<Events>,
    scheduler: Option<thread::JoinHandle<()>>,
    torrent_poller: tokio::task::JoinHandle<()>,
}

impl Service {
    /// 在调用线程初始化存储和引擎，任务推送由调度线程处理。
    pub fn start(config: Config, encode_events: fn(Vec<TaskFfi>) -> CString) -> TaskResult<Self> {
        let mut manager = Manager::new(config)?;
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .map_err(failed)?;
        let handle = runtime.handle().clone();
        let events = Arc::new(Events::default());
        let worker_events = Arc::clone(&events);
        let (wake, wait) = mpsc::sync_channel(1);
        let change_events = Arc::clone(&events);
        let change_wake = wake.clone();
        manager.set_task_events(Some(Box::new(move |task| {
            if change_events.enqueue(task) {
                let _ = change_wake.try_send(());
            }
        })));
        let manager = Arc::new(Mutex::new(manager));
        let torrent_poller = Manager::start_bt_polling(&manager, &handle);
        let worker = Arc::clone(&manager);
        let scheduler = thread::Builder::new()
            .name("download-scheduler".into())
            .spawn(move || {
                while let Ok(()) | Err(mpsc::RecvTimeoutError::Timeout) =
                    wait.recv_timeout(Duration::from_millis(250))
                {
                    if let Ok(mut manager) = worker.try_lock() {
                        crate::logging::with_logging(|| manager.schedule(&handle));
                    }
                    crate::logging::with_logging(|| worker_events.notify(encode_events));
                }
            })
            .map_err(failed)?;
        let service = Self {
            manager,
            task_locks: Mutex::new(HashMap::new()),
            runtime,
            wake: Some(wake),
            events,
            scheduler: Some(scheduler),
            torrent_poller,
        };
        tracing::info!("下载服务已启动，调度间隔 250 毫秒");
        service.wake_scheduler();
        Ok(service)
    }

    fn lock_manager(&self) -> std::sync::MutexGuard<'_, Manager> {
        self.manager
            .lock()
            .unwrap_or_else(|error| error.into_inner())
    }

    fn wake_scheduler(&self) {
        if let Some(wake) = &self.wake {
            let _ = wake.try_send(());
        }
    }

    fn task_operation_lock(&self, params: &TaskParams) -> TaskResult<Arc<Mutex<()>>> {
        let key = self.lock_manager().operation_key(params)?;
        let mut locks = self
            .task_locks
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        locks.retain(|_, lock| lock.strong_count() != 0);
        if let Some(lock) = locks.get(&key).and_then(Weak::upgrade) {
            return Ok(lock);
        }
        let lock = Arc::new(Mutex::new(()));
        locks.insert(key, Arc::downgrade(&lock));
        Ok(lock)
    }

    /// 仅 HTTP 作业需要等待写盘停止。BT 直接提交暂停或删除请求。
    fn stop_task(&self, params: TaskParams, delete: bool) -> TaskResult<()> {
        let lock = self.task_operation_lock(&params)?;
        let _operation = lock.lock().unwrap_or_else(|error| error.into_inner());
        let mut manager = self.lock_manager();
        if let Some((key, run)) = manager.take_run(&params, delete)? {
            // 只在等待引擎退出时释放管理器锁。排队任务必须在同一临界区内暂停或删除。
            drop(manager);
            tracing::info!(delete, "等待后台作业停止，任务 {}", key.2);
            let finished = self.runtime.block_on(run.finish());
            manager = self.lock_manager();
            if let Err(error) = manager.apply_run(&key, finished, Some(Status::Paused)) {
                manager.fail_run(&key, error.1.clone());
                return Err(error);
            }
            if !delete {
                return Ok(());
            }
        }
        if delete {
            manager.delete_task(params)
        } else {
            manager.pause_task(params)
        }
    }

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

    pub fn add_task(&self, params: TaskParams) -> TaskResult<()> {
        self.lock_manager().add_task(params)?;
        self.wake_scheduler();
        Ok(())
    }

    pub fn pause_task(&self, params: TaskParams) -> TaskResult<()> {
        self.stop_task(params, false)
    }

    pub fn resume_task(&self, params: TaskParams) -> TaskResult<()> {
        let lock = self.task_operation_lock(&params)?;
        let _operation = lock.lock().unwrap_or_else(|error| error.into_inner());
        self.lock_manager().resume_task(params)?;
        self.wake_scheduler();
        Ok(())
    }

    pub fn delete_task(&self, params: TaskParams) -> TaskResult<()> {
        self.stop_task(params, true)
    }

    pub fn get_task(&self, params: TaskParams) -> TaskResult<TaskFfi> {
        self.lock_manager().get_task(params)
    }

    pub fn configure(&self, config: Config) -> TaskResult<()> {
        let blocked = !config.network_allowed();
        let mut manager = self.lock_manager();
        manager.configure(config)?;
        if blocked {
            // 清掉切网前还未发出的传输进度，保留排队、暂停、完成和删除通知。
            let mut delivery = self
                .events
                .delivery
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            delivery.pending.retain(|_, task| {
                task.status != Status::Downloading.code() && task.status != Status::Resolving.code()
            });
        }
        drop(manager);
        self.wake_scheduler();
        Ok(())
    }

    pub fn list_tasks(&self) -> TaskResult<Vec<TaskFfi>> {
        self.lock_manager().list_tasks()
    }

    pub fn get_files(&self, directory: &Path) -> TaskResult<Vec<TaskFileFfi>> {
        self.lock_manager().get_files(directory)
    }

    /// 返回只持有自有数据的解析操作，执行期间不占用服务或任务管理器。
    pub fn prepare_parse(
        &self,
        params: TaskParams,
    ) -> TaskResult<impl FnOnce() -> ApiResponse<ParsedTaskFfi> + use<>> {
        let parse = self.lock_manager().prepare_parse(params)?;
        Ok(move || {
            parse()
                .map(|(task, archive)| ParsedTaskFfi::new(task, archive))
                .into()
        })
    }
}

impl Drop for Service {
    fn drop(&mut self) {
        // 断开关闭通道可直接唤醒等待中的调度线程。
        self.set_progress_callback(None);
        self.lock_manager().set_task_events(None);
        drop(self.wake.take());
        if let Some(scheduler) = self.scheduler.take()
            && scheduler.join().is_err()
        {
            tracing::error!("调度线程异常退出");
        }
        self.torrent_poller.abort();
        // block_in_place 可能还在处理最后一批，等它交还任务锁后再提交。
        let _ = self.runtime.block_on(&mut self.torrent_poller);
        self.lock_manager().flush_bt_changes();
        let runs = self.lock_manager().drain_runs();
        tracing::info!(
            running_tasks = runs.len(),
            "调度线程已停止，等待后台作业结束"
        );
        for (key, run) in runs {
            let finished = self.runtime.block_on(run.finish());
            let mut manager = self.lock_manager();
            if let Err((_, error)) = manager.apply_run(&key, finished, Some(Status::Queued)) {
                manager.fail_run(&key, error);
            }
        }
    }
}

#[cfg(test)]
mod tests;
