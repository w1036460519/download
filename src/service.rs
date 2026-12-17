//! 管理下载服务的生命周期和后台任务变更通知。

mod events;
pub(crate) mod response;

use std::{
    collections::HashMap,
    ffi::CString,
    path::Path,
    sync::{Arc, Mutex, Weak, mpsc},
    thread,
};

use crate::{
    config::Config,
    error::{TaskError, TaskResult, failed},
    manager::{Manager, scheduler::SCHEDULE_INTERVAL},
    task::{Status, StopAction, TaskKey, TaskParams},
    transfer::{TaskFfi, TaskFileFfi},
};

use events::Events;
pub(crate) use events::ProgressCallback;
use response::{ApiResponse, ParsedTaskFfi};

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
                    wait.recv_timeout(SCHEDULE_INTERVAL)
                {
                    match worker.try_lock() {
                        Ok(mut manager) => {
                            crate::logging::with_logging(|| manager.schedule(&handle))
                        }
                        Err(std::sync::TryLockError::WouldBlock) => {}
                        Err(std::sync::TryLockError::Poisoned(_)) => {
                            crate::logging::with_logging(|| {
                                tracing::error!("任务管理器异常，停止调度，需重新初始化服务")
                            });
                            break;
                        }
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
        tracing::info!(
            "下载服务已启动，调度间隔 {} 毫秒",
            SCHEDULE_INTERVAL.as_millis()
        );
        service.wake_scheduler();
        Ok(service)
    }

    /// 持锁异常后无法判断内存与数据库是否一致，拒绝新操作，等待销毁后重建。
    fn lock_manager(&self) -> TaskResult<std::sync::MutexGuard<'_, Manager>> {
        if self
            .scheduler
            .as_ref()
            .is_some_and(thread::JoinHandle::is_finished)
            || self.torrent_poller.is_finished()
        {
            return Err(TaskError::Service(
                "下载后台线程已停止，请重新初始化".into(),
            ));
        }
        self.manager
            .lock()
            .map_err(|_| TaskError::Service("任务管理器异常，请重新初始化".into()))
    }

    /// 只在销毁时取回中毒的锁，解除回调并取消作业，不再提交可疑状态。
    fn shutdown_manager(&self) -> std::sync::MutexGuard<'_, Manager> {
        self.manager.lock().unwrap_or_else(|e| e.into_inner())
    }

    fn wake_scheduler(&self) {
        if let Some(wake) = &self.wake {
            let _ = wake.try_send(());
        }
    }

    fn task_operation_lock(&self, params: &TaskParams) -> TaskResult<Arc<Mutex<()>>> {
        let key = self.lock_manager()?.operation_key(params)?;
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
    fn stop_task(&self, params: TaskParams, action: StopAction) -> TaskResult<()> {
        let lock = self.task_operation_lock(&params)?;
        let _operation = lock.lock().unwrap_or_else(|error| error.into_inner());
        let mut manager = self.lock_manager()?;
        if let Some((key, run)) = manager.take_run(&params, action)? {
            // 只在等待引擎退出时释放管理器锁。排队任务必须在同一临界区内暂停或删除。
            drop(manager);
            tracing::info!(?action, "等待后台作业停止，任务 {}", key.task_id);
            let finished = self.runtime.block_on(run.finish());
            manager = self.lock_manager()?;
            if let Err(error) = manager.apply_run(&key, finished, Some(Status::Paused)) {
                manager.fail_run(&key, error.to_string());
                return Err(error);
            }
            if action == StopAction::Pause {
                return Ok(());
            }
        }
        if action == StopAction::Delete {
            manager.delete_task(params)
        } else {
            manager.pause_task(params)
        }
    }

    pub fn add_task(&self, params: TaskParams) -> TaskResult<()> {
        self.lock_manager()?.add_task(params)?;
        self.wake_scheduler();
        Ok(())
    }

    pub fn pause_task(&self, params: TaskParams) -> TaskResult<()> {
        self.stop_task(params, StopAction::Pause)
    }

    pub fn resume_task(&self, params: TaskParams) -> TaskResult<()> {
        let lock = self.task_operation_lock(&params)?;
        let _operation = lock.lock().unwrap_or_else(|error| error.into_inner());
        self.lock_manager()?.resume_task(params)?;
        self.wake_scheduler();
        Ok(())
    }

    pub fn delete_task(&self, params: TaskParams) -> TaskResult<()> {
        self.stop_task(params, StopAction::Delete)
    }

    pub fn get_task(&self, params: TaskParams) -> TaskResult<TaskFfi> {
        self.lock_manager()?.get_task(params)
    }

    pub fn configure(&self, config: Config) -> TaskResult<()> {
        let blocked = !config.network_allowed();
        let mut manager = self.lock_manager()?;
        manager.configure(config)?;
        if blocked {
            self.events.discard_progress();
        }
        drop(manager);
        self.wake_scheduler();
        Ok(())
    }

    pub fn list_tasks(&self) -> TaskResult<Vec<TaskFfi>> {
        self.lock_manager()?.list_tasks()
    }

    pub fn get_files(&self, directory: &Path) -> TaskResult<Vec<TaskFileFfi>> {
        self.lock_manager()?.get_files(directory)
    }

    /// 返回只持有自有数据的解析操作，执行期间不占用服务或任务管理器。
    pub fn prepare_parse(
        &self,
        params: TaskParams,
    ) -> TaskResult<impl FnOnce() -> ApiResponse<ParsedTaskFfi> + use<>> {
        let parse = self.lock_manager()?.prepare_parse(params)?;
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
        self.shutdown_manager().set_task_events(None);
        drop(self.wake.take());
        if let Some(scheduler) = self.scheduler.take()
            && scheduler.join().is_err()
        {
            tracing::error!("调度线程异常退出");
        }
        self.torrent_poller.abort();
        // block_in_place 可能还在处理最后一批，等它交还任务锁后再提交。
        if let Err(error) = self.runtime.block_on(&mut self.torrent_poller)
            && !error.is_cancelled()
        {
            tracing::error!(%error, "BT 事件采集异常退出");
        }
        let healthy = !self.manager.is_poisoned();
        if healthy {
            self.shutdown_manager().flush_bt_changes();
        }
        let runs = self.shutdown_manager().drain_runs();
        tracing::info!(
            running_tasks = runs.len(),
            "调度线程已停止，等待后台作业结束"
        );
        for (key, run) in runs {
            let finished = self.runtime.block_on(run.finish());
            if !healthy {
                continue;
            }
            let mut manager = self.shutdown_manager();
            if let Err(error) = manager.apply_run(&key, finished, Some(Status::Queued)) {
                manager.fail_run(&key, error);
            }
        }
    }
}

#[cfg(test)]
mod tests;
