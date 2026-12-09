//! 管理下载服务的生命周期和后台任务变更通知。

use std::{
    collections::VecDeque,
    path::Path,
    sync::{Arc, Mutex, mpsc},
    thread,
};

use crate::{
    manager::{Config, Manager, TaskResult, failed, task::Task},
    task::{TaskFfi, TaskFileFfi, TaskParams},
};

pub(crate) type Wake = extern "C" fn();

#[derive(Default)]
struct Delivery {
    callback: Option<Wake>,
    pending: VecDeque<TaskFfi>,
    signalled: bool,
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
        delivery.pending.push_back(task);
        needs_wake
    }

    fn notify(&self) {
        let _gate = self
            .callback_gate
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        let callback = {
            let mut delivery = self
                .delivery
                .lock()
                .unwrap_or_else(|error| error.into_inner());
            if delivery.pending.is_empty() || delivery.signalled {
                return;
            }
            delivery.signalled = true;
            delivery.callback
        };
        if let Some(callback) = callback {
            callback();
        }
    }
}

/// 已初始化的同步服务，以及独立的调度线程。
pub(crate) struct Service {
    manager: Manager,
    events: Arc<Events>,
    scheduler: Option<thread::JoinHandle<()>>,
}

impl Service {
    /// 在调用线程初始化存储和引擎，任务推送由调度线程处理。
    pub fn start(config: Config) -> TaskResult<Self> {
        let mut manager = Manager::new(config)?;
        let events = Arc::new(Events::default());
        let worker_events = Arc::clone(&events);
        let (wake, wait) = mpsc::sync_channel(1);
        let scheduler = thread::Builder::new()
            .name("download-scheduler".into())
            .spawn(move || {
                while wait.recv().is_ok() {
                    worker_events.notify();
                }
            })
            .map_err(failed)?;
        let change_events = Arc::clone(&events);
        manager.set_task_events(Some(Box::new(move |task| {
            if change_events.enqueue(task) {
                let _ = wake.try_send(());
            }
        })));
        Ok(Self {
            manager,
            events,
            scheduler: Some(scheduler),
        })
    }

    pub fn set_progress_callback(&self, callback: Option<Wake>) {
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
        *delivery = Delivery {
            callback,
            ..Delivery::default()
        };
    }

    pub fn take_task_events(&self) -> Vec<TaskFfi> {
        let mut delivery = self
            .events
            .delivery
            .lock()
            .unwrap_or_else(|error| error.into_inner());
        delivery.signalled = false;
        delivery.pending.drain(..).collect()
    }

    pub fn add_task(&mut self, params: TaskParams) -> TaskResult<()> {
        self.manager.add_task(params)
    }

    pub fn pause_task(&mut self, params: TaskParams) -> TaskResult<()> {
        self.manager.pause_task(params)
    }

    pub fn resume_task(&mut self, params: TaskParams) -> TaskResult<()> {
        self.manager.resume_task(params)
    }

    pub fn delete_task(&mut self, params: TaskParams) -> TaskResult<()> {
        self.manager.delete_task(params)
    }

    pub fn get_task(&mut self, params: TaskParams) -> TaskResult<TaskFfi> {
        self.manager.get_task(params)
    }

    pub fn configure(&mut self, config: Config) -> TaskResult<()> {
        self.manager.configure(config)
    }

    pub fn list_tasks(&self) -> TaskResult<Vec<TaskFfi>> {
        self.manager.list_tasks()
    }

    pub fn get_files(&self, directory: &Path) -> TaskResult<Vec<TaskFileFfi>> {
        self.manager.get_files(directory)
    }

    pub fn parse_task(&self, params: &TaskParams) -> TaskResult<Task> {
        self.manager.parse_task(params)
    }
}

impl Drop for Service {
    fn drop(&mut self) {
        // 断开关闭通道可直接唤醒等待中的调度线程。
        self.set_progress_callback(None);
        self.manager.set_task_events(None);
        if let Some(scheduler) = self.scheduler.take() {
            let _ = scheduler.join();
        }
    }
}
