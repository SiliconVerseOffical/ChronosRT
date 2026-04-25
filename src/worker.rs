use std::sync::{Arc, Mutex, Condvar, atomic::{AtomicBool, AtomicUsize, Ordering}};
use std::thread::{self, JoinHandle};
use std::time::Duration;
use std::fmt;

use crate::{Priority, TaskId, TaskHandle, TaskState, NanoTime, ChronosResult, ChronosError, RunnableTask, SyncPriorityQueue, SyncTimeWheel, ScheduledTask, ScheduledTaskWrapper};

struct WorkerSharedState {
    queue: Arc<SyncPriorityQueue>,
    time_wheel: Arc<SyncTimeWheel>,
    stop_flag: Arc<AtomicBool>,
    active_workers: Arc<AtomicUsize>,
    task_rescheduler: Option<Arc<dyn TaskRescheduler + Send + Sync>>,
}

pub trait TaskRescheduler: Send + Sync {
    fn reschedule_periodic(&self, task: RunnableTask) -> ChronosResult<TaskHandle>;
}

#[derive(Clone)]
pub struct WorkerPoolConfig {
    pub num_workers: usize,
    pub enable_preemption: bool,
    pub preemption_threshold: Option<Priority>,
    pub worker_stack_size: Option<usize>,
}

impl Default for WorkerPoolConfig {
    fn default() -> Self {
        WorkerPoolConfig {
            num_workers: get_num_cpus(),
            enable_preemption: false,
            preemption_threshold: None,
            worker_stack_size: None,
        }
    }
}

impl WorkerPoolConfig {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn with_workers(mut self, num: usize) -> Self {
        self.num_workers = num;
        self
    }

    pub fn with_preemption(mut self, threshold: Priority) -> Self {
        self.enable_preemption = true;
        self.preemption_threshold = Some(threshold);
        self
    }
}

struct WorkerStats {
    tasks_executed: usize,
    total_execution_ns: u64,
    max_execution_ns: u64,
    min_execution_ns: u64,
}

impl Default for WorkerStats {
    fn default() -> Self {
        WorkerStats {
            tasks_executed: 0,
            total_execution_ns: 0,
            max_execution_ns: 0,
            min_execution_ns: u64::MAX,
        }
    }
}

pub struct WorkerPool {
    workers: Mutex<Option<Vec<JoinHandle<()>>>>,
    shared: Arc<WorkerSharedState>,
    config: WorkerPoolConfig,
}

impl WorkerPool {
    pub fn new() -> Self {
        Self::with_config(WorkerPoolConfig::default())
    }

    pub fn with_config(config: WorkerPoolConfig) -> Self {
        let queue = Arc::new(SyncPriorityQueue::new());
        let time_wheel = Arc::new(SyncTimeWheel::new());
        let stop_flag = Arc::new(AtomicBool::new(false));
        let active_workers = Arc::new(AtomicUsize::new(0));

        let shared = Arc::new(WorkerSharedState {
            queue: Arc::clone(&queue),
            time_wheel: Arc::clone(&time_wheel),
            stop_flag: Arc::clone(&stop_flag),
            active_workers: Arc::clone(&active_workers),
            task_rescheduler: None,
        });

        let mut workers = Vec::with_capacity(config.num_workers);

        for id in 0..config.num_workers {
            let worker_shared = Arc::clone(&shared);
            let worker_config = config.clone();
            
            let builder = match config.worker_stack_size {
                Some(size) => thread::Builder::new()
                    .name(format!("chronos-worker-{}", id))
                    .stack_size(size),
                None => thread::Builder::new()
                    .name(format!("chronos-worker-{}", id)),
            };

            let handle = builder.spawn(move || {
                worker_loop(id, worker_shared, worker_config);
            }).expect("Failed to spawn worker thread");

            workers.push(handle);
        }

        WorkerPool {
            workers: Mutex::new(Some(workers)),
            shared,
            config,
        }
    }

    pub fn set_rescheduler(&mut self, rescheduler: Arc<dyn TaskRescheduler + Send + Sync>) {
        if let Some(inner) = Arc::get_mut(&mut self.shared) {
            inner.task_rescheduler = Some(rescheduler);
        }
    }

    pub fn submit(&self, task: RunnableTask) -> ChronosResult<TaskHandle> {
        if self.shared.stop_flag.load(Ordering::Acquire) {
            return Err(ChronosError::SchedulerStopped);
        }

        let handle = task.handle.clone();
        self.shared.queue.push(task);
        Ok(handle)
    }

    pub fn submit_delayed(&self, mut task: RunnableTask, delay: NanoTime) -> ChronosResult<TaskHandle> {
        if self.shared.stop_flag.load(Ordering::Acquire) {
            return Err(ChronosError::SchedulerStopped);
        }

        let handle = task.handle.clone();
        task.scheduled_at = NanoTime::now() + delay;
        
        let scheduled = ScheduledTaskWrapper::new(task);
        self.shared.time_wheel.add_task(Box::new(scheduled), delay)?;
        
        Ok(handle)
    }

    pub fn submit_at(&self, mut task: RunnableTask, at_time: NanoTime) -> ChronosResult<TaskHandle> {
        if self.shared.stop_flag.load(Ordering::Acquire) {
            return Err(ChronosError::SchedulerStopped);
        }

        let handle = task.handle.clone();
        task.scheduled_at = at_time;
        
        let scheduled = ScheduledTaskWrapper::new(task);
        self.shared.time_wheel.add_task_at_time(Box::new(scheduled), at_time)?;
        
        Ok(handle)
    }

    pub fn queue_len(&self) -> usize {
        self.shared.queue.len()
    }

    pub fn time_wheel_len(&self) -> usize {
        self.shared.time_wheel.len()
    }

    pub fn active_workers(&self) -> usize {
        self.shared.active_workers.load(Ordering::Acquire)
    }

    pub fn is_running(&self) -> bool {
        !self.shared.stop_flag.load(Ordering::Acquire)
    }

    pub fn stop(&self) {
        self.shared.stop_flag.store(true, Ordering::Release);
        self.shared.queue.notify_all();
    }

    pub fn join(&self) {
        self.stop();
        if let Some(workers) = self.workers.lock().unwrap().take() {
            for handle in workers {
                let _ = handle.join();
            }
        }
    }

    pub fn queue(&self) -> Arc<SyncPriorityQueue> {
        Arc::clone(&self.shared.queue)
    }

    pub fn time_wheel(&self) -> Arc<SyncTimeWheel> {
        Arc::clone(&self.shared.time_wheel)
    }
}

impl Default for WorkerPool {
    fn default() -> Self {
        Self::new()
    }
}

impl fmt::Debug for WorkerPool {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("WorkerPool")
            .field("num_workers", &self.config.num_workers)
            .field("config", &self.config)
            .field("active_workers", &self.active_workers())
            .field("queue_len", &self.queue_len())
            .field("is_running", &self.is_running())
            .finish()
    }
}

impl fmt::Debug for WorkerPoolConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("WorkerPoolConfig")
            .field("num_workers", &self.num_workers)
            .field("enable_preemption", &self.enable_preemption)
            .field("preemption_threshold", &self.preemption_threshold)
            .field("worker_stack_size", &self.worker_stack_size)
            .finish()
    }
}

fn worker_loop(id: usize, shared: Arc<WorkerSharedState>, config: WorkerPoolConfig) {
    let mut stats = WorkerStats::default();
    
    while !shared.stop_flag.load(Ordering::Acquire) {
        let wait_timeout = NanoTime::from_millis(100);
        let maybe_task = shared.queue.pop_timeout(wait_timeout);
        
        if let Some(mut task) = maybe_task {
            shared.active_workers.fetch_add(1, Ordering::Release);
            
            if task.handle.is_cancelled() {
                task.handle.set_state(TaskState::Cancelled);
                shared.active_workers.fetch_sub(1, Ordering::Release);
                continue;
            }

            if let Err(_) = task.handle.compare_exchange_state(TaskState::Queued, TaskState::Running) {
                if let Err(_) = task.handle.compare_exchange_state(TaskState::Pending, TaskState::Running) {
                    shared.active_workers.fetch_sub(1, Ordering::Release);
                    continue;
                }
            }

            let start_time = NanoTime::now();
            let execution_result = execute_task(&mut task);
            let end_time = NanoTime::now();
            
            let exec_duration = end_time.saturating_sub(start_time);
            stats.tasks_executed += 1;
            stats.total_execution_ns += exec_duration.as_nanos();
            stats.max_execution_ns = stats.max_execution_ns.max(exec_duration.as_nanos());
            stats.min_execution_ns = stats.min_execution_ns.min(exec_duration.as_nanos());

            match execution_result {
                Ok(_) => {
                    task.handle.set_state(TaskState::Completed);
                    
                    if task.is_periodic && task.can_reschedule() {
                        if let Some(ref rescheduler) = shared.task_rescheduler {
                            task.reschedule_for_next_period();
                            let _ = rescheduler.reschedule_periodic(task);
                        }
                    }
                }
                Err(_) => {
                    task.handle.set_state(TaskState::Failed);
                }
            }

            shared.active_workers.fetch_sub(1, Ordering::Release);
        }
    }
}

fn execute_task(task: &mut RunnableTask) -> ChronosResult<()> {
    if let Some(func) = task.take_function() {
        func();
        Ok(())
    } else {
        Err(ChronosError::ExecutionError("Task function already consumed".to_string()))
    }
}

pub struct ThreadPoolStats {
    pub total_workers: usize,
    pub active_workers: usize,
    pub pending_tasks: usize,
    pub delayed_tasks: usize,
}

impl WorkerPool {
    pub fn stats(&self) -> ThreadPoolStats {
        ThreadPoolStats {
            total_workers: self.config.num_workers,
            active_workers: self.active_workers(),
            pending_tasks: self.queue_len(),
            delayed_tasks: self.time_wheel_len(),
        }
    }
}

fn get_num_cpus() -> usize {
    std::thread::available_parallelism()
        .map(|n| n.get())
        .unwrap_or(4)
}
