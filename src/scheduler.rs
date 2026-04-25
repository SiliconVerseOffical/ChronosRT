use std::sync::{Arc, Mutex, atomic::{AtomicBool, AtomicU64, Ordering}};
use std::thread;
use std::collections::HashMap;
use std::fmt;

use crate::{Priority, TaskId, TaskHandle, TaskState, NanoTime, ChronosResult, ChronosError, RunnableTask, ScheduleMode, WorkerPool, WorkerPoolConfig, SyncPriorityQueue, SyncTimeWheel, TaskRescheduler, precise_sleep, ScheduledTask};

pub struct SchedulerConfig {
    pub worker_config: WorkerPoolConfig,
    pub tick_interval_ns: u64,
    pub enable_aging: bool,
    pub aging_interval_ns: u64,
}

impl Default for SchedulerConfig {
    fn default() -> Self {
        SchedulerConfig {
            worker_config: WorkerPoolConfig::default(),
            tick_interval_ns: 100_000,
            enable_aging: false,
            aging_interval_ns: 1_000_000_000,
        }
    }
}

impl SchedulerConfig {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn with_workers(mut self, num: usize) -> Self {
        self.worker_config = self.worker_config.with_workers(num);
        self
    }

    pub fn with_high_precision(mut self) -> Self {
        self.tick_interval_ns = 100_000;
        self
    }

    pub fn with_aging(mut self, interval_ms: u64) -> Self {
        self.enable_aging = true;
        self.aging_interval_ns = interval_ms * 1_000_000;
        self
    }
}

pub struct SchedulerStats {
    pub submitted_tasks: u64,
    pub completed_tasks: u64,
    pub failed_tasks: u64,
    pub cancelled_tasks: u64,
    pub periodic_tasks: u64,
    pub delayed_tasks: usize,
    pub pending_tasks: usize,
    pub active_workers: usize,
}

impl Default for SchedulerStats {
    fn default() -> Self {
        SchedulerStats {
            submitted_tasks: 0,
            completed_tasks: 0,
            failed_tasks: 0,
            cancelled_tasks: 0,
            periodic_tasks: 0,
            delayed_tasks: 0,
            pending_tasks: 0,
            active_workers: 0,
        }
    }
}

impl fmt::Debug for SchedulerStats {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SchedulerStats")
            .field("submitted_tasks", &self.submitted_tasks)
            .field("completed_tasks", &self.completed_tasks)
            .field("failed_tasks", &self.failed_tasks)
            .field("cancelled_tasks", &self.cancelled_tasks)
            .field("periodic_tasks", &self.periodic_tasks)
            .field("delayed_tasks", &self.delayed_tasks)
            .field("pending_tasks", &self.pending_tasks)
            .field("active_workers", &self.active_workers)
            .finish()
    }
}

struct SchedulerSharedState {
    worker_pool: WorkerPool,
    stop_flag: Arc<AtomicBool>,
    stats: SchedulerAtomicStats,
}

struct SchedulerAtomicStats {
    submitted: AtomicU64,
    completed: AtomicU64,
    failed: AtomicU64,
    cancelled: AtomicU64,
    periodic: AtomicU64,
}

impl SchedulerAtomicStats {
    fn new() -> Self {
        SchedulerAtomicStats {
            submitted: AtomicU64::new(0),
            completed: AtomicU64::new(0),
            failed: AtomicU64::new(0),
            cancelled: AtomicU64::new(0),
            periodic: AtomicU64::new(0),
        }
    }
}

pub struct Scheduler {
    config: SchedulerConfig,
    shared: Arc<SchedulerSharedState>,
    tick_thread: Option<thread::JoinHandle<()>>,
}

impl Scheduler {
    pub fn new() -> Self {
        Self::with_config(SchedulerConfig::default())
    }

    pub fn with_config(config: SchedulerConfig) -> Self {
        let worker_pool = WorkerPool::with_config(config.worker_config.clone());
        let stop_flag = Arc::new(AtomicBool::new(false));
        let stats = SchedulerAtomicStats::new();

        let shared = Arc::new(SchedulerSharedState {
            worker_pool,
            stop_flag: Arc::clone(&stop_flag),
            stats,
        });

        let tick_thread = {
            let tick_shared = Arc::clone(&shared);
            let tick_stop = Arc::clone(&stop_flag);
            let tick_interval = config.tick_interval_ns;

            thread::Builder::new()
                .name("chronos-ticker".to_string())
                .spawn(move || {
                    tick_loop(tick_shared, tick_stop, tick_interval);
                })
                .expect("Failed to spawn ticker thread")
        };

        Scheduler {
            config,
            shared,
            tick_thread: Some(tick_thread),
        }
    }

    pub fn spawn<F>(&self, f: F) -> ChronosResult<TaskHandle>
    where
        F: FnOnce() + Send + 'static,
    {
        self.spawn_with_priority(f, Priority::Normal)
    }

    pub fn spawn_with_priority<F>(&self, f: F, priority: Priority) -> ChronosResult<TaskHandle>
    where
        F: FnOnce() + Send + 'static,
    {
        if self.shared.stop_flag.load(Ordering::Acquire) {
            return Err(ChronosError::SchedulerStopped);
        }

        let task_id = TaskId::new();
        let now = NanoTime::now();
        let task = RunnableTask::new(task_id, priority, now, f);
        let handle = task.handle.clone();

        self.shared.stats.submitted.fetch_add(1, Ordering::Release);
        
        self.shared.worker_pool.submit(task)?;
        handle.set_state(TaskState::Queued);
        
        Ok(handle)
    }

    pub fn spawn_delayed<F>(&self, f: F, delay: NanoTime) -> ChronosResult<TaskHandle>
    where
        F: FnOnce() + Send + 'static,
    {
        self.spawn_delayed_with_priority(f, delay, Priority::Normal)
    }

    pub fn spawn_delayed_with_priority<F>(&self, f: F, delay: NanoTime, priority: Priority) -> ChronosResult<TaskHandle>
    where
        F: FnOnce() + Send + 'static,
    {
        if self.shared.stop_flag.load(Ordering::Acquire) {
            return Err(ChronosError::SchedulerStopped);
        }

        let task_id = TaskId::new();
        let now = NanoTime::now();
        let mut task = RunnableTask::new(task_id, priority, now + delay, f);
        task.scheduled_at = now + delay;

        self.shared.stats.submitted.fetch_add(1, Ordering::Release);
        
        let handle = self.shared.worker_pool.submit_delayed(task, delay)?;
        handle.set_state(TaskState::Queued);
        
        Ok(handle)
    }

    pub fn spawn_periodic<F>(&self, f: F, interval: NanoTime) -> ChronosResult<TaskHandle>
    where
        F: Fn() + Send + Clone + 'static,
    {
        self.spawn_periodic_with_priority(f, interval, None, Priority::Normal)
    }

    pub fn spawn_periodic_with_priority<F>(
        &self, 
        f: F, 
        interval: NanoTime,
        initial_delay: Option<NanoTime>,
        priority: Priority
    ) -> ChronosResult<TaskHandle>
    where
        F: Fn() + Send + Clone + 'static,
    {
        if self.shared.stop_flag.load(Ordering::Acquire) {
            return Err(ChronosError::SchedulerStopped);
        }

        let task_id = TaskId::new();
        let now = NanoTime::now();
        let delay = initial_delay.unwrap_or_else(|| NanoTime::ZERO);
        let scheduled_time = now + delay;

        let f_clone = f.clone();
        let wrapper = move || {
            f_clone();
        };

        let mut task = RunnableTask::new(task_id, priority, scheduled_time, wrapper);
        task = task.as_periodic(interval, None);

        self.shared.stats.submitted.fetch_add(1, Ordering::Release);
        self.shared.stats.periodic.fetch_add(1, Ordering::Release);

        let handle = if delay.is_zero() {
            self.shared.worker_pool.submit(task)?
        } else {
            self.shared.worker_pool.submit_delayed(task, delay)?
        };
        
        handle.set_state(TaskState::Queued);
        
        Ok(handle)
    }

    pub fn spawn_at<F>(&self, f: F, at_time: NanoTime) -> ChronosResult<TaskHandle>
    where
        F: FnOnce() + Send + 'static,
    {
        self.spawn_at_with_priority(f, at_time, Priority::Normal)
    }

    pub fn spawn_at_with_priority<F>(&self, f: F, at_time: NanoTime, priority: Priority) -> ChronosResult<TaskHandle>
    where
        F: FnOnce() + Send + 'static,
    {
        if self.shared.stop_flag.load(Ordering::Acquire) {
            return Err(ChronosError::SchedulerStopped);
        }

        let now = NanoTime::now();
        if at_time <= now {
            return self.spawn_with_priority(f, priority);
        }

        let task_id = TaskId::new();
        let mut task = RunnableTask::new(task_id, priority, at_time, f);
        task.scheduled_at = at_time;

        self.shared.stats.submitted.fetch_add(1, Ordering::Release);
        
        let handle = self.shared.worker_pool.submit_at(task, at_time)?;
        handle.set_state(TaskState::Queued);
        
        Ok(handle)
    }

    pub fn stats(&self) -> SchedulerStats {
        let pool_stats = self.shared.worker_pool.stats();
        
        SchedulerStats {
            submitted_tasks: self.shared.stats.submitted.load(Ordering::Acquire),
            completed_tasks: self.shared.stats.completed.load(Ordering::Acquire),
            failed_tasks: self.shared.stats.failed.load(Ordering::Acquire),
            cancelled_tasks: self.shared.stats.cancelled.load(Ordering::Acquire),
            periodic_tasks: self.shared.stats.periodic.load(Ordering::Acquire),
            delayed_tasks: pool_stats.delayed_tasks,
            pending_tasks: pool_stats.pending_tasks,
            active_workers: pool_stats.active_workers,
        }
    }

    pub fn is_running(&self) -> bool {
        !self.shared.stop_flag.load(Ordering::Acquire)
    }

    pub fn stop(&self) {
        self.shared.stop_flag.store(true, Ordering::Release);
        self.shared.worker_pool.stop();
    }

    pub fn join(mut self) {
        self.stop();
        
        if let Some(handle) = self.tick_thread.take() {
            let _ = handle.join();
        }
        
        self.shared.worker_pool.join();
    }

    pub fn config(&self) -> &SchedulerConfig {
        &self.config
    }
}

impl Default for Scheduler {
    fn default() -> Self {
        Self::new()
    }
}

impl fmt::Debug for Scheduler {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Scheduler")
            .field("config", &self.config)
            .field("is_running", &self.is_running())
            .field("stats", &self.stats())
            .finish()
    }
}

impl fmt::Debug for SchedulerConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SchedulerConfig")
            .field("worker_config", &self.worker_config)
            .field("tick_interval_ns", &self.tick_interval_ns)
            .field("enable_aging", &self.enable_aging)
            .field("aging_interval_ns", &self.aging_interval_ns)
            .finish()
    }
}

fn tick_loop(shared: Arc<SchedulerSharedState>, stop_flag: Arc<AtomicBool>, _tick_interval: u64) {
    let tick_duration = shared.worker_pool.time_wheel().tick_duration();
    
    while !stop_flag.load(Ordering::Acquire) {
        let start_tick = NanoTime::now();
        
        let expired = shared.worker_pool.time_wheel().advance();
        
        for scheduled in expired {
            let task = scheduled.into_runnable();
            
            if task.handle.is_cancelled() {
                task.handle.set_state(TaskState::Cancelled);
                shared.stats.cancelled.fetch_add(1, Ordering::Release);
                continue;
            }
            
            let _ = shared.worker_pool.submit(task);
        }
        
        let elapsed = NanoTime::now().saturating_sub(start_tick);
        if elapsed < tick_duration {
            let sleep_time = tick_duration - elapsed;
            if sleep_time.as_nanos() > 1000 {
                precise_sleep(sleep_time);
            }
        }
    }
}

pub struct SchedulerBuilder {
    config: SchedulerConfig,
}

impl SchedulerBuilder {
    pub fn new() -> Self {
        SchedulerBuilder {
            config: SchedulerConfig::default(),
        }
    }

    pub fn workers(mut self, num: usize) -> Self {
        self.config = self.config.with_workers(num);
        self
    }

    pub fn high_precision(mut self) -> Self {
        self.config = self.config.with_high_precision();
        self
    }

    pub fn enable_aging(mut self, interval_ms: u64) -> Self {
        self.config = self.config.with_aging(interval_ms);
        self
    }

    pub fn build(self) -> Scheduler {
        Scheduler::with_config(self.config)
    }
}

impl Default for SchedulerBuilder {
    fn default() -> Self {
        Self::new()
    }
}
