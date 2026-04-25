use std::collections::{BTreeMap, VecDeque};
use std::sync::{Arc, Mutex, Condvar, atomic::{AtomicBool, AtomicU64, Ordering}};
use std::thread::{self, JoinHandle};
use std::time::Duration;
use std::fmt;

use crate::{Priority, TaskId, TaskHandle, TaskState, ChronosResult, ChronosError};
use crate::realtime::*;

#[derive(Clone, Debug)]
pub struct HpSchedulerConfig {
    pub num_workers: usize,
    pub scheduler_cpu_core: Option<u32>,
    pub enable_realtime_priority: bool,
    pub enable_worker_realtime: bool,
    pub worker_cpu_cores: Option<Vec<u32>>,
}

impl Default for HpSchedulerConfig {
    fn default() -> Self {
        HpSchedulerConfig {
            num_workers: 2,
            scheduler_cpu_core: Some(0),
            enable_realtime_priority: true,
            enable_worker_realtime: true,
            worker_cpu_cores: None,
        }
    }
}

impl HpSchedulerConfig {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn with_workers(mut self, num: usize) -> Self {
        self.num_workers = num;
        self
    }

    pub fn with_scheduler_core(mut self, core: u32) -> Self {
        self.scheduler_cpu_core = Some(core);
        self
    }

    pub fn without_realtime(mut self) -> Self {
        self.enable_realtime_priority = false;
        self.enable_worker_realtime = false;
        self
    }

    pub fn with_worker_cores(mut self, cores: Vec<u32>) -> Self {
        self.num_workers = cores.len();
        self.worker_cpu_cores = Some(cores);
        self
    }
}

type OneShotFn = Box<dyn FnOnce() + Send + 'static>;
type PeriodicFn = Arc<dyn Fn() + Send + Sync + 'static>;

pub enum TaskFunction {
    OneShot(Option<OneShotFn>),
    Periodic(PeriodicFn),
}

impl fmt::Debug for TaskFunction {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            TaskFunction::OneShot(_) => write!(f, "TaskFunction::OneShot"),
            TaskFunction::Periodic(_) => write!(f, "TaskFunction::Periodic"),
        }
    }
}

pub struct HpScheduledTask {
    pub id: TaskId,
    pub priority: Priority,
    pub handle: TaskHandle,
    pub function: TaskFunction,
    pub scheduled_tick: i64,
    pub submission_tick: i64,
    pub is_periodic: bool,
    pub period_ticks: Option<i64>,
    pub execution_count: usize,
    pub max_executions: Option<usize>,
}

impl fmt::Debug for HpScheduledTask {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("HpScheduledTask")
            .field("id", &self.id)
            .field("priority", &self.priority)
            .field("scheduled_tick", &self.scheduled_tick)
            .field("function", &self.function)
            .field("is_periodic", &self.is_periodic)
            .field("execution_count", &self.execution_count)
            .finish()
    }
}

impl HpScheduledTask {
    pub fn new_oneshot<F>(id: TaskId, priority: Priority, scheduled_tick: i64, function: F) -> Self
    where
        F: FnOnce() + Send + 'static,
    {
        let handle = TaskHandle::new(id, priority);
        HpScheduledTask {
            id,
            priority,
            handle,
            function: TaskFunction::OneShot(Some(Box::new(function))),
            scheduled_tick,
            submission_tick: 0,
            is_periodic: false,
            period_ticks: None,
            execution_count: 0,
            max_executions: None,
        }
    }

    pub fn new_periodic<F>(
        id: TaskId,
        priority: Priority,
        scheduled_tick: i64,
        function: F,
        period_ticks: i64,
        max_executions: Option<usize>,
    ) -> Self
    where
        F: Fn() + Send + Sync + 'static,
    {
        let handle = TaskHandle::new(id, priority);
        HpScheduledTask {
            id,
            priority,
            handle,
            function: TaskFunction::Periodic(Arc::new(function)),
            scheduled_tick,
            submission_tick: 0,
            is_periodic: true,
            period_ticks: Some(period_ticks),
            execution_count: 0,
            max_executions,
        }
    }

    pub fn can_reschedule(&self) -> bool {
        if !self.is_periodic {
            return false;
        }
        if let Some(max) = self.max_executions {
            if self.execution_count >= max {
                return false;
            }
        }
        true
    }

    pub fn reschedule_for_next_period(&mut self) -> Option<i64> {
        if !self.can_reschedule() {
            return None;
        }
        if let Some(period) = self.period_ticks {
            self.execution_count += 1;
            self.scheduled_tick = self.scheduled_tick + period;
            Some(self.scheduled_tick)
        } else {
            None
        }
    }

    pub fn execute(&mut self) -> ChronosResult<()> {
        match &mut self.function {
            TaskFunction::OneShot(func) => {
                if let Some(f) = func.take() {
                    f();
                    Ok(())
                } else {
                    Err(ChronosError::ExecutionError("One-shot function already consumed".to_string()))
                }
            }
            TaskFunction::Periodic(func) => {
                func();
                Ok(())
            }
        }
    }

    pub fn is_periodic_task(&self) -> bool {
        match &self.function {
            TaskFunction::Periodic(_) => true,
            TaskFunction::OneShot(_) => false,
        }
    }

    pub fn clone_periodic_function(&self) -> Option<PeriodicFn> {
        match &self.function {
            TaskFunction::Periodic(func) => Some(Arc::clone(func)),
            TaskFunction::OneShot(_) => None,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
struct ScheduleKey {
    tick: i64,
    priority: u8,
    sequence: u64,
}

impl ScheduleKey {
    fn new(tick: i64, priority: Priority, sequence: u64) -> Self {
        ScheduleKey {
            tick,
            priority: priority.to_u8(),
            sequence,
        }
    }
}

struct PriorityReadyQueue {
    queues: [VecDeque<HpScheduledTask>; 5],
    total: usize,
}

impl PriorityReadyQueue {
    fn new() -> Self {
        PriorityReadyQueue {
            queues: [
                VecDeque::new(),
                VecDeque::new(),
                VecDeque::new(),
                VecDeque::new(),
                VecDeque::new(),
            ],
            total: 0,
        }
    }

    fn push(&mut self, task: HpScheduledTask) {
        let index = task.priority.to_u8() as usize;
        if index < self.queues.len() {
            self.queues[index].push_back(task);
            self.total += 1;
        }
    }

    fn pop(&mut self) -> Option<HpScheduledTask> {
        for queue in &mut self.queues {
            if let Some(task) = queue.pop_front() {
                self.total -= 1;
                return Some(task);
            }
        }
        None
    }

    fn is_empty(&self) -> bool {
        self.total == 0
    }

    #[allow(dead_code)]
    fn len(&self) -> usize {
        self.total
    }
}

struct SchedulerStats {
    submitted: AtomicU64,
    executed: AtomicU64,
    periodic: AtomicU64,
    delayed: AtomicU64,
}

impl SchedulerStats {
    fn new() -> Self {
        SchedulerStats {
            submitted: AtomicU64::new(0),
            executed: AtomicU64::new(0),
            periodic: AtomicU64::new(0),
            delayed: AtomicU64::new(0),
        }
    }
}

struct SchedulerInner {
    scheduled_tasks: Mutex<BTreeMap<ScheduleKey, HpScheduledTask>>,
    ready_queue: Mutex<PriorityReadyQueue>,
    ready_cond: Condvar,
    timer: HighResolutionTimer,
    sequence_counter: AtomicU64,
    stop_flag: AtomicBool,
    stats: SchedulerStats,
    config: HpSchedulerConfig,
}

pub struct HighPrecisionScheduler {
    inner: Arc<SchedulerInner>,
    scheduler_thread: Mutex<Option<JoinHandle<()>>>,
    worker_threads: Mutex<Vec<JoinHandle<()>>>,
}

impl HighPrecisionScheduler {
    pub fn new() -> Self {
        Self::with_config(HpSchedulerConfig::default())
    }

    pub fn with_config(config: HpSchedulerConfig) -> Self {
        let inner = Arc::new(SchedulerInner {
            scheduled_tasks: Mutex::new(BTreeMap::new()),
            ready_queue: Mutex::new(PriorityReadyQueue::new()),
            ready_cond: Condvar::new(),
            timer: HighResolutionTimer::new(),
            sequence_counter: AtomicU64::new(0),
            stop_flag: AtomicBool::new(false),
            stats: SchedulerStats::new(),
            config: config.clone(),
        });

        let scheduler_thread = Self::start_scheduler_thread(Arc::clone(&inner), &config);
        let worker_threads = Self::start_worker_threads(Arc::clone(&inner), &config);

        HighPrecisionScheduler {
            inner,
            scheduler_thread: Mutex::new(Some(scheduler_thread)),
            worker_threads: Mutex::new(worker_threads),
        }
    }

    fn start_scheduler_thread(inner: Arc<SchedulerInner>, config: &HpSchedulerConfig) -> JoinHandle<()> {
        let config_clone = config.clone();
        
        thread::Builder::new()
            .name("chronos-rt-scheduler".to_string())
            .spawn(move || {
                Self::scheduler_loop(inner, config_clone);
            })
            .expect("Failed to spawn scheduler thread")
    }

    fn start_worker_threads(inner: Arc<SchedulerInner>, config: &HpSchedulerConfig) -> Vec<JoinHandle<()>> {
        let mut threads = Vec::with_capacity(config.num_workers);
        
        for i in 0..config.num_workers {
            let inner_clone = Arc::clone(&inner);
            let config_clone = config.clone();
            let worker_core = config.worker_cpu_cores.as_ref().and_then(|cores| cores.get(i).copied());

            let handle = thread::Builder::new()
                .name(format!("chronos-rt-worker-{}", i))
                .spawn(move || {
                    Self::worker_loop(inner_clone, config_clone, worker_core);
                })
                .expect("Failed to spawn worker thread");

            threads.push(handle);
        }
        
        threads
    }

    fn scheduler_loop(inner: Arc<SchedulerInner>, config: HpSchedulerConfig) {
        let _rt_guard = if config.enable_realtime_priority {
            Some(RealtimeThreadGuard::with_cpu_core(config.scheduler_cpu_core))
        } else {
            None
        };

        while !inner.stop_flag.load(Ordering::Acquire) {
            let now = inner.timer.now();
            
            let mut due_tasks = Vec::new();
            {
                let mut scheduled = inner.scheduled_tasks.lock().unwrap();
                
                while let Some(entry) = scheduled.first_entry() {
                    let key = *entry.key();
                    if key.tick <= now {
                        let task = entry.remove();
                        due_tasks.push(task);
                    } else {
                        break;
                    }
                }
            }

            for task in due_tasks {
                let task_handle = task.handle.clone();
                
                if task_handle.is_cancelled() {
                    task_handle.set_state(TaskState::Cancelled);
                    continue;
                }

                let mut ready_queue = inner.ready_queue.lock().unwrap();
                ready_queue.push(task);
                inner.ready_cond.notify_one();
            }

            let next_wakeup = {
                let scheduled = inner.scheduled_tasks.lock().unwrap();
                if let Some((key, _)) = scheduled.first_key_value() {
                    Some(key.tick)
                } else {
                    None
                }
            };

            if let Some(next_tick) = next_wakeup {
                let now = inner.timer.now();
                if next_tick > now {
                    let wait_ticks = next_tick - now;
                    let wait_nanos = inner.timer.to_nanos(wait_ticks);
                    
                    if wait_nanos > 500_000 {
                        let wait_micros = (wait_nanos / 1000).saturating_sub(500);
                        if wait_micros > 0 {
                            std::thread::sleep(Duration::from_micros(wait_micros));
                        }
                    }
                    
                    inner.timer.busy_wait_until(next_tick);
                }
            } else {
                std::thread::yield_now();
                std::thread::sleep(Duration::from_micros(100));
            }
        }
    }

    fn worker_loop(inner: Arc<SchedulerInner>, config: HpSchedulerConfig, cpu_core: Option<u32>) {
        let _rt_guard = if config.enable_worker_realtime {
            Some(RealtimeThreadGuard::with_cpu_core(cpu_core))
        } else {
            None
        };

        while !inner.stop_flag.load(Ordering::Acquire) {
            let mut ready_queue = inner.ready_queue.lock().unwrap();
            
            while ready_queue.is_empty() && !inner.stop_flag.load(Ordering::Acquire) {
                ready_queue = inner.ready_cond
                    .wait_timeout(ready_queue, Duration::from_millis(100))
                    .unwrap()
                    .0;
            }

            if inner.stop_flag.load(Ordering::Acquire) {
                break;
            }

            let mut task = match ready_queue.pop() {
                Some(t) => t,
                None => continue,
            };

            let task_handle = task.handle.clone();
            
            if task_handle.is_cancelled() {
                task_handle.set_state(TaskState::Cancelled);
                continue;
            }

            if let Err(_) = task_handle.compare_exchange_state(TaskState::Pending, TaskState::Running) {
                if let Err(_) = task_handle.compare_exchange_state(TaskState::Queued, TaskState::Running) {
                    continue;
                }
            }

            let is_periodic = task.is_periodic_task();
            let execution_result = task.execute();

            match execution_result {
                Ok(_) => {
                    task_handle.set_state(TaskState::Completed);
                    inner.stats.executed.fetch_add(1, Ordering::Release);

                    if is_periodic {
                        let should_reschedule = if let Some(max) = task.max_executions {
                            task.execution_count < max
                        } else {
                            true
                        };
                        
                        if should_reschedule {
                            if let Some(period_fn) = task.clone_periodic_function() {
                                if let Some(period) = task.period_ticks {
                                    let now = inner.timer.now();
                                    let next_scheduled_tick = std::cmp::max(
                                        task.scheduled_tick + period,
                                        now + 1
                                    );
                                    
                                    let new_execution_count = task.execution_count + 1;
                                    let new_task_id = TaskId::new();
                                    let new_handle = TaskHandle::new(new_task_id, task.priority);
                                    new_handle.set_state(TaskState::Queued);
                                    
                                    let new_task = HpScheduledTask {
                                        id: new_task_id,
                                        priority: task.priority,
                                        handle: new_handle,
                                        function: TaskFunction::Periodic(period_fn),
                                        scheduled_tick: next_scheduled_tick,
                                        submission_tick: task.submission_tick,
                                        is_periodic: true,
                                        period_ticks: Some(period),
                                        execution_count: new_execution_count,
                                        max_executions: task.max_executions,
                                    };
                                    
                                    let sequence = inner.sequence_counter.fetch_add(1, Ordering::Relaxed);
                                    let key = ScheduleKey::new(next_scheduled_tick, task.priority, sequence);
                                    
                                    let mut scheduled = inner.scheduled_tasks.lock().unwrap();
                                    scheduled.insert(key, new_task);
                                }
                            }
                        }
                    }
                }
                Err(_) => {
                    task_handle.set_state(TaskState::Failed);
                }
            }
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
        if self.inner.stop_flag.load(Ordering::Acquire) {
            return Err(ChronosError::SchedulerStopped);
        }

        let task_id = TaskId::new();
        let now = self.inner.timer.now();
        let sequence = self.inner.sequence_counter.fetch_add(1, Ordering::Relaxed);
        
        let mut task = HpScheduledTask::new_oneshot(task_id, priority, now, f);
        task.submission_tick = now;
        
        let handle = task.handle.clone();
        
        let key = ScheduleKey::new(now, priority, sequence);
        
        {
            let mut scheduled = self.inner.scheduled_tasks.lock().unwrap();
            scheduled.insert(key, task);
        }
        
        self.inner.stats.submitted.fetch_add(1, Ordering::Release);
        handle.set_state(TaskState::Queued);
        
        Ok(handle)
    }

    pub fn spawn_delayed<F>(&self, f: F, delay_nanos: u64) -> ChronosResult<TaskHandle>
    where
        F: FnOnce() + Send + 'static,
    {
        self.spawn_delayed_with_priority(f, delay_nanos, Priority::Normal)
    }

    pub fn spawn_delayed_with_priority<F>(&self, f: F, delay_nanos: u64, priority: Priority) -> ChronosResult<TaskHandle>
    where
        F: FnOnce() + Send + 'static,
    {
        if self.inner.stop_flag.load(Ordering::Acquire) {
            return Err(ChronosError::SchedulerStopped);
        }

        let task_id = TaskId::new();
        let now = self.inner.timer.now();
        let delay_ticks = self.inner.timer.nanos_to_ticks(delay_nanos.max(1));
        let scheduled_tick = now + delay_ticks;
        let sequence = self.inner.sequence_counter.fetch_add(1, Ordering::Relaxed);
        
        let mut task = HpScheduledTask::new_oneshot(task_id, priority, scheduled_tick, f);
        task.submission_tick = now;
        
        let handle = task.handle.clone();
        
        let key = ScheduleKey::new(scheduled_tick, priority, sequence);
        
        {
            let mut scheduled = self.inner.scheduled_tasks.lock().unwrap();
            scheduled.insert(key, task);
        }
        
        self.inner.stats.submitted.fetch_add(1, Ordering::Release);
        self.inner.stats.delayed.fetch_add(1, Ordering::Release);
        handle.set_state(TaskState::Queued);
        
        Ok(handle)
    }

    pub fn spawn_periodic<F>(&self, f: F, interval_nanos: u64) -> ChronosResult<TaskHandle>
    where
        F: Fn() + Send + Sync + 'static,
    {
        self.spawn_periodic_with_priority(f, interval_nanos, None, None, Priority::Normal)
    }

    pub fn spawn_periodic_with_priority<F>(
        &self,
        f: F,
        interval_nanos: u64,
        initial_delay_nanos: Option<u64>,
        max_executions: Option<usize>,
        priority: Priority,
    ) -> ChronosResult<TaskHandle>
    where
        F: Fn() + Send + Sync + 'static,
    {
        if self.inner.stop_flag.load(Ordering::Acquire) {
            return Err(ChronosError::SchedulerStopped);
        }

        let task_id = TaskId::new();
        let now = self.inner.timer.now();
        let delay_ticks = self.inner.timer.nanos_to_ticks(initial_delay_nanos.unwrap_or(0).max(1));
        let period_ticks = self.inner.timer.nanos_to_ticks(interval_nanos.max(1));
        let scheduled_tick = now + delay_ticks;
        let sequence = self.inner.sequence_counter.fetch_add(1, Ordering::Relaxed);
        
        let mut task = HpScheduledTask::new_periodic(
            task_id,
            priority,
            scheduled_tick,
            f,
            period_ticks,
            max_executions,
        );
        task.submission_tick = now;
        
        let handle = task.handle.clone();
        
        let key = ScheduleKey::new(scheduled_tick, priority, sequence);
        
        {
            let mut scheduled = self.inner.scheduled_tasks.lock().unwrap();
            scheduled.insert(key, task);
        }
        
        self.inner.stats.submitted.fetch_add(1, Ordering::Release);
        self.inner.stats.periodic.fetch_add(1, Ordering::Release);
        handle.set_state(TaskState::Queued);
        
        Ok(handle)
    }

    pub fn stop(&self) {
        self.inner.stop_flag.store(true, Ordering::Release);
        self.inner.ready_cond.notify_all();
    }

    pub fn is_running(&self) -> bool {
        !self.inner.stop_flag.load(Ordering::Acquire)
    }

    pub fn stats(&self) -> SnapshotStats {
        let scheduled_count = {
            let scheduled = self.inner.scheduled_tasks.lock().unwrap();
            scheduled.len()
        };
        let ready_count = {
            let ready = self.inner.ready_queue.lock().unwrap();
            ready.len()
        };
        
        SnapshotStats {
            submitted: self.inner.stats.submitted.load(Ordering::Acquire),
            executed: self.inner.stats.executed.load(Ordering::Acquire),
            periodic: self.inner.stats.periodic.load(Ordering::Acquire),
            delayed: self.inner.stats.delayed.load(Ordering::Acquire),
            scheduled_tasks: scheduled_count,
            ready_tasks: ready_count,
        }
    }

    pub fn timer(&self) -> &HighResolutionTimer {
        &self.inner.timer
    }
}

impl Drop for HighPrecisionScheduler {
    fn drop(&mut self) {
        self.stop();
        
        if let Some(handle) = self.scheduler_thread.lock().unwrap().take() {
            let _ = handle.join();
        }

        let mut workers = self.worker_threads.lock().unwrap();
        for handle in workers.drain(..) {
            let _ = handle.join();
        }
    }
}

impl fmt::Debug for HighPrecisionScheduler {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("HighPrecisionScheduler")
            .field("config", &self.inner.config)
            .field("stats", &self.stats())
            .field("is_running", &self.is_running())
            .finish()
    }
}

#[derive(Debug, Clone, Copy)]
pub struct SnapshotStats {
    pub submitted: u64,
    pub executed: u64,
    pub periodic: u64,
    pub delayed: u64,
    pub scheduled_tasks: usize,
    pub ready_tasks: usize,
}

pub struct SchedulerBuilder {
    config: HpSchedulerConfig,
}

impl SchedulerBuilder {
    pub fn new() -> Self {
        SchedulerBuilder {
            config: HpSchedulerConfig::default(),
        }
    }

    pub fn workers(mut self, num: usize) -> Self {
        self.config = self.config.with_workers(num);
        self
    }

    pub fn scheduler_core(mut self, core: u32) -> Self {
        self.config = self.config.with_scheduler_core(core);
        self
    }

    pub fn without_realtime(mut self) -> Self {
        self.config = self.config.without_realtime();
        self
    }

    pub fn worker_cores(mut self, cores: Vec<u32>) -> Self {
        self.config = self.config.with_worker_cores(cores);
        self
    }

    pub fn build(self) -> HighPrecisionScheduler {
        HighPrecisionScheduler::with_config(self.config)
    }
}

impl Default for SchedulerBuilder {
    fn default() -> Self {
        Self::new()
    }
}
