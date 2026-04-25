use std::collections::VecDeque;
use std::sync::{Arc, Mutex, Condvar, atomic::Ordering};
use std::fmt;

use crate::{Priority, TaskId, TaskHandle, NanoTime, TaskState, ChronosResult, ChronosError, PriorityConfig};

type TaskFn = Box<dyn FnOnce() + Send + 'static>;

pub struct RunnableTask {
    pub id: TaskId,
    pub priority: Priority,
    pub handle: TaskHandle,
    pub function: Option<TaskFn>,
    pub scheduled_at: NanoTime,
    pub deadline: Option<NanoTime>,
    pub is_periodic: bool,
    pub period_interval: Option<NanoTime>,
    pub execution_count: usize,
    pub max_executions: Option<usize>,
    pub submission_time: NanoTime,
}

impl fmt::Debug for RunnableTask {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RunnableTask")
            .field("id", &self.id)
            .field("priority", &self.priority)
            .field("scheduled_at", &self.scheduled_at)
            .field("deadline", &self.deadline)
            .field("is_periodic", &self.is_periodic)
            .field("execution_count", &self.execution_count)
            .finish()
    }
}

impl RunnableTask {
    pub fn new<F>(id: TaskId, priority: Priority, scheduled_at: NanoTime, function: F) -> Self
    where
        F: FnOnce() + Send + 'static,
    {
        let handle = TaskHandle::new(id, priority);
        RunnableTask {
            id,
            priority,
            handle: handle.clone(),
            function: Some(Box::new(function)),
            scheduled_at,
            deadline: None,
            is_periodic: false,
            period_interval: None,
            execution_count: 0,
            max_executions: None,
            submission_time: NanoTime::now(),
        }
    }

    pub fn with_deadline(mut self, deadline: NanoTime) -> Self {
        self.deadline = Some(deadline);
        self
    }

    pub fn as_periodic(mut self, interval: NanoTime, max_executions: Option<usize>) -> Self {
        self.is_periodic = true;
        self.period_interval = Some(interval);
        self.max_executions = max_executions;
        self
    }

    pub fn take_function(&mut self) -> Option<TaskFn> {
        self.function.take()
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

    pub fn reschedule_for_next_period(&mut self) -> Option<NanoTime> {
        if !self.can_reschedule() {
            return None;
        }
        if let Some(interval) = self.period_interval {
            self.execution_count += 1;
            self.scheduled_at = self.scheduled_at + interval;
            Some(self.scheduled_at)
        } else {
            None
        }
    }

    pub fn is_overdue(&self, now: NanoTime) -> bool {
        self.scheduled_at < now
    }

    pub fn wait_time(&self, now: NanoTime) -> Option<NanoTime> {
        if now > self.submission_time {
            Some(now - self.submission_time)
        } else {
            None
        }
    }
}

pub struct PriorityQueue {
    queues: [VecDeque<RunnableTask>; 5],
    config: PriorityConfig,
    total_tasks: usize,
    last_aging_check: NanoTime,
}

impl PriorityQueue {
    pub fn new() -> Self {
        Self::with_config(PriorityConfig::default())
    }

    pub fn with_config(config: PriorityConfig) -> Self {
        PriorityQueue {
            queues: [
                VecDeque::new(),
                VecDeque::new(),
                VecDeque::new(),
                VecDeque::new(),
                VecDeque::new(),
            ],
            config,
            total_tasks: 0,
            last_aging_check: NanoTime::now(),
        }
    }

    pub fn push(&mut self, task: RunnableTask) {
        let index = task.priority.to_u8() as usize;
        if index < self.queues.len() {
            self.queues[index].push_back(task);
            self.total_tasks += 1;
        }
    }

    pub fn pop(&mut self) -> Option<RunnableTask> {
        self.check_aging();
        
        for queue in &mut self.queues {
            if let Some(task) = queue.pop_front() {
                self.total_tasks -= 1;
                return Some(task);
            }
        }
        None
    }

    pub fn peek(&self) -> Option<&RunnableTask> {
        for queue in &self.queues {
            if let Some(task) = queue.front() {
                return Some(task);
            }
        }
        None
    }

    pub fn is_empty(&self) -> bool {
        self.total_tasks == 0
    }

    pub fn len(&self) -> usize {
        self.total_tasks
    }

    pub fn len_by_priority(&self, priority: Priority) -> usize {
        let index = priority.to_u8() as usize;
        if index < self.queues.len() {
            self.queues[index].len()
        } else {
            0
        }
    }

    pub fn has_higher_priority_than(&self, priority: Priority) -> bool {
        let threshold = priority.to_u8();
        for i in 0..(threshold as usize) {
            if !self.queues[i].is_empty() {
                return true;
            }
        }
        false
    }

    pub fn check_aging(&mut self) {
        if !self.config.aging_enabled {
            return;
        }

        let now = NanoTime::now();
        let elapsed = now.saturating_sub(self.last_aging_check);
        
        if elapsed < NanoTime::from_nanos(self.config.aging_interval_ns) {
            return;
        }

        self.last_aging_check = now;
        self.perform_aging();
    }

    fn perform_aging(&mut self) {
        for priority_idx in 1..self.queues.len() {
            let current_queue = &mut self.queues[priority_idx];
            let tasks_to_age: Vec<_> = current_queue.drain(..).collect();
            
            for mut task in tasks_to_age {
                if let Some(new_priority) = self.calculate_aged_priority(&task) {
                    task.priority = new_priority;
                    let new_index = new_priority.to_u8() as usize;
                    if new_index < priority_idx {
                        self.queues[new_index].push_back(task);
                    } else {
                        self.queues[priority_idx].push_back(task);
                    }
                } else {
                    self.queues[priority_idx].push_back(task);
                }
            }
        }
    }

    fn calculate_aged_priority(&self, task: &RunnableTask) -> Option<Priority> {
        let now = NanoTime::now();
        let wait = task.wait_time(now)?;
        
        let wait_ms = wait.as_millis();
        let aging_steps = (wait_ms / 100) as u8;
        
        if aging_steps == 0 {
            return None;
        }

        let current_priority_num = task.priority.to_u8();
        let new_priority_num = current_priority_num.saturating_sub(aging_steps);
        
        if new_priority_num < current_priority_num {
            Some(Priority::from_u8(new_priority_num))
        } else {
            None
        }
    }

    pub fn clear(&mut self) {
        for queue in &mut self.queues {
            queue.clear();
        }
        self.total_tasks = 0;
    }

    pub fn config(&self) -> &PriorityConfig {
        &self.config
    }

    pub fn iter(&self) -> PriorityQueueIter<'_> {
        PriorityQueueIter {
            queues: &self.queues,
            current_queue: 0,
            current_index: 0,
        }
    }
}

impl Default for PriorityQueue {
    fn default() -> Self {
        Self::new()
    }
}

pub struct PriorityQueueIter<'a> {
    queues: &'a [VecDeque<RunnableTask>; 5],
    current_queue: usize,
    current_index: usize,
}

impl<'a> Iterator for PriorityQueueIter<'a> {
    type Item = &'a RunnableTask;

    fn next(&mut self) -> Option<Self::Item> {
        while self.current_queue < self.queues.len() {
            let queue = &self.queues[self.current_queue];
            if self.current_index < queue.len() {
                let item = &queue[self.current_index];
                self.current_index += 1;
                return Some(item);
            } else {
                self.current_queue += 1;
                self.current_index = 0;
            }
        }
        None
    }
}

pub struct SyncPriorityQueue {
    inner: Mutex<PriorityQueue>,
    not_empty: Condvar,
}

impl SyncPriorityQueue {
    pub fn new() -> Self {
        SyncPriorityQueue {
            inner: Mutex::new(PriorityQueue::new()),
            not_empty: Condvar::new(),
        }
    }

    pub fn with_config(config: PriorityConfig) -> Self {
        SyncPriorityQueue {
            inner: Mutex::new(PriorityQueue::with_config(config)),
            not_empty: Condvar::new(),
        }
    }

    pub fn push(&self, task: RunnableTask) {
        let mut queue = self.inner.lock().unwrap();
        queue.push(task);
        self.not_empty.notify_one();
    }

    pub fn try_pop(&self) -> Option<RunnableTask> {
        let mut queue = self.inner.lock().unwrap();
        queue.pop()
    }

    pub fn pop(&self) -> RunnableTask {
        let mut queue = self.inner.lock().unwrap();
        while queue.is_empty() {
            queue = self.not_empty.wait(queue).unwrap();
        }
        queue.pop().expect("Queue should not be empty after wait")
    }

    pub fn pop_timeout(&self, timeout: NanoTime) -> Option<RunnableTask> {
        let mut queue = self.inner.lock().unwrap();
        let result = self.not_empty
            .wait_timeout(queue, timeout.to_duration())
            .unwrap();
        
        queue = result.0;
        queue.pop()
    }

    pub fn is_empty(&self) -> bool {
        let queue = self.inner.lock().unwrap();
        queue.is_empty()
    }

    pub fn len(&self) -> usize {
        let queue = self.inner.lock().unwrap();
        queue.len()
    }

    pub fn has_higher_priority_than(&self, priority: Priority) -> bool {
        let queue = self.inner.lock().unwrap();
        queue.has_higher_priority_than(priority)
    }

    pub fn notify_all(&self) {
        self.not_empty.notify_all();
    }
}

impl Default for SyncPriorityQueue {
    fn default() -> Self {
        Self::new()
    }
}
