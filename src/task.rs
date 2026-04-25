use std::fmt;
use std::sync::atomic::{AtomicU64, AtomicUsize, AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

use crate::{Priority, NanoTime, TaskState, ChronosResult, ChronosError};

static NEXT_TASK_ID: AtomicU64 = AtomicU64::new(1);

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct TaskId(u64);

impl TaskId {
    pub fn new() -> Self {
        TaskId(NEXT_TASK_ID.fetch_add(1, Ordering::Relaxed))
    }

    pub fn value(self) -> u64 {
        self.0
    }
}

impl Default for TaskId {
    fn default() -> Self {
        Self::new()
    }
}

impl fmt::Display for TaskId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "Task#{}", self.0)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TaskType {
    OneShot,
    Periodic { interval: NanoTime },
    Cron,
}

#[derive(Debug, Clone, Copy)]
pub struct TaskDeadline {
    pub start_at: Option<NanoTime>,
    pub deadline: Option<NanoTime>,
}

impl Default for TaskDeadline {
    fn default() -> Self {
        TaskDeadline {
            start_at: None,
            deadline: None,
        }
    }
}

impl TaskDeadline {
    pub fn immediate() -> Self {
        TaskDeadline {
            start_at: Some(NanoTime::now()),
            deadline: None,
        }
    }

    pub fn delayed(delay: NanoTime) -> Self {
        let now = NanoTime::now();
        TaskDeadline {
            start_at: Some(now + delay),
            deadline: None,
        }
    }

    pub fn with_deadline(start_delay: NanoTime, deadline: NanoTime) -> Self {
        let now = NanoTime::now();
        TaskDeadline {
            start_at: Some(now + start_delay),
            deadline: Some(now + start_delay + deadline),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ScheduleMode {
    Immediate,
    Delayed(NanoTime),
    AtTime(NanoTime),
    Periodic {
        initial_delay: Option<NanoTime>,
        interval: NanoTime,
    },
}

impl Default for ScheduleMode {
    fn default() -> Self {
        ScheduleMode::Immediate
    }
}

pub struct TaskHandle {
    id: TaskId,
    state: Arc<AtomicUsize>,
    cancelled: Arc<AtomicBool>,
    priority: Priority,
}

impl TaskHandle {
    pub fn new(id: TaskId, priority: Priority) -> Self {
        TaskHandle {
            id,
            state: Arc::new(AtomicUsize::new(TaskState::Pending as usize)),
            cancelled: Arc::new(AtomicBool::new(false)),
            priority,
        }
    }

    pub fn id(&self) -> TaskId {
        self.id
    }

    pub fn priority(&self) -> Priority {
        self.priority
    }

    pub fn state(&self) -> TaskState {
        match self.state.load(Ordering::Acquire) {
            0 => TaskState::Pending,
            1 => TaskState::Queued,
            2 => TaskState::Running,
            3 => TaskState::Completed,
            4 => TaskState::Cancelled,
            5 => TaskState::Failed,
            6 => TaskState::TimedOut,
            _ => TaskState::Pending,
        }
    }

    pub fn is_done(&self) -> bool {
        matches!(
            self.state(),
            TaskState::Completed | TaskState::Cancelled | TaskState::Failed | TaskState::TimedOut
        )
    }

    pub fn is_running(&self) -> bool {
        self.state() == TaskState::Running
    }

    pub fn cancel(&self) -> ChronosResult<()> {
        if self.is_done() {
            return Err(ChronosError::TaskCancelled);
        }
        self.cancelled.store(true, Ordering::Release);
        Ok(())
    }

    pub fn is_cancelled(&self) -> bool {
        self.cancelled.load(Ordering::Acquire)
    }

    pub fn set_state(&self, state: TaskState) {
        self.state.store(state as usize, Ordering::Release);
    }

    pub fn compare_exchange_state(&self, current: TaskState, new: TaskState) -> Result<TaskState, TaskState> {
        let current_usize = current as usize;
        let new_usize = new as usize;
        match self.state.compare_exchange(
            current_usize,
            new_usize,
            Ordering::AcqRel,
            Ordering::Acquire,
        ) {
            Ok(prev) => Ok(match prev {
                0 => TaskState::Pending,
                1 => TaskState::Queued,
                2 => TaskState::Running,
                3 => TaskState::Completed,
                4 => TaskState::Cancelled,
                5 => TaskState::Failed,
                6 => TaskState::TimedOut,
                _ => TaskState::Pending,
            }),
            Err(prev) => Err(match prev {
                0 => TaskState::Pending,
                1 => TaskState::Queued,
                2 => TaskState::Running,
                3 => TaskState::Completed,
                4 => TaskState::Cancelled,
                5 => TaskState::Failed,
                6 => TaskState::TimedOut,
                _ => TaskState::Pending,
            }),
        }
    }
}

impl Clone for TaskHandle {
    fn clone(&self) -> Self {
        TaskHandle {
            id: self.id,
            state: Arc::clone(&self.state),
            cancelled: Arc::clone(&self.cancelled),
            priority: self.priority,
        }
    }
}

impl fmt::Debug for TaskHandle {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TaskHandle")
            .field("id", &self.id)
            .field("priority", &self.priority)
            .field("state", &self.state())
            .field("cancelled", &self.is_cancelled())
            .finish()
    }
}

pub struct TaskMetrics {
    pub created_at: NanoTime,
    pub queued_at: Option<NanoTime>,
    pub started_at: Option<NanoTime>,
    pub completed_at: Option<NanoTime>,
    pub wait_time: Option<NanoTime>,
    pub execution_time: Option<NanoTime>,
    pub deadline_missed: bool,
}

impl Default for TaskMetrics {
    fn default() -> Self {
        TaskMetrics {
            created_at: NanoTime::now(),
            queued_at: None,
            started_at: None,
            completed_at: None,
            wait_time: None,
            execution_time: None,
            deadline_missed: false,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ExecutionMode {
    SyncBlocking,
    AsyncNonBlocking,
}

impl Default for ExecutionMode {
    fn default() -> Self {
        ExecutionMode::SyncBlocking
    }
}
