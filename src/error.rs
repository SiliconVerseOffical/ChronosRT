use std::fmt;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ChronosError {
    TaskNotFound,
    TaskAlreadyExists,
    TaskCancelled,
    TaskTimeout,
    InvalidTime,
    InvalidPriority,
    SchedulerStopped,
    WorkerPoolFull,
    QueueFull,
    WheelOverflow,
    ExecutionError(String),
    TimeError(String),
    InvalidState(String),
}

impl fmt::Display for ChronosError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            ChronosError::TaskNotFound => write!(f, "Task not found"),
            ChronosError::TaskAlreadyExists => write!(f, "Task already exists"),
            ChronosError::TaskCancelled => write!(f, "Task cancelled"),
            ChronosError::TaskTimeout => write!(f, "Task timeout"),
            ChronosError::InvalidTime => write!(f, "Invalid time specification"),
            ChronosError::InvalidPriority => write!(f, "Invalid priority level"),
            ChronosError::SchedulerStopped => write!(f, "Scheduler is stopped"),
            ChronosError::WorkerPoolFull => write!(f, "Worker pool is full"),
            ChronosError::QueueFull => write!(f, "Queue is full"),
            ChronosError::WheelOverflow => write!(f, "Time wheel overflow"),
            ChronosError::ExecutionError(msg) => write!(f, "Execution error: {}", msg),
            ChronosError::TimeError(msg) => write!(f, "Time error: {}", msg),
            ChronosError::InvalidState(msg) => write!(f, "Invalid state: {}", msg),
        }
    }
}

impl std::error::Error for ChronosError {}

pub type ChronosResult<T> = Result<T, ChronosError>;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TaskState {
    Pending,
    Queued,
    Running,
    Completed,
    Cancelled,
    Failed,
    TimedOut,
}

impl Default for TaskState {
    fn default() -> Self {
        TaskState::Pending
    }
}
