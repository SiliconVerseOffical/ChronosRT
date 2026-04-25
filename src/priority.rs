use std::cmp::Ordering;
use std::fmt;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Priority {
    Critical = 0,
    High = 1,
    Normal = 2,
    Low = 3,
    Idle = 4,
}

impl Priority {
    pub fn from_u8(value: u8) -> Self {
        match value {
            0 => Priority::Critical,
            1 => Priority::High,
            2 => Priority::Normal,
            3 => Priority::Low,
            _ => Priority::Idle,
        }
    }

    pub fn to_u8(self) -> u8 {
        self as u8
    }

    pub fn is_higher_than(self, other: Priority) -> bool {
        (self as u8) < (other as u8)
    }

    pub fn is_lower_than(self, other: Priority) -> bool {
        (self as u8) > (other as u8)
    }

    pub fn max() -> Self {
        Priority::Critical
    }

    pub fn min() -> Self {
        Priority::Idle
    }

    pub fn values() -> [Priority; 5] {
        [
            Priority::Critical,
            Priority::High,
            Priority::Normal,
            Priority::Low,
            Priority::Idle,
        ]
    }
}

impl Default for Priority {
    fn default() -> Self {
        Priority::Normal
    }
}

impl Ord for Priority {
    fn cmp(&self, other: &Self) -> Ordering {
        (*self as u8).cmp(&(*other as u8))
    }
}

impl PartialOrd for Priority {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl fmt::Display for Priority {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Priority::Critical => write!(f, "CRITICAL"),
            Priority::High => write!(f, "HIGH"),
            Priority::Normal => write!(f, "NORMAL"),
            Priority::Low => write!(f, "LOW"),
            Priority::Idle => write!(f, "IDLE"),
        }
    }
}

#[derive(Debug, Clone)]
pub struct PriorityConfig {
    pub preempt_threshold: Option<Priority>,
    pub aging_enabled: bool,
    pub aging_interval_ns: u64,
    pub quantum_ms: Option<u64>,
}

impl Default for PriorityConfig {
    fn default() -> Self {
        PriorityConfig {
            preempt_threshold: None,
            aging_enabled: false,
            aging_interval_ns: 1_000_000_000,
            quantum_ms: None,
        }
    }
}

impl PriorityConfig {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn with_preemption(mut self, threshold: Priority) -> Self {
        self.preempt_threshold = Some(threshold);
        self
    }

    pub fn with_aging(mut self, interval_ns: u64) -> Self {
        self.aging_enabled = true;
        self.aging_interval_ns = interval_ns;
        self
    }

    pub fn with_quantum(mut self, quantum_ms: u64) -> Self {
        self.quantum_ms = Some(quantum_ms);
        self
    }
}
