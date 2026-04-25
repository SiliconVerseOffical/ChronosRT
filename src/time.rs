use std::fmt;
use std::ops::{Add, AddAssign, Sub, SubAssign};
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use crate::ChronosResult;

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub struct NanoTime(u64);

impl NanoTime {
    pub const ZERO: NanoTime = NanoTime(0);

    #[inline]
    pub fn now() -> Self {
        let now = Instant::now();
        let duration = now.duration_since(Instant::now() - Duration::from_secs(0));
        let start = Instant::now();
        Self::from_instant(start)
    }

    #[inline]
    pub fn from_nanos(nanos: u64) -> Self {
        NanoTime(nanos)
    }

    #[inline]
    pub fn from_micros(micros: u64) -> Self {
        NanoTime(micros * 1000)
    }

    #[inline]
    pub fn from_millis(millis: u64) -> Self {
        NanoTime(millis * 1_000_000)
    }

    #[inline]
    pub fn from_seconds(secs: u64) -> Self {
        NanoTime(secs * 1_000_000_000)
    }

    #[inline]
    pub fn from_duration(duration: Duration) -> Self {
        NanoTime(duration.as_nanos() as u64)
    }

    #[inline]
    pub fn from_instant(instant: Instant) -> Self {
        let elapsed = instant.elapsed();
        Self::ZERO - Self::from_duration(elapsed)
    }

    #[inline]
    pub fn as_nanos(self) -> u64 {
        self.0
    }

    #[inline]
    pub fn as_micros(self) -> u64 {
        self.0 / 1000
    }

    #[inline]
    pub fn as_millis(self) -> u64 {
        self.0 / 1_000_000
    }

    #[inline]
    pub fn as_seconds(self) -> u64 {
        self.0 / 1_000_000_000
    }

    #[inline]
    pub fn to_duration(self) -> Duration {
        Duration::from_nanos(self.0)
    }

    #[inline]
    pub fn elapsed_since(self, earlier: NanoTime) -> Option<NanoTime> {
        if self >= earlier {
            Some(NanoTime(self.0 - earlier.0))
        } else {
            None
        }
    }

    #[inline]
    pub fn is_zero(self) -> bool {
        self.0 == 0
    }

    #[inline]
    pub fn checked_add(self, other: NanoTime) -> Option<NanoTime> {
        self.0.checked_add(other.0).map(NanoTime)
    }

    #[inline]
    pub fn checked_sub(self, other: NanoTime) -> Option<NanoTime> {
        self.0.checked_sub(other.0).map(NanoTime)
    }

    #[inline]
    pub fn saturating_add(self, other: NanoTime) -> NanoTime {
        NanoTime(self.0.saturating_add(other.0))
    }

    #[inline]
    pub fn saturating_sub(self, other: NanoTime) -> NanoTime {
        NanoTime(self.0.saturating_sub(other.0))
    }
}

impl Add for NanoTime {
    type Output = NanoTime;

    #[inline]
    fn add(self, other: NanoTime) -> NanoTime {
        NanoTime(self.0 + other.0)
    }
}

impl AddAssign for NanoTime {
    #[inline]
    fn add_assign(&mut self, other: NanoTime) {
        self.0 += other.0;
    }
}

impl Sub for NanoTime {
    type Output = NanoTime;

    #[inline]
    fn sub(self, other: NanoTime) -> NanoTime {
        NanoTime(self.0.saturating_sub(other.0))
    }
}

impl SubAssign for NanoTime {
    #[inline]
    fn sub_assign(&mut self, other: NanoTime) {
        self.0 = self.0.saturating_sub(other.0);
    }
}

impl fmt::Display for NanoTime {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        if self.0 >= 1_000_000_000 {
            let secs = self.0 / 1_000_000_000;
            let nanos = self.0 % 1_000_000_000;
            write!(f, "{}.{:09}s", secs, nanos)
        } else if self.0 >= 1_000_000 {
            write!(f, "{}.{:06}ms", self.0 / 1_000_000, self.0 % 1_000_000)
        } else if self.0 >= 1000 {
            write!(f, "{}.{:03}μs", self.0 / 1000, self.0 % 1000)
        } else {
            write!(f, "{}ns", self.0)
        }
    }
}

pub struct AtomicNanoTime(AtomicU64);

impl AtomicNanoTime {
    pub fn new(time: NanoTime) -> Self {
        AtomicNanoTime(AtomicU64::new(time.0))
    }

    pub fn load(&self, ordering: Ordering) -> NanoTime {
        NanoTime(self.0.load(ordering))
    }

    pub fn store(&self, time: NanoTime, ordering: Ordering) {
        self.0.store(time.0, ordering);
    }

    pub fn swap(&self, time: NanoTime, ordering: Ordering) -> NanoTime {
        NanoTime(self.0.swap(time.0, ordering))
    }

    pub fn compare_exchange(
        &self,
        current: NanoTime,
        new: NanoTime,
        success: Ordering,
        failure: Ordering,
    ) -> Result<NanoTime, NanoTime> {
        self.0
            .compare_exchange(current.0, new.0, success, failure)
            .map(NanoTime)
            .map_err(NanoTime)
    }

    pub fn fetch_add(&self, delta: NanoTime, ordering: Ordering) -> NanoTime {
        NanoTime(self.0.fetch_add(delta.0, ordering))
    }

    pub fn fetch_sub(&self, delta: NanoTime, ordering: Ordering) -> NanoTime {
        NanoTime(self.0.fetch_sub(delta.0, ordering))
    }
}

#[inline]
pub fn precise_sleep(duration: NanoTime) {
    let target = Instant::now() + duration.to_duration();
    loop {
        let now = Instant::now();
        if now >= target {
            break;
        }
        let remaining = target.duration_since(now);
        if remaining > Duration::from_micros(50) {
            std::thread::sleep(Duration::from_micros(remaining.as_micros() as u64 / 2));
        } else {
            std::hint::spin_loop();
        }
    }
}

#[inline]
pub fn precise_sleep_until(target_time: NanoTime) {
    let now_ns = NanoTime::now();
    if let Some(delta) = target_time.elapsed_since(now_ns) {
        if !delta.is_zero() {
            precise_sleep(delta);
        }
    }
}

pub struct Stopwatch {
    start: Instant,
}

impl Stopwatch {
    pub fn start() -> Self {
        Stopwatch {
            start: Instant::now(),
        }
    }

    pub fn elapsed(&self) -> NanoTime {
        NanoTime::from_duration(self.start.elapsed())
    }

    pub fn restart(&mut self) -> NanoTime {
        let elapsed = self.elapsed();
        self.start = Instant::now();
        elapsed
    }
}

#[derive(Debug, Clone)]
pub struct Timestamp {
    pub system_time: u64,
    pub monotonic_time: NanoTime,
}

impl Timestamp {
    pub fn now() -> Self {
        let system_ns = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_nanos() as u64)
            .unwrap_or(0);

        Timestamp {
            system_time: system_ns,
            monotonic_time: NanoTime::now(),
        }
    }
}
