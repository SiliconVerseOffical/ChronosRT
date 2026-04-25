use std::collections::{VecDeque, BTreeMap};
use std::sync::{Arc, Mutex, Condvar};
use std::fmt;

use crate::{Priority, TaskId, TaskHandle, NanoTime, ChronosResult, ChronosError, RunnableTask};

pub trait ScheduledTask: Send {
    fn id(&self) -> TaskId;
    fn scheduled_at(&self) -> NanoTime;
    fn absolute_tick(&self) -> u64;
    fn priority(&self) -> Priority;
    fn into_runnable(self: Box<Self>) -> RunnableTask;
}

const WHEEL_TICK_NS: u64 = 1_000_000;
const WHEEL_SIZE: usize = 512;

struct WheelSlot {
    tasks: VecDeque<Box<dyn ScheduledTask>>,
}

impl WheelSlot {
    fn new() -> Self {
        WheelSlot {
            tasks: VecDeque::new(),
        }
    }

    fn push(&mut self, task: Box<dyn ScheduledTask>) {
        self.tasks.push_back(task);
    }

    fn drain_all(&mut self) -> VecDeque<Box<dyn ScheduledTask>> {
        std::mem::take(&mut self.tasks)
    }

    fn is_empty(&self) -> bool {
        self.tasks.is_empty()
    }

    fn len(&self) -> usize {
        self.tasks.len()
    }
}

pub struct SimpleTimeWheel {
    slots: Vec<WheelSlot>,
    overflow: BTreeMap<u64, Vec<Box<dyn ScheduledTask>>>,
    current_index: usize,
    base_tick: u64,
    tick_count: u64,
    total_tasks: usize,
}

impl SimpleTimeWheel {
    pub fn new() -> Self {
        let mut slots = Vec::with_capacity(WHEEL_SIZE);
        for _ in 0..WHEEL_SIZE {
            slots.push(WheelSlot::new());
        }
        
        SimpleTimeWheel {
            slots,
            overflow: BTreeMap::new(),
            current_index: 0,
            base_tick: 0,
            tick_count: 0,
            total_tasks: 0,
        }
    }

    pub fn add_task(&mut self, task: Box<dyn ScheduledTask>, delay: NanoTime) -> ChronosResult<()> {
        let delay_ticks = delay.as_nanos() / WHEEL_TICK_NS;
        let absolute_tick = self.tick_count.saturating_add(delay_ticks.max(1));
        self.add_task_at_tick(task, absolute_tick)
    }

    pub fn add_task_at_time(&mut self, task: Box<dyn ScheduledTask>, target_time: NanoTime) -> ChronosResult<()> {
        let now = NanoTime::now();
        let delay = if target_time > now {
            target_time - now
        } else {
            NanoTime::from_nanos(WHEEL_TICK_NS)
        };
        self.add_task(task, delay)
    }

    fn add_task_at_tick(&mut self, task: Box<dyn ScheduledTask>, absolute_tick: u64) -> ChronosResult<()> {
        let relative_tick = absolute_tick.saturating_sub(self.tick_count);
        
        if relative_tick < WHEEL_SIZE as u64 {
            let slot_index = (self.current_index + relative_tick as usize) % WHEEL_SIZE;
            self.slots[slot_index].push(task);
        } else {
            self.overflow.entry(absolute_tick)
                .or_insert_with(Vec::new)
                .push(task);
        }
        
        self.total_tasks += 1;
        Ok(())
    }

    pub fn advance(&mut self) -> VecDeque<Box<dyn ScheduledTask>> {
        let mut expired = VecDeque::new();
        
        while let Some(entry) = self.overflow.first_entry() {
            if *entry.key() <= self.tick_count {
                let (tick, tasks) = entry.remove_entry();
                for task in tasks {
                    let rel = tick.saturating_sub(self.tick_count);
                    if rel < WHEEL_SIZE as u64 {
                        let slot_idx = (self.current_index + rel as usize) % WHEEL_SIZE;
                        self.slots[slot_idx].push(task);
                    } else {
                        self.add_task_at_tick(task, tick).ok();
                    }
                }
            } else {
                break;
            }
        }
        
        let current_slot = &mut self.slots[self.current_index];
        expired.extend(current_slot.drain_all());
        
        self.current_index = (self.current_index + 1) % WHEEL_SIZE;
        self.tick_count += 1;
        
        self.total_tasks -= expired.len();
        expired
    }

    pub fn tick_duration(&self) -> NanoTime {
        NanoTime::from_nanos(WHEEL_TICK_NS)
    }

    pub fn is_empty(&self) -> bool {
        self.total_tasks == 0
    }

    pub fn len(&self) -> usize {
        self.total_tasks
    }

    pub fn current_tick(&self) -> u64 {
        self.tick_count
    }
}

impl Default for SimpleTimeWheel {
    fn default() -> Self {
        Self::new()
    }
}

impl fmt::Debug for SimpleTimeWheel {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SimpleTimeWheel")
            .field("tick_count", &self.tick_count)
            .field("total_tasks", &self.total_tasks)
            .field("wheel_size", &WHEEL_SIZE)
            .field("tick_duration_ns", &WHEEL_TICK_NS)
            .finish()
    }
}

pub struct SyncTimeWheel {
    inner: Mutex<SimpleTimeWheel>,
    tick_cond: Condvar,
    stop_flag: Mutex<bool>,
}

impl SyncTimeWheel {
    pub fn new() -> Self {
        SyncTimeWheel {
            inner: Mutex::new(SimpleTimeWheel::new()),
            tick_cond: Condvar::new(),
            stop_flag: Mutex::new(false),
        }
    }

    pub fn add_task(&self, task: Box<dyn ScheduledTask>, delay: NanoTime) -> ChronosResult<()> {
        let mut wheel = self.inner.lock().unwrap();
        let result = wheel.add_task(task, delay);
        self.tick_cond.notify_all();
        result
    }

    pub fn add_task_at_time(&self, task: Box<dyn ScheduledTask>, target_time: NanoTime) -> ChronosResult<()> {
        let mut wheel = self.inner.lock().unwrap();
        let result = wheel.add_task_at_time(task, target_time);
        self.tick_cond.notify_all();
        result
    }

    pub fn advance(&self) -> VecDeque<Box<dyn ScheduledTask>> {
        let mut wheel = self.inner.lock().unwrap();
        wheel.advance()
    }

    pub fn is_empty(&self) -> bool {
        let wheel = self.inner.lock().unwrap();
        wheel.is_empty()
    }

    pub fn len(&self) -> usize {
        let wheel = self.inner.lock().unwrap();
        wheel.len()
    }

    pub fn stop(&self) {
        let mut stop = self.stop_flag.lock().unwrap();
        *stop = true;
        self.tick_cond.notify_all();
    }

    pub fn is_stopped(&self) -> bool {
        *self.stop_flag.lock().unwrap()
    }

    pub fn tick_duration(&self) -> NanoTime {
        NanoTime::from_nanos(WHEEL_TICK_NS)
    }
}

impl Default for SyncTimeWheel {
    fn default() -> Self {
        Self::new()
    }
}

pub struct ScheduledTaskWrapper {
    inner: RunnableTask,
    abs_tick: u64,
}

impl ScheduledTaskWrapper {
    pub fn new(task: RunnableTask) -> Self {
        ScheduledTaskWrapper {
            inner: task,
            abs_tick: 0,
        }
    }

    pub fn with_tick(mut self, tick: u64) -> Self {
        self.abs_tick = tick;
        self
    }

    pub fn into_inner(self) -> RunnableTask {
        self.inner
    }
}

impl ScheduledTask for ScheduledTaskWrapper {
    fn id(&self) -> TaskId {
        self.inner.id
    }

    fn scheduled_at(&self) -> NanoTime {
        self.inner.scheduled_at
    }

    fn absolute_tick(&self) -> u64 {
        self.abs_tick
    }

    fn priority(&self) -> Priority {
        self.inner.priority
    }

    fn into_runnable(self: Box<Self>) -> RunnableTask {
        self.inner
    }
}
