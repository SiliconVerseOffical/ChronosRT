#![allow(dead_code)]
#![allow(unused_imports)]
#![allow(unused_variables)]
#![allow(unused_mut)]

pub mod error;
pub mod priority;
pub mod time;
pub mod task;
pub mod queue;
pub mod wheel;
pub mod worker;
pub mod scheduler;

pub use error::*;
pub use priority::*;
pub use time::*;
pub use task::*;
pub use queue::*;
pub use wheel::*;
pub use worker::*;
pub use scheduler::*;

pub fn hello() -> &'static str {
    "ChronosRT - Hard Real-Time Scheduler"
}
