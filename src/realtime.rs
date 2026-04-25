#![allow(non_snake_case)]
#![allow(non_upper_case_globals)]
#![allow(dead_code)]

use std::sync::atomic::{AtomicBool, Ordering, AtomicPtr};
use std::time::Duration;

#[cfg(windows)]
mod winapi {
    use super::*;

    pub type BOOL = i32;
    pub type HANDLE = isize;
    pub type DWORD = u32;
    pub type UINT = u32;
    pub type MMRESULT = UINT;
    pub type ULONG_PTR = usize;

    pub const FALSE: BOOL = 0;
    pub const TRUE: BOOL = 1;
    pub const THREAD_PRIORITY_TIME_CRITICAL: i32 = 15;
    pub const THREAD_PRIORITY_NORMAL: i32 = 0;
    pub const REALTIME_PRIORITY_CLASS: DWORD = 0x00000100;
    pub const NORMAL_PRIORITY_CLASS: DWORD = 0x00000020;
    pub const MMSYSERR_NOERROR: MMRESULT = 0;

    #[link(name = "kernel32")]
    extern "system" {
        pub fn GetCurrentThread() -> HANDLE;
        pub fn GetCurrentProcess() -> HANDLE;
        pub fn SetThreadPriority(hThread: HANDLE, nPriority: i32) -> BOOL;
        pub fn SetPriorityClass(hProcess: HANDLE, dwPriorityClass: DWORD) -> BOOL;
        pub fn SetThreadAffinityMask(hThread: HANDLE, dwThreadAffinityMask: ULONG_PTR) -> ULONG_PTR;
        pub fn GetProcessAffinityMask(
            hProcess: HANDLE,
            lpProcessAffinityMask: *mut ULONG_PTR,
            lpSystemAffinityMask: *mut ULONG_PTR,
        ) -> BOOL;
        pub fn QueryPerformanceCounter(lpPerformanceCount: *mut i64) -> BOOL;
        pub fn QueryPerformanceFrequency(lpFrequency: *mut i64) -> BOOL;
        pub fn GetSystemInfo(lpSystemInfo: *mut SYSTEM_INFO);
    }

    #[link(name = "winmm")]
    extern "system" {
        pub fn timeBeginPeriod(uPeriod: UINT) -> MMRESULT;
        pub fn timeEndPeriod(uPeriod: UINT) -> MMRESULT;
    }

    #[repr(C)]
    pub struct SYSTEM_INFO {
        pub wProcessorArchitecture: u16,
        pub wReserved: u16,
        pub dwPageSize: DWORD,
        pub lpMinimumApplicationAddress: *mut std::ffi::c_void,
        pub lpMaximumApplicationAddress: *mut std::ffi::c_void,
        pub dwActiveProcessorMask: ULONG_PTR,
        pub dwNumberOfProcessors: DWORD,
        pub dwProcessorType: DWORD,
        pub dwAllocationGranularity: DWORD,
        pub wProcessorLevel: u16,
        pub wProcessorRevision: u16,
    }
}

#[cfg(windows)]
pub mod windows_rt {
    use super::*;
    use self::winapi::*;

    static THREAD_PRIORITY_RAISED: AtomicBool = AtomicBool::new(false);
    static TIMER_PERIOD_SET: AtomicBool = AtomicBool::new(false);
    static AFFINITY_MASK: AtomicPtr<usize> = AtomicPtr::new(std::ptr::null_mut());

    pub struct RealtimeThreadGuard {
        priority_raised: bool,
        timer_period_set: bool,
        old_affinity: ULONG_PTR,
        cpu_core: Option<u32>,
    }

    impl RealtimeThreadGuard {
        pub fn new() -> Self {
            Self::with_cpu_core(None)
        }

        pub fn with_cpu_core(cpu_core: Option<u32>) -> Self {
            let mut guard = RealtimeThreadGuard {
                priority_raised: false,
                timer_period_set: false,
                old_affinity: 0,
                cpu_core,
            };

            unsafe {
                guard.raise_priority();
                guard.set_timer_period();
                if let Some(core) = cpu_core {
                    guard.set_affinity(core);
                }
            }

            guard
        }

        unsafe fn raise_priority(&mut self) {
            let current_thread = GetCurrentThread();
            
            let priority_result = SetThreadPriority(
                current_thread,
                THREAD_PRIORITY_TIME_CRITICAL,
            );

            if priority_result != FALSE {
                let process_handle = GetCurrentProcess();
                let class_result = SetPriorityClass(
                    process_handle,
                    REALTIME_PRIORITY_CLASS,
                );
                
                if class_result != FALSE {
                    self.priority_raised = true;
                    THREAD_PRIORITY_RAISED.store(true, Ordering::Release);
                }
            }
        }

        unsafe fn set_timer_period(&mut self) {
            let result = timeBeginPeriod(1);
            if result == MMSYSERR_NOERROR {
                self.timer_period_set = true;
                TIMER_PERIOD_SET.store(true, Ordering::Release);
            }
        }

        unsafe fn set_affinity(&mut self, cpu_core: u32) {
            let process_handle = GetCurrentProcess();
            let thread_handle = GetCurrentThread();
            
            let mut process_affinity: ULONG_PTR = 0;
            let mut system_affinity: ULONG_PTR = 0;
            
            let result = GetProcessAffinityMask(
                process_handle,
                &mut process_affinity,
                &mut system_affinity,
            );

            if result != FALSE {
                let core_mask = 1usize << cpu_core;
                if (core_mask & process_affinity) != 0 {
                    let old_affinity = SetThreadAffinityMask(
                        thread_handle,
                        core_mask,
                    );
                    
                    if old_affinity != 0 {
                        self.old_affinity = old_affinity;
                        AFFINITY_MASK.store(core_mask as *mut usize, Ordering::Release);
                    }
                }
            }
        }

        pub fn is_realtime(&self) -> bool {
            self.priority_raised
        }

        pub fn cpu_core(&self) -> Option<u32> {
            self.cpu_core
        }
    }

    impl Drop for RealtimeThreadGuard {
        fn drop(&mut self) {
            unsafe {
                if self.timer_period_set {
                    timeEndPeriod(1);
                    TIMER_PERIOD_SET.store(false, Ordering::Release);
                }

                if self.old_affinity != 0 {
                    let thread_handle = GetCurrentThread();
                    SetThreadAffinityMask(thread_handle, self.old_affinity);
                }

                if self.priority_raised {
                    let current_thread = GetCurrentThread();
                    SetThreadPriority(current_thread, THREAD_PRIORITY_NORMAL);
                    
                    let process_handle = GetCurrentProcess();
                    SetPriorityClass(process_handle, NORMAL_PRIORITY_CLASS);
                    
                    THREAD_PRIORITY_RAISED.store(false, Ordering::Release);
                }
            }
        }
    }

    #[inline(always)]
    pub fn query_performance_counter() -> i64 {
        unsafe {
            let mut counter = 0i64;
            QueryPerformanceCounter(&mut counter);
            counter
        }
    }

    #[inline(always)]
    pub fn query_performance_frequency() -> i64 {
        unsafe {
            let mut freq = 0i64;
            QueryPerformanceFrequency(&mut freq);
            freq
        }
    }

    #[derive(Clone)]
    pub struct HighResolutionTimer {
        frequency: i64,
    }

    impl HighResolutionTimer {
        pub fn new() -> Self {
            HighResolutionTimer {
                frequency: query_performance_frequency(),
            }
        }

        #[inline(always)]
        pub fn now(&self) -> i64 {
            query_performance_counter()
        }

        #[inline(always)]
        pub fn to_nanos(&self, ticks: i64) -> u64 {
            ((ticks as u128 * 1_000_000_000u128) / self.frequency as u128) as u64
        }

        #[inline(always)]
        pub fn to_micros(&self, ticks: i64) -> u64 {
            ((ticks as u128 * 1_000_000u128) / self.frequency as u128) as u64
        }

        #[inline(always)]
        pub fn to_millis(&self, ticks: i64) -> u64 {
            ((ticks as u128 * 1_000u128) / self.frequency as u128) as u64
        }

        #[inline(always)]
        pub fn nanos_to_ticks(&self, nanos: u64) -> i64 {
            ((nanos as u128 * self.frequency as u128) / 1_000_000_000u128) as i64
        }

        #[inline(always)]
        pub fn micros_to_ticks(&self, micros: u64) -> i64 {
            ((micros as u128 * self.frequency as u128) / 1_000_000u128) as i64
        }

        #[inline(always)]
        pub fn millis_to_ticks(&self, millis: u64) -> i64 {
            ((millis as u128 * self.frequency as u128) / 1_000u128) as i64
        }

        pub fn elapsed_nanos(&self, start: i64) -> u64 {
            let now = self.now();
            self.to_nanos(now - start)
        }

        pub fn busy_wait_until(&self, target_tick: i64) {
            while self.now() < target_tick {
                std::hint::spin_loop();
            }
        }

        pub fn busy_wait_nanos(&self, nanos: u64) {
            let start = self.now();
            let target = start + self.nanos_to_ticks(nanos);
            self.busy_wait_until(target);
        }

        pub fn hybrid_wait_nanos(&self, nanos: u64) {
            const SPIN_THRESHOLD_US: u64 = 500;
            
            if nanos < SPIN_THRESHOLD_US * 1000 {
                self.busy_wait_nanos(nanos);
            } else {
                let start = self.now();
                let target = start + self.nanos_to_ticks(nanos);
                
                let sleep_nanos = nanos.saturating_sub(SPIN_THRESHOLD_US * 1000);
                let sleep_millis = (sleep_nanos / 1_000_000).max(1);
                
                std::thread::sleep(Duration::from_millis(sleep_millis));
                
                while self.now() < target {
                    std::hint::spin_loop();
                }
            }
        }
    }

    impl Default for HighResolutionTimer {
        fn default() -> Self {
            Self::new()
        }
    }

    pub fn get_cpu_count() -> u32 {
        unsafe {
            let mut si: SYSTEM_INFO = std::mem::zeroed();
            GetSystemInfo(&mut si);
            si.dwNumberOfProcessors
        }
    }

    pub fn get_available_cpu_cores() -> Vec<u32> {
        let count = get_cpu_count();
        (0..count).collect()
    }
}

#[cfg(not(windows))]
pub mod windows_rt {
    use super::*;

    pub struct RealtimeThreadGuard {
        cpu_core: Option<u32>,
    }

    impl RealtimeThreadGuard {
        pub fn new() -> Self {
            Self::with_cpu_core(None)
        }

        pub fn with_cpu_core(cpu_core: Option<u32>) -> Self {
            RealtimeThreadGuard { cpu_core }
        }

        pub fn is_realtime(&self) -> bool {
            false
        }

        pub fn cpu_core(&self) -> Option<u32> {
            self.cpu_core
        }
    }

    impl Drop for RealtimeThreadGuard {
        fn drop(&mut self) {}
    }

    #[derive(Clone)]
    pub struct HighResolutionTimer {
        frequency: u64,
    }

    impl HighResolutionTimer {
        pub fn new() -> Self {
            HighResolutionTimer {
                frequency: 1_000_000_000,
            }
        }

        #[inline(always)]
        pub fn now(&self) -> i64 {
            let now = std::time::Instant::now();
            let duration = now.duration_since(std::time::Instant::now() - std::time::Duration::from_secs(0));
            duration.as_nanos() as i64
        }

        #[inline(always)]
        pub fn to_nanos(&self, ticks: i64) -> u64 {
            ticks as u64
        }

        #[inline(always)]
        pub fn to_micros(&self, ticks: i64) -> u64 {
            (ticks as u64) / 1000
        }

        #[inline(always)]
        pub fn to_millis(&self, ticks: i64) -> u64 {
            (ticks as u64) / 1_000_000
        }

        #[inline(always)]
        pub fn nanos_to_ticks(&self, nanos: u64) -> i64 {
            nanos as i64
        }

        #[inline(always)]
        pub fn micros_to_ticks(&self, micros: u64) -> i64 {
            (micros * 1000) as i64
        }

        #[inline(always)]
        pub fn millis_to_ticks(&self, millis: u64) -> i64 {
            (millis * 1_000_000) as i64
        }

        pub fn elapsed_nanos(&self, start: i64) -> u64 {
            let now = self.now();
            (now - start) as u64
        }

        pub fn busy_wait_until(&self, target_tick: i64) {
            while self.now() < target_tick {
                std::hint::spin_loop();
            }
        }

        pub fn busy_wait_nanos(&self, nanos: u64) {
            let start = self.now();
            let target = start + self.nanos_to_ticks(nanos);
            self.busy_wait_until(target);
        }

        pub fn hybrid_wait_nanos(&self, nanos: u64) {
            const SPIN_THRESHOLD_US: u64 = 500;
            
            if nanos < SPIN_THRESHOLD_US * 1000 {
                self.busy_wait_nanos(nanos);
            } else {
                let start = self.now();
                let target = start + self.nanos_to_ticks(nanos);
                
                let sleep_nanos = nanos.saturating_sub(SPIN_THRESHOLD_US * 1000);
                let sleep_millis = (sleep_nanos / 1_000_000).max(1);
                
                std::thread::sleep(Duration::from_millis(sleep_millis));
                
                while self.now() < target {
                    std::hint::spin_loop();
                }
            }
        }
    }

    impl Default for HighResolutionTimer {
        fn default() -> Self {
            Self::new()
        }
    }

    pub fn get_cpu_count() -> u32 {
        std::thread::available_parallelism()
            .map(|n| n.get() as u32)
            .unwrap_or(4)
    }

    pub fn get_available_cpu_cores() -> Vec<u32> {
        let count = get_cpu_count();
        (0..count).collect()
    }
}

pub use windows_rt::*;
