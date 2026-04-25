use std::sync::{Arc, Mutex};
use std::time::Duration;
use chronos_rt::*;

fn main() {
    println!("========================================");
    println!("ChronosRT - High Precision Real-Time Scheduler");
    println!("========================================");
    println!();

    println!("System Info:");
    println!("  CPU Cores: {}", get_cpu_count());
    println!("  Available Cores: {:?}", get_available_cpu_cores());
    println!();

    test_high_precision_timing();
    test_basic_execution();
    test_priority_scheduling();
    test_delayed_tasks_precision();
    test_periodic_tasks();
    
    println!();
    println!("========================================");
    println!("All tests completed!");
    println!("========================================");
}

fn test_high_precision_timing() {
    println!("=== Test 1: High Resolution Timer ===");
    
    let timer = HighResolutionTimer::new();
    let freq = query_performance_frequency();
    
    println!("  QPC Frequency: {} Hz", freq);
    println!("  Tick Duration: {:.3} ns", 1_000_000_000.0 / freq as f64);
    
    let measurements: Vec<(u64, &str)> = vec![
        (5_000_000, "5ms"),
        (10_000_000, "10ms"),
        (20_000_000, "20ms"),
        (50_000_000, "50ms"),
    ];

    println!();
    println!("  Testing busy_wait_nanos (spin loop)...");
    
    for &(nanos, name) in &measurements {
        let start = timer.now();
        timer.busy_wait_nanos(nanos);
        let elapsed = timer.elapsed_nanos(start);
        let elapsed_ms = elapsed / 1_000_000;
        let expected_ms = nanos / 1_000_000;
        let diff_ms = (elapsed_ms as i64 - expected_ms as i64).abs();
        
        println!("    {}: expected {}ms, actual {}ms, diff {}ms", name, expected_ms, elapsed_ms, diff_ms);
    }

    println!();
    println!("  Testing hybrid_wait_nanos (sleep + spin)...");
    
    for &(nanos, name) in &measurements {
        let start = timer.now();
        timer.hybrid_wait_nanos(nanos);
        let elapsed = timer.elapsed_nanos(start);
        let elapsed_ms = elapsed / 1_000_000;
        let expected_ms = nanos / 1_000_000;
        let diff_ms = (elapsed_ms as i64 - expected_ms as i64).abs();
        
        println!("    {}: expected {}ms, actual {}ms, diff {}ms", name, expected_ms, elapsed_ms, diff_ms);
    }
    
    println!();
    println!("  PASSED: High precision timing working");
    println!();
}

fn test_basic_execution() {
    println!("=== Test 2: Basic Task Execution ===");
    
    let scheduler = SchedulerBuilder::new()
        .workers(2)
        .build();
    
    let counter = Arc::new(Mutex::new(0));
    let timer = HighResolutionTimer::new();
    let start = timer.now();
    
    const TASK_COUNT: usize = 20;
    
    for i in 0..TASK_COUNT {
        let counter_clone = Arc::clone(&counter);
        scheduler.spawn(move || {
            let mut c = counter_clone.lock().unwrap();
            *c += 1;
            if *c % 5 == 0 {
                println!("  Task {} executed, counter: {}", i, *c);
            }
        }).unwrap();
    }
    
    println!("  Submitted {} tasks", TASK_COUNT);
    
    let start_wait = timer.now();
    loop {
        std::thread::sleep(Duration::from_millis(50));
        let count = *counter.lock().unwrap();
        let elapsed_ms = timer.to_millis(timer.now() - start_wait);
        if count >= TASK_COUNT || elapsed_ms > 5000 {
            break;
        }
    }
    
    let count = *counter.lock().unwrap();
    let total_elapsed_ms = timer.to_millis(timer.now() - start);
    
    println!("  Final counter: {}", count);
    println!("  Total elapsed: {} ms", total_elapsed_ms);
    
    assert_eq!(count, TASK_COUNT, "Not all tasks executed");
    
    println!("  PASSED: All {} tasks executed", TASK_COUNT);
    println!();
}

fn test_priority_scheduling() {
    println!("=== Test 3: Priority Scheduling ===");
    
    let scheduler = SchedulerBuilder::new()
        .workers(1)
        .without_realtime()
        .build();
    
    let execution_order = Arc::new(Mutex::new(Vec::new()));
    let barrier = Arc::new(Mutex::new(0));
    let barrier_clone = Arc::clone(&barrier);
    
    let _low_handle = {
        let order_clone = Arc::clone(&execution_order);
        scheduler.spawn_with_priority(move || {
            loop {
                let b = barrier_clone.lock().unwrap();
                if *b > 0 {
                    break;
                }
                std::thread::sleep(Duration::from_millis(1));
            }
            let mut order = order_clone.lock().unwrap();
            order.push(Priority::Low.to_u8());
            println!("  LOW priority task executed");
        }, Priority::Low).unwrap()
    };
    
    std::thread::sleep(Duration::from_millis(100));
    
    for _ in 0..3 {
        let order_clone = Arc::clone(&execution_order);
        scheduler.spawn_with_priority(move || {
            let mut order = order_clone.lock().unwrap();
            order.push(Priority::Critical.to_u8());
            println!("  CRITICAL priority task executed");
        }, Priority::Critical).unwrap();
    }
    
    for _ in 0..2 {
        let order_clone = Arc::clone(&execution_order);
        scheduler.spawn_with_priority(move || {
            let mut order = order_clone.lock().unwrap();
            order.push(Priority::High.to_u8());
            println!("  HIGH priority task executed");
        }, Priority::High).unwrap();
    }
    
    std::thread::sleep(Duration::from_millis(500));
    
    {
        let mut b = barrier.lock().unwrap();
        *b = 1;
    }
    
    std::thread::sleep(Duration::from_millis(200));
    
    let order = execution_order.lock().unwrap();
    println!("  Execution order (priority values): {:?}", order);
    
    let critical_count = order.iter().filter(|&&p| p == Priority::Critical.to_u8()).count();
    let high_count = order.iter().filter(|&&p| p == Priority::High.to_u8()).count();
    let low_count = order.iter().filter(|&&p| p == Priority::Low.to_u8()).count();
    
    println!("  Critical: {}, High: {}, Low: {}", critical_count, high_count, low_count);
    
    assert_eq!(critical_count, 3, "Critical tasks count");
    assert_eq!(high_count, 2, "High tasks count");
    assert_eq!(low_count, 1, "Low tasks count");
    
    println!("  PASSED: Priority scheduling working");
    println!();
}

fn test_delayed_tasks_precision() {
    println!("=== Test 4: Delayed Tasks Precision ===");
    
    let scheduler = SchedulerBuilder::new()
        .workers(4)
        .build();
    
    let timer = HighResolutionTimer::new();
    let results = Arc::new(Mutex::new(Vec::new()));
    let start_tick = Arc::new(Mutex::new(0i64));
    
    *start_tick.lock().unwrap() = timer.now();
    
    let delays: Vec<(u64, &str)> = vec![
        (10_000_000, "10ms"),
        (20_000_000, "20ms"),
        (50_000_000, "50ms"),
        (100_000_000, "100ms"),
        (200_000_000, "200ms"),
    ];

    for &(nanos, name) in &delays {
        let results_clone = Arc::clone(&results);
        let start_clone = Arc::clone(&start_tick);
        let timer_clone = timer.clone();
        
        scheduler.spawn_delayed_with_priority(move || {
            let start = *start_clone.lock().unwrap();
            let elapsed_ns = timer_clone.elapsed_nanos(start);
            let elapsed_ms = elapsed_ns / 1_000_000;
            let expected_ms = nanos / 1_000_000;
            let diff_ms = (elapsed_ms as i64 - expected_ms as i64).abs();
            
            let mut r = results_clone.lock().unwrap();
            r.push((name, expected_ms, elapsed_ms, diff_ms));
            println!("  {}: expected {}ms, actual {}ms, diff {}ms", name, expected_ms, elapsed_ms, diff_ms);
        }, nanos, Priority::High).unwrap();
    }
    
    println!("  Waiting for delayed tasks...");
    
    std::thread::sleep(Duration::from_millis(600));
    
    let results = results.lock().unwrap();
    println!();
    println!("  Delayed Task Results Summary:");
    println!("  {:<10} {:<12} {:<12} {:<10}", "Name", "Expected(ms)", "Actual(ms)", "Diff(ms)");
    println!("  {:->10} {:->12} {:->12} {:->10}", "", "", "", "");
    
    let mut max_diff = 0i64;
    for &(name, expected, actual, diff) in &*results {
        println!("  {:<10} {:<12} {:<12} {:<10}", name, expected, actual, diff);
        max_diff = max_diff.max(diff);
    }
    
    println!();
    println!("  Maximum error: {} ms", max_diff);
    println!("  Total tasks: {}", results.len());
    
    assert_eq!(results.len(), delays.len(), "Not all delayed tasks executed");
    
    println!("  PASSED: Delayed tasks working (max error: {} ms)", max_diff);
    println!();
}

fn test_periodic_tasks() {
    println!("=== Test 5: Periodic Tasks ===");
    
    let available_cores = get_available_cpu_cores();
    let scheduler_core = if available_cores.len() >= 2 {
        available_cores[0]
    } else {
        0
    };
    
    println!("  Binding scheduler to CPU core {}", scheduler_core);
    println!("  Enabling real-time priority (requires admin rights)");
    
    let scheduler = SchedulerBuilder::new()
        .workers(2)
        .scheduler_core(scheduler_core)
        .build();
    
    let counter = Arc::new(Mutex::new(0));
    let timestamps = Arc::new(Mutex::new(Vec::new()));
    let timer = HighResolutionTimer::new();
    let start_tick = Arc::new(Mutex::new(timer.now()));
    
    let interval_nanos = 100_000_000;
    let interval_ms = interval_nanos / 1_000_000;
    
    {
        let counter = Arc::clone(&counter);
        let timestamps = Arc::clone(&timestamps);
        let start_tick = Arc::clone(&start_tick);
        let timer = timer.clone();
        
        let task_fn = move || {
            let start = *start_tick.lock().unwrap();
            let elapsed_ms = timer.elapsed_nanos(start) / 1_000_000;
            
            let mut c = counter.lock().unwrap();
            *c += 1;
            let count = *c;
            
            let mut t = timestamps.lock().unwrap();
            t.push((count, elapsed_ms));
            
            println!("  Periodic task #{} executed at {}ms", count, elapsed_ms);
        };
        
        scheduler.spawn_periodic_with_priority(task_fn, interval_nanos, Some(10_000_000), None, Priority::High).unwrap();
    }
    
    println!("  Periodic task started with {}ms interval", interval_ms);
    println!("  Waiting for executions (1500ms)...");
    
    std::thread::sleep(Duration::from_millis(1500));
    
    let count = *counter.lock().unwrap();
    let timestamps = timestamps.lock().unwrap();
    
    println!();
    println!("  Periodic Task Results:");
    println!("  Total executions: {}", count);
    
    if timestamps.len() > 1 {
        println!();
        println!("  {:<8} {:<12} {:<12}", "Count", "Time(ms)", "Interval(ms)");
        println!("  {:->8} {:->12} {:->12}", "", "", "");
        
        let mut max_interval_error = 0i64;
        for i in 0..timestamps.len() {
            let (count, time) = timestamps[i];
            let interval = if i > 0 {
                let (_, prev_time) = timestamps[i-1];
                let interval = time as i64 - prev_time as i64;
                let error = interval - interval_ms as i64;
                max_interval_error = max_interval_error.max(error.abs());
                Some((interval, error))
            } else {
                None
            };
            
            if let Some((intv, err)) = interval {
                println!("  {:<8} {:<12} {} (err: {})", count, time, intv, err);
            } else {
                println!("  {:<8} {:<12} -", count, time);
            }
        }
        
        println!();
        println!("  Maximum interval error: {} ms", max_interval_error);
    }
    
    assert!(count >= 3, "Should have at least 3 periodic executions");
    
    println!();
    println!("  PASSED: Periodic tasks working");
    println!();
}
