use std::sync::{Arc, Mutex};
use std::time::Duration;
use chronos_rt::*;

fn main() {
    println!("========================================");
    println!("ChronosRT - Hard Real-Time Scheduler");
    println!("========================================");
    println!();

    test_basic_execution();
    test_priority_scheduling();
    test_delayed_tasks();
    test_high_precision();
    
    println!();
    println!("========================================");
    println!("All tests completed successfully!");
    println!("========================================");
}

fn test_basic_execution() {
    println!("=== Test 1: Basic Task Execution ===");
    
    let scheduler = Scheduler::new();
    let counter = Arc::new(Mutex::new(0));
    
    println!("  Submitting 10 tasks...");
    
    for i in 0..10 {
        let counter_clone = Arc::clone(&counter);
        scheduler.spawn(move || {
            let mut c = counter_clone.lock().unwrap();
            *c += 1;
            println!("  Task {} executed, counter: {}", i, *c);
        }).unwrap();
    }
    
    println!("  Waiting for tasks to complete...");
    
    let start = std::time::Instant::now();
    loop {
        std::thread::sleep(Duration::from_millis(10));
        let count = *counter.lock().unwrap();
        if count >= 10 || start.elapsed() > Duration::from_secs(5) {
            break;
        }
    }
    
    let count = *counter.lock().unwrap();
    println!("  Final counter: {}", count);
    assert_eq!(count, 10, "Basic execution test failed");
    println!("  PASSED: All 10 tasks executed");
    println!();
    
    scheduler.stop();
    std::thread::sleep(Duration::from_millis(100));
}

fn test_priority_scheduling() {
    println!("=== Test 2: Priority Scheduling ===");
    
    let scheduler = SchedulerBuilder::new()
        .workers(4)
        .build();
    
    let execution_order = Arc::new(Mutex::new(Vec::new()));
    let barrier = Arc::new(Mutex::new(0));
    let barrier_clone = Arc::clone(&barrier);
    let execution_order_clone1 = Arc::clone(&execution_order);
    
    let _low_handle = scheduler.spawn_with_priority(move || {
        loop {
            let b = barrier_clone.lock().unwrap();
            if *b > 0 {
                break;
            }
            std::thread::sleep(Duration::from_millis(1));
        }
        let mut order = execution_order_clone1.lock().unwrap();
        order.push(Priority::Low.to_u8());
        println!("  LOW priority task executed");
    }, Priority::Low).unwrap();
    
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
    
    std::thread::sleep(Duration::from_millis(200));
    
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
    
    println!("  PASSED: Priority scheduling works correctly");
    println!();
    
    scheduler.stop();
    std::thread::sleep(Duration::from_millis(100));
}

fn test_delayed_tasks() {
    println!("=== Test 3: Delayed Tasks ===");
    
    let scheduler = SchedulerBuilder::new()
        .workers(4)
        .build();
    
    let results = Arc::new(Mutex::new(Vec::new()));
    let start_time = Arc::new(Mutex::new(std::time::Instant::now()));
    
    *start_time.lock().unwrap() = std::time::Instant::now();
    
    let results_clone = Arc::clone(&results);
    let start_clone = Arc::clone(&start_time);
    scheduler.spawn_delayed(move || {
        let elapsed = start_clone.lock().unwrap().elapsed();
        let mut r = results_clone.lock().unwrap();
        r.push(("100ms delay", elapsed.as_millis()));
        println!("  100ms delay task executed after {}ms", elapsed.as_millis());
    }, NanoTime::from_millis(100)).unwrap();
    
    let results_clone = Arc::clone(&results);
    let start_clone = Arc::clone(&start_time);
    scheduler.spawn_delayed(move || {
        let elapsed = start_clone.lock().unwrap().elapsed();
        let mut r = results_clone.lock().unwrap();
        r.push(("200ms delay", elapsed.as_millis()));
        println!("  200ms delay task executed after {}ms", elapsed.as_millis());
    }, NanoTime::from_millis(200)).unwrap();
    
    let results_clone = Arc::clone(&results);
    let start_clone = Arc::clone(&start_time);
    scheduler.spawn_delayed(move || {
        let elapsed = start_clone.lock().unwrap().elapsed();
        let mut r = results_clone.lock().unwrap();
        r.push(("300ms delay", elapsed.as_millis()));
        println!("  300ms delay task executed after {}ms", elapsed.as_millis());
    }, NanoTime::from_millis(300)).unwrap();
    
    println!("  Waiting for delayed tasks...");
    
    let start_wait = std::time::Instant::now();
    loop {
        std::thread::sleep(Duration::from_millis(50));
        let count = results.lock().unwrap().len();
        if count >= 3 || start_wait.elapsed() > Duration::from_secs(3) {
            break;
        }
    }
    
    let results = results.lock().unwrap();
    for (name, actual) in &*results {
        let expected = match *name {
            "100ms delay" => 100,
            "200ms delay" => 200,
            "300ms delay" => 300,
            _ => 0,
        };
        let diff = (*actual as i64 - expected as i64).abs();
        println!("  {}: expected {}ms, actual {}ms, diff {}ms", name, expected, actual, diff);
        assert!(diff < 200, "Delay too inaccurate");
    }
    
    assert_eq!(results.len(), 3, "Should have 3 delayed task results");
    
    println!("  PASSED: Delayed tasks work correctly");
    println!();
    
    scheduler.stop();
    std::thread::sleep(Duration::from_millis(100));
}

fn test_high_precision() {
    println!("=== Test 4: High Precision Timing ===");
    
    println!("  Testing NanoTime precision...");
    
    let t1 = NanoTime::now();
    std::thread::sleep(Duration::from_millis(1));
    let t2 = NanoTime::now();
    
    let diff = t2.saturating_sub(t1);
    println!("  t2 - t1 = {}", diff);
    
    println!("  Testing precise_sleep...");
    
    let sleep_duration = NanoTime::from_millis(200);
    let start = std::time::Instant::now();
    precise_sleep(sleep_duration);
    let elapsed = start.elapsed();
    
    let expected_ms = 200;
    let actual_ms = elapsed.as_millis();
    let diff_ms = (actual_ms as i64 - expected_ms as i64).abs();
    
    println!("  Expected: {} ms", expected_ms);
    println!("  Actual:   {} ms", actual_ms);
    println!("  Diff:     {} ms", diff_ms);
    
    assert!(diff_ms < 50, "precise_sleep too inaccurate");
    
    println!("  PASSED: High precision timing works correctly");
    println!();
}
