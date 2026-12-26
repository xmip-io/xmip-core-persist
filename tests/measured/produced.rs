//! What a deferred write's producer works is counted as the writer's own,
//! before and after a full page is handed to the engine.

use std::time::Duration;

use xcore::processor_time::ProcessorTime;
use xcore::spent::Spent;
use xmip_core_persist::fixture::{PAGE, produced};

#[test]
fn owned_rows_count_producer_cpu_before_and_after_a_full_page() {
    for size in [1, PAGE] {
        let spent = Spent::begin();
        let entered = spent.entered();
        produced(size, || {
            let start = ProcessorTime::thread();
            while ProcessorTime::thread().since(start) < Duration::from_millis(4) {
                core::hint::spin_loop();
            }
        })
        .expect("accepted");
        drop(entered);
        let cpu = spent.own(Duration::ZERO);
        assert!(cpu >= Duration::from_millis(7), "{size} bytes, {cpu:?}");
    }
}
