use std::{cell::Cell, time::Duration};

use laravel_rust_kafka::support::{MessageCounter, NativeSleeper, RetryPolicy, Timer, retry};

#[test]
fn counts_limits_including_zero_and_unlimited() {
    assert!(MessageCounter::new(Some(0)).reached());
    let counter = MessageCounter::new(Some(1));
    assert!(!counter.reached());
    counter.increment();
    assert!(counter.reached());
    let unlimited = MessageCounter::new(None);
    unlimited.increment();
    assert!(!unlimited.reached());
    assert_eq!(unlimited.count(), 1);
}

#[tokio::test(start_paused = true)]
async fn timer_uses_tokios_clock_and_infinite_mode() {
    let timer = Timer::start(Some(Duration::from_secs(2)));
    let infinite = Timer::start(None);
    assert!(!timer.expired());
    tokio::time::advance(Duration::from_secs(3)).await;
    assert!(timer.expired());
    assert!(!infinite.expired());
}

#[tokio::test(start_paused = true)]
async fn retry_counts_backoff_and_respects_predicate() {
    let policy = RetryPolicy {
        max_retries: 3,
        initial_delay: Duration::from_secs(1),
        exponential: true,
    };
    let count = Cell::new(0);
    let start = tokio::time::Instant::now();
    let result: Result<(), &str> = retry(
        &NativeSleeper,
        policy,
        || {
            count.set(count.get() + 1);
            std::future::ready(Err("retryable"))
        },
        |error| *error == "retryable",
    )
    .await;
    assert_eq!(result, Err("retryable"));
    assert_eq!(count.get(), 4);
    assert_eq!(start.elapsed(), Duration::from_secs(7));

    let result: Result<(), &str> = retry(
        &NativeSleeper,
        policy,
        || std::future::ready(Err("fatal")),
        |error| *error == "retryable",
    )
    .await;
    assert_eq!(result, Err("fatal"));
    assert_eq!(start.elapsed(), Duration::from_secs(7));
}
