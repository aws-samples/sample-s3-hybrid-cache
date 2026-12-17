//! A retrying metadata slot-lock acquisition (`MetadataLockManager::acquire_lock`) is bounded by
//! its retry schedule, not by `cache.shared_storage.lock_acquire_wait_budget`, and its give-up
//! counts as retry exhaustion, never as a wait-budget expiry.
//!
//! Its own target, in nextest's `timing` group: both tests set the process-wide wait budget
//! and read process-wide counters, and their verdicts rest on wall time. The tests in this file
//! also take `SERIAL`, so plain `cargo test` runs them one at a time.
//!
//! # RED SIDE
//!
//! With the retrying acquisition first waiting for its turn in the slot's queue within the wait
//! budget (the base), a queued holder makes it wait the budget: it outlives its schedule under a
//! long budget, and under a short one its give-up counts as a wait-budget expiry.

use s3_proxy::metadata_lock_manager::{
    acquire_slot_lock_within, metadata_lock_retry_exhausted_total,
    metadata_lock_wait_budget_expired_total, set_slot_acquire_wait_budget, MetadataLockManager,
};
use s3_proxy::ProxyError;
use std::time::{Duration, Instant};
use tempfile::TempDir;

static SERIAL: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

/// 3 retries: 0.1 + 0.2 + 0.4 s of backoff, each interval within ±25%.
const RETRIES: u32 = 3;
const SCHEDULE_MIN: Duration = Duration::from_millis(525);
const SCHEDULE_MAX: Duration = Duration::from_millis(875);
/// Scheduling slack above the schedule's longest end.
const SLACK: Duration = Duration::from_millis(500);

struct Observed {
    outcome: s3_proxy::Result<()>,
    elapsed: Duration,
    budget_expired: u64,
    retry_exhausted: u64,
}

/// With `budget` set and a queued holder in this process holding the slot for `hold`, run one
/// retrying acquisition on another key of the same slot.
async fn retrying_behind_a_queued_holder(budget: Duration, hold: Duration) -> Observed {
    set_slot_acquire_wait_budget(budget);
    let dir = TempDir::new().unwrap();
    let holder_key = "retry-schedule-bucket/queued-holder";
    // The manager's acquisition uses the holder's own key: same slot, same queue.
    let holder = acquire_slot_lock_within(dir.path(), holder_key, Duration::from_secs(5))
        .await
        .expect("FIXTURE: the slot is free");
    let release = tokio::spawn(async move {
        tokio::time::sleep(hold).await;
        drop(holder);
    });
    let manager = MetadataLockManager::new(dir.path().to_path_buf(), budget, RETRIES);
    let expired_before = metadata_lock_wait_budget_expired_total();
    let exhausted_before = metadata_lock_retry_exhausted_total();
    let started = Instant::now();
    let outcome = manager.acquire_lock(holder_key).await.map(drop);
    let elapsed = started.elapsed();
    let observed = Observed {
        outcome,
        elapsed,
        budget_expired: metadata_lock_wait_budget_expired_total() - expired_before,
        retry_exhausted: metadata_lock_retry_exhausted_total() - exhausted_before,
    };
    release.await.unwrap();
    set_slot_acquire_wait_budget(Duration::from_secs(5));
    observed
}

/// Under a 60 s wait budget, with the slot held through and past the schedule, the retrying
/// acquisition gives up when its schedule ends, and nothing counts a wait-budget expiry.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_long_wait_budget_does_not_lengthen_a_retrying_acquisition() {
    let _serial = SERIAL.lock().await;
    let hold = Duration::from_secs(3);
    let seen = retrying_behind_a_queued_holder(Duration::from_secs(60), hold).await;
    assert!(
        matches!(seen.outcome, Err(ProxyError::LockContention(_)))
            && seen.elapsed <= SCHEDULE_MAX + SLACK,
        "the retrying acquisition returned {:?} after {:?} under a 60 s wait budget; its retry \
         schedule ends by {SCHEDULE_MAX:?} and the slot was held for {hold:?}",
        seen.outcome,
        seen.elapsed
    );
    assert!(
        seen.elapsed >= SCHEDULE_MIN,
        "the retrying acquisition gave up after {:?}, before its schedule's shortest end {SCHEDULE_MIN:?}",
        seen.elapsed
    );
    assert_eq!(
        (seen.budget_expired, seen.retry_exhausted),
        (0, 1),
        "(wait-budget expiries, retry exhaustions) counted for the retrying acquisition"
    );
}

/// Under a wait budget shorter than the schedule, the retrying acquisition still waits its whole
/// schedule, and its give-up counts as retry exhaustion, not as a wait-budget expiry.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_retrying_give_up_is_never_a_wait_budget_expiry() {
    let _serial = SERIAL.lock().await;
    let seen =
        retrying_behind_a_queued_holder(Duration::from_millis(300), Duration::from_secs(2)).await;
    assert_eq!(
        seen.budget_expired, 0,
        "metadata_lock_wait_budget_expired_total moved by {} for a retrying acquisition that \
         returned {:?} after {:?}",
        seen.budget_expired, seen.outcome, seen.elapsed
    );
    assert_eq!(
        seen.retry_exhausted, 1,
        "the retrying acquisition's give-up counts once as retry exhaustion: {:?} after {:?}",
        seen.outcome, seen.elapsed
    );
    assert!(
        matches!(seen.outcome, Err(ProxyError::LockContention(_)))
            && seen.elapsed >= SCHEDULE_MIN
            && seen.elapsed <= SCHEDULE_MAX + SLACK,
        "the retrying acquisition returned {:?} after {:?}; its schedule ends between \
         {SCHEDULE_MIN:?} and {SCHEDULE_MAX:?}",
        seen.outcome,
        seen.elapsed
    );
}
