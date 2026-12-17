//! A RAM metadata-cache hit never waits behind a task the runtime is not polling, and the
//! consolidator does not hold a key's slot lock across one.
//!
//! The cache's `get`, `put` and `invalidate` once took `tokio::sync::RwLock`s. A tokio lock
//! released while tasks are queued on it is granted to the first of them at once, whether or
//! not that task is running, and stays with it until that task is next polled. So a queued
//! `put` whose task is not polled held every later hit, and held the consolidator's
//! `invalidate_metadata_cache`, which `write_metadata_to_disk` awaits while it holds the key's
//! slot `flock`.
//!
//! The fixture builds that state directly. Worker tasks keep the cache busy with hits and
//! puts, and the test polls a fresh `put` once from a plain thread, outside any runtime, until
//! a poll returns `Pending`: that `put` queued behind a holder. It is then never polled again.
//! Behind an awaited lock it is granted the lock and keeps it. Behind a lock nothing awaits, no
//! poll returns `Pending`, so there is nothing to keep, and the tests assert that too.
//!
//! Both verdicts are bounded waits, so this file has its own target in nextest's `timing` group.
#[path = "common/common.rs"]
mod common;
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::task::{Context, Waker};
use std::time::{Duration, Instant};

use common::expired_fixture::{test_config, Fixture, SeedSpec};
use s3_proxy::cache_types::NewCacheMetadata;
use s3_proxy::metadata_cache::{MetadataCache, MetadataTtls};

const HOT_KEY: &str = "unpolled-holder-bucket/hot";
const ETAG: &str = "\"0123456789abcdef0123456789abcdef\"";
const OBJECT_LEN: u64 = 1024;
/// Worker tasks keeping the cache's lock busy.
const HAMMER_TASKS: usize = 3;
/// How long the test polls fresh `put`s looking for one that queues.
const PARK_BUDGET: Duration = Duration::from_secs(3);
/// The longest a hit, or the consolidator's apply of one key, may take under that load.
const BOUND: Duration = Duration::from_secs(2);

type Parked = Pin<Box<dyn Future<Output = ()> + Send>>;

fn ttls() -> MetadataTtls {
    MetadataTtls {
        get_ttl: Duration::from_secs(3600),
        head_ttl: Duration::from_secs(60),
    }
}

/// Worker tasks doing a hit and a put on `HOT_KEY` per iteration until stopped.
struct Hammer {
    stop: Arc<AtomicBool>,
    ops: Arc<AtomicU64>,
    tasks: Vec<tokio::task::JoinHandle<()>>,
}

impl Hammer {
    fn start(cache: &Arc<MetadataCache>, doc: &NewCacheMetadata) -> Self {
        let stop = Arc::new(AtomicBool::new(false));
        let ops = Arc::new(AtomicU64::new(0));
        let tasks = (0..HAMMER_TASKS)
            .map(|_| {
                let (cache, doc) = (Arc::clone(cache), doc.clone());
                let (stop, ops) = (Arc::clone(&stop), Arc::clone(&ops));
                tokio::spawn(async move {
                    while !stop.load(Ordering::Relaxed) {
                        let _ = cache.get(HOT_KEY).await;
                        cache.put(HOT_KEY, doc.clone(), ttls()).await;
                        ops.fetch_add(1, Ordering::Relaxed);
                        tokio::task::yield_now().await;
                    }
                })
            })
            .collect();
        Self { stop, ops, tasks }
    }

    fn ops(&self) -> u64 {
        self.ops.load(Ordering::Relaxed)
    }

    async fn stop(self) {
        self.stop.store(true, Ordering::Relaxed);
        for task in self.tasks {
            let _ = task.await;
        }
    }
}

/// Poll fresh `put`s of `HOT_KEY` once each, from a thread outside the runtime (so no
/// cooperative budget can return `Pending`), until one returns `Pending` or `PARK_BUDGET`
/// passes. Returns that future, never polled again, and the number of polls made.
fn park_a_queued_put(cache: &Arc<MetadataCache>, doc: &NewCacheMetadata) -> (Option<Parked>, u64) {
    let (cache, doc) = (Arc::clone(cache), doc.clone());
    std::thread::spawn(move || {
        let mut cx = Context::from_waker(Waker::noop());
        let deadline = Instant::now() + PARK_BUDGET;
        let mut polls = 0u64;
        while Instant::now() < deadline {
            let (cache, doc) = (Arc::clone(&cache), doc.clone());
            let mut put: Parked = Box::pin(async move { cache.put(HOT_KEY, doc, ttls()).await });
            polls += 1;
            if put.as_mut().poll(&mut cx).is_pending() {
                return (Some(put), polls);
            }
        }
        (None, polls)
    })
    .join()
    .expect("the polling thread")
}

/// A fixture with `HOT_KEY` (and `also`, if given) seeded on disk and `HOT_KEY` resident in the
/// RAM metadata cache. Returns the fixture and `HOT_KEY`'s document.
async fn fixture_with_hot_key(also: Option<&str>) -> (Fixture, NewCacheMetadata) {
    let fixture = Fixture::new(test_config(OBJECT_LEN)).await;
    let spec = SeedSpec::stored_fresh_live_expired(vec![(0, OBJECT_LEN - 1)], OBJECT_LEN, ETAG);
    fixture.seed(HOT_KEY, &spec);
    if let Some(key) = also {
        fixture.seed(key, &spec);
    }
    let doc = fixture
        .read_meta(HOT_KEY)
        .expect("fixture: HOT_KEY's seeded .meta");
    fixture
        .cache_manager
        .get_metadata_cache()
        .put(HOT_KEY, doc.clone(), ttls())
        .await;
    (fixture, doc)
}

/// A hit on a resident key completes within `BOUND` while other tasks keep the cache busy and
/// one queued `put` is never polled again.
///
/// Red side: the earlier `tokio::sync::RwLock` cache. A `put` polled under load queues, is
/// granted the lock when its holder releases it and keeps it, and the hit never completes.
///
/// Vacuity: the hit must be on a resident key, and the hammer must run while the test polls,
/// or no poll can queue whatever the lock; both are asserted.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_hit_does_not_wait_behind_a_queued_task_that_is_not_polled() {
    let (fixture, doc) = fixture_with_hot_key(None).await;
    let cache = fixture.cache_manager.get_metadata_cache();
    let hammer = Hammer::start(&cache, &doc);
    let ops_before = hammer.ops();
    let (parked, polls) = park_a_queued_put(&cache, &doc);
    let ops_during = hammer.ops() - ops_before;
    let probe = {
        let cache = Arc::clone(&cache);
        tokio::spawn(async move {
            let started = Instant::now();
            let hit = cache.get(HOT_KEY).await.is_some();
            (started.elapsed(), hit)
        })
    };
    let verdict = tokio::time::timeout(BOUND, probe).await;
    let queued = parked.is_some();
    drop(parked);
    hammer.stop().await;
    println!(
        "hit under load: {verdict:?}; a put queued: {queued} after {polls} polls; hammer \
         iterations while polling: {ops_during}"
    );
    assert!(
        ops_during > 0,
        "fixture precondition: the hammer must run while the test polls, or no put can queue"
    );
    match verdict {
        Ok(Ok((elapsed, hit))) => {
            assert!(hit, "fixture precondition: the probed key must be resident");
            println!("the hit took {elapsed:?}");
        }
        Ok(Err(e)) => panic!("the probe task failed: {e}"),
        Err(_) => panic!(
            "A HIT WAITED OVER {BOUND:?} BEHIND A QUEUED PUT THAT IS NOT POLLED (a put queued \
             after {polls} polls)"
        ),
    }
    assert!(
        !queued,
        "a put's first poll returned Pending after {polls} polls: it queued behind another \
         task's hold of the metadata cache's lock"
    );
}

/// The consolidator's apply of one key's `AccessUpdate`, which writes the `.meta` and invalidates
/// the key's RAM entry while it holds the key's slot `flock`, completes within `BOUND` under the
/// same load and the same queued `put`. The elapsed time is an upper bound on the slot hold.
///
/// Red side: the earlier `tokio::sync::RwLock` cache. `invalidate_metadata_cache` waits for the
/// queued `put`'s lock forever, with the slot lock held.
///
/// Vacuity: the apply must reach `write_metadata_to_disk` and its invalidate, so the test
/// asserts the entry was consolidated, the `.meta`'s `access_count` moved, and the key's RAM
/// entry is gone afterwards.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_slot_lock_is_not_held_across_a_queued_metadata_cache_task() {
    const KEY: &str = "unpolled-holder-bucket/refreshed";
    let (fixture, doc) = fixture_with_hot_key(Some(KEY)).await;
    let manager = Arc::clone(&fixture.cache_manager);
    manager.set_cache_manager_in_consolidator().await;
    let cache = manager.get_metadata_cache();
    let before = fixture.read_meta(KEY).expect("fixture: KEY's seeded .meta");
    cache.put(KEY, before.clone(), ttls()).await;
    let buffer = manager
        .get_cache_hit_update_buffer()
        .await
        .expect("fixture: the cache-hit update buffer must be configured");
    buffer
        .record_access_update(KEY, 0, OBJECT_LEN - 1, 1)
        .await
        .unwrap();
    let flushed = buffer.force_flush().await.unwrap();
    assert_eq!(
        flushed.lines_written, 1,
        "fixture precondition: one AccessUpdate line"
    );
    let consolidator = manager
        .get_journal_consolidator()
        .await
        .expect("fixture: the journal consolidator must be configured");

    let hammer = Hammer::start(&cache, &doc);
    let (parked, polls) = park_a_queued_put(&cache, &doc);
    let queued = parked.is_some();
    let ops_before = hammer.ops();
    let started = Instant::now();
    let mut apply = tokio::spawn(async move { consolidator.consolidate_object(KEY).await });
    let verdict = tokio::time::timeout(BOUND, &mut apply).await;
    let elapsed = started.elapsed();
    let held_at_bound = verdict.is_err()
        && s3_proxy::metadata_lock_manager::try_acquire_slot_lock(manager.get_cache_dir(), KEY)
            .is_err();
    let ops_during = hammer.ops() - ops_before;
    drop(parked);
    let result = match verdict {
        Ok(joined) => joined,
        Err(_) => apply.await,
    }
    .expect("the apply task")
    .expect("consolidate_object");
    hammer.stop().await;
    let after = fixture.read_meta(KEY).expect("KEY's .meta after the apply");
    let resident_after = cache.get(KEY).await.is_some();
    println!(
        "apply of one AccessUpdate under load: {elapsed:?} (slot held at the bound: \
         {held_at_bound}); a put queued: {queued} after {polls} polls; hammer iterations during \
         the apply: {ops_during}; entries consolidated {}",
        result.entries_consolidated
    );
    let count_moved = after.ranges[0].access_count == before.ranges[0].access_count + 1;
    assert!(
        result.entries_consolidated >= 1 && count_moved && !resident_after,
        "fixture precondition: the apply must write the .meta and invalidate the RAM entry \
         (consolidated {}, access_count {} -> {}, RAM entry still resident {resident_after})",
        result.entries_consolidated,
        before.ranges[0].access_count,
        after.ranges[0].access_count
    );
    assert!(
        elapsed < BOUND,
        "THE CONSOLIDATOR'S APPLY OF ONE KEY TOOK {elapsed:?}, OVER {BOUND:?}, BEHIND A QUEUED \
         METADATA-CACHE TASK THAT IS NOT POLLED (slot lock still held at the bound: \
         {held_at_bound})"
    );
    assert!(
        ops_during > 0,
        "fixture precondition: the hammer must run during the apply"
    );
}
