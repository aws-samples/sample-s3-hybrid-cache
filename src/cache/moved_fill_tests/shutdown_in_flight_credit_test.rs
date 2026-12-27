//! A graceful stop must not lose the size credit of work still in flight when it begins.
//!
//! `JournalConsolidator::shutdown` flushes the size accumulator, runs a final cycle and flushes
//! again. A GET-miss commit appends its journal line and then credits its range, and a
//! write-through PUT store credits its range when it publishes, each on a task the request
//! detached. One that finishes after the last flush leaves a range the next process lists
//! (from the journal line, or from the `.meta` the PUT wrote) and a credit that dies with the
//! process: `total_size` stays under the walk of `ranges/` until the next validation scan (the
//! accounting model's `case:shutdown_fill`).
//!
//! The lever is the one a busy volume supplies: a peer holds the key's slot lock, so the work's
//! publish waits for it with its commit-backlog slot or pending-cache-write permit held, as the
//! detached task holds them. The work is released 300 ms into the stop, long after a stop that
//! does not wait for it has made its last flush, and well inside the stop's bound when it does.
//! The figure read is the one eviction branches on, `size_state.total_size` on the next start,
//! against the walk of `ranges/` and the bytes the `.meta` lists.
use crate::cache::CacheManager;
use crate::cache_types::{NewCacheMetadata, ObjectMetadata, UploadState};
use crate::disk_cache::DiskCacheManager;
use crate::journal_consolidator::SHUTDOWN_CREDIT_WORK_BOUND;
use std::collections::HashMap;
use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tempfile::TempDir;

const GET_KEY: &str = "test-bucket/shutdown/get-miss-fill.bin";
const PUT_KEY: &str = "test-bucket/shutdown/write-through-put.bin";
const LEN: u64 = 4096;
const ETAG: &str = "\"66666666666666666666666666666666\"";
/// How far into the stop the held work is released.
const RELEASE_AFTER: Duration = Duration::from_millis(300);
/// The stated margin over [`SHUTDOWN_CREDIT_WORK_BOUND`]: the final cycle and two flushes on an
/// empty volume, with room for a loaded host.
const STOP_MARGIN: Duration = Duration::from_secs(3);

fn setup(
    cache_dir: &Path,
) -> (
    Arc<CacheManager>,
    Arc<tokio::sync::RwLock<DiskCacheManager>>,
) {
    for sub in ["metadata/_journals", "size_tracking", "locks", "ranges"] {
        std::fs::create_dir_all(cache_dir.join(sub)).unwrap();
    }
    let manager = Arc::new(CacheManager::new_with_defaults(cache_dir.to_path_buf()));
    // Wires the journal consolidator into the manager as a side effect.
    let dcm = Arc::new(tokio::sync::RwLock::new(
        manager.create_configured_disk_cache_manager(),
    ));
    (manager, dcm)
}

fn metadata() -> ObjectMetadata {
    ObjectMetadata {
        etag: ETAG.to_string(),
        content_length: LEN,
        last_modified: "Wed, 21 Oct 2015 07:28:00 GMT".to_string(),
        upload_state: UploadState::Complete,
        cumulative_size: LEN,
        ..Default::default()
    }
}

/// Bytes of every `.bin` under `ranges/`.
fn walk_of_ranges(cache_dir: &Path) -> u64 {
    fn walk(dir: &Path, n: &mut u64) {
        if let Ok(entries) = std::fs::read_dir(dir) {
            for e in entries.flatten() {
                let p = e.path();
                if p.is_dir() {
                    walk(&p, n);
                } else if p.extension().and_then(|x| x.to_str()) == Some("bin") {
                    *n += e.metadata().map(|m| m.len()).unwrap_or(0);
                }
            }
        }
    }
    let mut n = 0;
    walk(&cache_dir.join("ranges"), &mut n);
    n
}

/// Bytes the key's `.meta` lists, or 0 when it has none.
fn listed(manager: &CacheManager, key: &str) -> u64 {
    std::fs::read_to_string(manager.get_new_metadata_file_path(key))
        .ok()
        .and_then(|s| serde_json::from_str::<NewCacheMetadata>(&s).ok())
        .map(|m| m.ranges.iter().map(|r| r.compressed_size).sum())
        .unwrap_or(0)
}

/// Stop gracefully with `work` held at the slot lock, release it [`RELEASE_AFTER`] in, exit (the
/// accumulator's unflushed changes die with the process), start again on the same volume and
/// return `(total_size, walk of ranges/, bytes listed for key)` after the new process's cycle.
async fn stop_release_and_restart<T: Send + 'static>(
    cache_dir: &Path,
    manager: &CacheManager,
    key: &str,
    slot: crate::metadata_lock_manager::MetadataLock,
    work: tokio::task::JoinHandle<T>,
) -> (u64, u64, u64) {
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert!(
        !work.is_finished(),
        "FIXTURE: the work must still be in flight, waiting on the held slot lock, when the \
         stop begins"
    );
    let consolidator = manager
        .get_journal_consolidator()
        .await
        .expect("FIXTURE: the journal consolidator is wired");
    let stop = {
        let c = Arc::clone(&consolidator);
        tokio::spawn(async move { c.shutdown().await })
    };
    tokio::time::sleep(RELEASE_AFTER).await;
    drop(slot);
    tokio::time::timeout(SHUTDOWN_CREDIT_WORK_BOUND + STOP_MARGIN, stop)
        .await
        .expect("the stop returns within its bound")
        .expect("join")
        .expect("shutdown");
    tokio::time::timeout(Duration::from_secs(10), work)
        .await
        .expect("the work finishes once the slot is free")
        .expect("join");
    // The process exits.
    consolidator
        .size_accumulator()
        .discard_unflushed_for_tests();
    // The next start consolidates what the old process left on the volume.
    let (next, _dcm) = setup(cache_dir);
    let next_consolidator = next
        .get_journal_consolidator()
        .await
        .expect("FIXTURE: the next start's consolidator is wired");
    next_consolidator
        .run_consolidation_cycle()
        .await
        .expect("the next start's cycle");
    let total = next_consolidator
        .load_size_state()
        .await
        .expect("size state")
        .total_size;
    (total, walk_of_ranges(cache_dir), listed(&next, key))
}

/// A GET-miss commit still in flight when a graceful stop begins is in `total_size` on the next
/// start.
///
/// RED SIDE: `JournalConsolidator::shutdown` without its wait for size-changing work (step
/// -1c): the stop's last flush runs while the commit waits on the slot, the commit appends and
/// credits after it, and the next start lists the range with `total_size` 0.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_get_miss_commit_in_flight_at_a_graceful_stop_is_in_total_size_on_the_next_start() {
    let _ = rustls::crypto::ring::default_provider().install_default();
    let temp = TempDir::new().unwrap();
    let cache_dir = temp.path().to_path_buf();
    let (manager, dcm) = setup(&cache_dir);
    let mut writer = dcm
        .read()
        .await
        .begin_incremental_range_write(GET_KEY, 0, LEN - 1, false)
        .await
        .expect("begin")
        .expect("FIXTURE: the write must be admitted");
    DiskCacheManager::write_range_chunk(&mut writer, &vec![0x66; LEN as usize]).expect("chunk");
    let fill_witness = dcm
        .read()
        .await
        .capture_test_fill_witness(GET_KEY)
        .await
        .expect("FIXTURE: capture the fill's version witness");
    let slot = crate::metadata_lock_manager::try_acquire_slot_lock(&cache_dir, GET_KEY)
        .expect("FIXTURE: take the key's slot lock");
    // The request path takes the slot before it spawns the fill, which holds it to the end of
    // its commit.
    let commit_slot = crate::disk_cache::try_take_get_miss_commit_slot()
        .expect("FIXTURE: a GET-miss commit-backlog slot is free");
    let commit = {
        let dcm = Arc::clone(&dcm);
        tokio::spawn(async move {
            let _commit_slot = commit_slot;
            DiskCacheManager::commit_incremental_range_shared(
                &dcm,
                writer,
                metadata(),
                Duration::from_secs(3600),
                fill_witness,
            )
            .await
            .expect("FIXTURE: the commit publishes once the slot is free")
        })
    };
    let (total, walk, listed) =
        stop_release_and_restart(&cache_dir, &manager, GET_KEY, slot, commit).await;
    assert!(
        walk > 0 && listed == walk,
        "FIXTURE: the fill's range file is on the volume and listed (walk {walk}, listed \
         {listed})"
    );
    assert_eq!(
        total, walk,
        "a GET-miss commit that finished inside the graceful stop lost its credit: \
         size_state.total_size {total}, walk of ranges/ {walk}"
    );
}

/// A write-through PUT store still in flight when a graceful stop begins is in `total_size` on
/// the next start. The store holds a pending-cache-write permit, as the detached store in
/// `SignedPutHandler` does from its setup to its last step; a multipart finalize holds one the
/// same way.
///
/// RED SIDE: `CreditWorkInFlight::now` without its pending-cache-write count: the stop's last
/// flush runs while the store waits on the slot, the store credits after it, and the next start
/// counts less than the walk.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_write_through_put_in_flight_at_a_graceful_stop_is_in_total_size_on_the_next_start() {
    let _ = rustls::crypto::ring::default_provider().install_default();
    let temp = TempDir::new().unwrap();
    let cache_dir = temp.path().to_path_buf();
    let (manager, _dcm) = setup(&cache_dir);
    let slot = crate::metadata_lock_manager::try_acquire_slot_lock(&cache_dir, PUT_KEY)
        .expect("FIXTURE: take the key's slot lock");
    let permit = crate::signed_put_handler::take_pending_cache_write_permit_for_test()
        .expect("FIXTURE: a pending-cache-write permit is free");
    let put = {
        let manager = Arc::clone(&manager);
        tokio::spawn(async move {
            let _permit = permit;
            manager
                .put_guarded_for_test(
                    PUT_KEY,
                    &vec![0x77; LEN as usize],
                    ETAG.to_string(),
                    "Wed, 21 Oct 2015 07:28:00 GMT".to_string(),
                    Some("application/octet-stream".to_string()),
                    HashMap::new(),
                )
                .await
                .expect("FIXTURE: the store publishes once the slot is free")
        })
    };
    let (total, walk, listed) =
        stop_release_and_restart(&cache_dir, &manager, PUT_KEY, slot, put).await;
    assert!(
        walk > 0 && listed == walk,
        "FIXTURE: the PUT's range file is on the volume and listed (walk {walk}, listed \
         {listed})"
    );
    assert_eq!(
        total, walk,
        "a write-through PUT that finished inside the graceful stop lost its credit: \
         size_state.total_size {total}, walk of ranges/ {walk}"
    );
}

/// Work that outlives the stop's bound does not hold the stop: it returns within
/// [`SHUTDOWN_CREDIT_WORK_BOUND`] plus [`STOP_MARGIN`], and a change the work makes afterwards
/// is counted as landing after the final flush.
///
/// RED SIDE: `await_credit_work` without its deadline: the stop waits for the work, which never
/// ends, and the timeout fires.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_graceful_stop_returns_within_its_bound_and_counts_a_change_after_its_final_flush() {
    let temp = TempDir::new().unwrap();
    let (manager, _dcm) = setup(temp.path());
    let consolidator = manager
        .get_journal_consolidator()
        .await
        .expect("FIXTURE: the journal consolidator is wired");
    // A connection whose request never finishes.
    let work = crate::shutdown::CacheWorkGuard::begin();
    let started = Instant::now();
    tokio::time::timeout(
        SHUTDOWN_CREDIT_WORK_BOUND + STOP_MARGIN,
        consolidator.shutdown(),
    )
    .await
    .expect("the stop returns within its bound plus the margin")
    .expect("shutdown");
    let took = started.elapsed();
    assert!(
        took >= SHUTDOWN_CREDIT_WORK_BOUND,
        "FIXTURE: the stop must have waited for the held work ({took:?})"
    );
    let accumulator = consolidator.size_accumulator();
    assert_eq!(accumulator.changes_after_final_flush(), 0);
    accumulator.add_range(GET_KEY, 0, LEN - 1, LEN);
    assert_eq!(
        accumulator.changes_after_final_flush(),
        1,
        "a credit after the final flush is counted"
    );
    drop(work);
}
