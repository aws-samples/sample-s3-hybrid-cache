//! Arms of the answer step for a key whose document it could not read
//! (`CacheManager::act_on_unread_document`) that need a full retry table to reach: the inline
//! settle when no retry can hold the key (`WriteStampRetry::Dropped`) and when the table of
//! unread answers is at `UNREAD_ANSWERS_MAX_KEYS`, and the removal of an unread key whose retry
//! gives way to a waiting write and is dropped, during which the key stays pending. Also the
//! heal of a `.meta` that stays corrupt, read through a GET; the count of an answer step that
//! ran out of its budget, which is not an unread document; and a comparison retry holding a key
//! whose write's stamp waits in the node-local log. Also the drops of a key whose retry let it
//! go before comparing: a step-timeout key's is counted as deferred, after a give-way and after
//! its retry task ends early, and the key stays pending through the removal after a retry task
//! ends early and after a handoff no retry can hold. Also an unread key's removal cut off by the
//! answer step's budget, whose answer is counted once.
//!
//! Vacuity traps. An adjacent value: every assertion reads the bytes a GET is served from what
//! the volume holds (or through the proxy), whether the key is pending and whether its
//! write-order marker moved, never the step's return value or a log line. A fixture that never
//! reaches the guard: each test asserts the evidence that its arm ran (the drop or give-way
//! counted, the table full, the corrupt document read by the step) and, where the arm settles a
//! comparison, that the answer names the cached version, which a removal without a comparison
//! would not keep.

use std::sync::Arc;
use std::time::{Duration, SystemTime};

use crate::cache::stamp_overflow_tests::serial_module_tests;
use crate::cache::zero_length_arm_orphan_tests::{
    incompressible_body, object_metadata, setup, BODY_LEN,
};
use crate::cache::{
    lock_write_stamp_retries, origin_answer_deferred_totals, origin_answer_unread_document_totals,
    origin_change_stamp_deferred_total, read_write_marker, write_stamp_retry_gate, CacheManager,
    FillWitness, OriginAnswer, UnreadAnswer, WriteStampRetry, UNREAD_ANSWERS_MAX_KEYS,
    WRITE_STAMP_RETRY_MAX_TASKS_OVERRIDE, WRITE_STAMP_UNTRACKED_MAX_BYTES_OVERRIDE,
};

const LONG_TTL: Duration = Duration::from_secs(315_360_000);
const LM_V1: &str = "Wed, 21 Oct 2015 07:28:00 GMT";

/// The buffered GET-miss range fill (`prepare_range_store` + `finish`), witnessed.
async fn fill_v1(manager: &CacheManager, key: &str, v1: &[u8], witness: FillWitness) {
    let mut disk_cache = manager.create_configured_disk_cache_manager();
    let prepared = disk_cache
        .prepare_range_store(
            key,
            0,
            BODY_LEN as u64 - 1,
            v1,
            object_metadata(BODY_LEN as u64, "\"v1\""),
            LONG_TTL,
            true,
            witness,
        )
        .await
        .expect("fixture: the fill's .tmp write must succeed");
    if let Some(fill) = prepared {
        let _ = fill.finish().await;
    }
}

async fn consolidate(manager: &CacheManager) {
    tokio::time::timeout(
        Duration::from_secs(60),
        manager
            .get_journal_consolidator()
            .await
            .expect("fixture: the consolidator must be wired")
            .run_consolidation_cycle(),
    )
    .await
    .expect("consolidation must finish")
    .expect("consolidation must not error");
}

/// The bytes a GET would be served from the disk tier: the `.meta`'s ranges, loaded.
async fn served(manager: &CacheManager, key: &str) -> Option<Vec<u8>> {
    let text = std::fs::read_to_string(manager.get_new_metadata_file_path(key)).ok()?;
    let meta: crate::cache_types::NewCacheMetadata =
        serde_json::from_str(&text).expect("the published .meta must parse");
    let disk_cache = manager.create_configured_disk_cache_manager();
    let mut bytes = Vec::new();
    for range in &meta.ranges {
        bytes.extend(
            disk_cache
                .load_range_data(range)
                .await
                .expect("a listed range must load"),
        );
    }
    Some(bytes)
}

/// Version one of `key` filled and published by a fold, its RAM copy dropped. Returns the
/// manager, version one's bytes, the marker's token, and whether a GET is served version one.
async fn published(
    dir: &tempfile::TempDir,
    key: &str,
    seed: u8,
) -> (Arc<CacheManager>, Vec<u8>, Option<String>, bool) {
    let manager = Arc::new(setup(dir.path()).await);
    let v1 = incompressible_body(seed);
    let witness = manager.capture_fill_witness(key).await;
    fill_v1(&manager, key, &v1, witness).await;
    consolidate(&manager).await;
    let is_served = served(&manager, key).await == Some(v1.clone());
    manager.invalidate_metadata_cache(key).await;
    let marker = read_write_marker(&manager.get_new_metadata_file_path(key)).map(|m| m.token);
    (manager, v1, marker, is_served)
}

/// What the volume holds for a key once no retry is pending.
#[derive(Debug, PartialEq, Eq)]
struct Held {
    /// `Some(true)` when a GET is served version one's bytes; `None` with no document.
    served_v1: Option<bool>,
    still_pending: bool,
    marker_moved: bool,
}

async fn held(manager: &CacheManager, key: &str, v1: &[u8], marker: &Option<String>) -> Held {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    while manager.write_stamp_pending(key) && tokio::time::Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    Held {
        served_v1: served(manager, key).await.map(|b| b == v1),
        still_pending: manager.write_stamp_pending(key),
        marker_moved: read_write_marker(&manager.get_new_metadata_file_path(key)).map(|m| m.token)
            != *marker,
    }
}

fn version(etag: &'static str) -> OriginAnswer<'static> {
    OriginAnswer::Version {
        etag,
        last_modified: Some(LM_V1),
    }
}

/// No retry can hold the key (`WriteStampRetry::Dropped`: no retry task and no share of the
/// untracked set for origin keys), and the document reads whole by the time the step settles it
/// inline under the slot lock (the transient error that failed the step's own reads has
/// cleared). S3's answer names the cached version, so the inline settle keeps it: version one is
/// still served and nothing is stamped. Answered with another version, the settle removes it.
/// Red with the inline settle skipped, where the key was removed without a comparison and
/// version one stopped being served though S3 named it. Vacuity traps: an adjacent value (the
/// assertion reads the bytes a GET is served, not the step's return); a fixture that never
/// reaches the guard (the drop must be counted, so the key took the `Dropped` arm, and the
/// kept case names the cached ETag, which a removal without a comparison removes).
#[tokio::test]
async fn an_unread_key_no_retry_can_hold_is_settled_inline() {
    let _serial = serial_module_tests().await;
    let mut results = Vec::new();
    for (tag, etag) in [("same", "\"v1\""), ("other", "\"v2\"")] {
        let dir = tempfile::TempDir::new().unwrap();
        let key = format!("test-bucket/tt-unread-dropped-{tag}");
        let (manager, v1, marker, is_served) = published(&dir, &key, 71).await;
        WRITE_STAMP_RETRY_MAX_TASKS_OVERRIDE.with(|c| c.set(Some(0)));
        WRITE_STAMP_UNTRACKED_MAX_BYTES_OVERRIDE.with(|c| c.set(Some(0)));
        let deferred_before = origin_change_stamp_deferred_total();
        let _ = manager.act_on_unread_document(&key, version(etag)).await;
        let dropped = origin_change_stamp_deferred_total() > deferred_before;
        WRITE_STAMP_RETRY_MAX_TASKS_OVERRIDE.with(|c| c.set(None));
        WRITE_STAMP_UNTRACKED_MAX_BYTES_OVERRIDE.with(|c| c.set(None));
        assert_eq!(
            (is_served, dropped),
            (true, true),
            "fixture: (v1 published by a fold, the key dropped by the retry) for {tag}"
        );
        results.push((tag, held(&manager, &key, &v1, &marker).await));
    }
    assert_eq!(
        results,
        vec![
            (
                "same",
                Held {
                    served_v1: Some(true),
                    still_pending: false,
                    marker_moved: false,
                }
            ),
            (
                "other",
                Held {
                    served_v1: None,
                    still_pending: false,
                    marker_moved: true,
                }
            ),
        ],
        "after the inline settle of a key no retry could hold, with S3 naming the cached version \
         (same) or another (other): served_v1 None for same means the cached copy was removed \
         without a comparison"
    );
}

/// The table of unread answers is at `UNREAD_ANSWERS_MAX_KEYS`, so this key's answer cannot be
/// held for a retry; the step settles it inline under the slot lock instead. The document reads
/// whole and names S3's answer, so version one is still served, nothing is stamped and the key is
/// not left pending. Red with the inline settle skipped, where the key went to a retry with no
/// answer recorded, which removed it as a stamp does. Vacuity traps: an adjacent value (the bytes
/// a GET is served); a fixture that never reaches the guard (the table must be full when the
/// step runs, and the answer names the cached ETag, which a retry with no answer removes).
#[tokio::test]
async fn an_unread_key_whose_answer_the_full_table_cannot_hold_is_settled_inline() {
    let _serial = serial_module_tests().await;
    let dir = tempfile::TempDir::new().unwrap();
    let key = "test-bucket/tt-unread-answers-full";
    let (manager, v1, marker, is_served) = published(&dir, key, 72).await;
    let fillers: Vec<Arc<str>> = (0..UNREAD_ANSWERS_MAX_KEYS)
        .map(|i| Arc::from(format!("tt-answers-full\u{0}filler-{i}")))
        .collect();
    let full = {
        let mut state = lock_write_stamp_retries();
        for slot in &fillers {
            state.unread_answers.insert(
                Arc::clone(slot),
                UnreadAnswer::Version("filler".to_string()),
            );
        }
        state.unread_answers.len() >= UNREAD_ANSWERS_MAX_KEYS
    };
    let _ = manager.act_on_unread_document(key, version("\"v1\"")).await;
    {
        let mut state = lock_write_stamp_retries();
        for slot in &fillers {
            state.unread_answers.remove(slot);
        }
    }
    let seen = held(&manager, key, &v1, &marker).await;
    assert_eq!(
        (is_served, full),
        (true, true),
        "fixture: (v1 published by a fold, the table of unread answers full at the step)"
    );
    assert_eq!(
        seen,
        Held {
            served_v1: Some(true),
            still_pending: false,
            marker_moved: false,
        },
        "after the inline settle with the table of unread answers full and S3 naming the cached \
         version: served_v1 None means the cached copy was removed without a comparison"
    );
}

/// The key's slot lock, held through the lock file as another process holds it.
struct SlotHolder(std::fs::File);
impl SlotHolder {
    async fn hold(dir: &std::path::Path, key: &str) -> Self {
        let path = crate::metadata_lock_manager::slot_lock_path(dir, key);
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        let file = std::fs::OpenOptions::new()
            .create(true)
            .truncate(false)
            .read(true)
            .write(true)
            .open(&path)
            .unwrap();
        fs4::FileExt::try_lock(&file).expect("fixture: the test must take the key's slot lock");
        let refused = crate::metadata_lock_manager::acquire_slot_lock_within(
            dir,
            key,
            Duration::from_millis(50),
        )
        .await
        .is_err();
        assert!(
            refused,
            "fixture: the proxy must find the key's slot lock held"
        );
        Self(file)
    }
}
impl Drop for SlotHolder {
    fn drop(&mut self) {
        let _ = fs4::FileExt::unlock(&self.0);
    }
}

/// Wait, on the retry table, until `key` is no longer pending on this proxy.
async fn until_not_pending(manager: &CacheManager, key: &str) -> bool {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(60);
    while manager.write_stamp_pending(key) && tokio::time::Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    !manager.write_stamp_pending(key)
}

/// An unread key's retry (S3 named version two) fails its first four attempts at the slot lock
/// while a write waits in the queue, so it gives way to the write, and with no share of the
/// untracked set for origin keys it is dropped. A dropped unread key is never compared, so it is
/// removed; another process holds the key's slot lock, so that removal runs for its whole budget
/// and then hands the key to a stamp retry. Every GET of the key on this proxy from the drop
/// through the removal's budget, and until the stamp lands, goes to S3 and is served version two;
/// none is served version one from the volume. Red with the key let go before its removal
/// landed, where the GETs inside the removal's budget were served version one from the cache.
/// Vacuity traps: an adjacent value (the assertion reads the bytes each client GET is served and
/// whether it reached S3, not the pending state or a counter); a fixture that never reaches the
/// guard (the unread retry and the held write each started, the waiting write was queued, the
/// drop was counted, the retry never settled by comparison, the first GET started inside the
/// removal's budget and the GETs ran past it).
#[tokio::test]
async fn lock_held_an_unread_key_whose_retry_gives_way_and_is_dropped_is_never_served_from_the_volume(
) {
    use super::proxy_rig::{Rig, RigOptions};
    let _serial = serial_module_tests().await;
    const LEN: usize = 4096;
    let rig = Rig::new(RigOptions::default()).await;
    let path = "/bucket/tt-unread-give-way";
    let v1 = rig.seed_object(path, LEN).await;
    let key = Rig::cache_key(path);
    let write_held = "bucket/tt-give-way-write-held";
    let write_waiting = "bucket/tt-give-way-write-waiting";
    let manager = Arc::clone(&rig.cache_manager);
    let dir = manager.get_cache_dir().to_path_buf();
    // S3 now holds version two.
    let v2 = bytes::Bytes::from(vec![0x5a_u8; LEN]);
    rig.mock.put_bytes(path, v2.clone());
    rig.mock.set_etag("\"v2\"");
    let gate_key = write_stamp_retry_gate::arm(&key);
    let gate_held = write_stamp_retry_gate::arm(write_held);
    WRITE_STAMP_RETRY_MAX_TASKS_OVERRIDE.with(|c| c.set(Some(2)));
    let unread = manager.spawn_unread_document_retry(&key, UnreadAnswer::Version("v2".to_string()));
    let held_write = manager.spawn_write_stamp_retry(write_held);
    let waiting = manager.spawn_write_stamp_retry(write_waiting);
    WRITE_STAMP_RETRY_MAX_TASKS_OVERRIDE.with(|c| c.set(None));
    let reached = tokio::time::timeout(Duration::from_secs(10), gate_key.reached.notified())
        .await
        .is_ok();
    // Exactly the four attempts before the give-way fail without trying the lock; the removal
    // after it meets the lock this test holds.
    crate::metadata_lock_manager::forced_retry_exhaustion::arm(&key, 4);
    let holder = SlotHolder::hold(&dir, &key).await;
    WRITE_STAMP_UNTRACKED_MAX_BYTES_OVERRIDE.with(|c| c.set(Some(0)));
    let deferred_before = origin_change_stamp_deferred_total();
    let retry_removed_before = origin_answer_unread_document_totals().retry_removed;
    gate_key.resume.notify_one();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    while origin_change_stamp_deferred_total() == deferred_before
        && tokio::time::Instant::now() < deadline
    {
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
    let dropped_at = std::time::Instant::now();
    let dropped = origin_change_stamp_deferred_total() > deferred_before;
    let compared = origin_answer_unread_document_totals().retry_removed > retry_removed_before;
    // GETs from the drop until past the removal's budget, with the lock still held.
    let hits_before = rig.mock.hits(path);
    let mut first_started = None;
    let mut reads = Vec::new();
    while dropped_at.elapsed()
        < crate::cache::ORIGIN_ANSWER_STEP_BUDGET + Duration::from_millis(500)
    {
        first_started.get_or_insert_with(|| dropped_at.elapsed());
        let (status, body) = rig.get(path, &[]).await;
        reads.push((status.as_u16(), body == v1, body == v2));
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    let reached_s3 = rig.mock.hits(path) - hits_before;
    WRITE_STAMP_UNTRACKED_MAX_BYTES_OVERRIDE.with(|c| c.set(None));
    crate::metadata_lock_manager::forced_retry_exhaustion::arm(&key, 0);
    drop(holder);
    // The key's gate stays armed until a retry of the key lands: the stamp retry its removal
    // handed it to meets it too.
    gate_key.resume.notify_one();
    gate_held.resume.notify_one();
    let settled = [
        until_not_pending(&manager, &key).await,
        until_not_pending(&manager, write_held).await,
        until_not_pending(&manager, write_waiting).await,
    ];
    let (later_status, later_body) = rig.get(path, &[]).await;
    let first_in_budget =
        first_started.is_some_and(|t| t < crate::cache::ORIGIN_ANSWER_STEP_BUDGET);
    assert_eq!(
        (
            unread,
            held_write,
            waiting,
            reached,
            dropped,
            compared,
            first_in_budget,
            settled
        ),
        (
            WriteStampRetry::Started,
            WriteStampRetry::Started,
            WriteStampRetry::Queued,
            true,
            true,
            false,
            true,
            [true, true, true]
        ),
        "fixture: (the unread retry, the held write, the waiting write, the unread retry reached \
         its gate, the drop counted, the retry settled by comparison, the first GET started \
         inside the removal's budget, the key's, the held write's and the waiting write's retries \
         landed); first GET at {first_started:?}"
    );
    let served_v1 = reads.iter().filter(|r| r.1).count();
    let served_v2 = reads.iter().filter(|r| r.0 == 200 && r.2).count();
    assert_eq!(
        (
            served_v1,
            served_v2,
            reached_s3,
            later_status.as_u16(),
            later_body == v2
        ),
        (0, reads.len(), reads.len(), 200, true),
        "GETs after an unread key's retry gave way and was dropped, while its removal could not \
         take the lock: (served version one, served version two, reached S3, then a GET once \
         every retry landed: status, served version two); served version one means the key was \
         servable from the volume before its removal landed: reads {reads:?}"
    );
}

/// A no-store GET of a cached key whose answer names version two, while another process holds
/// the key's slot lock: the answer step runs out of its budget and hands S3's answer to the
/// key's retry, which compares the document once the lock is released and removes version one.
/// `/metrics` counts the handoff under `cache.origin_answer_deferred_total`'s `step_timeout` and
/// the landing under its `retry_removed`, and `cache.origin_answer_unread_document_total` does
/// not move. Red on the base, which has no such metric and counted the landing as an unreadable
/// document's `retry_removed`. Vacuity traps: an adjacent value (the assertion reads the counters
/// by name from the metrics the proxy reports, not the module's atomics); a fixture that never
/// reaches the guard (the GET reached S3 and was served version two, the key was pending after
/// it, and the volume no longer names version one once the retry landed).
#[tokio::test]
async fn lock_held_a_step_timeout_retry_is_counted_as_deferred_not_as_an_unread_document() {
    use super::proxy_rig::{Rig, RigOptions};
    let _serial = serial_module_tests().await;
    const LEN: usize = 4096;
    let rig = Rig::new(RigOptions::default()).await;
    let path = "/bucket/tt-step-timeout-label";
    rig.seed_object(path, LEN).await;
    let key = Rig::cache_key(path);
    rig.metrics
        .write()
        .await
        .set_cache_manager(Arc::clone(&rig.cache_manager));
    let reported = |metric: &'static str, outcome: &'static str| {
        let metrics = Arc::clone(&rig.metrics);
        async move {
            let m = metrics.read().await.collect_metrics().await;
            serde_json::to_value(&m).ok()?["cache"][metric][outcome].as_u64()
        }
    };
    let delta = |after: Option<u64>, before: Option<u64>| Some(after? - before?);
    let deferred = "origin_answer_deferred_total";
    let unread = "origin_answer_unread_document_total";
    let before = (
        reported(deferred, "step_timeout").await,
        reported(deferred, "retry_removed").await,
        reported(unread, "pending").await,
        reported(unread, "retry_removed").await,
    );
    let dir = rig.cache_manager.get_cache_dir().to_path_buf();
    let holder = SlotHolder::hold(&dir, &key).await;
    let v2 = bytes::Bytes::from(vec![0x5a_u8; LEN]);
    rig.mock.put_bytes(path, v2.clone());
    rig.mock.set_etag("\"v2\"");
    let hits = rig.mock.hits(path);
    let (status, body) = rig
        .get(path, &[("cache-control", "no-store".to_string())])
        .await;
    let reached = rig.mock.hits(path) > hits;
    let pending_after = rig.cache_manager.write_stamp_pending(&key);
    let at_handoff = (
        reported(deferred, "step_timeout").await,
        reported(unread, "pending").await,
    );
    drop(holder);
    let landed = until_not_pending(&rig.cache_manager, &key).await;
    let at_landing = (
        reported(deferred, "retry_removed").await,
        reported(unread, "retry_removed").await,
    );
    let v1_gone = rig.entry(path).await.is_none();
    assert_eq!(
        (
            status.as_u16(),
            body == v2,
            reached,
            pending_after,
            landed,
            v1_gone
        ),
        (200, true, true, true, true, true),
        "fixture: (the no-store GET's status, served version two, reached S3, the key pending \
         after it, the retry landed, the volume no longer names version one)"
    );
    assert_eq!(
        (
            delta(at_handoff.0, before.0),
            delta(at_handoff.1, before.2),
            delta(at_landing.0, before.1),
            delta(at_landing.1, before.3),
        ),
        (Some(1), Some(0), Some(1), Some(0)),
        "reported after a step timeout: (deferred step_timeout at the handoff, unread-document \
         pending at the handoff, deferred retry_removed at the landing, unread-document \
         retry_removed at the landing); None means /metrics reports no such label"
    );
}

/// A key pending on this proxy only in the node-local log (a write's stamp spilled past the
/// in-memory bound) is read, and S3's answer names the version a peer's fill has published since:
/// the answer goes to a comparison retry that holds the key. While it holds it, a retry task
/// reloads the log, finding the write's record for that key. The comparison keeps the document,
/// as it names S3's version, but the write's stamp must still land: once it has, an older
/// write's store on another proxy sharing the volume cannot publish, so that proxy is not served
/// the older write. Red with the reload skipping a key a retry holds, where the write's record
/// waited in the log with no task to reload it, the older write's store published and the other
/// proxy was served its bytes. Vacuity traps: an adjacent value (the assertion reads the bytes
/// the other proxy is served after the older store, not the marker or a pending flag); a fixture
/// that never reaches the guard (the write spilled to the log, the peer's fill was served before,
/// the answer went to a retry that reached its gate, the reload ran while that retry held the
/// key, and the retry landed).
#[tokio::test]
async fn a_comparison_retry_holding_a_spilled_key_through_a_reload_leaves_the_writes_stamp_to_land()
{
    let _serial = serial_module_tests().await;
    let dir = tempfile::TempDir::new().unwrap();
    let log = tempfile::TempDir::new().unwrap();
    let key = "test-bucket/tt-spilled-compare";
    let busy = "test-bucket/tt-spilled-compare-busy";
    let a = Arc::new(setup(dir.path()).await);
    a.open_stamp_backlog(log.path());
    a.start_stamp_backlog_retries();
    let b = Arc::new(setup(dir.path()).await);
    // An older write acknowledged; its store has not run yet.
    let older = a
        .invalidate_for_write(key)
        .await
        .expect("fixture: the older write's stamp lands");
    // A newer write acknowledged on A: its stamp fails, and with the one task busy and no room
    // in the queue it waits in the log only.
    WRITE_STAMP_RETRY_MAX_TASKS_OVERRIDE.with(|c| c.set(Some(1)));
    crate::cache::WRITE_STAMP_OVERFLOW_MAX_BYTES_OVERRIDE.with(|c| c.set(Some(0)));
    let busy_gate = write_stamp_retry_gate::arm(busy);
    let busy_outcome = a.spawn_write_stamp_retry(busy);
    crate::metadata_lock_manager::forced_retry_exhaustion::arm(key, 1);
    let spilled = match a.invalidate_for_write(key).await {
        Ok(_) => None,
        Err(_) => Some(a.spawn_write_stamp_retry(key)),
    };
    crate::cache::WRITE_STAMP_OVERFLOW_MAX_BYTES_OVERRIDE.with(|c| c.set(None));
    WRITE_STAMP_RETRY_MAX_TASKS_OVERRIDE.with(|c| c.set(None));
    // Proxy B fills and publishes the newer write's version.
    let current = incompressible_body(74);
    let witness = b.capture_fill_witness(key).await;
    fill_v1(&b, key, &current, witness).await;
    consolidate(&b).await;
    let peer_served_before = served(&b, key).await == Some(current.clone());
    b.invalidate_metadata_cache(key).await;
    // A GET on A: S3 names the newer write's version.
    let key_gate = write_stamp_retry_gate::arm(key);
    let noted = a
        .note_origin_answer_while_pending(key, &version("\"v1\""))
        .await;
    let compare_reached =
        tokio::time::timeout(Duration::from_secs(10), key_gate.reached.notified())
            .await
            .is_ok();
    // The busy task lands, finds the queue empty and reloads the log.
    busy_gate.resume.notify_one();
    let scope = a.stamp_retry_scope();
    let tasks = || {
        lock_write_stamp_retries()
            .dirs
            .get(&scope)
            .map_or(0, |d| d.tasks)
    };
    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    while tasks() != 1 && tokio::time::Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let reloaded_while_held = tasks() == 1 && !a.write_stamp_pending(busy);
    key_gate.resume.notify_one();
    let landed = tokio::time::timeout(Duration::from_secs(30), key_gate.stamped.notified())
        .await
        .is_ok();
    let _ = until_not_pending(&a, key).await;
    // The older write's store, on B.
    let v0 = incompressible_body(75);
    let older_store = b
        .store_put_as_write_cached_range_guarded(
            key,
            &v0,
            "\"v0\"".to_string(),
            LM_V1.to_string(),
            None,
            std::collections::HashMap::new(),
            older,
        )
        .await;
    b.invalidate_metadata_cache(key).await;
    let peer_served_older = served(&b, key).await == Some(v0.clone());
    assert_eq!(
        (
            spilled,
            busy_outcome,
            peer_served_before,
            noted,
            compare_reached,
            reloaded_while_held,
            landed
        ),
        (
            Some(WriteStampRetry::Spilled),
            WriteStampRetry::Started,
            true,
            true,
            true,
            true,
            true
        ),
        "fixture: (the newer write's retry, the busy write's, the peer served the newer version, \
         the answer went to a retry, that retry reached its gate, the log was reloaded while it \
         held the key, the retry landed)"
    );
    assert!(
        !peer_served_older,
        "after the comparison retry landed, an older write's store on another proxy published \
         and that proxy is served the older write's bytes: the newer write's stamp never landed \
         (store {older_store:?})"
    );
}

/// A cached object whose `.meta` stays corrupt (text that never parses) is read by a GET: the
/// step judges the document as none, so the GET's fill goes on and its publish replaces the
/// document. A second GET is then answered from the cache with the object's bytes, without
/// reaching S3. Red with the step taking a corrupt document for an unreadable one, where the key
/// was held pending, the fill declined, and the second GET went to S3. Vacuity traps: an
/// adjacent value (the assertion reads the bytes the second GET is served and whether it reached
/// S3, not the heal counter or that the torn document is gone); a fixture that never reaches the
/// guard (the `.meta` must not parse before the first GET, and the first GET must reach S3 and
/// be served the object).
#[tokio::test]
async fn a_get_after_the_heal_of_a_corrupt_meta_is_served_the_object_from_the_cache() {
    use super::proxy_rig::{Rig, RigOptions, STEP};
    const LEN: usize = 4096;
    let rig = Rig::new(RigOptions::default()).await;
    let path = "/bucket/tt-corrupt-heal";
    let object = rig.seed_object(path, LEN).await;
    let key = Rig::cache_key(path);
    let bin = rig
        .disk
        .read()
        .await
        .get_new_range_file_path(&key, 0, LEN as u64 - 1);
    // Past the publish window, so the refill publishes on the same request.
    std::fs::File::options()
        .write(true)
        .open(&bin)
        .expect("open the cached range file")
        .set_modified(SystemTime::now() - Duration::from_secs(3600))
        .expect("age the cached range file");
    let meta = rig.disk.read().await.get_new_metadata_file_path(&key);
    std::fs::write(&meta, b"{ not a cache entry").expect("write .meta");
    rig.cache_manager.invalidate_metadata_cache(&key).await;
    let corrupt = std::fs::read_to_string(&meta)
        .ok()
        .and_then(|t| serde_json::from_str::<serde_json::Value>(&t).ok())
        .is_none();
    let hits = rig.mock.hits(path);
    let (first_status, first_body) = rig.get(path, &[]).await;
    let first_reached = rig.mock.hits(path) > hits;
    let refilled = || {
        std::fs::read_to_string(&meta)
            .ok()
            .and_then(|t| serde_json::from_str::<serde_json::Value>(&t).ok())
            .is_some_and(|m| {
                m["ranges"].as_array().is_some_and(|r| {
                    r.iter().any(|r| {
                        r["start"].as_u64() == Some(0) && r["end"].as_u64() == Some(LEN as u64 - 1)
                    })
                })
            })
    };
    let until = tokio::time::Instant::now() + STEP;
    while !refilled() && tokio::time::Instant::now() < until {
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let hits = rig.mock.hits(path);
    let (second_status, second_body) = rig.get(path, &[]).await;
    let second_reached = rig.mock.hits(path) > hits;
    assert_eq!(
        (corrupt, first_status, first_body == object, first_reached),
        (true, hyper::StatusCode::OK, true, true),
        "fixture: (the .meta does not parse, the first GET's status, served the object, reached \
         S3)"
    );
    assert_eq!(
        (second_status, second_body == object, second_reached),
        (hyper::StatusCode::OK, true, false),
        "after the heal: (the second GET's status, served the object, reached S3); reached S3 \
         means the corrupt document was not healed by the first GET's fill"
    );
}

/// Whether the key's `.meta` parses and lists `0..=len-1`.
fn lists_whole_object(meta: &std::path::Path, len: usize) -> bool {
    std::fs::read_to_string(meta)
        .ok()
        .and_then(|t| serde_json::from_str::<serde_json::Value>(&t).ok())
        .is_some_and(|m| {
            m["ranges"].as_array().is_some_and(|r| {
                r.iter().any(|r| {
                    r["start"].as_u64() == Some(0) && r["end"].as_u64() == Some(len as u64 - 1)
                })
            })
        })
}

/// A cached object's `.meta` is damaged (the legacy `CacheEntry` shape), and another proxy's heal
/// removes it while this proxy's answer step classifies it, after the step's own reads failed:
/// the step judges the key as having no document, so the GET's fill goes on and publishes. A
/// second GET is then answered from the cache without reaching S3, and a HEAD is answered with
/// the object's length. Red before the fix (the suite's `T28b`), where the classifier took the
/// removal for a write in flight, the step held the key pending and declined the fill, and its
/// retry removed the key, so the volume held no `.meta` and the second GET went to S3. Vacuity
/// traps:
/// an adjacent value (the assertion reads what the second GET and the HEAD receive, whether the
/// GET reached S3, and the document the volume holds, not a counter or a log line); a fixture
/// that never reaches the guard (the `.meta` must not parse before the first GET, the seam must
/// have removed it inside the classifier's retry window, and the first GET must reach S3 and be
/// served the object).
#[tokio::test]
async fn a_get_over_a_damaged_meta_another_proxy_removes_under_it_fills_the_key() {
    use super::proxy_rig::{Rig, RigOptions, AUTH, STEP};
    const LEN: usize = 4096;
    let rig = Rig::new(RigOptions::default()).await;
    let path = "/bucket/tt-legacy-removed-under-read";
    let object = rig.seed_object(path, LEN).await;
    let key = Rig::cache_key(path);
    let bin = rig
        .disk
        .read()
        .await
        .get_new_range_file_path(&key, 0, LEN as u64 - 1);
    // Past the publish window, as the removal of a damaged document leaves no marker newer than
    // the range file, so the refill publishes on the same request.
    std::fs::File::options()
        .write(true)
        .open(&bin)
        .expect("open the cached range file")
        .set_modified(SystemTime::now() - Duration::from_secs(3600))
        .expect("age the cached range file");
    let meta = rig.disk.read().await.get_new_metadata_file_path(&key);
    std::fs::write(
        &meta,
        format!("{{\"cache_key\":\"{key}\",\"body\":[1,2,3],\"is_put_cached\":false}}"),
    )
    .expect("write the legacy .meta");
    rig.cache_manager.invalidate_metadata_cache(&key).await;
    let damaged = std::fs::read_to_string(&meta)
        .ok()
        .and_then(|t| serde_json::from_str::<crate::cache_types::NewCacheMetadata>(&t).ok())
        .is_none();
    crate::disk_cache::classifier_removal_seam::arm(&meta);
    let hits = rig.mock.hits(path);
    let (first_status, first_body) = rig.get(path, &[]).await;
    let first_reached = rig.mock.hits(path) > hits;
    let removed_under_read = crate::disk_cache::classifier_removal_seam::fired(&meta);
    let until = tokio::time::Instant::now() + STEP;
    while !lists_whole_object(&meta, LEN) && tokio::time::Instant::now() < until {
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let rebuilt = lists_whole_object(&meta, LEN);
    let hits = rig.mock.hits(path);
    let (second_status, second_body) = rig.get(path, &[]).await;
    let second_reached = rig.mock.hits(path) > hits;
    let (head_status, head_headers, _) = rig
        .send_to_host(
            &rig.mock_host,
            "HEAD",
            path,
            &[("authorization", AUTH.to_string())],
            bytes::Bytes::new(),
        )
        .await;
    let head_length = head_headers
        .get("content-length")
        .and_then(|v| v.to_str().ok())
        .map(str::to_string);
    assert_eq!(
        (
            damaged,
            removed_under_read,
            first_status,
            first_body == object,
            first_reached
        ),
        (true, true, hyper::StatusCode::OK, true, true),
        "fixture: (the .meta does not parse, the seam removed it inside the classifier's retry \
         window, the first GET's status, served the object, reached S3)"
    );
    assert_eq!(
        (
            rebuilt,
            second_status,
            second_body == object,
            second_reached,
            head_status,
            head_length
        ),
        (
            true,
            hyper::StatusCode::OK,
            true,
            false,
            hyper::StatusCode::OK,
            Some(LEN.to_string())
        ),
        "after a GET over a damaged .meta another proxy removed under it: (the volume's .meta \
         lists the object, the second GET's status, served the object, reached S3, the HEAD's \
         status and Content-Length); no .meta and reached S3 mean the first GET's fill declined"
    );
}

/// The answer step's unread arm, reached for a key whose document could not be read, declines
/// the GET's fill and hands the key to its retry. When the document has since vanished, the
/// retry removes the key and stamps its write-order marker (`.wtok`). That marker does not defer
/// the key's next fill: the next GET reaches S3 and its fill publishes (its range file predates
/// the marker, so the publish replaces it), and a GET after that is answered from the cache. So
/// the decline costs the key one more miss and no more. Vacuity traps: an adjacent value (the
/// assertion reads whether each GET reached S3, the bytes it was served, and the document and
/// marker the volume holds, not a counter or a log line); a fixture that never reaches the guard
/// (the key must be pending right after the step, so the arm declined and handed it on, and the
/// marker must have moved once the retry settled, so the retry removed and stamped the key).
#[tokio::test]
async fn the_next_get_fills_a_key_whose_unread_document_vanished_and_was_stamped() {
    use super::proxy_rig::{etag_of, Rig, RigOptions, DEFAULT_LAST_MODIFIED, STEP};
    let _serial = serial_module_tests().await;
    const LEN: usize = 4096;
    let rig = Rig::new(RigOptions::default()).await;
    let path = "/bucket/tt-unread-vanished-next-fill";
    let object = rig.seed_object(path, LEN).await;
    let key = Rig::cache_key(path);
    let meta = rig.disk.read().await.get_new_metadata_file_path(&key);
    let marker_before = rig.marker(path).await;
    std::fs::remove_file(&meta).expect("remove the .meta");
    rig.cache_manager.invalidate_metadata_cache(&key).await;
    let etag = etag_of(path);
    let _ = rig
        .cache_manager
        .act_on_unread_document(
            &key,
            OriginAnswer::Version {
                etag: &etag,
                last_modified: Some(DEFAULT_LAST_MODIFIED),
            },
        )
        .await;
    let pending_after_step = rig.cache_manager.write_stamp_pending(&key);
    let settled = until_not_pending(&rig.cache_manager, &key).await;
    let marker_after = rig.marker(path).await;
    let hits = rig.mock.hits(path);
    let (first_status, first_body) = rig.get(path, &[]).await;
    let first_reached = rig.mock.hits(path) > hits;
    let until = tokio::time::Instant::now() + STEP;
    while !lists_whole_object(&meta, LEN) && tokio::time::Instant::now() < until {
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let rebuilt = lists_whole_object(&meta, LEN);
    let hits = rig.mock.hits(path);
    let (second_status, second_body) = rig.get(path, &[]).await;
    let second_reached = rig.mock.hits(path) > hits;
    assert_eq!(
        (
            pending_after_step,
            settled,
            marker_after.is_some() && marker_after != marker_before
        ),
        (true, true, true),
        "fixture: (the key pending after the unread arm, the retry settled, the marker stamped \
         by the retry's removal)"
    );
    assert_eq!(
        (
            first_status,
            first_body == object,
            first_reached,
            rebuilt,
            second_status,
            second_body == object,
            second_reached
        ),
        (
            hyper::StatusCode::OK,
            true,
            true,
            true,
            hyper::StatusCode::OK,
            true,
            false
        ),
        "after the retry stamped the key: (the next GET's status, served the object, reached S3, \
         the volume's .meta lists the object, the GET after it: status, served the object, \
         reached S3); no .meta means the marker deferred the next fill"
    );
}
/// Client GETs of `path`, every 25 ms from `from` until past the removal's budget: for each, its
/// status, whether it was served `v1` and whether it was served `v2`; when the first started,
/// after `from`; and how many reached S3.
async fn gets_through_the_removal(
    rig: &super::proxy_rig::Rig,
    path: &str,
    from: std::time::Instant,
    v1: &[u8],
    v2: &[u8],
) -> (Vec<(u16, bool, bool)>, Option<Duration>, usize) {
    let hits_before = rig.mock.hits(path);
    let mut first_started = None;
    let mut reads = Vec::new();
    while from.elapsed() < crate::cache::ORIGIN_ANSWER_STEP_BUDGET + Duration::from_millis(500) {
        first_started.get_or_insert_with(|| from.elapsed());
        let (status, body) = rig.get(path, &[]).await;
        reads.push((status.as_u16(), body == v1, body == v2));
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    (reads, first_started, rig.mock.hits(path) - hits_before)
}
/// A step-timeout key (S3's answer, naming version two, handed to the key's retry as an answer
/// step past its budget hands it, `spawn_origin_retry(.., true)`) whose retry fails its first
/// four attempts at the slot lock while a write waits in the queue gives way to the write, and
/// with no share of the untracked set for origin keys it is dropped and removed without a
/// comparison. `/metrics` counts that removal under `cache.origin_answer_deferred_total`'s
/// `dropped`, and `cache.origin_answer_unread_document_total`'s `removed` does not move. Red on
/// the base, where the answer's cause was erased before the count, so the removal was counted as
/// an unreadable document's `removed` and the key got no deferred outcome. Vacuity traps: an
/// adjacent value (the assertion reads the counters by name from the metrics the proxy reports,
/// not the module's atomics); a fixture that never reaches the guard (the deferred retry and the
/// held write each started, the waiting write was queued, the retry reached its gate, the drop
/// was counted, the retry never settled by comparison, every retry landed, and the volume no
/// longer names version one).
#[tokio::test]
async fn a_step_timeout_key_whose_retry_gives_way_and_is_dropped_is_counted_as_deferred_dropped() {
    use super::proxy_rig::{Rig, RigOptions};
    let _serial = serial_module_tests().await;
    const LEN: usize = 4096;
    let rig = Rig::new(RigOptions::default()).await;
    let path = "/bucket/tt-step-timeout-give-way";
    rig.seed_object(path, LEN).await;
    let key = Rig::cache_key(path);
    let write_held = "bucket/tt-step-timeout-give-way-write-held";
    let write_waiting = "bucket/tt-step-timeout-give-way-write-waiting";
    let manager = Arc::clone(&rig.cache_manager);
    rig.metrics
        .write()
        .await
        .set_cache_manager(Arc::clone(&manager));
    let reported = |metric: &'static str, outcome: &'static str| {
        let metrics = Arc::clone(&rig.metrics);
        async move {
            let m = metrics.read().await.collect_metrics().await;
            serde_json::to_value(&m).ok()?["cache"][metric][outcome].as_u64()
        }
    };
    let delta = |after: Option<u64>, before: Option<u64>| Some(after? - before?);
    let deferred = "origin_answer_deferred_total";
    let unread = "origin_answer_unread_document_total";
    let before = (
        reported(deferred, "dropped").await,
        reported(unread, "removed").await,
    );
    let compared_before = {
        let t = origin_answer_deferred_totals();
        t.kept + t.retry_removed
    };
    let v2 = bytes::Bytes::from(vec![0x5a_u8; LEN]);
    rig.mock.put_bytes(path, v2);
    rig.mock.set_etag("\"v2\"");
    let gate_key = write_stamp_retry_gate::arm(&key);
    let gate_held = write_stamp_retry_gate::arm(write_held);
    WRITE_STAMP_RETRY_MAX_TASKS_OVERRIDE.with(|c| c.set(Some(2)));
    let handed =
        manager.spawn_origin_retry(&key, Some(UnreadAnswer::Version("v2".to_string())), true);
    let held_write = manager.spawn_write_stamp_retry(write_held);
    let waiting = manager.spawn_write_stamp_retry(write_waiting);
    WRITE_STAMP_RETRY_MAX_TASKS_OVERRIDE.with(|c| c.set(None));
    let reached = tokio::time::timeout(Duration::from_secs(10), gate_key.reached.notified())
        .await
        .is_ok();
    crate::metadata_lock_manager::forced_retry_exhaustion::arm(&key, 4);
    WRITE_STAMP_UNTRACKED_MAX_BYTES_OVERRIDE.with(|c| c.set(Some(0)));
    let stamp_deferred_before = origin_change_stamp_deferred_total();
    gate_key.resume.notify_one();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    while origin_change_stamp_deferred_total() == stamp_deferred_before
        && tokio::time::Instant::now() < deadline
    {
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
    let dropped = origin_change_stamp_deferred_total() > stamp_deferred_before;
    WRITE_STAMP_UNTRACKED_MAX_BYTES_OVERRIDE.with(|c| c.set(None));
    crate::metadata_lock_manager::forced_retry_exhaustion::arm(&key, 0);
    gate_key.resume.notify_one();
    gate_held.resume.notify_one();
    let settled = [
        until_not_pending(&manager, &key).await,
        until_not_pending(&manager, write_held).await,
        until_not_pending(&manager, write_waiting).await,
    ];
    let compared = {
        let t = origin_answer_deferred_totals();
        t.kept + t.retry_removed > compared_before
    };
    let v1_gone = rig.entry(path).await.is_none();
    let after = (
        reported(deferred, "dropped").await,
        reported(unread, "removed").await,
    );
    assert_eq!(
        (handed, held_write, waiting, reached, dropped, compared, settled, v1_gone),
        (
            WriteStampRetry::Started,
            WriteStampRetry::Started,
            WriteStampRetry::Queued,
            true,
            true,
            false,
            [true, true, true],
            true
        ),
        "fixture: (the deferred retry, the held write, the waiting write, the deferred retry \
         reached its gate, the drop counted, the retry settled by comparison, the key's, the \
         held write's and the waiting write's retries landed, the volume no longer names version \
         one)"
    );
    assert_eq!(
        (delta(after.0, before.0), delta(after.1, before.1)),
        (Some(1), Some(0)),
        "reported after a step-timeout key's retry gave way and was dropped: (deferred dropped, \
         unread-document removed); unread-document removed 1 means a step-timeout key was \
         counted as an unreadable document, None means /metrics reports no such label"
    );
}
/// An unread key's retry (S3 named version two) panics at its pick-up, so its task is dropped
/// holding the key (`WriteStampRetryTask::drop`), and with no share of the untracked set for
/// origin keys the key is dropped. A dropped unread key is never compared, so it is removed;
/// another process holds the key's slot lock, so that removal runs for its whole budget and then
/// hands the key to a stamp retry. Every GET of the key on this proxy from the drop through the
/// removal's budget goes to S3 and is served version two; none is served version one from the
/// volume. Red with the removal's hold released before the removal ran, where the GETs inside the
/// removal's budget were served version one. Vacuity traps: an adjacent value (the assertion
/// reads the bytes each client GET is served and whether it reached S3, not the pending state or
/// a counter); a fixture that never reaches the guard (the retry started and reached its gate,
/// its task's drop was counted, the retry never settled by comparison, the first GET started
/// inside the removal's budget and the GETs ran past it, and the key's retry landed).
#[tokio::test]
async fn lock_held_an_unread_key_whose_retry_task_ends_early_and_is_dropped_is_never_served_from_the_volume(
) {
    use super::proxy_rig::{Rig, RigOptions};
    let _serial = serial_module_tests().await;
    const LEN: usize = 4096;
    let rig = Rig::new(RigOptions::default()).await;
    let path = "/bucket/tt-unread-task-drop";
    let v1 = rig.seed_object(path, LEN).await;
    let key = Rig::cache_key(path);
    let manager = Arc::clone(&rig.cache_manager);
    let dir = manager.get_cache_dir().to_path_buf();
    let v2 = bytes::Bytes::from(vec![0x5a_u8; LEN]);
    rig.mock.put_bytes(path, v2.clone());
    rig.mock.set_etag("\"v2\"");
    let gate_key = write_stamp_retry_gate::arm(&key);
    let unread = manager.spawn_unread_document_retry(&key, UnreadAnswer::Version("v2".to_string()));
    let reached = tokio::time::timeout(Duration::from_secs(10), gate_key.reached.notified())
        .await
        .is_ok();
    crate::cache::write_stamp_retry_panic::arm(&key);
    let holder = SlotHolder::hold(&dir, &key).await;
    WRITE_STAMP_UNTRACKED_MAX_BYTES_OVERRIDE.with(|c| c.set(Some(0)));
    let deferred_before = origin_change_stamp_deferred_total();
    let retry_removed_before = origin_answer_unread_document_totals().retry_removed;
    gate_key.resume.notify_one();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    while origin_change_stamp_deferred_total() == deferred_before
        && tokio::time::Instant::now() < deadline
    {
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
    let dropped_at = std::time::Instant::now();
    let dropped = origin_change_stamp_deferred_total() > deferred_before;
    let compared = origin_answer_unread_document_totals().retry_removed > retry_removed_before;
    let (reads, first_started, reached_s3) =
        gets_through_the_removal(&rig, path, dropped_at, &v1, &v2).await;
    WRITE_STAMP_UNTRACKED_MAX_BYTES_OVERRIDE.with(|c| c.set(None));
    drop(holder);
    // The key's gate stays armed until a retry of the key lands: the stamp retry its removal
    // handed it to meets it too.
    gate_key.resume.notify_one();
    let settled = until_not_pending(&manager, &key).await;
    let (later_status, later_body) = rig.get(path, &[]).await;
    let first_in_budget =
        first_started.is_some_and(|t| t < crate::cache::ORIGIN_ANSWER_STEP_BUDGET);
    assert_eq!(
        (unread, reached, dropped, compared, first_in_budget, settled),
        (WriteStampRetry::Started, true, true, false, true, true),
        "fixture: (the unread retry, it reached its gate, its task's drop counted, the retry \
         settled by comparison, the first GET started inside the removal's budget, the key's \
         retry landed); first GET at {first_started:?}"
    );
    let served_v1 = reads.iter().filter(|r| r.1).count();
    let served_v2 = reads.iter().filter(|r| r.0 == 200 && r.2).count();
    assert_eq!(
        (
            served_v1,
            served_v2,
            reached_s3,
            later_status.as_u16(),
            later_body == v2
        ),
        (0, reads.len(), reads.len(), 200, true),
        "GETs after an unread key's retry task ended early and the key was dropped, while its \
         removal could not take the lock: (served version one, served version two, reached S3, \
         then a GET once the retry landed: status, served version two); served version one means \
         the key was servable from the volume before its removal landed: reads {reads:?}"
    );
}
/// No retry can hold the key when an answer step past its budget hands S3's answer (version two)
/// to it (`hand_answer_to_retry`'s `WriteStampRetry::Dropped` arm: no retry task and no share of
/// the untracked set for origin keys), so its removal is started in the background; another
/// process holds the key's slot lock, so that removal runs for its whole budget and then hands
/// the key to a stamp retry. Every GET of the key on this proxy from the handoff through the
/// removal's budget goes to S3 and is served version two; none is served version one from the
/// volume. Red with the removal's hold released before the removal ran, where the GETs inside
/// the removal's budget were served version one. Vacuity traps: an adjacent value (the assertion
/// reads the bytes each client GET is served and whether it reached S3, not the pending state or
/// a counter); a fixture that never reaches the guard (the drop was counted under
/// `origin_answer_deferred_total`'s `dropped`, the first GET started inside the removal's budget
/// and the GETs ran past it, and the key's retry landed).
#[tokio::test]
async fn lock_held_a_step_timeout_answer_no_retry_can_hold_is_never_served_from_the_volume() {
    use super::proxy_rig::{Rig, RigOptions};
    let _serial = serial_module_tests().await;
    const LEN: usize = 4096;
    let rig = Rig::new(RigOptions::default()).await;
    let path = "/bucket/tt-step-timeout-dropped";
    let v1 = rig.seed_object(path, LEN).await;
    let key = Rig::cache_key(path);
    let manager = Arc::clone(&rig.cache_manager);
    let dir = manager.get_cache_dir().to_path_buf();
    let v2 = bytes::Bytes::from(vec![0x5a_u8; LEN]);
    rig.mock.put_bytes(path, v2.clone());
    rig.mock.set_etag("\"v2\"");
    let holder = SlotHolder::hold(&dir, &key).await;
    WRITE_STAMP_RETRY_MAX_TASKS_OVERRIDE.with(|c| c.set(Some(0)));
    WRITE_STAMP_UNTRACKED_MAX_BYTES_OVERRIDE.with(|c| c.set(Some(0)));
    let dropped_before = origin_answer_deferred_totals().dropped;
    manager
        .hand_origin_answer_to_retry(&key, &version("v2"))
        .await;
    let handed_at = std::time::Instant::now();
    WRITE_STAMP_RETRY_MAX_TASKS_OVERRIDE.with(|c| c.set(None));
    let dropped = origin_answer_deferred_totals().dropped > dropped_before;
    let (reads, first_started, reached_s3) =
        gets_through_the_removal(&rig, path, handed_at, &v1, &v2).await;
    WRITE_STAMP_UNTRACKED_MAX_BYTES_OVERRIDE.with(|c| c.set(None));
    drop(holder);
    let settled = until_not_pending(&manager, &key).await;
    let (later_status, later_body) = rig.get(path, &[]).await;
    let first_in_budget =
        first_started.is_some_and(|t| t < crate::cache::ORIGIN_ANSWER_STEP_BUDGET);
    assert_eq!(
        (dropped, first_in_budget, settled),
        (true, true, true),
        "fixture: (the handoff counted as deferred dropped, the first GET started inside the \
         removal's budget, the key's retry landed); first GET at {first_started:?}"
    );
    let served_v1 = reads.iter().filter(|r| r.1).count();
    let served_v2 = reads.iter().filter(|r| r.0 == 200 && r.2).count();
    assert_eq!(
        (
            served_v1,
            served_v2,
            reached_s3,
            later_status.as_u16(),
            later_body == v2
        ),
        (0, reads.len(), reads.len(), 200, true),
        "GETs after a step-timeout answer no retry could hold, while its removal could not take \
         the lock: (served version one, served version two, reached S3, then a GET once the retry \
         landed: status, served version two); served version one means the key was servable \
         from the volume before its removal landed: reads {reads:?}"
    );
}

/// A step-timeout key (S3's answer, naming version two, handed to the key's retry as an answer
/// step past its budget hands it, `spawn_origin_retry(.., true)`) whose retry panics at its
/// pick-up, so its task is dropped holding the key (`WriteStampRetryTask::drop`), and with no
/// share of the untracked set for origin keys the key is dropped and removed without a
/// comparison. `/metrics` counts that removal under `cache.origin_answer_deferred_total`'s
/// `dropped`, and `cache.origin_answer_unread_document_total`'s `removed` does not move. Red on
/// the base, where the task's drop erased the answer's cause before the count, so the removal was
/// counted as an unreadable document's `removed`. Vacuity traps: an adjacent value (the
/// assertion reads the counters by name from the metrics the proxy reports, not the module's
/// atomics); a fixture that never reaches the guard (the deferred retry started and reached its
/// gate, its task's drop was counted, the retry never settled by comparison, the key's removal
/// landed, and the volume no longer names version one).
#[tokio::test]
async fn a_step_timeout_key_whose_retry_task_ends_early_and_is_dropped_is_counted_as_deferred_dropped(
) {
    use super::proxy_rig::{Rig, RigOptions};
    let _serial = serial_module_tests().await;
    const LEN: usize = 4096;
    let rig = Rig::new(RigOptions::default()).await;
    let path = "/bucket/tt-step-timeout-task-drop";
    rig.seed_object(path, LEN).await;
    let key = Rig::cache_key(path);
    let manager = Arc::clone(&rig.cache_manager);
    rig.metrics
        .write()
        .await
        .set_cache_manager(Arc::clone(&manager));
    let reported = |metric: &'static str, outcome: &'static str| {
        let metrics = Arc::clone(&rig.metrics);
        async move {
            let m = metrics.read().await.collect_metrics().await;
            serde_json::to_value(&m).ok()?["cache"][metric][outcome].as_u64()
        }
    };
    let delta = |after: Option<u64>, before: Option<u64>| Some(after? - before?);
    let deferred = "origin_answer_deferred_total";
    let unread = "origin_answer_unread_document_total";
    let before = (
        reported(deferred, "dropped").await,
        reported(unread, "removed").await,
    );
    let compared_before = {
        let t = origin_answer_deferred_totals();
        t.kept + t.retry_removed
    };
    let v2 = bytes::Bytes::from(vec![0x5a_u8; LEN]);
    rig.mock.put_bytes(path, v2);
    rig.mock.set_etag("\"v2\"");
    let gate_key = write_stamp_retry_gate::arm(&key);
    let handed =
        manager.spawn_origin_retry(&key, Some(UnreadAnswer::Version("v2".to_string())), true);
    let reached = tokio::time::timeout(Duration::from_secs(10), gate_key.reached.notified())
        .await
        .is_ok();
    crate::cache::write_stamp_retry_panic::arm(&key);
    WRITE_STAMP_UNTRACKED_MAX_BYTES_OVERRIDE.with(|c| c.set(Some(0)));
    let stamp_deferred_before = origin_change_stamp_deferred_total();
    gate_key.resume.notify_one();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    while origin_change_stamp_deferred_total() == stamp_deferred_before
        && tokio::time::Instant::now() < deadline
    {
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
    let dropped = origin_change_stamp_deferred_total() > stamp_deferred_before;
    WRITE_STAMP_UNTRACKED_MAX_BYTES_OVERRIDE.with(|c| c.set(None));
    // The key's gate stays armed until a retry of the key lands.
    gate_key.resume.notify_one();
    let settled = until_not_pending(&manager, &key).await;
    let compared = {
        let t = origin_answer_deferred_totals();
        t.kept + t.retry_removed > compared_before
    };
    let v1_gone = rig.entry(path).await.is_none();
    let after = (
        reported(deferred, "dropped").await,
        reported(unread, "removed").await,
    );
    assert_eq!(
        (handed, reached, dropped, compared, settled, v1_gone),
        (WriteStampRetry::Started, true, true, false, true, true),
        "fixture: (the deferred retry, it reached its gate, its task's drop counted, the retry \
         settled by comparison, the key's removal landed, the volume no longer names version one)"
    );
    assert_eq!(
        (delta(after.0, before.0), delta(after.1, before.1)),
        (Some(1), Some(0)),
        "reported after a step-timeout key's retry task ended early and the key was dropped: \
         (deferred dropped, unread-document removed); unread-document removed 1 means a \
         step-timeout key was counted as an unreadable document, None means /metrics reports no \
         such label"
    );
}
/// An answer step whose own lookup could not read the key's document (its `.meta` reads empty,
/// a transient error, twice) gets S3's `404`, so it removes the key without a comparison.
/// Another process holds the key's slot lock, so the removal is still waiting for it when the
/// step is cut off, as the answer step's budget cuts it off, and S3's answer goes to the key's
/// retry (`hand_origin_answer_to_retry`). `/metrics` counts that answer once, under
/// `cache.origin_answer_deferred_total`'s `step_timeout`; `cache.origin_answer_unread_document_total`'s
/// `removed` does not move, as the removal it counts never returned. Red on the base, where
/// `removed` was counted before the removal ran, so the one answer was counted under both. The
/// step is cut off at 300 ms rather than at its 1 second budget, so it is cut off inside the
/// removal and not at the removal's own 1 second budget. Vacuity traps: an adjacent value (the
/// assertion reads the counters by name from the metrics the proxy reports, not the module's
/// atomics); a fixture that never reaches the guard (the step's own read of the document fails,
/// the step neither reread it nor found it corrupt, so it took the unreadable-document arm, whose
/// `404` case begins with the removal; the step was cut off; the key was pending after the
/// handoff; once the lock was released the retry landed and the volume no longer holds the
/// `.meta`).
#[tokio::test]
async fn lock_held_an_unread_keys_removal_cut_off_by_the_step_budget_is_counted_once_as_step_timeout(
) {
    use super::proxy_rig::{Rig, RigOptions};
    let _serial = serial_module_tests().await;
    const LEN: usize = 4096;
    const CUT_OFF: Duration = Duration::from_millis(300);
    let rig = Rig::new(RigOptions::default()).await;
    let path = "/bucket/tt-unread-removal-cut-off";
    rig.seed_object(path, LEN).await;
    let key = Rig::cache_key(path);
    let manager = Arc::clone(&rig.cache_manager);
    let dir = manager.get_cache_dir().to_path_buf();
    rig.metrics
        .write()
        .await
        .set_cache_manager(Arc::clone(&manager));
    let reported = |metric: &'static str, outcome: &'static str| {
        let metrics = Arc::clone(&rig.metrics);
        async move {
            let m = metrics.read().await.collect_metrics().await;
            serde_json::to_value(&m).ok()?["cache"][metric][outcome].as_u64()
        }
    };
    let delta = |after: Option<u64>, before: Option<u64>| Some(after? - before?);
    let deferred = "origin_answer_deferred_total";
    let unread = "origin_answer_unread_document_total";
    let before = (
        reported(deferred, "step_timeout").await,
        reported(unread, "removed").await,
        reported(unread, "reread").await,
        reported(unread, "corrupt").await,
    );
    // An empty read: the transient error the classifier retries, not a corrupt document.
    let meta_path = manager.get_new_metadata_file_path(&key);
    manager.invalidate_metadata_cache(&key).await;
    std::fs::write(&meta_path, b"").expect("fixture: tear the .meta");
    let read_fails = manager.metadata_cached_unjudged(&key).await.is_err();
    let holder = SlotHolder::hold(&dir, &key).await;
    rig.mock.remove(path);
    let cut_off = crate::cache::with_request_documents(async {
        let cut_off = tokio::time::timeout(
            CUT_OFF,
            manager.act_on_origin_answer(&key, &FillWitness::unestablished(), OriginAnswer::Gone),
        )
        .await
        .is_err();
        if cut_off {
            manager
                .hand_origin_answer_to_retry(&key, &OriginAnswer::Gone)
                .await;
        }
        cut_off
    })
    .await;
    let pending_after = manager.write_stamp_pending(&key);
    let at_handoff = (
        reported(deferred, "step_timeout").await,
        reported(unread, "removed").await,
        reported(unread, "reread").await,
        reported(unread, "corrupt").await,
    );
    drop(holder);
    let landed = until_not_pending(&manager, &key).await;
    let meta_gone = !meta_path.exists();
    let after_landing = reported(unread, "removed").await;
    assert_eq!(
        (
            read_fails,
            delta(at_handoff.2, before.2),
            delta(at_handoff.3, before.3),
            cut_off,
            pending_after,
            landed,
            meta_gone
        ),
        (true, Some(0), Some(0), true, true, true, true),
        "fixture: (the step's own read of the .meta fails, unread-document reread, \
         unread-document corrupt, the step was cut off inside the removal, the key pending after \
         the handoff, the key's retry landed, the volume no longer holds the .meta)"
    );
    assert_eq!(
        (
            delta(at_handoff.0, before.0),
            delta(at_handoff.1, before.1),
            delta(after_landing, before.1)
        ),
        (Some(1), Some(0), Some(0)),
        "reported after an unread key's removal was cut off by the step's budget: (deferred \
         step_timeout, unread-document removed at the handoff, unread-document removed once the \
         retry landed); removed 1 means the one answer was counted under both counters, None \
         means /metrics reports no such label"
    );
}

/// Whether a `.meta` for `key` is on the volume now.
async fn meta_on_volume(rig: &super::proxy_rig::Rig, key: &str) -> bool {
    rig.disk
        .read()
        .await
        .get_new_metadata_file_path(key)
        .exists()
}
/// A plain client HEAD of `path`: its status and `ETag`.
async fn client_head(rig: &super::proxy_rig::Rig, path: &str) -> (u16, Option<String>) {
    let (status, headers, _) = rig
        .send_to_host(
            &rig.mock_host,
            "HEAD",
            path,
            &[("authorization", super::proxy_rig::AUTH.to_string())],
            bytes::Bytes::new(),
        )
        .await;
    let etag = headers
        .get("etag")
        .and_then(|v| v.to_str().ok())
        .map(str::to_string);
    (status.as_u16(), etag)
}
/// What the window under a held slot lock showed: every sample of (the key pending on this
/// proxy, a `.meta` on the volume), and every client read as (`GET` or `HEAD`, status, served
/// version one: its bytes for a GET, its `ETag` for a HEAD).
struct Window {
    samples: Vec<(bool, bool)>,
    reads: Vec<(&'static str, u16, bool)>,
}
impl Window {
    /// Samples in which the key was pending nowhere on this proxy while a `.meta` was on the
    /// volume.
    fn unpending_with_meta(&self) -> usize {
        self.samples.iter().filter(|(p, m)| !*p && *m).count()
    }
    fn served_v1(&self) -> usize {
        self.reads.iter().filter(|r| r.2).count()
    }
}
/// For `span`: a sample every 20 ms, and a client GET then a HEAD of `path` every 100 ms, with a
/// sample after each.
async fn through_the_window(
    rig: &super::proxy_rig::Rig,
    path: &str,
    key: &str,
    v1: &[u8],
    span: Duration,
) -> Window {
    let v1_etag = super::proxy_rig::etag_of(path);
    let manager = &rig.cache_manager;
    let mut window = Window {
        samples: Vec::new(),
        reads: Vec::new(),
    };
    let start = std::time::Instant::now();
    let mut last_read: Option<std::time::Instant> = None;
    while start.elapsed() < span {
        window.samples.push((
            manager.write_stamp_pending(key),
            meta_on_volume(rig, key).await,
        ));
        if last_read.is_none_or(|t| t.elapsed() >= Duration::from_millis(100)) {
            last_read = Some(std::time::Instant::now());
            let (status, body) = rig.get(path, &[]).await;
            window.reads.push(("GET", status.as_u16(), body == v1));
            window.samples.push((
                manager.write_stamp_pending(key),
                meta_on_volume(rig, key).await,
            ));
            let (status, etag) = client_head(rig, path).await;
            window
                .reads
                .push(("HEAD", status, etag.as_deref() == Some(v1_etag.as_str())));
            window.samples.push((
                manager.write_stamp_pending(key),
                meta_on_volume(rig, key).await,
            ));
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    window
}
/// Wait until `origin_change_stamp_deferred_total` reaches `at_least`.
async fn until_drops(at_least: u64) -> bool {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    while origin_change_stamp_deferred_total() < at_least && tokio::time::Instant::now() < deadline
    {
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    origin_change_stamp_deferred_total() >= at_least
}
/// A key pending on this proxy only while an answer step judges another request's origin
/// (`CacheManager::hold_pending_while_judged`, as the pending-stamp bypass takes it for a bucket
/// it has not judged), when no retry can hold S3's answer: half the retry tasks are busy (one of
/// two, held at its gate) and origin keys have no share of the untracked set left
/// (`WriteStampRetry::Dropped`). The recorded origin's answer, acted on at its headers
/// (`HttpProxy::act_on_origin_answer_at_headers`), is handed over as for a pending key. Naming
/// the cached version, the copy is compared and kept, so a later GET is served from the cache;
/// naming another version (the control), it is removed and a later GET reaches S3. Red before
/// this change, where the handoff's `Dropped` arm removed the copy without a comparison although
/// S3 named it. Vacuity traps: an adjacent value (the assertion reads the volume once the key
/// stops pending and what a later GET is served, never a counter or a log line); a fixture that
/// never reaches the guard (the busy task started and reached its gate, the key was pending
/// before the step only through the judging hold, the step declined, and the drop was counted).
#[tokio::test]
async fn a_recorded_origins_answer_for_a_key_pending_only_while_judged_is_compared_when_no_retry_can_hold_it(
) {
    use super::proxy_rig::{Rig, RigOptions};
    let _serial = serial_module_tests().await;
    const LEN: usize = 4096;
    let mut results = Vec::new();
    for (tag, same) in [("same", true), ("other", false)] {
        let rig = Rig::new(RigOptions::default()).await;
        let path = format!("/bucket/tt-judged-only-{tag}");
        let v1 = rig.seed_object(&path, LEN).await;
        let key = Rig::cache_key(&path);
        let manager = Arc::clone(&rig.cache_manager);
        let v2 = bytes::Bytes::from(vec![0x5a_u8; LEN]);
        let answer_etag = if same {
            super::proxy_rig::etag_of(&path)
        } else {
            rig.mock.put_bytes(&path, v2.clone());
            rig.mock.set_etag("\"v2\"");
            "\"v2\"".to_string()
        };
        let busy = format!("bucket/tt-judged-only-{tag}-busy");
        let busy_gate = write_stamp_retry_gate::arm(&busy);
        WRITE_STAMP_RETRY_MAX_TASKS_OVERRIDE.with(|c| c.set(Some(2)));
        WRITE_STAMP_UNTRACKED_MAX_BYTES_OVERRIDE.with(|c| c.set(Some(0)));
        let busy_outcome = manager.spawn_write_stamp_retry(&busy);
        let busy_reached =
            tokio::time::timeout(Duration::from_secs(10), busy_gate.reached.notified())
                .await
                .is_ok();
        let unpending_before = !manager.write_stamp_pending(&key);
        let judging = manager.hold_pending_while_judged(&key);
        let pending_before = manager.write_stamp_pending(&key);
        let drops_before = origin_change_stamp_deferred_total();
        let mut headers = std::collections::HashMap::new();
        headers.insert("etag".to_string(), answer_etag);
        let (_, declined) = crate::http_proxy::HttpProxy::act_on_origin_answer_at_headers(
            &manager,
            &key,
            FillWitness::unestablished(),
            hyper::StatusCode::OK,
            &headers,
            None,
            None,
        )
        .await;
        let dropped = origin_change_stamp_deferred_total() > drops_before;
        drop(judging);
        let settled = until_not_pending(&manager, &key).await;
        let meta_after = meta_on_volume(&rig, &key).await;
        WRITE_STAMP_UNTRACKED_MAX_BYTES_OVERRIDE.with(|c| c.set(None));
        WRITE_STAMP_RETRY_MAX_TASKS_OVERRIDE.with(|c| c.set(None));
        busy_gate.resume.notify_one();
        let busy_landed = until_not_pending(&manager, &busy).await;
        let hits = rig.mock.hits(&path);
        let (status, body) = rig.get(&path, &[]).await;
        let later = (
            status.as_u16(),
            body == v1,
            body == v2,
            rig.mock.hits(&path) > hits,
        );
        assert_eq!(
            (
                busy_outcome,
                busy_reached,
                unpending_before,
                pending_before,
                declined,
                dropped,
                settled,
                busy_landed
            ),
            (
                WriteStampRetry::Started,
                true,
                true,
                true,
                true,
                true,
                true,
                true
            ),
            "fixture: (the busy write's retry, it reached its gate, the key not pending before \
             the judging hold, pending with it, the step declined, the drop counted, the key \
             stopped pending, the busy write's retry landed) for {tag}"
        );
        results.push((tag, meta_after, later));
    }
    assert_eq!(
        results,
        vec![
            ("same", true, (200, true, false, false)),
            ("other", false, (200, false, true, true)),
        ],
        "(answer, a .meta on the volume once the key stopped pending, a later GET as (status, \
         served version one, served version two, reached S3)); same false means a request from \
         another origin, judged meanwhile, led to this origin's copy being removed although S3 \
         named it"
    );
}
/// A removal cut at the answer step's budget, through a detached caller. Half the retry tasks are busy (one of
/// two, held at its gate) and origin keys have no share of the untracked set left, so no retry
/// can hold a key S3 showed replaced (`WriteStampRetry::Dropped`). Another process holds the
/// key's slot lock. A `no-store` GET answered with version two runs out of the answer step's
/// budget, and `hand_answer_to_retry`'s `Dropped` arm starts the removal in the background,
/// which is cut at the same 1 s budget, and its stamp retry is dropped again. That removal must
/// still land once the lock is free: the key is pending on this proxy until it has, so at no
/// sample is it pending nowhere while a `.meta` is on the volume, no client GET or HEAD in the
/// window is served version one, and once the key stops pending no `.meta` remains. Red before
/// this change, where the cut released the key with version one on the volume, and the GETs
/// after the cut were answered version one from the cache. Vacuity traps: an adjacent value (the
/// assertion reads the pending state and the volume together at each sample, the bytes and ETag
/// each client read is served, and the volume once the key stops pending, never a counter or a
/// log line); a fixture that never reaches the guard (the busy task started and reached its
/// gate, the GET reached S3 and was served version two, the handoff counted as `dropped`, and
/// the second drop, the re-spawn after the background removal's cut, counted before the window
/// ends).
#[tokio::test]
async fn lock_held_a_dropped_keys_background_removal_outlasts_the_answer_step_budget() {
    use super::proxy_rig::{Rig, RigOptions};
    let _serial = serial_module_tests().await;
    const LEN: usize = 4096;
    let rig = Rig::new(RigOptions::default()).await;
    let path = "/bucket/tt-cut-detached";
    let v1 = rig.seed_object(path, LEN).await;
    let key = Rig::cache_key(path);
    let primed = client_head(&rig, path).await;
    let busy = "bucket/tt-cut-detached-busy";
    let manager = Arc::clone(&rig.cache_manager);
    let dir = manager.get_cache_dir().to_path_buf();
    let v2 = bytes::Bytes::from(vec![0x5a_u8; LEN]);
    rig.mock.put_bytes(path, v2.clone());
    rig.mock.set_etag("\"v2\"");
    let busy_gate = write_stamp_retry_gate::arm(busy);
    WRITE_STAMP_RETRY_MAX_TASKS_OVERRIDE.with(|c| c.set(Some(2)));
    WRITE_STAMP_UNTRACKED_MAX_BYTES_OVERRIDE.with(|c| c.set(Some(0)));
    let busy_outcome = manager.spawn_write_stamp_retry(busy);
    let busy_reached = tokio::time::timeout(Duration::from_secs(10), busy_gate.reached.notified())
        .await
        .is_ok();
    let holder = SlotHolder::hold(&dir, &key).await;
    let drops_before = origin_change_stamp_deferred_total();
    let handed_before = origin_answer_deferred_totals().dropped;
    let hits = rig.mock.hits(path);
    let (status, body) = rig
        .get(path, &[("cache-control", "no-store".to_string())])
        .await;
    let driver = (status.as_u16(), body == v2, rig.mock.hits(path) > hits);
    let handed_dropped = origin_answer_deferred_totals().dropped > handed_before;
    let recut = until_drops(drops_before + 2).await;
    let window = through_the_window(&rig, path, &key, &v1, Duration::from_millis(500)).await;
    drop(holder);
    let settled = until_not_pending(&manager, &key).await;
    let meta_after = meta_on_volume(&rig, &key).await;
    WRITE_STAMP_UNTRACKED_MAX_BYTES_OVERRIDE.with(|c| c.set(None));
    WRITE_STAMP_RETRY_MAX_TASKS_OVERRIDE.with(|c| c.set(None));
    busy_gate.resume.notify_one();
    let busy_landed = until_not_pending(&manager, busy).await;
    let (later_status, later_body) = rig.get(path, &[]).await;
    let later_head = client_head(&rig, path).await;
    assert_eq!(
        (
            primed.0,
            busy_outcome,
            busy_reached,
            driver,
            handed_dropped,
            recut,
            settled,
            busy_landed
        ),
        (
            200,
            WriteStampRetry::Started,
            true,
            (200, true, true),
            true,
            true,
            true,
            true
        ),
        "fixture: (the priming HEAD's status, the busy write's retry, it reached its gate, the \
         no-store GET as (status, served version two, reached S3), the handoff counted as \
         dropped, the background removal's re-spawn dropped, the key stopped pending, the busy \
         write's retry landed)"
    );
    assert_eq!(
        (
            window.unpending_with_meta(),
            window.served_v1(),
            meta_after,
            later_status.as_u16(),
            later_body == v2,
            later_head,
        ),
        (0, 0, false, 200, true, (200, Some("\"v2\"".to_string()))),
        "after a dropped key's background removal was cut at the answer step's budget: \
         (samples with the key pending nowhere and a .meta on the volume, client reads served \
         version one, a .meta on the volume once the key stopped pending, a later GET's status, \
         it served version two, a later HEAD as (status, ETag)); samples {:?}, reads {:?}",
        window.samples,
        window.reads
    );
}
/// A removal cut at the answer step's budget, through a direct response-path caller: the HEAD revalidation of
/// a write-expired entry (`revalidate_write_expired_head`), answered `404`, which removes the
/// entry through `invalidate_after_origin_change` on the HEAD's own response path. Half the
/// retry tasks are busy and origin keys have no share of the untracked set left, and another
/// process holds the key's slot lock, so the removal is cut at the answer step's 1 s budget and
/// its stamp retry is dropped. The removal must still land once the lock is free: at no sample
/// after the cut is the key pending nowhere while a `.meta` is on the volume, no client GET or
/// HEAD in the window is served version one, and once the key stops pending no `.meta`
/// remains. Red before this change, where the cut released the key with the deleted object's `.meta`
/// on the volume. The window's reads cannot be served version one on either tree (the entry is
/// write-expired, so every read asks S3 first); the samples are the discriminating column.
/// Vacuity traps: an adjacent value (the assertion reads the pending state and the volume
/// together at each sample, and what each client read is served, never a counter or a log line);
/// a fixture that never reaches the guard (the entry was write-expired with its `.meta` on the
/// volume, the busy task started and reached its gate, the HEAD reached S3 and got `404`, its
/// removal's drop was counted and no answer step handed an answer over, so the cut was the
/// direct caller's).
#[tokio::test]
async fn lock_held_a_direct_removal_cut_at_the_budget_and_dropped_still_lands() {
    use super::proxy_rig::{Rig, RigOptions};
    let _serial = serial_module_tests().await;
    const LEN: usize = 4096;
    let rig = Rig::new(RigOptions::default()).await;
    let path = "/bucket/tt-cut-direct";
    let v1 = rig.seed_object(path, LEN).await;
    let key = Rig::cache_key(path);
    let manager = Arc::clone(&rig.cache_manager);
    let dir = manager.get_cache_dir().to_path_buf();
    manager
        .expire_for_write(&key, "PUT")
        .await
        .expect("fixture: expire the entry as a write S3 answered 5xx does");
    let expired = manager
        .get_metadata_from_disk(&key)
        .await
        .ok()
        .flatten()
        .is_some_and(|m| m.is_write_expired());
    rig.mock.remove(path);
    let busy = "bucket/tt-cut-direct-busy";
    let busy_gate = write_stamp_retry_gate::arm(busy);
    WRITE_STAMP_RETRY_MAX_TASKS_OVERRIDE.with(|c| c.set(Some(2)));
    WRITE_STAMP_UNTRACKED_MAX_BYTES_OVERRIDE.with(|c| c.set(Some(0)));
    let busy_outcome = manager.spawn_write_stamp_retry(busy);
    let busy_reached = tokio::time::timeout(Duration::from_secs(10), busy_gate.reached.notified())
        .await
        .is_ok();
    let holder = SlotHolder::hold(&dir, &key).await;
    let drops_before = origin_change_stamp_deferred_total();
    let handed_before = origin_answer_deferred_totals();
    let hits = rig.mock.hits(path);
    let driver = client_head(&rig, path).await;
    let reached = rig.mock.hits(path) > hits;
    let cut = until_drops(drops_before + 1).await;
    let handed_after = origin_answer_deferred_totals();
    let no_handoff = (handed_after.step_timeout, handed_after.dropped)
        == (handed_before.step_timeout, handed_before.dropped);
    let window = through_the_window(&rig, path, &key, &v1, Duration::from_millis(500)).await;
    drop(holder);
    let settled = until_not_pending(&manager, &key).await;
    let meta_after = meta_on_volume(&rig, &key).await;
    WRITE_STAMP_UNTRACKED_MAX_BYTES_OVERRIDE.with(|c| c.set(None));
    WRITE_STAMP_RETRY_MAX_TASKS_OVERRIDE.with(|c| c.set(None));
    busy_gate.resume.notify_one();
    let busy_landed = until_not_pending(&manager, busy).await;
    let (later_status, _) = rig.get(path, &[]).await;
    let later_head = client_head(&rig, path).await;
    assert_eq!(
        (
            expired,
            busy_outcome,
            busy_reached,
            driver,
            reached,
            cut,
            no_handoff,
            settled,
            busy_landed
        ),
        (
            true,
            WriteStampRetry::Started,
            true,
            (404, None),
            true,
            true,
            true,
            true,
            true
        ),
        "fixture: (the entry write-expired, the busy write's retry, it reached its gate, the HEAD \
         as (status, ETag), it reached S3, its removal's stamp retry dropped, no answer step \
         handed over, the key stopped pending, the busy write's retry landed)"
    );
    assert_eq!(
        (
            window.unpending_with_meta(),
            window.served_v1(),
            meta_after,
            later_status.as_u16(),
            later_head.0
        ),
        (0, 0, false, 404, 404),
        "after a HEAD's removal of a deleted object was cut at the answer step's budget and \
         dropped: (samples with the key pending nowhere and a .meta on the volume, client reads \
         served version one, a .meta on the volume once the key stopped pending, a later GET's \
         status, a later HEAD's status); samples {:?}, reads {:?}",
        window.samples,
        window.reads
    );
}
/// A key pending on this proxy only while an answer step judges another request's origin, when no
/// retry can hold S3's answer (half the retry tasks busy, one of two held at its gate, and no
/// untracked share left: `WriteStampRetry::Dropped`), is compared in the background with that
/// answer (`CacheManager::settle_judged_only`). Another process holds the key's slot lock, so the
/// comparison waits. Meanwhile the object is overwritten and a second GET's S3 answer names
/// version two. Once the lock is free the comparison reads version one's document, which names
/// the first answer; the second answer differs, so version one must not be kept: once the key
/// stops pending no `.meta` names version one, and a later GET receives version two. Red before
/// this change, where the removal hold made the second answer stand down and the comparison kept
/// version one. Vacuity traps: an adjacent value (the volume and a later GET's bytes, never a
/// counter or a log line); a fixture that never reaches the guard (the busy task reached its
/// gate, the first answer's step declined with the key still pending after the judging hold
/// dropped, and the second GET reached S3 and received version two).
#[tokio::test]
async fn a_later_answer_naming_another_version_during_a_judged_only_comparison_removes_the_copy() {
    use super::proxy_rig::{etag_of, Rig, RigOptions};
    let _serial = serial_module_tests().await;
    const LEN: usize = 4096;
    let rig = Rig::new(RigOptions::default()).await;
    let path = "/bucket/tt-judged-only-later";
    let v1 = rig.seed_object(path, LEN).await;
    let key = Rig::cache_key(path);
    let manager = Arc::clone(&rig.cache_manager);
    let dir = manager.get_cache_dir().to_path_buf();
    let busy = "bucket/tt-judged-only-later-busy";
    let busy_gate = write_stamp_retry_gate::arm(busy);
    WRITE_STAMP_RETRY_MAX_TASKS_OVERRIDE.with(|c| c.set(Some(2)));
    WRITE_STAMP_UNTRACKED_MAX_BYTES_OVERRIDE.with(|c| c.set(Some(0)));
    let busy_outcome = manager.spawn_write_stamp_retry(busy);
    let busy_reached = tokio::time::timeout(Duration::from_secs(10), busy_gate.reached.notified())
        .await
        .is_ok();
    let holder = SlotHolder::hold(&dir, &key).await;
    let judging = manager.hold_pending_while_judged(&key);
    let mut headers = std::collections::HashMap::new();
    headers.insert("etag".to_string(), etag_of(path));
    let (_, declined) = crate::http_proxy::HttpProxy::act_on_origin_answer_at_headers(
        &manager,
        &key,
        FillWitness::unestablished(),
        hyper::StatusCode::OK,
        &headers,
        None,
        None,
    )
    .await;
    drop(judging);
    let pending_after_first = manager.write_stamp_pending(&key);
    let v2 = bytes::Bytes::from(vec![0x5a_u8; LEN]);
    rig.mock.put_bytes(path, v2.clone());
    rig.mock.set_etag("\"v2\"");
    let hits = rig.mock.hits(path);
    let (status, body) = rig.get(path, &[]).await;
    let second = (status.as_u16(), body == v2, rig.mock.hits(path) > hits);
    drop(holder);
    let settled = until_not_pending(&manager, &key).await;
    let v1_meta = rig
        .entry(path)
        .await
        .is_some_and(|m| m.object_metadata.etag == etag_of(path));
    WRITE_STAMP_UNTRACKED_MAX_BYTES_OVERRIDE.with(|c| c.set(None));
    WRITE_STAMP_RETRY_MAX_TASKS_OVERRIDE.with(|c| c.set(None));
    busy_gate.resume.notify_one();
    let busy_landed = until_not_pending(&manager, busy).await;
    let (later_status, later_body) = rig.get(path, &[]).await;
    assert_eq!(
        (
            busy_outcome,
            busy_reached,
            declined,
            pending_after_first,
            second,
            settled,
            busy_landed
        ),
        (
            WriteStampRetry::Started,
            true,
            true,
            true,
            (200, true, true),
            true,
            true
        ),
        "fixture: (the busy write's retry, it reached its gate, the first answer's step declined, \
         the key pending after the judging hold dropped, the second GET as (status, received \
         version two, reached S3), the key stopped pending, the busy write's retry landed)"
    );
    assert_eq!(
        (
            v1_meta,
            later_status.as_u16(),
            later_body == v1,
            later_body == v2
        ),
        (false, 200, false, true),
        "(a .meta naming version one once the key stopped pending, a later GET as (status, \
         received version one, received version two)): an answer naming version two arrived \
         during the comparison, so version one must not stay cached"
    );
}
