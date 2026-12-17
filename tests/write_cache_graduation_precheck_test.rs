//! The write-cache graduation pre-check on the GET path, with two proxies on one volume.
//!
//! `CacheManager::refresh_write_cache_ttl` runs on every cached GET before the freshness
//! verdict. Its unlocked pre-check is answered from the GET's own document
//! (`preloaded_metadata`, a RAM copy up to `metadata_cache.refresh_interval` old), and from a
//! disk read only when the GET loaded none. The decision is taken under the key's slot lock
//! from a re-read `.meta`, and both mainline freshness verdicts read the disk `.meta`. These
//! tests drive a real `HttpProxy` (this proxy) and a second `CacheManager` on the same cache
//! directory (the peer), and read each proxy's graduation debit from its own size
//! accumulator's write-cache delta, the figure `debit_graduation` moves. The rig runs no
//! consolidation cycle, so nothing flushes those deltas during a test.
//!
//! The `.meta` opens one cached GET makes, and the key's metadata slot-lock file opens (one per
//! `try_acquire_lock`), are counted with an inotify watch on the file's directory.
#[path = "common/proxy_rig.rs"]
mod proxy_rig;

use std::collections::HashMap;
use std::ffi::CString;
use std::os::unix::ffi::OsStrExt;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use hyper::StatusCode;
use proxy_rig::{Rig, RigOptions};
use s3_proxy::cache::{CacheEvictionAlgorithm, CacheManager};
use s3_proxy::config::Config;

const LEN: usize = 8192;
const V2_ETAG: &str = "\"peer-staged-v2\"";
const LAST_MODIFIED: &str = "Wed, 01 Jan 2026 00:00:00 GMT";

/// A second proxy's cache manager on `dir`, built and initialised the way the rig builds its own.
async fn peer_manager(dir: &Path, get_ttl: Duration) -> Arc<CacheManager> {
    let mut config = Config::default();
    config.cache.cache_dir = dir.to_path_buf();
    config.cache.write_cache_enabled = true;
    config.cache.read_cache_enabled = true;
    config.cache.get_ttl = get_ttl;
    config.cache.head_ttl = Duration::from_secs(3600);
    let c = &config.cache;
    let peer = Arc::new(CacheManager::new_with_shared_storage(
        c.cache_dir.clone(),
        c.max_cache_size,
        CacheEvictionAlgorithm::TinyLFU,
        config.compression.threshold,
        false,
        c.get_ttl,
        c.head_ttl,
        c.put_ttl,
        c.actively_remove_cached_data,
        c.shared_storage.clone(),
        c.write_cache_percent,
        c.write_cache_enabled,
        c.incomplete_upload_ttl,
        c.metadata_cache.clone(),
        c.eviction_trigger_percent,
        c.eviction_target_percent,
        c.read_cache_enabled,
        c.bucket_settings_staleness_threshold,
        c.compression_batch_size,
        c.evaluate_conditions_from_cache,
        c.ram_cache_flush_interval,
        config.connection_pool.upstream_first_byte_timeout,
    ));
    // Brings the peer's journal components (and its size accumulator) into existence.
    let _ = peer.create_configured_disk_cache_manager();
    peer.initialize().await.expect("peer init");
    peer
}

/// The manager's unflushed write-cache delta: credits minus debits since the last flush.
async fn wc_delta(m: &CacheManager) -> i64 {
    m.get_journal_consolidator()
        .await
        .expect("a wired consolidator")
        .size_accumulator()
        .current_write_cache_delta()
}

/// Fold this proxy's pending fill of `key` into its `.meta`, bounded.
async fn fold_fill(rig: &Rig, key: &str) {
    let consolidator = rig.cache_manager.get_journal_consolidator().await.unwrap();
    let until = tokio::time::Instant::now() + proxy_rig::STEP;
    loop {
        let _ = consolidator.consolidate_object(key).await;
        let listed = rig.cache_manager.get_new_metadata_file_path(key).exists()
            && rig
                .cache_manager
                .get_metadata_from_disk(key)
                .await
                .ok()
                .flatten()
                .is_some_and(|m| !m.ranges.is_empty());
        if listed {
            return;
        }
        assert!(tokio::time::Instant::now() < until, "no .meta for {key}");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

/// The peer stages `data` as a write-cached PUT of `key`, as the PUT path does it. Returns the
/// staged bytes the `.meta` records.
async fn peer_stage(peer: &CacheManager, key: &str, data: &[u8], etag: &str) -> u64 {
    peer.invalidate_cache_unified_for_operation(key, "PUT")
        .await
        .expect("peer invalidation");
    peer.store_put_as_write_cached_range(
        key,
        data,
        etag.to_string(),
        LAST_MODIFIED.to_string(),
        None,
        HashMap::new(),
    )
    .await
    .expect("peer staging");
    let meta = peer
        .get_metadata_from_disk(key)
        .await
        .unwrap()
        .expect("staged .meta");
    assert!(
        meta.object_metadata.is_write_cached,
        "the peer's PUT is staged"
    );
    meta.staged_compressed_size()
}

async fn disk_is_staged(rig: &Rig, key: &str) -> bool {
    rig.cache_manager
        .get_metadata_from_disk(key)
        .await
        .unwrap()
        .expect(".meta")
        .object_metadata
        .is_write_cached
}

/// A peer stages a new version after this proxy loaded its RAM entry; this proxy GETs it under
/// `get_ttl: 0`.
///
/// - The verdict judges the peer's staged version: the revalidation carries its ETag. A verdict
///   moved to `preloaded_metadata` would send the older version's.
/// - No graduation debit on that GET: this proxy's RAM copy says "not staged", and the staged
///   bytes stay counted (the peer's credit, no debit anywhere).
/// - Once the RAM entry is older than `metadata_cache.refresh_interval`, the next GET loads the
///   staged document, graduates, and this proxy debits the staged bytes once.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn peer_stages_after_ram_load_verdict_reads_disk_and_graduation_waits_for_refresh() {
    let rig = Rig::new(RigOptions {
        consolidate: false,
        compression: false,
        get_ttl: Duration::ZERO,
        ..RigOptions::default()
    })
    .await;
    let path = "/bucket/precheck-peer-stages";
    let key = Rig::cache_key(path);
    let v1 = rig.mock.put(path, LEN);
    let v1_etag = proxy_rig::etag_of(path);
    let (status, body) = rig.get(path, &[]).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body, v1);
    fold_fill(&rig, &key).await;
    // This proxy's RAM entry: the read-cached v1.
    let ram = rig
        .cache_manager
        .get_metadata_cached(&key)
        .await
        .unwrap()
        .expect("v1 document");
    assert_eq!(ram.object_metadata.etag, v1_etag);
    assert!(!ram.object_metadata.is_write_cached);
    let a0 = wc_delta(&rig.cache_manager).await;

    let peer = peer_manager(rig.dir.path(), Duration::ZERO).await;
    let v2 = Bytes::from(vec![0xa5u8; LEN]);
    rig.mock.put_bytes(path, v2.clone());
    rig.mock.set_etag(V2_ETAG);
    rig.mock.set_honour_if_none_match(true);
    let staged = peer_stage(&peer, &key, &v2, V2_ETAG).await;
    assert!(staged > 0, "fixture: the peer staged bytes");
    assert_eq!(
        wc_delta(&peer).await,
        staged as i64,
        "the peer credited its staging"
    );
    // Fixture: this proxy's RAM copy still names v1, not staged.
    let ram = rig.cache_manager.get_metadata_cached(&key).await.unwrap();
    assert_eq!(
        ram.as_ref().map(|m| m.object_metadata.etag.clone()),
        Some(v1_etag.clone()),
        "fixture: this proxy's RAM entry is still v1"
    );
    let inm_before = rig.mock.if_none_match(path).len();

    let (status, body) = rig.get(path, &[]).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body, v2, "the GET serves the peer's version");
    let inm = rig.mock.if_none_match(path);
    assert!(
        inm.len() > inm_before,
        "the GET under get_ttl 0 went to the origin"
    );
    // The GET's origin requests: the verdict's revalidation, then whatever the serve forwards.
    let sent: Vec<Option<String>> = inm[inm_before..].to_vec();
    assert!(
        sent.iter().any(|e| e.as_deref() == Some(V2_ETAG))
            && !sent.iter().any(|e| e.as_deref() == Some(v1_etag.as_str())),
        "the verdict judged the peer's staged version (its ETag was revalidated, v1's was not); sent: {sent:?}"
    );
    assert_eq!(
        wc_delta(&rig.cache_manager).await,
        a0,
        "no graduation debit on the GET whose RAM copy said not staged"
    );
    assert!(
        disk_is_staged(&rig, &key).await,
        "the object is still staged on disk after that GET"
    );
    assert_eq!(
        wc_delta(&peer).await,
        staged as i64,
        "the staged bytes are still counted"
    );

    let refresh = Config::default().cache.metadata_cache.refresh_interval;
    tokio::time::sleep(refresh + Duration::from_millis(500)).await;
    let (status, body) = rig.get(path, &[]).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body, v2);
    assert_eq!(
        wc_delta(&rig.cache_manager).await,
        a0 - staged as i64,
        "the first GET after refresh_interval graduated and debited the staged bytes once"
    );
    assert!(!disk_is_staged(&rig, &key).await, "graduated on disk");
    assert_eq!(
        wc_delta(&peer).await + wc_delta(&rig.cache_manager).await - a0,
        0,
        "one credit and one debit across both proxies"
    );
}

/// A peer graduates the object after this proxy loaded it into RAM as staged; this proxy GETs
/// it. The locked re-read finds it graduated, so this proxy takes no second debit.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn peer_graduates_after_ram_load_one_debit_across_both_proxies() {
    let rig = Rig::new(RigOptions {
        consolidate: false,
        compression: false,
        get_ttl: Duration::from_secs(3600),
        ..RigOptions::default()
    })
    .await;
    let path = "/bucket/precheck-peer-graduates";
    let key = Rig::cache_key(path);
    let data = Bytes::from(vec![0x3cu8; LEN]);
    rig.mock.put_bytes(path, data.clone());
    let peer = peer_manager(rig.dir.path(), Duration::from_secs(3600)).await;
    let staged = peer_stage(&peer, &key, &data, &proxy_rig::etag_of(path)).await;
    assert!(staged > 0, "fixture: the peer staged bytes");
    let ram = rig
        .cache_manager
        .get_metadata_cached(&key)
        .await
        .unwrap()
        .expect("staged document");
    assert!(
        ram.object_metadata.is_write_cached,
        "fixture: RAM says staged"
    );
    let a0 = wc_delta(&rig.cache_manager).await;

    assert!(
        peer.refresh_write_cache_ttl(&key, None).await.unwrap(),
        "the peer graduates"
    );
    assert_eq!(wc_delta(&peer).await, 0, "the peer's credit and debit");
    // Fixture: the peer's graduation landed before this proxy's GET, and RAM still says staged.
    assert!(
        !disk_is_staged(&rig, &key).await,
        "fixture: graduated on disk"
    );
    let ram = rig.cache_manager.get_metadata_cached(&key).await.unwrap();
    assert!(
        ram.is_some_and(|m| m.object_metadata.is_write_cached),
        "fixture: this proxy's RAM entry still says staged"
    );

    let slots = SlotOpens::watch(&rig, &key);
    let (status, body) = rig.get(path, &[]).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body, data);
    assert_eq!(
        rig.mock.hits(path),
        0,
        "fixture: served from the cache, so the GET reached the graduation pre-check"
    );
    assert_eq!(
        wc_delta(&rig.cache_manager).await,
        a0,
        "this proxy took no second debit for bytes the peer already graduated"
    );
    assert!(
        slots.drain().await >= 1,
        "fixture: the GET took the slot lock for the locked re-check"
    );

    // The refusal found the RAM copy stale, so the next GET does not take the lock again.
    let (status, body) = rig.get(path, &[]).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body, data);
    assert_eq!(rig.mock.hits(path), 0, "fixture: a cache hit");
    assert_eq!(
        slots.drain().await,
        0,
        "slot-lock opens on the GET after the refusal (graduated by a concurrent writer)"
    );
}

/// This proxy graduates an object on a GET whose RAM copy said staged. The later GETs within
/// `metadata_cache.refresh_interval` take no slot lock: the graduation left no staged RAM copy
/// behind for their pre-check to read.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn own_graduation_leaves_no_staged_ram_copy_for_later_gets() {
    let rig = Rig::new(RigOptions {
        consolidate: false,
        compression: false,
        get_ttl: Duration::from_secs(3600),
        ..RigOptions::default()
    })
    .await;
    let path = "/bucket/precheck-own-graduation";
    let key = Rig::cache_key(path);
    let data = Bytes::from(vec![0x6bu8; LEN]);
    rig.mock.put_bytes(path, data.clone());
    let staged = peer_stage(&rig.cache_manager, &key, &data, &proxy_rig::etag_of(path)).await;
    assert!(staged > 0, "fixture: staged bytes");
    let ram = rig
        .cache_manager
        .get_metadata_cached(&key)
        .await
        .unwrap()
        .expect("staged document");
    assert!(
        ram.object_metadata.is_write_cached,
        "fixture: RAM says staged"
    );
    let a0 = wc_delta(&rig.cache_manager).await;
    let slots = SlotOpens::watch(&rig, &key);

    let (status, body) = rig.get(path, &[]).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body, data);
    assert_eq!(rig.mock.hits(path), 0, "fixture: a cache hit");
    assert_eq!(
        wc_delta(&rig.cache_manager).await,
        a0 - staged as i64,
        "fixture: this GET graduated and debited the staged bytes"
    );
    assert!(
        !disk_is_staged(&rig, &key).await,
        "fixture: graduated on disk"
    );
    assert!(
        slots.drain().await >= 1,
        "fixture: the graduating GET took the slot lock"
    );

    for _ in 0..4 {
        let (status, body) = rig.get(path, &[]).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body, data);
    }
    assert_eq!(rig.mock.hits(path), 0, "fixture: cache hits");
    assert_eq!(
        slots.drain().await,
        0,
        "slot-lock opens across 4 GETs after this proxy's own graduation"
    );
    assert_eq!(
        wc_delta(&rig.cache_manager).await,
        a0 - staged as i64,
        "no further debit"
    );
}

/// Opens of `key`'s metadata slot-lock file: `try_acquire_lock` opens it once per attempt.
struct SlotOpens {
    counter: OpenCounter,
    name: String,
}

impl SlotOpens {
    fn watch(rig: &Rig, key: &str) -> Self {
        let slot = s3_proxy::metadata_lock_manager::slot_lock_path(rig.dir.path(), key);
        let dir = slot.parent().unwrap();
        // The slot directory is created on the first acquisition; the watch needs it now.
        std::fs::create_dir_all(dir).unwrap();
        let counter = OpenCounter::watch(dir);
        let name = slot.file_name().unwrap().to_str().unwrap().to_string();
        counter.drain(&name);
        Self { counter, name }
    }

    /// Opens since the last call, after the blocking pool has had a moment to finish.
    async fn drain(&self) -> usize {
        tokio::time::sleep(Duration::from_millis(200)).await;
        self.counter.drain(&self.name)
    }
}

/// Counts the opens of one file name in one directory (`IN_OPEN` events).
struct OpenCounter {
    fd: i32,
}

impl OpenCounter {
    fn watch(dir: &Path) -> Self {
        let c = CString::new(dir.as_os_str().as_bytes()).unwrap();
        // SAFETY: plain libc calls on a path we own; the fd is closed in Drop.
        let fd = unsafe { libc::inotify_init1(libc::IN_NONBLOCK | libc::IN_CLOEXEC) };
        assert!(fd >= 0, "inotify_init1");
        // The close events keep consecutive opens of one file from being merged into one event
        // (inotify coalesces identical unread events).
        let mask = libc::IN_OPEN | libc::IN_CLOSE_NOWRITE | libc::IN_CLOSE_WRITE;
        // SAFETY: as above.
        let wd = unsafe { libc::inotify_add_watch(fd, c.as_ptr(), mask) };
        assert!(wd >= 0, "inotify_add_watch");
        Self { fd }
    }

    /// Opens of `name` since the last call.
    fn drain(&self, name: &str) -> usize {
        let mut count = 0;
        let mut buf = vec![0u8; 64 * 1024];
        loop {
            // SAFETY: reading into a buffer we own, of its length.
            let n = unsafe { libc::read(self.fd, buf.as_mut_ptr().cast(), buf.len()) };
            if n <= 0 {
                return count;
            }
            let mut off = 0usize;
            let header = std::mem::size_of::<libc::inotify_event>();
            while off + header <= n as usize {
                // SAFETY: the kernel wrote a whole event at `off`.
                let ev: libc::inotify_event =
                    unsafe { std::ptr::read_unaligned(buf.as_ptr().add(off).cast()) };
                let name_bytes = &buf[off + header..off + header + ev.len as usize];
                let end = name_bytes
                    .iter()
                    .position(|b| *b == 0)
                    .unwrap_or(name_bytes.len());
                if ev.mask & libc::IN_OPEN != 0 && &name_bytes[..end] == name.as_bytes() {
                    count += 1;
                }
                off += header + ev.len as usize;
            }
        }
    }
}

impl Drop for OpenCounter {
    fn drop(&mut self) {
        // SAFETY: closing the fd this struct opened.
        unsafe { libc::close(self.fd) };
    }
}

/// The `.meta` opens of one cached GET of a read-cached object whose RAM entry is fresh.
async fn meta_opens_per_cached_get(range: Option<&str>, fill_whole: bool) -> usize {
    let rig = Rig::new(RigOptions {
        consolidate: false,
        compression: false,
        get_ttl: Duration::from_secs(3600),
        ..RigOptions::default()
    })
    .await;
    let path = match (range.is_some(), fill_whole) {
        (false, _) => "/bucket/meta-reads-full",
        (true, false) => "/bucket/meta-reads-range",
        (true, true) => "/bucket/meta-reads-range-of-whole",
    };
    let key = Rig::cache_key(path);
    let data = rig.mock.put(path, LEN);
    let headers: Vec<(&str, String)> = range
        .map(|r| ("range", r.to_string()))
        .into_iter()
        .collect();
    let fill_headers = if fill_whole {
        Vec::new()
    } else {
        headers.clone()
    };
    let (status, _) = rig.get(path, &fill_headers).await;
    assert!(status.is_success());
    fold_fill(&rig, &key).await;
    // Warm: one cached GET loads the RAM entry.
    let (status, _) = rig.get(path, &headers).await;
    assert!(status.is_success());
    let hits = rig.mock.hits(path);
    let meta = rig.cache_manager.get_new_metadata_file_path(&key);
    let counter = OpenCounter::watch(meta.parent().unwrap());
    let name = meta.file_name().unwrap().to_str().unwrap().to_string();
    counter.drain(&name);
    let (status, body) = rig.get(path, &headers).await;
    assert!(status.is_success());
    match range {
        Some(_) => assert_eq!(body, data.slice(0..1024)),
        None => assert_eq!(body, data),
    }
    assert_eq!(rig.mock.hits(path), hits, "fixture: a cache hit");
    // Opens are reported once the file is opened; give the blocking pool a moment to finish.
    tokio::time::sleep(Duration::from_millis(200)).await;
    counter.drain(&name)
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn meta_opens_per_cached_full_object_get() {
    let opens = meta_opens_per_cached_get(None, true).await;
    eprintln!("W1023 .meta opens per cached full-object GET: {opens}");
    assert!(opens >= 1, "the verdict reads the disk .meta");
    assert!(
        opens <= 4,
        "at most 4 .meta opens per cached full-object GET (3.0.8: 5); got {opens}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn meta_opens_per_cached_range_get() {
    let opens = meta_opens_per_cached_get(Some("bytes=0-1023"), false).await;
    eprintln!("W1023 .meta opens per cached range GET: {opens}");
    assert!(opens >= 1, "the verdict reads the disk .meta");
    assert!(
        opens <= 4,
        "at most 4 .meta opens per cached range GET (3.0.8: 5); got {opens}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn meta_opens_per_cached_range_get_of_whole_object() {
    let opens = meta_opens_per_cached_get(Some("bytes=0-1023"), true).await;
    eprintln!("W1023 .meta opens per cached range GET of a whole cached object: {opens}");
    assert!(opens >= 1, "the verdict reads the disk .meta");
}

/// The fill-visibility figures `/metrics` reports for this proxy.
async fn fill_visibility(
    mm: &s3_proxy::metrics::MetricsManager,
) -> s3_proxy::metrics::FillVisibilityMetrics {
    mm.collect_metrics()
        .await
        .fill_visibility
        .expect("fill_visibility on /metrics")
}

/// A whole-object GET-miss fill that this proxy's fill-visibility tracker records, then the fold
/// that writes the key's `.meta`: the tracker drops the entry as `Folded`
/// (`fill_visibility.dropped_folded_total`), not as `Invalidated`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn fold_of_a_tracked_fill_counts_dropped_folded() {
    let rig = Rig::new(RigOptions {
        consolidate: false,
        compression: false,
        get_ttl: Duration::from_secs(3600),
        ..RigOptions::default()
    })
    .await;
    // The wiring `HttpProxy` does at start, which the rig does not: without it the fold's
    // `.meta` write reaches no `CacheManager` and nothing but the fold drops the entry.
    rig.cache_manager.set_cache_manager_in_consolidator().await;
    let mut mm = s3_proxy::metrics::MetricsManager::new();
    mm.set_cache_manager(Arc::clone(&rig.cache_manager));
    let path = "/bucket/tracked-fill-folded";
    let key = Rig::cache_key(path);
    let data = rig.mock.put(path, LEN);
    let (status, body) = rig.get(path, &[]).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body, data);
    // The fill commits after the response ends; wait for the tracker to record it.
    let until = tokio::time::Instant::now() + proxy_rig::STEP;
    loop {
        let fv = fill_visibility(&mm).await;
        if fv.recorded_total >= 1 && fv.entries >= 1 {
            break;
        }
        assert!(
            tokio::time::Instant::now() < until,
            "fixture: the tracker never recorded the fill (recorded_total {}, entries {})",
            fv.recorded_total,
            fv.entries
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let meta = rig.cache_manager.get_new_metadata_file_path(&key);
    assert!(!meta.exists(), "fixture: no .meta before the fold");
    let before = fill_visibility(&mm).await;
    rig.cache_manager
        .get_journal_consolidator()
        .await
        .unwrap()
        .consolidate_object(&key)
        .await
        .expect("fold");
    assert!(meta.exists(), "fixture: the fold wrote the .meta");
    let after = fill_visibility(&mm).await;
    assert_eq!(
        (
            after.dropped_folded_total - before.dropped_folded_total,
            after.dropped_invalidated_total - before.dropped_invalidated_total,
            after.entries,
        ),
        (1, 0, 0),
        "(folded, invalidated, entries left) after the fold of a tracked fill"
    );
}

/// With no document loaded by the GET (`preloaded` is `None`), the pre-check reads the disk
/// `.meta`: a staged object graduates and this proxy debits it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn no_preloaded_document_pre_check_reads_disk() {
    let rig = Rig::new(RigOptions {
        consolidate: false,
        compression: false,
        get_ttl: Duration::from_secs(3600),
        ..RigOptions::default()
    })
    .await;
    let path = "/bucket/precheck-no-document";
    let key = Rig::cache_key(path);
    let data = Bytes::from(vec![0x5au8; LEN]);
    let peer = peer_manager(rig.dir.path(), Duration::from_secs(3600)).await;
    let staged = peer_stage(&peer, &key, &data, &proxy_rig::etag_of(path)).await;
    assert!(staged > 0, "fixture: the peer staged bytes");
    let a0 = wc_delta(&rig.cache_manager).await;
    assert!(
        rig.cache_manager
            .refresh_write_cache_ttl(&key, None)
            .await
            .unwrap(),
        "with no preloaded document the disk pre-check found the object staged and it graduated"
    );
    assert_eq!(wc_delta(&rig.cache_manager).await, a0 - staged as i64);
    assert!(!disk_is_staged(&rig, &key).await, "graduated on disk");
}
