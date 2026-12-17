//! The ranged GET-miss fills take the GET-miss commit backlog the way the whole-object fill
//! does: the unsigned ranged miss (`convert_s3_response_to_http_with_caching`) and the signed
//! ranged miss (`handle_signed_range_s3_response`) each hold one backlog slot for their cache
//! write and commit, so a finished request holds no request permit while its commit waits; and
//! with every slot held each is served whole, caches nothing and is counted in
//! `cache.get_miss_commit_backlog_full_total`. The whole-object fill
//! (`forward_get_head_to_s3_and_cache`) is held to the same commit-wait check here; its
//! backlog-full case is in `get_miss_commit_backlog_test.rs`.
//!
//! Its own target: the backlog-full tests hold every slot of the process-wide backlog, which
//! would skip the fills of any other file's tests in the same process. Its tests share that
//! backlog, so they run one at a time under `SERIAL`. Timing: the commit-waiting and no-fill
//! verdicts rest on bounded waits (nextest `timing` group).
#[path = "common/common.rs"]
mod common;
use bytes::Bytes;
use common::{StubResponse, StubS3Client};
use hyper::{Method, StatusCode};
use s3_proxy::bucket_settings::ResolvedSettings;
use s3_proxy::cache::{CacheEvictionAlgorithm, CacheManager};
use s3_proxy::config::Config;
use s3_proxy::http_proxy::HttpProxy;
use s3_proxy::inflight_tracker::InFlightTracker;
use s3_proxy::range_handler::{RangeHandler, RangeOverlap, RangeSpec};
use s3_proxy::S3ClientApi;
use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;
use tempfile::TempDir;
const OBJECT: usize = 65_536;
const RANGE_END: u64 = 8191;
const RANGE: &str = "bytes=0-8191";
/// The tests share the process-wide backlog and counter.
static SERIAL: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());
#[derive(Clone, Copy, Debug)]
enum Path {
    /// No signature over `Range`: `stream_range_from_s3_with_caching`, then
    /// `convert_s3_response_to_http_with_caching`.
    Unsigned,
    /// `Range` in `SignedHeaders`: `forward_signed_range_request`, then
    /// `handle_signed_range_s3_response`.
    Signed,
}
fn object() -> Bytes {
    Bytes::from((0..OBJECT).map(|i| (i % 251) as u8).collect::<Vec<u8>>())
}
/// S3's 206 to `bytes=0-8191`, streamed (the stub streams when the request allows it).
fn stub() -> StubS3Client {
    let body = object().slice(0..=RANGE_END as usize);
    StubS3Client::new().with_response_for_range(
        RANGE,
        StubResponse::with_status(StatusCode::PARTIAL_CONTENT)
            .with_body(body)
            .with_header("content-range", format!("bytes 0-{RANGE_END}/{OBJECT}"))
            .with_header("etag", "\"ranged-backlog-etag\"")
            .with_header("last-modified", "Wed, 01 Jan 2025 00:00:00 GMT")
            .with_header("content-type", "application/octet-stream"),
    )
}
/// S3's 200 to a GET of the whole object, streamed.
fn whole_object_stub() -> StubS3Client {
    StubS3Client::new().with_default(
        StubResponse::ok(object())
            .with_header("etag", "\"whole-object-waits-etag\"")
            .with_header("last-modified", "Wed, 01 Jan 2025 00:00:00 GMT")
            .with_header("content-type", "application/octet-stream"),
    )
}
async fn make_test_cache() -> (TempDir, Arc<Config>, Arc<CacheManager>, Arc<RangeHandler>) {
    let temp_dir = TempDir::new().expect("tempdir");
    let mut config = Config::default();
    config.cache.cache_dir = temp_dir.path().to_path_buf();
    config.cache.download_coordination.enabled = false;
    let config = Arc::new(config);
    let cache_manager = Arc::new(CacheManager::new_with_shared_storage(
        temp_dir.path().to_path_buf(),
        config.cache.max_cache_size,
        CacheEvictionAlgorithm::TinyLFU,
        1024,
        false,
        config.cache.get_ttl,
        config.cache.head_ttl,
        config.cache.put_ttl,
        config.cache.actively_remove_cached_data,
        config.cache.shared_storage.clone(),
        config.cache.write_cache_percent,
        config.cache.write_cache_enabled,
        config.cache.incomplete_upload_ttl,
        config.cache.metadata_cache.clone(),
        config.cache.eviction_trigger_percent,
        config.cache.eviction_target_percent,
        config.cache.read_cache_enabled,
        config.cache.bucket_settings_staleness_threshold,
        config.cache.compression_batch_size,
        config.cache.evaluate_conditions_from_cache,
        Duration::from_secs(10),
        Duration::from_secs(5),
    ));
    let disk_cache_manager = Arc::new(tokio::sync::RwLock::new(
        cache_manager.create_configured_disk_cache_manager(),
    ));
    cache_manager.initialize().await.expect("cache init");
    let range_handler = Arc::new(RangeHandler::new(
        Arc::clone(&cache_manager),
        disk_cache_manager,
    ));
    (temp_dir, config, cache_manager, range_handler)
}
/// Files under `dir` whose path names `needle` (the key's `{object}.wtok` write-order marker
/// aside: the fill witness creates it before the S3 request, whatever the backlog, and to every
/// reader a key with only a marker has no cached object), and journal lines that name it.
fn cached_traces(dir: &std::path::Path, needle: &str) -> Vec<String> {
    let mut found = Vec::new();
    for entry in walkdir::WalkDir::new(dir)
        .into_iter()
        .filter_map(|e| e.ok())
    {
        let path = entry.path().to_string_lossy().into_owned();
        if path.contains(needle) && !path.ends_with(".wtok") {
            found.push(path.clone());
        }
        if entry.file_type().is_file() && path.ends_with(".journal") {
            let text = std::fs::read_to_string(entry.path()).unwrap_or_default();
            found.extend(
                text.lines()
                    .filter(|l| l.contains(needle))
                    .map(|l| format!("journal line in {path}: {l}")),
            );
        }
    }
    found
}
fn journal_lines(traces: &[String]) -> usize {
    traces
        .iter()
        .filter(|t| t.starts_with("journal line"))
        .count()
}
/// Polls `traces` for up to `bound`, stopping at the first poll where `done` holds.
async fn poll_traces(
    dir: &std::path::Path,
    needle: &str,
    bound: Duration,
    done: impl Fn(&[String]) -> bool,
) -> Vec<String> {
    let deadline = tokio::time::Instant::now() + bound;
    loop {
        let traces = cached_traces(dir, needle);
        if done(&traces) || tokio::time::Instant::now() >= deadline {
            return traces;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}
/// One ranged GET miss for `bytes=0-8191` of `/test-bucket/{object_name}` down `path`, holding
/// the request permit `permit`; returns the response's status and its whole body.
async fn ranged_miss(
    path: Path,
    object_name: &str,
    config: &Arc<Config>,
    cache_manager: &Arc<CacheManager>,
    range_handler: &Arc<RangeHandler>,
    permit: Arc<tokio::sync::OwnedSemaphorePermit>,
) -> (StatusCode, Bytes) {
    let signed_headers = match path {
        Path::Unsigned => "host;x-amz-date",
        Path::Signed => "host;range;x-amz-date",
    };
    let mut headers = HashMap::new();
    headers.insert("range".to_string(), RANGE.to_string());
    headers.insert(
        "authorization".to_string(),
        format!(
            "AWS4-HMAC-SHA256 Credential=AKIA-TEST/20250101/us-east-1/s3/aws4_request, \
             SignedHeaders={signed_headers}, Signature=sig"
        ),
    );
    let range_spec = RangeSpec {
        start: 0,
        end: RANGE_END,
    };
    let overlap = RangeOverlap::all_missing(&range_spec);
    let s3_client: Arc<dyn S3ClientApi + Send + Sync> = stub().into_trait_object();
    let resolved = ResolvedSettings::default();
    let response = HttpProxy::forward_range_with_coordination(
        Method::GET,
        format!("/test-bucket/{object_name}").parse().unwrap(),
        "s3.amazonaws.com".to_string(),
        headers,
        format!("test-bucket/{object_name}"),
        range_spec,
        overlap,
        Arc::clone(cache_manager),
        Arc::clone(range_handler),
        s3_client,
        Arc::clone(config),
        matches!(path, Path::Signed),
        None,
        Arc::new(InFlightTracker::new()),
        None,
        &resolved,
        &None,
        Some(permit),
    )
    .await
    .unwrap();
    let status = response.status();
    let body = http_body_util::BodyExt::collect(response.into_body())
        .await
        .expect("the body streams")
        .to_bytes();
    (status, body)
}
fn assert_whole(path: Path, status: StatusCode, body: &Bytes) {
    let want = object().slice(0..=RANGE_END as usize);
    assert!(
        status == StatusCode::PARTIAL_CONTENT && body[..] == want[..],
        "THE {path:?} RANGED RESPONSE WAS NOT SERVED WHOLE: status {status}, {} of {} bytes",
        body.len(),
        want.len()
    );
}
/// A ranged GET miss whose commit is held waiting holds no request permit once its response
/// has completed; its commit holds one backlog slot instead, and still lands once it may.
///
/// Red side: the fill's task holding a share of the request permit (`spawn_permit =
/// permit.clone()`, as before this change) on this path. The test holds the key's slot lock, so
/// the commit cannot publish, and the permit is read after the body has been collected.
///
/// Vacuity: (1) the read must come while the commit is known to be pending, not merely at the
/// response's end: the slot lock the test holds keeps the commit from publishing, the read
/// finds no journal line for the key, and once the lock is released the commit's journal line
/// appears, so the fill's task was alive and uncommitted when the permit was read (whether it
/// had reached the slot wait itself or was still finalizing its range file is not observed; it
/// holds the same things at either point). (2) The fixture must reach the guard: a commit that
/// finished before the response would hold nothing past it, which the held slot lock rules out,
/// and the journal line's appearance after the release shows the fill was not dropped instead.
async fn a_ranged_miss_frees_its_permit_while_its_commit_waits(path: Path, object_name: &str) {
    let _serial = SERIAL.lock().await;
    let (temp_dir, config, cache_manager, range_handler) = make_test_cache().await;
    let key = format!("test-bucket/{object_name}");
    let slot = s3_proxy::metadata_lock_manager::try_acquire_slot_lock(temp_dir.path(), &key)
        .expect("fixture: the key's slot lock");
    let backlog = s3_proxy::disk_cache::get_miss_commit_backlog();
    let backlog_free = backlog.available_permits();
    let requests = Arc::new(tokio::sync::Semaphore::new(1));
    let permit = Arc::new(
        Arc::clone(&requests)
            .acquire_owned()
            .await
            .expect("fixture: the request permit"),
    );
    let (status, body) = ranged_miss(
        path,
        object_name,
        &config,
        &cache_manager,
        &range_handler,
        permit,
    )
    .await;
    assert_whole(path, status, &body);
    let pending = cached_traces(temp_dir.path(), object_name);
    let permits = requests.available_permits();
    let slots_held = backlog_free.saturating_sub(backlog.available_permits());
    println!(
        "{path:?}: request permits available {permits}; backlog slots held {slots_held}; \
         traces while pending {pending:?}"
    );
    assert_eq!(
        journal_lines(&pending),
        0,
        "fixture: the {path:?} commit published while the test held its slot lock: {pending:?}"
    );
    assert_eq!(
        permits, 1,
        "THE {path:?} RANGED MISS STILL HOLDS ITS REQUEST PERMIT AFTER ITS RESPONSE COMPLETED: \
         its commit, waiting on the slot lock, holds a share of it"
    );
    assert_eq!(
        slots_held, 1,
        "THE {path:?} RANGED MISS'S WAITING COMMIT HOLDS NO GET-MISS COMMIT BACKLOG SLOT"
    );
    drop(slot);
    let landed = poll_traces(temp_dir.path(), object_name, Duration::from_secs(10), |t| {
        journal_lines(t) > 0
    })
    .await;
    assert!(
        journal_lines(&landed) > 0,
        "fixture: the {path:?} commit did not land within 10 s of the slot's release, so it was \
         not waiting when the permit was read: {landed:?}"
    );
    // The task drops its slot after its commit returns, just after the line is written.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
    while backlog.available_permits() != backlog_free && tokio::time::Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert_eq!(
        backlog.available_permits(),
        backlog_free,
        "THE {path:?} FILL DID NOT RETURN ITS BACKLOG SLOT AFTER ITS COMMIT"
    );
}
/// With every backlog slot held, a ranged GET miss is served whole, caches nothing, is counted
/// as skipped and holds no request permit once its response has completed.
///
/// Red side: the path without the backlog (its task holding a share of the request permit, as
/// before this change): the skip is not counted and the fill caches. The test holds the key's
/// slot lock, so a fill that is not skipped parks at its commit; once the lock is released it
/// publishes, which the trace poll reads. A fill that is not skipped starts its range file while
/// the body streams, before its commit waits, so a trace exists by the time the body is
/// collected and the poll's bound does not depend on how long a commit takes.
///
/// Vacuity: the backlog must be full before the request (asserted), and the body whole.
async fn a_ranged_miss_with_the_backlog_full_is_served_whole_uncached(
    path: Path,
    object_name: &str,
) {
    let _serial = SERIAL.lock().await;
    let (temp_dir, config, cache_manager, range_handler) = make_test_cache().await;
    let key = format!("test-bucket/{object_name}");
    let slot = s3_proxy::metadata_lock_manager::try_acquire_slot_lock(temp_dir.path(), &key)
        .expect("fixture: the key's slot lock");
    let backlog = s3_proxy::disk_cache::get_miss_commit_backlog();
    let held = Arc::clone(backlog)
        .acquire_many_owned(backlog.available_permits() as u32)
        .await
        .expect("fixture: every backlog slot");
    assert_eq!(
        backlog.available_permits(),
        0,
        "fixture precondition: the backlog is full"
    );
    let skipped_before = s3_proxy::disk_cache::get_miss_commit_backlog_full_total();
    let requests = Arc::new(tokio::sync::Semaphore::new(1));
    let permit = Arc::new(
        Arc::clone(&requests)
            .acquire_owned()
            .await
            .expect("fixture: the request permit"),
    );
    let (status, body) = ranged_miss(
        path,
        object_name,
        &config,
        &cache_manager,
        &range_handler,
        permit,
    )
    .await;
    assert_whole(path, status, &body);
    // The fill's task was spawned before the body was served; give a skipped one time to count.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
    while s3_proxy::disk_cache::get_miss_commit_backlog_full_total() == skipped_before
        && tokio::time::Instant::now() < deadline
    {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let skipped = s3_proxy::disk_cache::get_miss_commit_backlog_full_total() - skipped_before;
    let permits = requests.available_permits();
    println!(
        "{path:?} with the backlog full: request permits available {permits}; skipped {skipped}"
    );
    assert_eq!(
        skipped, 1,
        "THE {path:?} FILL SKIPPED FOR A FULL BACKLOG WAS NOT COUNTED"
    );
    assert_eq!(
        permits, 1,
        "THE {path:?} RANGED MISS STILL HOLDS ITS REQUEST PERMIT AFTER ITS RESPONSE COMPLETED"
    );
    drop(slot);
    let traces = poll_traces(temp_dir.path(), object_name, Duration::from_secs(3), |t| {
        !t.is_empty()
    })
    .await;
    assert!(
        traces.is_empty(),
        "A {path:?} FILL SERVED WITH THE BACKLOG FULL LEFT CACHE STATE: {traces:?}"
    );
    drop(held);
}
/// A whole-object GET miss whose commit is held waiting holds no request permit once its
/// response has completed; its commit holds one backlog slot instead, and still lands once it
/// may. The same check as the ranged one above, on the whole-object fill.
///
/// Red side: the whole-object fill's task holding a share of the request permit (`spawn_permit
/// = permit.clone()`, as before the backlog). Vacuity: as for the ranged test. The permit is
/// read while the commit is known to be pending (no journal line while the test holds the
/// key's slot lock, one after its release), and the held slot lock keeps a commit from
/// finishing before the response does. The slot-held assertion shows the streamed fill, the
/// one that takes a slot, was the path taken.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_whole_object_miss_frees_its_permit_while_its_commit_waits() {
    let _serial = SERIAL.lock().await;
    let (temp_dir, config, cache_manager, range_handler) = make_test_cache().await;
    let object_name = "whole-waits.bin";
    let key = format!("test-bucket/{object_name}");
    let slot = s3_proxy::metadata_lock_manager::try_acquire_slot_lock(temp_dir.path(), &key)
        .expect("fixture: the key's slot lock");
    let backlog = s3_proxy::disk_cache::get_miss_commit_backlog();
    let backlog_free = backlog.available_permits();
    let requests = Arc::new(tokio::sync::Semaphore::new(1));
    let permit = Arc::new(
        Arc::clone(&requests)
            .acquire_owned()
            .await
            .expect("fixture: the request permit"),
    );
    let s3_client: Arc<dyn S3ClientApi + Send + Sync> = whole_object_stub().into_trait_object();
    let resolved = ResolvedSettings::default();
    let response = HttpProxy::forward_get_head_to_s3_and_cache(
        Method::GET,
        format!("/test-bucket/{object_name}").parse().unwrap(),
        "s3.amazonaws.com".to_string(),
        HashMap::new(),
        key.clone(),
        Arc::clone(&cache_manager),
        s3_client,
        Arc::clone(&range_handler),
        Arc::clone(&config),
        &resolved,
        &None,
        None,
        Some(permit),
    )
    .await
    .unwrap();
    let status = response.status();
    let body = http_body_util::BodyExt::collect(response.into_body())
        .await
        .expect("the body streams")
        .to_bytes();
    let want = object();
    assert!(
        status == StatusCode::OK && body[..] == want[..],
        "THE WHOLE-OBJECT RESPONSE WAS NOT SERVED WHOLE: status {status}, {} of {} bytes",
        body.len(),
        want.len()
    );
    let pending = cached_traces(temp_dir.path(), object_name);
    let permits = requests.available_permits();
    let slots_held = backlog_free.saturating_sub(backlog.available_permits());
    println!(
        "whole object: request permits available {permits}; backlog slots held {slots_held}; \
         traces while pending {pending:?}"
    );
    assert_eq!(
        journal_lines(&pending),
        0,
        "fixture: the whole-object commit published while the test held its slot lock: \
         {pending:?}"
    );
    assert_eq!(
        permits, 1,
        "THE WHOLE-OBJECT MISS STILL HOLDS ITS REQUEST PERMIT AFTER ITS RESPONSE COMPLETED: its \
         commit, waiting on the slot lock, holds a share of it"
    );
    assert_eq!(
        slots_held, 1,
        "THE WHOLE-OBJECT MISS'S WAITING COMMIT HOLDS NO GET-MISS COMMIT BACKLOG SLOT"
    );
    drop(slot);
    let landed = poll_traces(temp_dir.path(), object_name, Duration::from_secs(10), |t| {
        journal_lines(t) > 0
    })
    .await;
    assert!(
        journal_lines(&landed) > 0,
        "fixture: the whole-object commit did not land within 10 s of the slot's release, so it \
         was not waiting when the permit was read: {landed:?}"
    );
    let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
    while backlog.available_permits() != backlog_free && tokio::time::Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert_eq!(
        backlog.available_permits(),
        backlog_free,
        "THE WHOLE-OBJECT FILL DID NOT RETURN ITS BACKLOG SLOT AFTER ITS COMMIT"
    );
}
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_unsigned_ranged_miss_frees_its_permit_while_its_commit_waits() {
    a_ranged_miss_frees_its_permit_while_its_commit_waits(Path::Unsigned, "unsigned-waits.bin")
        .await;
}
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_signed_ranged_miss_frees_its_permit_while_its_commit_waits() {
    a_ranged_miss_frees_its_permit_while_its_commit_waits(Path::Signed, "signed-waits.bin").await;
}
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_unsigned_ranged_miss_with_the_backlog_full_is_served_whole_uncached() {
    a_ranged_miss_with_the_backlog_full_is_served_whole_uncached(
        Path::Unsigned,
        "unsigned-full.bin",
    )
    .await;
}
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_signed_ranged_miss_with_the_backlog_full_is_served_whole_uncached() {
    a_ranged_miss_with_the_backlog_full_is_served_whole_uncached(Path::Signed, "signed-full.bin")
        .await;
}
