//! The buffered background stores take a slot of the GET-miss commit backlog.
//!
//! Three GET paths buffer a range from S3, serve it, and store it in a background task: the
//! missing parts of a partly cached range (`forward_range_request_to_s3`), a page-widened
//! suffix of an object whose size is unknown (`handle_widened_suffix_response`) and the refetch
//! of a listed range whose `.bin` is missing (`get_cached_range_data`). Each request takes one
//! slot of the backlog the streamed fills use, without waiting, before it copies or spawns; with
//! none free the store is skipped, counted in `cache.buffered_fill_backlog_full_total`, and the
//! response is served unchanged.
//!
//! Each test holds the key's slot lock, so every store that starts waits after its prepare (its
//! `.tmp` written) and none finishes before the next request arrives. It leaves `FREE` backlog
//! slots and sends `REQUESTS` requests that each make a store. At most `FREE` stores may be
//! alive, each with its `.tmp` on the volume, and the other requests are counted as skips.
//!
//! Own `[[test]]` target: the backlog and the counter are process-global, and the tests wait,
//! bounded, for stores to reach the slot wait (in nextest's `timing` group).
#[path = "common/common.rs"]
mod common;

use std::collections::HashMap;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use http_body_util::BodyExt;
use hyper::{Method, StatusCode};
use tempfile::TempDir;

use s3_proxy::bucket_settings::ResolvedSettings;
use s3_proxy::cache::{CacheEvictionAlgorithm, CacheManager};
use s3_proxy::config::Config;
use s3_proxy::http_proxy::HttpProxy;
use s3_proxy::inflight_tracker::InFlightTracker;
use s3_proxy::range_handler::RangeHandler;
use s3_proxy::s3_client::S3RequestContext;

use common::{StubResponse, StubS3Client};

const OBJECT_SIZE: u64 = 4096;
const ETAG: &str = "\"etag-buffered-backlog\"";
const LAST_MODIFIED: &str = "Wed, 01 Jan 2025 00:00:00 GMT";
const FREE: usize = 2;
const REQUESTS: usize = 6;

/// The three tests share the process's backlog and counter, so they run one at a time when
/// `cargo test` runs them as threads of one process.
static SERIAL: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

fn byte_at(o: u64) -> u8 {
    (o % 251) as u8
}

fn object_bytes(start: u64, end: u64) -> Vec<u8> {
    (start..=end).map(byte_at).collect()
}

fn test_config() -> Arc<Config> {
    let mut config = Config::default();
    config.cache.download_coordination.enabled = false;
    config.cache.full_object_check_threshold = 512;
    config.compression.enabled = false;
    Arc::new(config)
}

async fn make_infra(
    config: &Arc<Config>,
) -> (
    TempDir,
    Arc<CacheManager>,
    Arc<RangeHandler>,
    Arc<InFlightTracker>,
) {
    let temp_dir = TempDir::new().expect("tempdir");
    let cache_manager = Arc::new(CacheManager::new_with_shared_storage(
        temp_dir.path().to_path_buf(),
        config.cache.max_cache_size,
        CacheEvictionAlgorithm::TinyLFU,
        1024,
        config.compression.enabled,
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
    disk_cache_manager
        .write()
        .await
        .initialize()
        .await
        .expect("disk cache init");
    let range_handler = Arc::new(RangeHandler::new(
        Arc::clone(&cache_manager),
        Arc::clone(&disk_cache_manager),
    ));
    (
        temp_dir,
        cache_manager,
        range_handler,
        Arc::new(InFlightTracker::new()),
    )
}

fn header_of<'a>(context: &'a S3RequestContext, name: &str) -> Option<&'a str> {
    context
        .headers
        .iter()
        .find(|(k, _)| k.eq_ignore_ascii_case(name))
        .map(|(_, v)| v.as_str())
}

/// An origin answering every absolute or suffix range of the object correctly.
fn origin() -> StubS3Client {
    StubS3Client::new().with_responder(|context| {
        let range = header_of(context, "range")?.strip_prefix("bytes=")?;
        let (a, b) = match range.strip_prefix('-') {
            Some(n) => (OBJECT_SIZE - n.parse::<u64>().ok()?, OBJECT_SIZE - 1),
            None => {
                let (a, b) = range.split_once('-')?;
                (a.parse().ok()?, b.parse().ok()?)
            }
        };
        Some(
            StubResponse::with_status(StatusCode::PARTIAL_CONTENT)
                .with_body(Bytes::from(object_bytes(a, b)))
                .with_header("content-range", format!("bytes {a}-{b}/{OBJECT_SIZE}"))
                .with_header("content-length", (b - a + 1).to_string())
                .with_header("etag", ETAG)
                .with_header("last-modified", LAST_MODIFIED),
        )
    })
}

#[expect(
    clippy::too_many_arguments,
    reason = "the request's parts, as the test builds them"
)]
async fn range_get(
    cache_key: &str,
    range: &str,
    resolved: &ResolvedSettings,
    cache_manager: &Arc<CacheManager>,
    range_handler: &Arc<RangeHandler>,
    inflight_tracker: &Arc<InFlightTracker>,
    config: &Arc<Config>,
    s3_client: Arc<dyn s3_proxy::s3_client::S3ClientApi + Send + Sync>,
) -> (StatusCode, Vec<u8>) {
    let mut headers = HashMap::new();
    headers.insert("range".to_string(), range.to_string());
    let response = tokio::time::timeout(
        Duration::from_secs(20),
        HttpProxy::handle_range_request(
            Method::GET,
            cache_key.to_string(),
            range,
            headers,
            Arc::clone(cache_manager),
            Arc::clone(range_handler),
            s3_client,
            "s3.us-west-2.amazonaws.com".to_string(),
            format!("/{cache_key}").parse().expect("uri"),
            Arc::clone(config),
            resolved,
            None,
            Arc::clone(inflight_tracker),
            None,
            &None,
            false,
            None,
        ),
    )
    .await
    .expect("handle_range_request timed out")
    .expect("Infallible");
    let status = response.status();
    let body = response
        .into_body()
        .collect()
        .await
        .expect("collect")
        .to_bytes()
        .to_vec();
    (status, body)
}

/// Range-file `.tmp` names under `ranges/`: one per store that has prepared and not yet
/// published or given up.
fn tmp_files(cache_dir: &Path) -> usize {
    fn walk(dir: &Path, n: &mut usize) {
        for entry in std::fs::read_dir(dir).into_iter().flatten().flatten() {
            let p = entry.path();
            if p.is_dir() {
                walk(&p, n);
            } else if p
                .file_name()
                .is_some_and(|f| f.to_string_lossy().contains(".tmp"))
            {
                *n += 1;
            }
        }
    }
    let mut n = 0;
    walk(&cache_dir.join("ranges"), &mut n);
    n
}

async fn wait_for_listed(cache_manager: &CacheManager, cache_key: &str, n: usize) {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    loop {
        let _ = common::consolidate(cache_manager, cache_key).await;
        let listed = std::fs::read_to_string(cache_manager.get_new_metadata_file_path(cache_key))
            .ok()
            .and_then(|t| serde_json::from_str::<s3_proxy::cache_types::NewCacheMetadata>(&t).ok())
            .map_or(0, |m| m.ranges.len());
        if listed >= n {
            return;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "fixture: {cache_key} listed {listed} ranges, not {n}, within 10 s"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

/// Hold the key's slot lock and all but `FREE` backlog slots, send `REQUESTS` requests (each
/// served byte-exact), and judge how many stores started.
#[expect(
    clippy::too_many_arguments,
    reason = "the request's parts, as the test builds them"
)]
async fn judge(
    path_name: &str,
    cache_key: &str,
    range: &str,
    expected_body: &[u8],
    resolved: &ResolvedSettings,
    temp: &TempDir,
    cache_manager: &Arc<CacheManager>,
    range_handler: &Arc<RangeHandler>,
    inflight_tracker: &Arc<InFlightTracker>,
    config: &Arc<Config>,
) {
    let slot = s3_proxy::metadata_lock_manager::try_acquire_slot_lock(temp.path(), cache_key)
        .expect("fixture: the key's slot lock");
    let backlog = s3_proxy::disk_cache::get_miss_commit_backlog();
    // A fixture fill's slot is released just after its journal line, so wait for every slot.
    let slots = s3_proxy::disk_cache::get_miss_commit_backlog_slots();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    while backlog.available_permits() < slots && tokio::time::Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let total = backlog.available_permits();
    assert_eq!(
        total, slots,
        "fixture: a fixture fill still holds a backlog slot"
    );
    assert!(total > FREE, "fixture: the backlog has {total} free slots");
    let held = Arc::clone(backlog)
        .try_acquire_many_owned((total - FREE) as u32)
        .expect("fixture: hold all but FREE backlog slots");
    let skipped_before = s3_proxy::disk_cache::buffered_fill_backlog_full_total();
    let s3 = origin();
    for i in 0..REQUESTS {
        let (status, body) = range_get(
            cache_key,
            range,
            resolved,
            cache_manager,
            range_handler,
            inflight_tracker,
            config,
            s3.clone().into_trait_object(),
        )
        .await;
        assert_eq!(
            status,
            StatusCode::PARTIAL_CONTENT,
            "{path_name} request {i}"
        );
        assert!(
            body == expected_body,
            "{path_name} request {i}: the response is not the object's bytes ({} bytes)",
            body.len()
        );
    }
    // The stores that started reach the slot wait with their `.tmp` written.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    while tmp_files(temp.path()) < FREE && tokio::time::Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let alive = tmp_files(temp.path());
    let skipped = s3_proxy::disk_cache::buffered_fill_backlog_full_total() - skipped_before;
    let free_after = backlog.available_permits();
    assert_eq!(
        (skipped, free_after),
        (REQUESTS as u64 - FREE as u64, 0),
        "{path_name}: {REQUESTS} REQUESTS WITH {FREE} FREE BACKLOG SLOTS LEFT {alive} STORES ALIVE \
         AND COUNTED {skipped} SKIPS ({free_after} slots still free): every store must take a \
         slot, and the rest must be skipped and counted"
    );
    assert_eq!(
        alive, FREE,
        "fixture: {path_name}'s {FREE} slotted stores did not all reach the slot wait"
    );
    // Released, the slotted stores finish and return their slots.
    drop(slot);
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    while backlog.available_permits() < FREE && tokio::time::Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert_eq!(
        backlog.available_permits(),
        FREE,
        "{path_name}: the stores did not return their slots"
    );
    drop(held);
    let _ = common::consolidate(cache_manager, cache_key).await;
}

/// A partly cached range with one hole (`forward_range_request_to_s3`).
#[tokio::test(flavor = "multi_thread")]
async fn hole_fills_take_a_backlog_slot_and_are_skipped_when_none_is_free() {
    let _serial = SERIAL.lock().await;
    s3_proxy::metadata_lock_manager::set_slot_acquire_wait_budget(Duration::from_secs(30));
    let config = test_config();
    let (temp, cm, rh, it) = make_infra(&config).await;
    let key = "bucket/backlog-hole.bin";
    let resolved = ResolvedSettings::default();
    for range in ["bytes=0-1023", "bytes=2048-3071"] {
        let (status, _) = range_get(
            key,
            range,
            &resolved,
            &cm,
            &rh,
            &it,
            &config,
            origin().into_trait_object(),
        )
        .await;
        assert_eq!(status, StatusCode::PARTIAL_CONTENT, "fixture: {range}");
    }
    wait_for_listed(&cm, key, 2).await;
    judge(
        "hole fill",
        key,
        "bytes=0-3071",
        &object_bytes(0, 3071),
        &resolved,
        &temp,
        &cm,
        &rh,
        &it,
        &config,
    )
    .await;
}

/// A 1-byte suffix of an object whose size is unknown, widened to a page
/// (`handle_widened_suffix_response`).
#[tokio::test(flavor = "multi_thread")]
async fn widened_suffix_fills_take_a_backlog_slot_and_are_skipped_when_none_is_free() {
    let _serial = SERIAL.lock().await;
    s3_proxy::metadata_lock_manager::set_slot_acquire_wait_budget(Duration::from_secs(30));
    let config = test_config();
    let (temp, cm, rh, it) = make_infra(&config).await;
    let key = "bucket/backlog-suffix.bin";
    let resolved = ResolvedSettings {
        page_widening: true,
        page_size: 2048,
        ..ResolvedSettings::default()
    };
    judge(
        "widened suffix",
        key,
        "bytes=-1",
        &object_bytes(OBJECT_SIZE - 1, OBJECT_SIZE - 1),
        &resolved,
        &temp,
        &cm,
        &rh,
        &it,
        &config,
    )
    .await;
}

/// A listed range whose `.bin` is missing, refetched (`get_cached_range_data`).
#[tokio::test(flavor = "multi_thread")]
async fn recovery_refetch_fills_take_a_backlog_slot_and_are_skipped_when_none_is_free() {
    let _serial = SERIAL.lock().await;
    s3_proxy::metadata_lock_manager::set_slot_acquire_wait_budget(Duration::from_secs(30));
    let config = test_config();
    let (temp, cm, rh, it) = make_infra(&config).await;
    let key = "bucket/backlog-recovery.bin";
    seed_meta_with_missing_bin(key, &cm);
    cm.invalidate_metadata_cache(key).await;
    judge(
        "recovery refetch",
        key,
        "bytes=0-1023",
        &object_bytes(0, 1023),
        &ResolvedSettings::default(),
        &temp,
        &cm,
        &rh,
        &it,
        &config,
    )
    .await;
}

/// Seed a `.meta` listing 0-1023 whose `.bin` is absent, the state that reaches the recovery
/// refetch.
fn seed_meta_with_missing_bin(cache_key: &str, cache_manager: &CacheManager) {
    use s3_proxy::cache_types::{
        CompressionInfo, NewCacheMetadata, ObjectMetadata, RangeSpec, UploadState,
    };
    use s3_proxy::compression::CompressionAlgorithm;
    let now = std::time::SystemTime::now();
    let bin_relative = format!(
        "bucket/00/000/{}_0-1023.bin",
        cache_key.replace(['/', ':'], "_")
    );
    let metadata = NewCacheMetadata {
        cache_key: cache_key.to_string(),
        object_metadata: ObjectMetadata {
            etag: ETAG.to_string(),
            last_modified: LAST_MODIFIED.to_string(),
            content_length: OBJECT_SIZE,
            content_type: Some("application/octet-stream".to_string()),
            upload_state: UploadState::Complete,
            cumulative_size: OBJECT_SIZE,
            compression_algorithm: CompressionAlgorithm::None,
            compressed_size: 1024,
            ..Default::default()
        },
        ranges: vec![RangeSpec {
            start: 0,
            end: 1023,
            file_path: bin_relative.clone(),
            compression_algorithm: CompressionAlgorithm::None,
            compressed_size: 1024,
            uncompressed_size: 1024,
            created_at: now,
            last_accessed: now,
            access_count: 1,
            staged: None,
            unservable: false,
            file_identity: Some(s3_proxy::cache_types::RangeFileIdentity {
                size: 1,
                mtime_ns: 1,
            }),
        }],
        created_at: now,
        expires_at: now + Duration::from_secs(3600),
        compression_info: CompressionInfo::default(),
        head_expires_at: None,
        head_last_accessed: None,
        head_access_count: 0,
        head_cached_at: None,
        last_validated_at: None,
        write_expired_at: None,
    };
    let path = cache_manager.get_new_metadata_file_path(cache_key);
    std::fs::create_dir_all(path.parent().expect("meta parent")).expect("mkdir meta");
    std::fs::write(&path, serde_json::to_vec(&metadata).expect("serialize")).expect("write .meta");
    assert!(
        !cache_manager
            .get_cache_dir()
            .join("ranges")
            .join(&bin_relative)
            .exists(),
        "fixture: the .bin must be absent to reach the recovery refetch"
    );
}
