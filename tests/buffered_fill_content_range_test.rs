//! A buffered range fetch files a `206` under the range it asked for only when the response's
//! `Content-Range` starts there, as the streamed fills do (`content_range_fits_range_spec`).
//!
//! Two fetches buffer a `206` and then merge or slice it at the offset they asked for: the
//! missing-range ("hole") fetch of a partly cached range (`fetch_missing_ranges`, merged in
//! `forward_range_request_to_s3`) and the missing-`.bin` recovery refetch
//! (`get_cached_range_data`, judged by `classify_recovery_refetch`). S3 always answers
//! `bytes=a-b` from `a`; an origin that answered from another offset with the right length would
//! otherwise have its bytes served and cached at the wrong offset. Each test's origin shifts its
//! answer to one request by one byte and answers every other request correctly, so the client
//! must receive the object's bytes exactly and the cache must hold no shifted bytes. A third
//! test reaches the merge's complete refetch (`fallback_to_complete_s3_fetch`), which follows
//! a failed hole fetch, and shifts that refetch too.
//!
//! Own `[[test]]` target: before reading the cache, each test waits, bounded, until every slot
//! of the process-wide GET-miss commit backlog is free, which another file's fills would
//! hold (in nextest's `timing` group).
#[path = "common/common.rs"]
mod common;

use std::collections::HashMap;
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
const ETAG: &str = "\"etag-content-range\"";
const LAST_MODIFIED: &str = "Wed, 01 Jan 2025 00:00:00 GMT";

/// Byte `o` of the object.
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

/// A `206` answering `bytes={start}-{end}` from `from` instead of `start`, with the right
/// length and ETag and a `Content-Range` naming where its bytes really start.
fn answer_from(start: u64, end: u64, from: u64) -> StubResponse {
    let to = from + (end - start);
    StubResponse::with_status(StatusCode::PARTIAL_CONTENT)
        .with_body(Bytes::from(object_bytes(from, to)))
        .with_header("content-range", format!("bytes {from}-{to}/{OBJECT_SIZE}"))
        .with_header("content-length", (to - from + 1).to_string())
        .with_header("etag", ETAG)
        .with_header("last-modified", LAST_MODIFIED)
}

/// An origin answering every absolute range correctly, except that `shifted(context)` picks the
/// requests it answers one byte late.
fn origin(
    shifted: impl Fn(&S3RequestContext, u64, u64) -> bool + Send + Sync + 'static,
) -> StubS3Client {
    StubS3Client::new().with_responder(move |context| {
        let range = header_of(context, "range")?;
        let (a, b) = range.strip_prefix("bytes=")?.split_once('-')?;
        let (a, b): (u64, u64) = (a.parse().ok()?, b.parse().ok()?);
        let from = if shifted(context, a, b) { a + 1 } else { a };
        Some(answer_from(a, b, from))
    })
}

async fn range_get(
    cache_key: &str,
    range: &str,
    cache_manager: &Arc<CacheManager>,
    range_handler: &Arc<RangeHandler>,
    inflight_tracker: &Arc<InFlightTracker>,
    config: &Arc<Config>,
    s3_client: Arc<dyn s3_proxy::s3_client::S3ClientApi + Send + Sync>,
) -> (StatusCode, Vec<u8>) {
    let resolved = ResolvedSettings::default();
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
            &resolved,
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

/// The key's `.meta` document after folding its journal, if it has one.
async fn folded_meta(
    cache_manager: &CacheManager,
    cache_key: &str,
) -> Option<s3_proxy::cache_types::NewCacheMetadata> {
    let _ = common::consolidate(cache_manager, cache_key).await;
    let text = std::fs::read_to_string(cache_manager.get_new_metadata_file_path(cache_key)).ok()?;
    serde_json::from_str(&text).ok()
}

/// Wait, at most 10 s, until the key's `.meta` lists `n` ranges.
async fn wait_for_listed(cache_manager: &CacheManager, cache_key: &str, n: usize) {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    loop {
        let listed = folded_meta(cache_manager, cache_key)
            .await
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

/// Wait, at most 10 s, until every GET-miss commit backlog slot is free. A buffered store
/// holds its slot until it has published or failed, so with every slot free no store a
/// response started is still in flight.
async fn wait_for_stores_to_finish() {
    let backlog = s3_proxy::disk_cache::get_miss_commit_backlog();
    let slots = s3_proxy::disk_cache::get_miss_commit_backlog_slots();
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    while backlog.available_permits() < slots {
        assert!(
            tokio::time::Instant::now() < deadline,
            "fixture: {} of {slots} GET-miss commit backlog slots still held after 10 s, so a \
             store may still be in flight",
            slots - backlog.available_permits()
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}
/// Once every store has finished, every range the key's `.meta` lists whose `.bin` exists
/// holds the object's bytes at its offset, and at least `min_compared` were compared. A key
/// with no `.meta` lists nothing, and a listed range with no `.bin` (the recovery test seeds
/// one) caches no bytes.
async fn assert_cache_holds_only_the_objects_bytes(
    cache_manager: &CacheManager,
    cache_key: &str,
    min_compared: usize,
) {
    wait_for_stores_to_finish().await;
    let ranges = folded_meta(cache_manager, cache_key)
        .await
        .map(|m| m.ranges)
        .unwrap_or_default();
    let mut compared = 0;
    for r in &ranges {
        let bin = cache_manager
            .get_cache_dir()
            .join("ranges")
            .join(&r.file_path);
        let Ok(on_disk) = std::fs::read(&bin) else {
            continue;
        };
        let stored = s3_proxy::compression::CompressionHandler::new(true)
            .decompress_with_algorithm(&on_disk, r.compression_algorithm.clone())
            .expect("a stored range decompresses");
        assert!(
            stored == object_bytes(r.start, r.end),
            "SHIFTED BYTES CACHED: the cache lists {}-{} holding bytes that are not the object's \
             at that offset (first stored byte {:?}, the object's {:?})",
            r.start,
            r.end,
            stored.first(),
            byte_at(r.start)
        );
        compared += 1;
    }
    assert!(
        compared >= min_compared,
        "fixture: compared {compared} cached ranges with the object, not at least \
         {min_compared}; listed {:?}",
        ranges.iter().map(|r| (r.start, r.end)).collect::<Vec<_>>()
    );
}

/// A partly cached range whose one hole the origin answers from one byte late. The hole's bytes
/// must not be merged into the response or cached; the client gets the object's bytes.
#[tokio::test(flavor = "multi_thread")]
async fn a_hole_answered_from_another_offset_is_neither_served_nor_cached() {
    let config = test_config();
    let (_t, cm, rh, it) = make_infra(&config).await;
    let key = "bucket/content-range-hole.bin";
    let s3 = origin(|_, a, b| (a, b) == (1024, 2047)).into_trait_object();
    // Two cached extents around a hole at 1024-2047.
    for range in ["bytes=0-1023", "bytes=2048-3071"] {
        let (status, _) = range_get(key, range, &cm, &rh, &it, &config, Arc::clone(&s3)).await;
        assert_eq!(status, StatusCode::PARTIAL_CONTENT, "fixture: {range}");
    }
    wait_for_listed(&cm, key, 2).await;
    let stub = origin(|_, a, b| (a, b) == (1024, 2047));
    let (status, body) = range_get(
        key,
        "bytes=0-3071",
        &cm,
        &rh,
        &it,
        &config,
        stub.clone().into_trait_object(),
    )
    .await;
    assert!(
        stub.captured().iter().any(
            |r| r.headers.get("Range").or_else(|| r.headers.get("range"))
                == Some(&"bytes=1024-2047".to_string())
        ),
        "PRECONDITION MISSING: the request did not fetch the hole: {:#?}",
        stub.captured()
    );
    assert_eq!(status, StatusCode::PARTIAL_CONTENT);
    assert_eq!(body.len(), 3072, "the requested range's length");
    // The two extents cached before the request are compared at least.
    assert_cache_holds_only_the_objects_bytes(&cm, key, 2).await;
    let first_wrong = body
        .iter()
        .zip(0u64..)
        .find(|(b, o)| **b != byte_at(*o))
        .map(|(_, o)| o);
    assert_eq!(
        first_wrong, None,
        "SHIFTED BYTES SERVED: the hole's bytes, answered from offset 1025, were merged at 1024"
    );
}
/// A partly cached range with two holes, the first answered from one byte late. That hole's
/// fetch fails, so the merge falls back to a complete refetch of the range, which the origin
/// also answers from one byte late. Those bytes must not be served or cached: the request may
/// fail, but a `206` must carry the object's bytes.
#[tokio::test(flavor = "multi_thread")]
async fn a_complete_refetch_answered_from_another_offset_is_neither_served_nor_cached() {
    let config = {
        let mut config = (*test_config()).clone();
        // Fetch each hole on its own, so one hole's failure leaves a gap that sends the merge to
        // its complete refetch.
        config.cache.range_merge_gap_threshold = 0;
        Arc::new(config)
    };
    let (_t, cm, rh, it) = make_infra(&config).await;
    let key = "bucket/content-range-fallback.bin";
    let shifted =
        |_: &S3RequestContext, a: u64, b: u64| (a, b) == (1024, 2047) || (a, b) == (0, 3583);
    let s3 = origin(shifted).into_trait_object();
    // Two cached extents: holes at 1024-2047 and 3072-3583 of the request below.
    for range in ["bytes=0-1023", "bytes=2048-3071"] {
        let (status, _) = range_get(key, range, &cm, &rh, &it, &config, Arc::clone(&s3)).await;
        assert_eq!(status, StatusCode::PARTIAL_CONTENT, "fixture: {range}");
    }
    wait_for_listed(&cm, key, 2).await;
    let stub = origin(shifted);
    let (status, body) = range_get(
        key,
        "bytes=0-3583",
        &cm,
        &rh,
        &it,
        &config,
        stub.clone().into_trait_object(),
    )
    .await;
    let fetched = |range: &str| {
        stub.captured().iter().any(|r| {
            r.headers.get("Range").or_else(|| r.headers.get("range")) == Some(&range.to_string())
        })
    };
    assert!(
        fetched("bytes=1024-2047") && fetched("bytes=3072-3583") && fetched("bytes=0-3583"),
        "PRECONDITION MISSING: the request did not fetch both holes and then the whole range: {:#?}",
        stub.captured()
    );
    // The two extents cached before the request are compared at least.
    assert_cache_holds_only_the_objects_bytes(&cm, key, 2).await;
    let first_wrong = body
        .iter()
        .zip(0u64..)
        .find(|(b, o)| **b != byte_at(*o))
        .map(|(_, o)| o);
    assert!(
        !status.is_success() || (body.len() == 3584 && first_wrong.is_none()),
        "SHIFTED BYTES SERVED: the complete refetch's bytes, answered from offset 1, were served \
         under status {status} ({} bytes, first wrong byte at {first_wrong:?})",
        body.len()
    );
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

/// A listed extent whose `.bin` is missing, refetched from an origin that answers the
/// recovery refetch (the one carrying the proxy's `If-Match` pin) one byte late. Its bytes must
/// not be served under the cached headers or cached; the client gets the object's bytes.
#[tokio::test(flavor = "multi_thread")]
async fn a_recovery_refetch_answered_from_another_offset_is_neither_served_nor_cached() {
    let config = test_config();
    let (_t, cm, rh, it) = make_infra(&config).await;
    let key = "bucket/content-range-recovery.bin";
    seed_meta_with_missing_bin(key, &cm);
    cm.invalidate_metadata_cache(key).await;
    let stub = origin(|context, _, _| header_of(context, "if-match") == Some(ETAG));
    let (status, body) = range_get(
        key,
        "bytes=0-1023",
        &cm,
        &rh,
        &it,
        &config,
        stub.clone().into_trait_object(),
    )
    .await;
    assert!(
        stub.captured().iter().any(|r| r
            .headers
            .iter()
            .any(|(k, v)| k.eq_ignore_ascii_case("if-match") && v == ETAG)),
        "PRECONDITION MISSING: no pinned recovery refetch was issued: {:#?}",
        stub.captured()
    );
    assert_eq!(status, StatusCode::PARTIAL_CONTENT);
    assert_eq!(body.len(), 1024, "the requested range's length");
    // The seeded extent has no `.bin`, so nothing need be compared unless a store wrote one.
    assert_cache_holds_only_the_objects_bytes(&cm, key, 0).await;
    let first_wrong = body
        .iter()
        .zip(0u64..)
        .find(|(b, o)| **b != byte_at(*o))
        .map(|(_, o)| o);
    assert_eq!(
        first_wrong, None,
        "SHIFTED BYTES SERVED: the recovery refetch's bytes, answered from offset 1, were served \
         at 0"
    );
}
