//! Unit tests for validated-serve dispatch correctness.
//!
//! Spec: the download coordination ttl correctness feature
//! Task: 9
//!
//! These tests exercise the three validated-serve helpers introduced by
//! Tasks 3–5 (`serve_from_cache_validated`, `serve_range_from_cache_validated`,
//! `serve_cached_part_validated`) and the coordination entry points
//! (`forward_get_head_with_coordination`, `forward_range_with_coordination`,
//! `forward_part_with_coordination`) using the in-process `StubS3Client`
//! harness from `tests/common/common.rs`. No real S3 connections.
//!
//! **Validates: Requirements 2.1, 2.2, 2.3, 2.4, 2.5, 2.6, 2.7, 3.6, 3.7**

use super::support::StoreResponseExt as _;
use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, SystemTime};

use bytes::Bytes;
use http_body_util::BodyExt;
use hyper::{Method, StatusCode};
use tempfile::TempDir;

use s3_proxy::bucket_settings::ResolvedSettings;
use s3_proxy::cache::{CacheEvictionAlgorithm, CacheManager};
use s3_proxy::cache_types::CacheMetadata;
use s3_proxy::config::Config;
use s3_proxy::disk_cache::DiskCacheManager;
use s3_proxy::http_proxy::HttpProxy;
use s3_proxy::inflight_tracker::InFlightTracker;
use s3_proxy::metrics::MetricsManager;
use s3_proxy::range_handler::{RangeHandler, RangeSpec};

use super::common::{StubResponse, StubS3Client};

// =========================================================================
// Shared fixtures
// =========================================================================

const CACHED_BODY: &[u8] = b"CACHED-OBJECT-BODY-DATA";
const S3_FRESH_BODY: &[u8] = b"FRESH-BODY-FROM-S3-200";
const CACHED_ETAG: &str = "\"cached-etag-abc123\"";
const CACHED_LAST_MODIFIED: &str = "Wed, 01 Jan 2025 00:00:00 GMT";

fn waiter_auth() -> String {
    "AWS4-HMAC-SHA256 Credential=AKIA-WAITER/20250101/us-east-1/s3/aws4_request, \
     SignedHeaders=host;x-amz-date, Signature=waiter01"
        .to_string()
}

fn signed_headers(authorization: &str) -> HashMap<String, String> {
    let mut headers = HashMap::new();
    headers.insert("authorization".to_string(), authorization.to_string());
    headers.insert("host".to_string(), "s3.amazonaws.com".to_string());
    headers.insert("x-amz-date".to_string(), "20250101T000000Z".to_string());
    headers.insert(
        "x-amz-content-sha256".to_string(),
        "UNSIGNED-PAYLOAD".to_string(),
    );
    headers
}

fn signed_range_headers(authorization: &str, start: u64, end: u64) -> HashMap<String, String> {
    let mut headers = signed_headers(authorization);
    headers.insert("range".to_string(), format!("bytes={}-{}", start, end));
    headers
}

fn zero_ttl_config() -> Arc<Config> {
    let mut config = Config::default();
    config.cache.get_ttl = Duration::from_secs(0);
    config.cache.head_ttl = Duration::from_secs(0);
    config.cache.download_coordination.enabled = true;
    config.cache.download_coordination.wait_timeout_secs = 10;
    Arc::new(config)
}

/// As [`zero_ttl_config`], but with `get_ttl` equal to the `ResolvedSettings::default()`
/// these tests pass. Since the change a key's fills, its part lookup and the stale-if-error
/// fallback all follow the key's resolved `get_ttl`, and a zero one never falls back to cached
/// bytes, so a test of the non-zero fallback or the part serve needs a config that agrees with
/// the settings it passes. The zero-TTL side is pinned in `ttl_authority_serve_paths_test`.
fn non_zero_ttl_config() -> Arc<Config> {
    let mut config = (*zero_ttl_config()).clone();
    config.cache.get_ttl = ResolvedSettings::default().get_ttl;
    Arc::new(config)
}

fn coordination_disabled_config() -> Arc<Config> {
    let mut config = Config::default();
    config.cache.get_ttl = Duration::from_secs(0);
    config.cache.head_ttl = Duration::from_secs(0);
    config.cache.download_coordination.enabled = false;
    config.cache.download_coordination.wait_timeout_secs = 10;
    Arc::new(config)
}

async fn make_cache_infra(
    config: &Arc<Config>,
) -> (
    TempDir,
    Arc<CacheManager>,
    Arc<tokio::sync::RwLock<DiskCacheManager>>,
) {
    let temp_dir = TempDir::new().expect("tempdir");
    let cache_dir = temp_dir.path().to_path_buf();

    let cache_manager = Arc::new(CacheManager::new_with_shared_storage(
        cache_dir,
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
        std::time::Duration::from_secs(10), // ram_cache_flush_interval (Req 19)
        std::time::Duration::from_secs(5),  // upstream_first_byte_timeout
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

    (temp_dir, cache_manager, disk_cache_manager)
}

/// Prime the cache with a full object entry.
async fn prime_cache(cache_manager: &Arc<CacheManager>, cache_key: &str) {
    let mut headers: HashMap<String, String> = HashMap::new();
    headers.insert("etag".to_string(), CACHED_ETAG.to_string());
    headers.insert(
        "last-modified".to_string(),
        CACHED_LAST_MODIFIED.to_string(),
    );
    headers.insert(
        "content-type".to_string(),
        "application/octet-stream".to_string(),
    );
    headers.insert("content-length".to_string(), CACHED_BODY.len().to_string());

    let metadata = CacheMetadata {
        etag: CACHED_ETAG.to_string(),
        last_modified: CACHED_LAST_MODIFIED.to_string(),
        content_length: CACHED_BODY.len() as u64,
        part_number: None,
        cache_control: None,
        access_count: 0,
        last_accessed: SystemTime::now(),
    };

    cache_manager
        .store_response_with_headers(cache_key, CACHED_BODY, headers, metadata)
        .await
        .expect("prime cache");
}

/// Create a MetricsManager wrapped in the expected Arc<RwLock<>> type.
fn make_metrics() -> Arc<tokio::sync::RwLock<MetricsManager>> {
    Arc::new(tokio::sync::RwLock::new(MetricsManager::new()))
}

/// Read the coalescing stats from the metrics manager.
async fn read_coalescing_stats(
    mm: &Arc<tokio::sync::RwLock<MetricsManager>>,
) -> (u64, u64, u64, u64) {
    let metrics = mm.read().await.collect_metrics().await;
    let c = metrics.coalescing.unwrap();
    (
        c.waiter_conditional_304,
        c.waiter_conditional_200,
        c.waiter_conditional_4xx,
        c.waiter_conditional_error,
    )
}

// =========================================================================
// Full GET validated-serve: 304 → cached body + metric
// Validates: Requirements 2.1, 2.6
// =========================================================================

#[tokio::test]
async fn full_get_validated_serve_304_serves_cached_body() {
    let config = zero_ttl_config();
    let (_temp_dir, cache_manager, disk_cache_manager) = make_cache_infra(&config).await;
    let range_handler = Arc::new(RangeHandler::new(
        Arc::clone(&cache_manager),
        Arc::clone(&disk_cache_manager),
    ));
    let cache_key = "bucket/full-304.bin".to_string();
    prime_cache(&cache_manager, &cache_key).await;

    let stub =
        StubS3Client::new().with_response_for_etag(CACHED_ETAG, StubResponse::not_modified());
    let s3_client = stub.clone().into_trait_object();
    let mm = make_metrics();

    let response = HttpProxy::serve_from_cache_validated(
        Method::GET,
        "/bucket/full-304.bin".parse().unwrap(),
        "s3.amazonaws.com".to_string(),
        signed_headers(&waiter_auth()),
        cache_key,
        Arc::clone(&cache_manager),
        Arc::clone(&range_handler),
        s3_client,
        Arc::clone(&config),
        Some(Arc::clone(&mm)),
        &ResolvedSettings::default(),
        &None,
        // Test harness has no request-concurrency permit to thread.
        None,
    )
    .await
    .unwrap();

    assert_eq!(response.status(), StatusCode::OK);
    let body = response.into_body().collect().await.unwrap().to_bytes();
    assert_eq!(body.as_ref(), CACHED_BODY);

    // Verify metric
    let (c304, c200, c4xx, cerr) = read_coalescing_stats(&mm).await;
    assert_eq!(c304, 1, "waiter_conditional_304 should be 1");
    assert_eq!(c200, 0);
    assert_eq!(c4xx, 0);
    assert_eq!(cerr, 0);

    // Verify the stub received exactly one request with the waiter's auth
    let captured = stub.captured();
    assert_eq!(captured.len(), 1);
    assert_eq!(captured[0].authorization(), Some(waiter_auth().as_str()));
    assert_eq!(captured[0].if_none_match(), Some(CACHED_ETAG));
    assert_eq!(captured[0].if_modified_since(), Some(CACHED_LAST_MODIFIED));
}

// =========================================================================
// Full GET validated-serve: 200 → S3 body + metric
// Validates: Requirements 2.1, 2.7
// =========================================================================

#[tokio::test]
async fn full_get_validated_serve_200_serves_s3_body() {
    let config = zero_ttl_config();
    let (_temp_dir, cache_manager, disk_cache_manager) = make_cache_infra(&config).await;
    let range_handler = Arc::new(RangeHandler::new(
        Arc::clone(&cache_manager),
        Arc::clone(&disk_cache_manager),
    ));
    let cache_key = "bucket/full-200.bin".to_string();
    prime_cache(&cache_manager, &cache_key).await;

    let stub = StubS3Client::new().with_response_for_etag(
        CACHED_ETAG,
        StubResponse::ok(Bytes::from_static(S3_FRESH_BODY)),
    );
    let s3_client = stub.clone().into_trait_object();
    let mm = make_metrics();

    let response = HttpProxy::serve_from_cache_validated(
        Method::GET,
        "/bucket/full-200.bin".parse().unwrap(),
        "s3.amazonaws.com".to_string(),
        signed_headers(&waiter_auth()),
        cache_key,
        Arc::clone(&cache_manager),
        Arc::clone(&range_handler),
        s3_client,
        Arc::clone(&config),
        Some(Arc::clone(&mm)),
        &ResolvedSettings::default(),
        &None,
        // Test harness has no request-concurrency permit to thread.
        None,
    )
    .await
    .unwrap();

    assert_eq!(response.status(), StatusCode::OK);
    let body = response.into_body().collect().await.unwrap().to_bytes();
    assert_eq!(body.as_ref(), S3_FRESH_BODY);

    let (c304, c200, c4xx, cerr) = read_coalescing_stats(&mm).await;
    assert_eq!(c304, 0);
    assert_eq!(c200, 1, "waiter_conditional_200 should be 1");
    assert_eq!(c4xx, 0);
    assert_eq!(cerr, 0);
}

// =========================================================================
// Full GET validated-serve: 401/403 → S3 response unchanged, cache preserved
// Validates: Requirements 2.5
// =========================================================================

#[tokio::test]
async fn full_get_validated_serve_403_returns_s3_response_cache_preserved() {
    let config = zero_ttl_config();
    let (_temp_dir, cache_manager, disk_cache_manager) = make_cache_infra(&config).await;
    let range_handler = Arc::new(RangeHandler::new(
        Arc::clone(&cache_manager),
        Arc::clone(&disk_cache_manager),
    ));
    let cache_key = "bucket/full-403.bin".to_string();
    prime_cache(&cache_manager, &cache_key).await;

    let stub = StubS3Client::new().with_response_for_etag(
        CACHED_ETAG,
        StubResponse::forbidden().with_body(Bytes::from_static(b"<AccessDenied/>")),
    );
    let s3_client = stub.clone().into_trait_object();
    let mm = make_metrics();

    let response = HttpProxy::serve_from_cache_validated(
        Method::GET,
        "/bucket/full-403.bin".parse().unwrap(),
        "s3.amazonaws.com".to_string(),
        signed_headers(&waiter_auth()),
        cache_key.clone(),
        Arc::clone(&cache_manager),
        Arc::clone(&range_handler),
        s3_client,
        Arc::clone(&config),
        Some(Arc::clone(&mm)),
        &ResolvedSettings::default(),
        &None,
        // Test harness has no request-concurrency permit to thread.
        None,
    )
    .await
    .unwrap();

    assert_eq!(response.status(), StatusCode::FORBIDDEN);

    let (c304, c200, c4xx, cerr) = read_coalescing_stats(&mm).await;
    assert_eq!(c304, 0);
    assert_eq!(c200, 0);
    assert_eq!(c4xx, 1, "waiter_conditional_4xx should be 1");
    assert_eq!(cerr, 0);

    // Cache should still be present (not invalidated)
    let meta = cache_manager.get_metadata_cached(&cache_key).await.unwrap();
    assert!(meta.is_some(), "cache should NOT be invalidated on 403");
}

// =========================================================================
// Full GET validated-serve: 500 → falls back to cache-serve
// Validates: Requirements 2.1 (degraded path)
// =========================================================================

#[tokio::test]
async fn full_get_validated_serve_500_falls_back_to_cache() {
    let config = non_zero_ttl_config();
    let (_temp_dir, cache_manager, disk_cache_manager) = make_cache_infra(&config).await;
    let range_handler = Arc::new(RangeHandler::new(
        Arc::clone(&cache_manager),
        Arc::clone(&disk_cache_manager),
    ));
    let cache_key = "bucket/full-500.bin".to_string();
    prime_cache(&cache_manager, &cache_key).await;

    let stub = StubS3Client::new().with_response_for_etag(
        CACHED_ETAG,
        StubResponse::with_status(StatusCode::INTERNAL_SERVER_ERROR),
    );
    let s3_client = stub.clone().into_trait_object();
    let mm = make_metrics();

    let response = HttpProxy::serve_from_cache_validated(
        Method::GET,
        "/bucket/full-500.bin".parse().unwrap(),
        "s3.amazonaws.com".to_string(),
        signed_headers(&waiter_auth()),
        cache_key,
        Arc::clone(&cache_manager),
        Arc::clone(&range_handler),
        s3_client,
        Arc::clone(&config),
        Some(Arc::clone(&mm)),
        &ResolvedSettings::default(),
        &None,
        // Test harness has no request-concurrency permit to thread.
        None,
    )
    .await
    .unwrap();

    // On 5xx the helper falls back to serving from cache (degraded path)
    assert_eq!(response.status(), StatusCode::OK);
    let body = response.into_body().collect().await.unwrap().to_bytes();
    assert_eq!(body.as_ref(), CACHED_BODY);

    let (c304, c200, c4xx, cerr) = read_coalescing_stats(&mm).await;
    assert_eq!(c304, 0);
    assert_eq!(c200, 0);
    assert_eq!(c4xx, 0);
    assert_eq!(cerr, 1, "waiter_conditional_error should be 1");
}

// =========================================================================
// Full GET validated-serve: metadata missing → delegates to forward
// Validates: Requirements 2.1
// =========================================================================

#[tokio::test]
async fn full_get_validated_serve_metadata_missing_delegates_to_forward() {
    let config = zero_ttl_config();
    let (_temp_dir, cache_manager, disk_cache_manager) = make_cache_infra(&config).await;
    let range_handler = Arc::new(RangeHandler::new(
        Arc::clone(&cache_manager),
        Arc::clone(&disk_cache_manager),
    ));
    // Do NOT prime cache — metadata will be missing
    let cache_key = "bucket/no-metadata.bin".to_string();

    let stub =
        StubS3Client::new().with_default(StubResponse::ok(Bytes::from_static(b"FRESH-FROM-S3")));
    let s3_client = stub.clone().into_trait_object();

    let response = HttpProxy::serve_from_cache_validated(
        Method::GET,
        "/bucket/no-metadata.bin".parse().unwrap(),
        "s3.amazonaws.com".to_string(),
        signed_headers(&waiter_auth()),
        cache_key,
        Arc::clone(&cache_manager),
        Arc::clone(&range_handler),
        s3_client,
        Arc::clone(&config),
        None,
        &ResolvedSettings::default(),
        &None,
        // Test harness has no request-concurrency permit to thread.
        None,
    )
    .await
    .unwrap();

    // Should delegate to forward_get_head_to_s3_and_cache which hits S3
    assert_eq!(response.status(), StatusCode::OK);
    let body = response.into_body().collect().await.unwrap().to_bytes();
    assert_eq!(body.as_ref(), b"FRESH-FROM-S3");

    // The stub should have received the waiter's auth
    let captured = stub.captured();
    assert!(!captured.is_empty());
    assert_eq!(captured[0].authorization(), Some(waiter_auth().as_str()));
}

// =========================================================================
// Conditional request headers well-formed
// Validates: Requirements 2.1, 2.6
// =========================================================================

#[tokio::test]
async fn conditional_request_headers_well_formed() {
    let config = zero_ttl_config();
    let (_temp_dir, cache_manager, disk_cache_manager) = make_cache_infra(&config).await;
    let range_handler = Arc::new(RangeHandler::new(
        Arc::clone(&cache_manager),
        Arc::clone(&disk_cache_manager),
    ));
    let cache_key = "bucket/headers-check.bin".to_string();
    prime_cache(&cache_manager, &cache_key).await;

    let stub =
        StubS3Client::new().with_response_for_etag(CACHED_ETAG, StubResponse::not_modified());
    let s3_client = stub.clone().into_trait_object();

    let auth = waiter_auth();
    let _response = HttpProxy::serve_from_cache_validated(
        Method::GET,
        "/bucket/headers-check.bin".parse().unwrap(),
        "s3.amazonaws.com".to_string(),
        signed_headers(&auth),
        cache_key,
        Arc::clone(&cache_manager),
        Arc::clone(&range_handler),
        s3_client,
        Arc::clone(&config),
        None,
        &ResolvedSettings::default(),
        &None,
        // Test harness has no request-concurrency permit to thread.
        None,
    )
    .await
    .unwrap();

    let captured = stub.captured();
    assert_eq!(captured.len(), 1);
    let req = &captured[0];

    // If-None-Match = cached ETag
    assert_eq!(
        req.if_none_match(),
        Some(CACHED_ETAG),
        "If-None-Match must equal cached ETag"
    );
    // If-Modified-Since = cached last-modified
    assert_eq!(
        req.if_modified_since(),
        Some(CACHED_LAST_MODIFIED),
        "If-Modified-Since must equal cached last-modified"
    );
    // Waiter's original authorization preserved verbatim
    assert_eq!(
        req.authorization(),
        Some(auth.as_str()),
        "authorization header must be preserved verbatim"
    );
}

// =========================================================================
// HEAD validated-serve: 304 → empty body with cached metadata headers
// Validates: Requirements 2.2
// =========================================================================

#[tokio::test]
async fn head_validated_serve_304_returns_empty_body_with_metadata() {
    let config = zero_ttl_config();
    let (_temp_dir, cache_manager, disk_cache_manager) = make_cache_infra(&config).await;
    let range_handler = Arc::new(RangeHandler::new(
        Arc::clone(&cache_manager),
        Arc::clone(&disk_cache_manager),
    ));
    let cache_key = "bucket/head-304.bin".to_string();
    prime_cache(&cache_manager, &cache_key).await;

    let stub =
        StubS3Client::new().with_response_for_etag(CACHED_ETAG, StubResponse::not_modified());
    let s3_client = stub.clone().into_trait_object();
    let mm = make_metrics();

    let response = HttpProxy::serve_from_cache_validated(
        Method::HEAD,
        "/bucket/head-304.bin".parse().unwrap(),
        "s3.amazonaws.com".to_string(),
        signed_headers(&waiter_auth()),
        cache_key,
        Arc::clone(&cache_manager),
        Arc::clone(&range_handler),
        s3_client,
        Arc::clone(&config),
        Some(Arc::clone(&mm)),
        &ResolvedSettings::default(),
        &None,
        // Test harness has no request-concurrency permit to thread.
        None,
    )
    .await
    .unwrap();

    assert_eq!(response.status(), StatusCode::OK);
    let body = response.into_body().collect().await.unwrap().to_bytes();
    assert!(body.is_empty(), "HEAD response must have empty body");

    let (c304, _, _, _) = read_coalescing_stats(&mm).await;
    assert_eq!(c304, 1, "waiter_conditional_304 should be 1 for HEAD");
}

// =========================================================================
// Range validated-serve: 304 → cached range body + metric
// Validates: Requirements 2.4, 2.6
// =========================================================================

#[tokio::test]
async fn range_validated_serve_304_serves_cached_range() {
    let config = zero_ttl_config();
    let (_temp_dir, cache_manager, disk_cache_manager) = make_cache_infra(&config).await;
    let range_handler = Arc::new(RangeHandler::new(
        Arc::clone(&cache_manager),
        Arc::clone(&disk_cache_manager),
    ));
    let cache_key = "bucket/range-304.bin".to_string();
    prime_cache(&cache_manager, &cache_key).await;

    let range_spec = RangeSpec {
        start: 0,
        end: CACHED_BODY.len() as u64 - 1,
    };

    let stub = StubS3Client::new().with_response_for_etag(
        CACHED_ETAG,
        StubResponse::not_modified_with_etag(CACHED_ETAG),
    );
    let s3_client = stub.clone().into_trait_object();
    let mm = make_metrics();

    let response = HttpProxy::serve_range_from_cache_validated(
        Method::GET,
        "/bucket/range-304.bin".parse().unwrap(),
        "s3.amazonaws.com".to_string(),
        signed_range_headers(&waiter_auth(), 0, CACHED_BODY.len() as u64 - 1),
        cache_key,
        range_spec,
        Arc::clone(&cache_manager),
        Arc::clone(&range_handler),
        s3_client,
        Arc::clone(&config),
        true,
        Some(Arc::clone(&mm)),
        &ResolvedSettings::default(),
        &None,
        // Test harness has no request-concurrency permit to thread.
        None,
    )
    .await
    .unwrap();

    // Should serve from cache (206 or 200 depending on implementation)
    assert!(
        response.status().is_success(),
        "range 304 should serve cached range successfully, got {}",
        response.status()
    );

    let (c304, _, _, _) = read_coalescing_stats(&mm).await;
    assert_eq!(c304, 1, "waiter_conditional_304 should be 1 for range");

    // Verify Range header was preserved in the conditional request
    let captured = stub.captured();
    assert_eq!(captured.len(), 1);
    let range_header = captured[0].headers.get("range");
    assert!(
        range_header.is_some(),
        "Range header must be preserved in conditional request"
    );
}

// =========================================================================
// Range validated-serve: 200 → S3 body + metric
// Validates: Requirements 2.4, 2.7
// =========================================================================

#[tokio::test]
async fn range_validated_serve_200_serves_s3_body() {
    let config = zero_ttl_config();
    let (_temp_dir, cache_manager, disk_cache_manager) = make_cache_infra(&config).await;
    let range_handler = Arc::new(RangeHandler::new(
        Arc::clone(&cache_manager),
        Arc::clone(&disk_cache_manager),
    ));
    let cache_key = "bucket/range-200.bin".to_string();
    prime_cache(&cache_manager, &cache_key).await;

    let range_spec = RangeSpec {
        start: 0,
        end: CACHED_BODY.len() as u64 - 1,
    };

    let stub = StubS3Client::new().with_response_for_etag(
        CACHED_ETAG,
        StubResponse::ok(Bytes::from_static(S3_FRESH_BODY)),
    );
    let s3_client = stub.clone().into_trait_object();
    let mm = make_metrics();

    let response = HttpProxy::serve_range_from_cache_validated(
        Method::GET,
        "/bucket/range-200.bin".parse().unwrap(),
        "s3.amazonaws.com".to_string(),
        signed_range_headers(&waiter_auth(), 0, CACHED_BODY.len() as u64 - 1),
        cache_key,
        range_spec,
        Arc::clone(&cache_manager),
        Arc::clone(&range_handler),
        s3_client,
        Arc::clone(&config),
        true,
        Some(Arc::clone(&mm)),
        &ResolvedSettings::default(),
        &None,
        // Test harness has no request-concurrency permit to thread.
        None,
    )
    .await
    .unwrap();

    assert!(response.status().is_success());
    let body = response.into_body().collect().await.unwrap().to_bytes();
    assert_eq!(body.as_ref(), S3_FRESH_BODY);

    let (_, c200, _, _) = read_coalescing_stats(&mm).await;
    assert_eq!(c200, 1, "waiter_conditional_200 should be 1 for range");
}

// =========================================================================
// Range validated-serve: 403 → S3 response unchanged
// Validates: Requirements 2.5
// =========================================================================

#[tokio::test]
async fn range_validated_serve_403_returns_s3_response() {
    let config = zero_ttl_config();
    let (_temp_dir, cache_manager, disk_cache_manager) = make_cache_infra(&config).await;
    let range_handler = Arc::new(RangeHandler::new(
        Arc::clone(&cache_manager),
        Arc::clone(&disk_cache_manager),
    ));
    let cache_key = "bucket/range-403.bin".to_string();
    prime_cache(&cache_manager, &cache_key).await;

    let range_spec = RangeSpec {
        start: 0,
        end: CACHED_BODY.len() as u64 - 1,
    };

    let stub = StubS3Client::new().with_response_for_etag(
        CACHED_ETAG,
        StubResponse::forbidden().with_body(Bytes::from_static(b"<AccessDenied/>")),
    );
    let s3_client = stub.clone().into_trait_object();
    let mm = make_metrics();

    let response = HttpProxy::serve_range_from_cache_validated(
        Method::GET,
        "/bucket/range-403.bin".parse().unwrap(),
        "s3.amazonaws.com".to_string(),
        signed_range_headers(&waiter_auth(), 0, CACHED_BODY.len() as u64 - 1),
        cache_key,
        range_spec,
        Arc::clone(&cache_manager),
        Arc::clone(&range_handler),
        s3_client,
        Arc::clone(&config),
        true,
        Some(Arc::clone(&mm)),
        &ResolvedSettings::default(),
        &None,
        // Test harness has no request-concurrency permit to thread.
        None,
    )
    .await
    .unwrap();

    assert_eq!(response.status(), StatusCode::FORBIDDEN);

    let (_, _, c4xx, _) = read_coalescing_stats(&mm).await;
    assert_eq!(c4xx, 1, "waiter_conditional_4xx should be 1 for range");
}

// =========================================================================
// Range validated-serve: 500 → falls back to cache
// Validates: Requirements 2.4
// =========================================================================

#[tokio::test]
async fn range_validated_serve_500_falls_back_to_cache() {
    let config = non_zero_ttl_config();
    let (_temp_dir, cache_manager, disk_cache_manager) = make_cache_infra(&config).await;
    let range_handler = Arc::new(RangeHandler::new(
        Arc::clone(&cache_manager),
        Arc::clone(&disk_cache_manager),
    ));
    let cache_key = "bucket/range-500.bin".to_string();
    prime_cache(&cache_manager, &cache_key).await;

    let range_spec = RangeSpec {
        start: 0,
        end: CACHED_BODY.len() as u64 - 1,
    };

    let stub = StubS3Client::new().with_response_for_etag(
        CACHED_ETAG,
        StubResponse::with_status(StatusCode::INTERNAL_SERVER_ERROR),
    );
    let s3_client = stub.clone().into_trait_object();
    let mm = make_metrics();

    let response = HttpProxy::serve_range_from_cache_validated(
        Method::GET,
        "/bucket/range-500.bin".parse().unwrap(),
        "s3.amazonaws.com".to_string(),
        signed_range_headers(&waiter_auth(), 0, CACHED_BODY.len() as u64 - 1),
        cache_key,
        range_spec,
        Arc::clone(&cache_manager),
        Arc::clone(&range_handler),
        s3_client,
        Arc::clone(&config),
        true,
        Some(Arc::clone(&mm)),
        &ResolvedSettings::default(),
        &None,
        // Test harness has no request-concurrency permit to thread.
        None,
    )
    .await
    .unwrap();

    // On 5xx the helper falls back to serving from cache
    assert!(response.status().is_success());

    let (_, _, _, cerr) = read_coalescing_stats(&mm).await;
    assert_eq!(cerr, 1, "waiter_conditional_error should be 1 for range");
}

// =========================================================================
// Range validated-serve: metadata missing → delegates to forward
// Validates: Requirements 2.4
// =========================================================================

#[tokio::test]
async fn range_validated_serve_metadata_missing_delegates_to_forward() {
    let config = zero_ttl_config();
    let (_temp_dir, cache_manager, disk_cache_manager) = make_cache_infra(&config).await;
    let range_handler = Arc::new(RangeHandler::new(
        Arc::clone(&cache_manager),
        Arc::clone(&disk_cache_manager),
    ));
    // Do NOT prime cache
    let cache_key = "bucket/range-no-meta.bin".to_string();

    let range_spec = RangeSpec { start: 0, end: 99 };

    let stub = StubS3Client::new().with_default(
        StubResponse::with_status(StatusCode::PARTIAL_CONTENT)
            .with_body(Bytes::from_static(b"RANGE-DATA"))
            .with_header("content-range", "bytes 0-99/100"),
    );
    let s3_client = stub.clone().into_trait_object();

    let response = HttpProxy::serve_range_from_cache_validated(
        Method::GET,
        "/bucket/range-no-meta.bin".parse().unwrap(),
        "s3.amazonaws.com".to_string(),
        signed_range_headers(&waiter_auth(), 0, 99),
        cache_key,
        range_spec,
        Arc::clone(&cache_manager),
        Arc::clone(&range_handler),
        s3_client,
        Arc::clone(&config),
        true,
        None,
        &ResolvedSettings::default(),
        &None,
        // Test harness has no request-concurrency permit to thread.
        None,
    )
    .await
    .unwrap();

    // Should delegate to the signed range forwarding path
    assert!(
        response.status().is_success() || response.status() == StatusCode::PARTIAL_CONTENT,
        "expected success or 206, got {}",
        response.status()
    );

    // The stub should have received the waiter's auth
    let captured = stub.captured();
    assert!(!captured.is_empty());
    assert_eq!(captured[0].authorization(), Some(waiter_auth().as_str()));
}

// =========================================================================
// Part validated-serve: 304 → cached part body + metric
// Validates: Requirements 2.3, 2.6
// =========================================================================

#[tokio::test]
async fn part_validated_serve_304_serves_cached_part() {
    let config = non_zero_ttl_config();
    let (_temp_dir, cache_manager, disk_cache_manager) = make_cache_infra(&config).await;
    let range_handler = Arc::new(RangeHandler::new(
        Arc::clone(&cache_manager),
        Arc::clone(&disk_cache_manager),
    ));
    let cache_key = "bucket/part-304.bin".to_string();

    // Prime the cache with a full object AND store a part
    prime_cache(&cache_manager, &cache_key).await;

    // Store part 1 as a range (simulating what the proxy does for part caching)
    let part_body = b"PART-1-DATA-CONTENT";
    let mut part_headers: HashMap<String, String> = HashMap::new();
    part_headers.insert("etag".to_string(), CACHED_ETAG.to_string());
    part_headers.insert(
        "last-modified".to_string(),
        CACHED_LAST_MODIFIED.to_string(),
    );
    part_headers.insert(
        "content-type".to_string(),
        "application/octet-stream".to_string(),
    );
    part_headers.insert("content-length".to_string(), part_body.len().to_string());

    let content_range = format!("bytes 0-{}/{}", part_body.len() - 1, part_body.len());
    let _ = cache_manager
        .store_part_as_range_witnessed(
            &cache_key,
            1,
            &content_range,
            &part_headers,
            part_body,
            cache_manager.capture_fill_witness(&cache_key).await,
        )
        .await;

    let stub = StubS3Client::new().with_response_for_etag(
        CACHED_ETAG,
        StubResponse::not_modified_with_etag(CACHED_ETAG),
    );
    let s3_client = stub.clone().into_trait_object();
    let mm = make_metrics();

    let response = HttpProxy::serve_cached_part_validated(
        Method::GET,
        "/bucket/part-304.bin?partNumber=1".parse().unwrap(),
        "s3.amazonaws.com".to_string(),
        signed_headers(&waiter_auth()),
        cache_key,
        1,
        Arc::clone(&cache_manager),
        Arc::clone(&range_handler),
        s3_client,
        std::sync::Arc::new(s3_proxy::config::Config::default()),
        Some(Arc::clone(&mm)),
        &ResolvedSettings::default(),
        &None,
        // Test harness has no request-concurrency permit to thread.
        None,
    )
    .await
    .unwrap();

    assert!(
        response.status().is_success(),
        "part 304 should serve cached part, got {}",
        response.status()
    );

    let (c304, _, _, _) = read_coalescing_stats(&mm).await;
    assert_eq!(c304, 1, "waiter_conditional_304 should be 1 for part");
}

// =========================================================================
// Part validated-serve: 200 → S3 body + metric
// Validates: Requirements 2.3, 2.7
// =========================================================================

#[tokio::test]
async fn part_validated_serve_200_serves_s3_body() {
    let config = non_zero_ttl_config();
    let (_temp_dir, cache_manager, disk_cache_manager) = make_cache_infra(&config).await;
    let range_handler = Arc::new(RangeHandler::new(
        Arc::clone(&cache_manager),
        Arc::clone(&disk_cache_manager),
    ));
    let cache_key = "bucket/part-200.bin".to_string();
    prime_cache(&cache_manager, &cache_key).await;

    // Store part 1
    let part_body = b"PART-1-OLD";
    let mut part_headers: HashMap<String, String> = HashMap::new();
    part_headers.insert("etag".to_string(), CACHED_ETAG.to_string());
    part_headers.insert(
        "last-modified".to_string(),
        CACHED_LAST_MODIFIED.to_string(),
    );
    part_headers.insert(
        "content-type".to_string(),
        "application/octet-stream".to_string(),
    );
    part_headers.insert("content-length".to_string(), part_body.len().to_string());

    let content_range = format!("bytes 0-{}/{}", part_body.len() - 1, part_body.len());
    let _ = cache_manager
        .store_part_as_range_witnessed(
            &cache_key,
            1,
            &content_range,
            &part_headers,
            part_body,
            cache_manager.capture_fill_witness(&cache_key).await,
        )
        .await;

    let stub = StubS3Client::new().with_response_for_etag(
        CACHED_ETAG,
        StubResponse::ok(Bytes::from_static(b"PART-1-NEW-FROM-S3")),
    );
    let s3_client = stub.clone().into_trait_object();
    let mm = make_metrics();

    let response = HttpProxy::serve_cached_part_validated(
        Method::GET,
        "/bucket/part-200.bin?partNumber=1".parse().unwrap(),
        "s3.amazonaws.com".to_string(),
        signed_headers(&waiter_auth()),
        cache_key,
        1,
        Arc::clone(&cache_manager),
        Arc::clone(&range_handler),
        s3_client,
        std::sync::Arc::new(s3_proxy::config::Config::default()),
        Some(Arc::clone(&mm)),
        &ResolvedSettings::default(),
        &None,
        // Test harness has no request-concurrency permit to thread.
        None,
    )
    .await
    .unwrap();

    assert!(response.status().is_success());
    let body = response.into_body().collect().await.unwrap().to_bytes();
    assert_eq!(body.as_ref(), b"PART-1-NEW-FROM-S3");

    let (_, c200, _, _) = read_coalescing_stats(&mm).await;
    assert_eq!(c200, 1, "waiter_conditional_200 should be 1 for part");
}

// =========================================================================
// Part validated-serve: 403 → S3 response unchanged
// Validates: Requirements 2.5
// =========================================================================

#[tokio::test]
async fn part_validated_serve_403_returns_s3_response() {
    let config = non_zero_ttl_config();
    let (_temp_dir, cache_manager, disk_cache_manager) = make_cache_infra(&config).await;
    let range_handler = Arc::new(RangeHandler::new(
        Arc::clone(&cache_manager),
        Arc::clone(&disk_cache_manager),
    ));
    let cache_key = "bucket/part-403.bin".to_string();
    prime_cache(&cache_manager, &cache_key).await;

    // Store part 1
    let part_body = b"PART-1-DATA";
    let mut part_headers: HashMap<String, String> = HashMap::new();
    part_headers.insert("etag".to_string(), CACHED_ETAG.to_string());
    part_headers.insert(
        "last-modified".to_string(),
        CACHED_LAST_MODIFIED.to_string(),
    );
    part_headers.insert(
        "content-type".to_string(),
        "application/octet-stream".to_string(),
    );
    part_headers.insert("content-length".to_string(), part_body.len().to_string());

    let content_range = format!("bytes 0-{}/{}", part_body.len() - 1, part_body.len());
    let _ = cache_manager
        .store_part_as_range_witnessed(
            &cache_key,
            1,
            &content_range,
            &part_headers,
            part_body,
            cache_manager.capture_fill_witness(&cache_key).await,
        )
        .await;

    let stub = StubS3Client::new().with_response_for_etag(
        CACHED_ETAG,
        StubResponse::forbidden().with_body(Bytes::from_static(b"<AccessDenied/>")),
    );
    let s3_client = stub.clone().into_trait_object();
    let mm = make_metrics();

    let response = HttpProxy::serve_cached_part_validated(
        Method::GET,
        "/bucket/part-403.bin?partNumber=1".parse().unwrap(),
        "s3.amazonaws.com".to_string(),
        signed_headers(&waiter_auth()),
        cache_key,
        1,
        Arc::clone(&cache_manager),
        Arc::clone(&range_handler),
        s3_client,
        std::sync::Arc::new(s3_proxy::config::Config::default()),
        Some(Arc::clone(&mm)),
        &ResolvedSettings::default(),
        &None,
        // Test harness has no request-concurrency permit to thread.
        None,
    )
    .await
    .unwrap();

    assert_eq!(response.status(), StatusCode::FORBIDDEN);

    let (_, _, c4xx, _) = read_coalescing_stats(&mm).await;
    assert_eq!(c4xx, 1, "waiter_conditional_4xx should be 1 for part");
}

// =========================================================================
// Part validated-serve: 500 → falls back to cache
// Validates: Requirements 2.3
// =========================================================================

#[tokio::test]
async fn part_validated_serve_500_falls_back_to_cache() {
    let config = non_zero_ttl_config();
    let (_temp_dir, cache_manager, disk_cache_manager) = make_cache_infra(&config).await;
    let range_handler = Arc::new(RangeHandler::new(
        Arc::clone(&cache_manager),
        Arc::clone(&disk_cache_manager),
    ));
    let cache_key = "bucket/part-500.bin".to_string();
    prime_cache(&cache_manager, &cache_key).await;

    // Store part 1
    let part_body = b"PART-1-CACHED";
    let mut part_headers: HashMap<String, String> = HashMap::new();
    part_headers.insert("etag".to_string(), CACHED_ETAG.to_string());
    part_headers.insert(
        "last-modified".to_string(),
        CACHED_LAST_MODIFIED.to_string(),
    );
    part_headers.insert(
        "content-type".to_string(),
        "application/octet-stream".to_string(),
    );
    part_headers.insert("content-length".to_string(), part_body.len().to_string());

    let content_range = format!("bytes 0-{}/{}", part_body.len() - 1, part_body.len());
    let _ = cache_manager
        .store_part_as_range_witnessed(
            &cache_key,
            1,
            &content_range,
            &part_headers,
            part_body,
            cache_manager.capture_fill_witness(&cache_key).await,
        )
        .await;

    let stub = StubS3Client::new().with_response_for_etag(
        CACHED_ETAG,
        StubResponse::with_status(StatusCode::INTERNAL_SERVER_ERROR),
    );
    let s3_client = stub.clone().into_trait_object();
    let mm = make_metrics();

    let response = HttpProxy::serve_cached_part_validated(
        Method::GET,
        "/bucket/part-500.bin?partNumber=1".parse().unwrap(),
        "s3.amazonaws.com".to_string(),
        signed_headers(&waiter_auth()),
        cache_key,
        1,
        Arc::clone(&cache_manager),
        Arc::clone(&range_handler),
        s3_client,
        std::sync::Arc::new(s3_proxy::config::Config::default()),
        Some(Arc::clone(&mm)),
        &ResolvedSettings::default(),
        &None,
        // Test harness has no request-concurrency permit to thread.
        None,
    )
    .await
    .unwrap();

    // On 5xx the helper falls back to serving from cache
    assert!(response.status().is_success());
    let body = response.into_body().collect().await.unwrap().to_bytes();
    // The fallback serves whatever the cache has for this part's byte range.
    // The important assertion is that the response is successful (not 5xx)
    // and the error metric is recorded.
    assert!(!body.is_empty(), "fallback should serve cached part data");

    let (_, _, _, cerr) = read_coalescing_stats(&mm).await;
    assert_eq!(cerr, 1, "waiter_conditional_error should be 1 for part");
}

// =========================================================================
// Part validated-serve: metadata missing → delegates to forward
// Validates: Requirements 2.3
// =========================================================================

#[tokio::test]
async fn part_validated_serve_metadata_missing_delegates_to_forward() {
    let config = zero_ttl_config();
    let (_temp_dir, cache_manager, disk_cache_manager) = make_cache_infra(&config).await;
    let range_handler = Arc::new(RangeHandler::new(
        Arc::clone(&cache_manager),
        Arc::clone(&disk_cache_manager),
    ));
    // Do NOT prime cache — part lookup will fail
    let cache_key = "bucket/part-no-meta.bin".to_string();

    let stub =
        StubS3Client::new().with_default(StubResponse::ok(Bytes::from_static(b"PART-FROM-S3")));
    let s3_client = stub.clone().into_trait_object();

    let response = HttpProxy::serve_cached_part_validated(
        Method::GET,
        "/bucket/part-no-meta.bin?partNumber=1".parse().unwrap(),
        "s3.amazonaws.com".to_string(),
        signed_headers(&waiter_auth()),
        cache_key,
        1,
        Arc::clone(&cache_manager),
        Arc::clone(&range_handler),
        s3_client,
        std::sync::Arc::new(s3_proxy::config::Config::default()),
        None,
        &ResolvedSettings::default(),
        &None,
        // Test harness has no request-concurrency permit to thread.
        None,
    )
    .await
    .unwrap();

    assert_eq!(response.status(), StatusCode::OK);
    let body = response.into_body().collect().await.unwrap().to_bytes();
    assert_eq!(body.as_ref(), b"PART-FROM-S3");

    let captured = stub.captured();
    assert!(!captured.is_empty());
    assert_eq!(captured[0].authorization(), Some(waiter_auth().as_str()));
}

// =========================================================================
// Part validated-serve: an answer proving the cached version superseded
// removes the whole cached object (3.1.1, c-state D182)
// =========================================================================
/// One cell of [`part_validated_serve_superseding_answer_removes_the_whole_object`]: cache the
/// object and its part 1 under [`CACHED_ETAG`], let the part waiter's revalidation get `answer`
/// (sent with `if_match` when given), and report (the waiter's status, a `.meta` naming the
/// cached ETag with ranges listed afterwards, part 1 still found by a lookup afterwards, the
/// waiter took the validated 2xx, 4xx or error arm).
async fn superseding_part_cell(
    name: &str,
    answer: StubResponse,
    if_match: Option<&str>,
) -> (u16, bool, bool, bool) {
    let config = non_zero_ttl_config();
    let (_temp_dir, cache_manager, disk_cache_manager) = make_cache_infra(&config).await;
    let range_handler = Arc::new(RangeHandler::new(
        Arc::clone(&cache_manager),
        Arc::clone(&disk_cache_manager),
    ));
    let cache_key = format!("bucket/{name}.bin");
    prime_cache(&cache_manager, &cache_key).await;
    let part_body = b"PART-1-OLD";
    let mut part_headers: HashMap<String, String> = HashMap::new();
    part_headers.insert("etag".to_string(), CACHED_ETAG.to_string());
    part_headers.insert(
        "last-modified".to_string(),
        CACHED_LAST_MODIFIED.to_string(),
    );
    part_headers.insert("content-length".to_string(), part_body.len().to_string());
    let content_range = format!("bytes 0-{}/{}", part_body.len() - 1, part_body.len());
    let _ = cache_manager
        .store_part_as_range_witnessed(
            &cache_key,
            1,
            &content_range,
            &part_headers,
            part_body,
            cache_manager.capture_fill_witness(&cache_key).await,
        )
        .await;
    let origin = cache_manager
        .origin_verdict(&cache_key, "s3.amazonaws.com")
        .await;
    assert!(
        matches!(
            cache_manager.lookup_part(&cache_key, 1, origin).await,
            Ok(Some(_))
        ),
        "fixture: part 1 of {cache_key} is cached before the waiter runs"
    );
    let stub = StubS3Client::new().with_response_for_etag(CACHED_ETAG, answer);
    let mut headers = signed_headers(&waiter_auth());
    if let Some(tag) = if_match {
        headers.insert("if-match".to_string(), tag.to_string());
    }
    let mm = make_metrics();
    let response = HttpProxy::serve_cached_part_validated(
        Method::GET,
        format!("/{cache_key}?partNumber=1").parse().unwrap(),
        "s3.amazonaws.com".to_string(),
        headers,
        cache_key.clone(),
        1,
        Arc::clone(&cache_manager),
        Arc::clone(&range_handler),
        stub.into_trait_object(),
        std::sync::Arc::new(s3_proxy::config::Config::default()),
        Some(Arc::clone(&mm)),
        &ResolvedSettings::default(),
        &None,
        // Test harness has no request-concurrency permit to thread.
        None,
    )
    .await
    .unwrap();
    let status = response.status().as_u16();
    let _ = response.into_body().collect().await;
    let (_, c200, c4xx, cerr) = read_coalescing_stats(&mm).await;
    let old_meta = cache_manager
        .get_metadata_from_disk(&cache_key)
        .await
        .unwrap()
        .is_some_and(|m| m.object_metadata.etag == CACHED_ETAG && !m.ranges.is_empty());
    let part_found = matches!(
        cache_manager.lookup_part(&cache_key, 1, origin).await,
        Ok(Some(_))
    );
    (status, old_meta, part_found, c200 + c4xx + cerr == 1)
}
/// The coalescing part waiter's revalidation (`serve_cached_part_validated`, reached from
/// `forward_part_with_coordination`'s waiter arm) acts on its answer through the one answer step:
/// a `200` naming another ETag, a `404`, and a `412` to a single strong `If-Match` naming the
/// cached ETag each remove the whole cached object, so the volume no longer holds the old
/// version and a later part lookup misses. A `500` removes nothing, and the cached part is
/// served as a `206` (control).
///
/// Vacuity traps. An adjacent value: the cells assert the `.meta` on the volume and the part
/// lookup, never a log line, and the control keeps the same fixture. A fixture that never reaches
/// the guard: part 1 is found before the waiter runs, and each cell asserts the waiter took its
/// validated arm (one of the 2xx, 4xx or error counters moved).
#[tokio::test]
async fn part_validated_serve_superseding_answer_removes_the_whole_object() {
    let cells = [
        (
            "part-superseded-200",
            StubResponse::ok(Bytes::from_static(b"PART-1-NEW-FROM-S3"))
                .with_header("etag", "\"v2\""),
            None,
        ),
        (
            "part-superseded-404",
            StubResponse::with_status(StatusCode::NOT_FOUND),
            None,
        ),
        (
            "part-superseded-412",
            StubResponse::with_status(StatusCode::PRECONDITION_FAILED),
            Some(CACHED_ETAG),
        ),
        (
            "part-kept-500",
            StubResponse::with_status(StatusCode::INTERNAL_SERVER_ERROR),
            None,
        ),
    ];
    let mut seen = Vec::new();
    for (name, answer, if_match) in cells {
        seen.push((name, superseding_part_cell(name, answer, if_match).await));
    }
    assert_eq!(
        seen,
        vec![
            ("part-superseded-200", (200, false, false, true)),
            ("part-superseded-404", (404, false, false, true)),
            ("part-superseded-412", (412, false, false, true)),
            ("part-kept-500", (206, true, true, true)),
        ],
        "(cell, (the waiter's status, a .meta naming the cached ETag with ranges after it, part 1 \
         found by a lookup after it, the waiter took its validated arm)): a part waiter's answer \
         that proves the cached version superseded must remove the whole object"
    );
}
// =========================================================================
// forward_get_head_with_coordination: Fetcher branch calls
// guard.complete_success() on 2xx, guard.complete_error() on non-2xx
// Validates: Requirements 2.1
// =========================================================================

#[tokio::test]
async fn fetcher_branch_completes_success_on_2xx() {
    let config = zero_ttl_config();
    let (_temp_dir, cache_manager, disk_cache_manager) = make_cache_infra(&config).await;
    let range_handler = Arc::new(RangeHandler::new(
        Arc::clone(&cache_manager),
        Arc::clone(&disk_cache_manager),
    ));
    let inflight_tracker = Arc::new(InFlightTracker::new());
    let cache_key = "bucket/fetcher-success.bin".to_string();

    let stub =
        StubS3Client::new().with_default(StubResponse::ok(Bytes::from_static(b"FETCHER-BODY")));
    let s3_client = stub.clone().into_trait_object();

    let wait_timeout = Duration::from_secs(10);
    let response = HttpProxy::forward_get_head_with_coordination(
        Method::GET,
        "/bucket/fetcher-success.bin".parse().unwrap(),
        "s3.amazonaws.com".to_string(),
        signed_headers(&waiter_auth()),
        cache_key.clone(),
        Arc::clone(&cache_manager),
        s3_client,
        Arc::clone(&inflight_tracker),
        Arc::clone(&range_handler),
        Arc::clone(&config),
        true,
        wait_timeout,
        None,
        &ResolvedSettings::default(),
        &None,
        // Test harness has no request-concurrency permit to thread.
        None,
    )
    .await
    .unwrap();

    assert_eq!(response.status(), StatusCode::OK);
    // The streamed fill completes the guard once the body is read and the store commits.
    let _ = http_body_util::BodyExt::collect(response.into_body()).await;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    while flights_registered(&inflight_tracker, &cache_key) != 0
        && tokio::time::Instant::now() < deadline
    {
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    // After fetcher completes successfully, the flight key should be removed
    assert_eq!(
        flights_registered(&inflight_tracker, &cache_key),
        0,
        "flight key should be removed after fetcher success"
    );
}

#[tokio::test]
async fn fetcher_branch_completes_error_on_non_2xx() {
    let config = zero_ttl_config();
    let (_temp_dir, cache_manager, disk_cache_manager) = make_cache_infra(&config).await;
    let range_handler = Arc::new(RangeHandler::new(
        Arc::clone(&cache_manager),
        Arc::clone(&disk_cache_manager),
    ));
    let inflight_tracker = Arc::new(InFlightTracker::new());
    let cache_key = "bucket/fetcher-error.bin".to_string();

    let stub = StubS3Client::new().with_default(StubResponse::forbidden());
    let s3_client = stub.clone().into_trait_object();

    let wait_timeout = Duration::from_secs(10);
    let response = HttpProxy::forward_get_head_with_coordination(
        Method::GET,
        "/bucket/fetcher-error.bin".parse().unwrap(),
        "s3.amazonaws.com".to_string(),
        signed_headers(&waiter_auth()),
        cache_key.clone(),
        Arc::clone(&cache_manager),
        s3_client,
        Arc::clone(&inflight_tracker),
        Arc::clone(&range_handler),
        Arc::clone(&config),
        true,
        wait_timeout,
        None,
        &ResolvedSettings::default(),
        &None,
        // Test harness has no request-concurrency permit to thread.
        None,
    )
    .await
    .unwrap();

    assert_eq!(response.status(), StatusCode::FORBIDDEN);

    // After fetcher completes with error, the flight key should be removed
    assert_eq!(
        flights_registered(&inflight_tracker, &cache_key),
        0,
        "flight key should be removed after fetcher error"
    );
}

// =========================================================================
// forward_range_with_coordination: Fetcher branch calls
// guard.complete_success() on 2xx, guard.complete_error() on non-2xx
// Validates: Requirements 2.4
// =========================================================================

#[tokio::test]
async fn range_fetcher_branch_completes_success_on_2xx() {
    let config = zero_ttl_config();
    let (_temp_dir, cache_manager, disk_cache_manager) = make_cache_infra(&config).await;
    let range_handler = Arc::new(RangeHandler::new(
        Arc::clone(&cache_manager),
        Arc::clone(&disk_cache_manager),
    ));
    let inflight_tracker = Arc::new(InFlightTracker::new());
    let cache_key = "bucket/range-fetcher-success.bin".to_string();
    let range_spec = RangeSpec { start: 0, end: 99 };
    let overlap = s3_proxy::range_handler::RangeOverlap::all_missing(&range_spec);

    let stub = StubS3Client::new().with_default(
        StubResponse::with_status(StatusCode::PARTIAL_CONTENT)
            .with_body(Bytes::from(vec![0u8; 100]))
            .with_header("content-range", "bytes 0-99/100"),
    );
    let s3_client = stub.clone().into_trait_object();

    let response = HttpProxy::forward_range_with_coordination(
        Method::GET,
        "/bucket/range-fetcher-success.bin".parse().unwrap(),
        "s3.amazonaws.com".to_string(),
        signed_range_headers(&waiter_auth(), 0, 99),
        cache_key.clone(),
        range_spec,
        overlap,
        Arc::clone(&cache_manager),
        Arc::clone(&range_handler),
        s3_client,
        Arc::clone(&config),
        true,
        None,
        Arc::clone(&inflight_tracker),
        None,
        &ResolvedSettings::default(),
        &None,
        // Test harness has no request-concurrency permit to thread.
        None,
    )
    .await
    .unwrap();

    assert!(
        response.status().is_success() || response.status() == StatusCode::PARTIAL_CONTENT,
        "expected success, got {}",
        response.status()
    );

    assert_eq!(
        flights_registered(&inflight_tracker, &cache_key),
        0,
        "flight key should be removed after range fetcher success"
    );
}

#[tokio::test]
async fn range_fetcher_branch_completes_error_on_non_2xx() {
    let config = zero_ttl_config();
    let (_temp_dir, cache_manager, disk_cache_manager) = make_cache_infra(&config).await;
    let range_handler = Arc::new(RangeHandler::new(
        Arc::clone(&cache_manager),
        Arc::clone(&disk_cache_manager),
    ));
    let inflight_tracker = Arc::new(InFlightTracker::new());
    let cache_key = "bucket/range-fetcher-error.bin".to_string();
    let range_spec = RangeSpec { start: 0, end: 99 };
    let overlap = s3_proxy::range_handler::RangeOverlap::all_missing(&range_spec);

    let stub = StubS3Client::new().with_default(StubResponse::forbidden());
    let s3_client = stub.clone().into_trait_object();

    let response = HttpProxy::forward_range_with_coordination(
        Method::GET,
        "/bucket/range-fetcher-error.bin".parse().unwrap(),
        "s3.amazonaws.com".to_string(),
        signed_range_headers(&waiter_auth(), 0, 99),
        cache_key.clone(),
        range_spec,
        overlap,
        Arc::clone(&cache_manager),
        Arc::clone(&range_handler),
        s3_client,
        Arc::clone(&config),
        true,
        None,
        Arc::clone(&inflight_tracker),
        None,
        &ResolvedSettings::default(),
        &None,
        // Test harness has no request-concurrency permit to thread.
        None,
    )
    .await
    .unwrap();

    assert_eq!(response.status(), StatusCode::FORBIDDEN);

    assert_eq!(
        flights_registered(&inflight_tracker, &cache_key),
        0,
        "flight key should be removed after range fetcher error"
    );
}

// =========================================================================
// forward_part_with_coordination: Fetcher branch calls
// guard.complete_success() on 2xx, guard.complete_error() on non-2xx
// Validates: Requirements 2.3
// =========================================================================

#[tokio::test]
async fn part_fetcher_branch_completes_success_on_2xx() {
    let config = zero_ttl_config();
    let (_temp_dir, cache_manager, disk_cache_manager) = make_cache_infra(&config).await;
    let range_handler = Arc::new(RangeHandler::new(
        Arc::clone(&cache_manager),
        Arc::clone(&disk_cache_manager),
    ));
    let inflight_tracker = Arc::new(InFlightTracker::new());
    let cache_key = "bucket/part-fetcher-success.bin".to_string();

    let stub = StubS3Client::new().with_default(StubResponse::ok(Bytes::from_static(b"PART-BODY")));
    let s3_client = stub.clone().into_trait_object();

    let wait_timeout = Duration::from_secs(10);
    let response = HttpProxy::forward_part_with_coordination(
        Method::GET,
        "/bucket/part-fetcher-success.bin?partNumber=1"
            .parse()
            .unwrap(),
        "s3.amazonaws.com".to_string(),
        signed_headers(&waiter_auth()),
        cache_key.clone(),
        1,
        Arc::clone(&cache_manager),
        s3_client,
        Arc::clone(&inflight_tracker),
        Arc::clone(&range_handler),
        std::sync::Arc::new(s3_proxy::config::Config::default()),
        true,
        wait_timeout,
        None,
        &ResolvedSettings::default(),
        &None,
        // Test harness has no request-concurrency permit to thread.
        None,
    )
    .await
    .unwrap();

    assert_eq!(response.status(), StatusCode::OK);

    assert_eq!(
        flights_registered(&inflight_tracker, &cache_key),
        0,
        "flight key should be removed after part fetcher success"
    );
}

#[tokio::test]
async fn part_fetcher_branch_completes_error_on_non_2xx() {
    let config = zero_ttl_config();
    let (_temp_dir, cache_manager, disk_cache_manager) = make_cache_infra(&config).await;
    let range_handler = Arc::new(RangeHandler::new(
        Arc::clone(&cache_manager),
        Arc::clone(&disk_cache_manager),
    ));
    let inflight_tracker = Arc::new(InFlightTracker::new());
    let cache_key = "bucket/part-fetcher-error.bin".to_string();

    let stub = StubS3Client::new().with_default(StubResponse::forbidden());
    let s3_client = stub.clone().into_trait_object();

    let wait_timeout = Duration::from_secs(10);
    let response = HttpProxy::forward_part_with_coordination(
        Method::GET,
        "/bucket/part-fetcher-error.bin?partNumber=1"
            .parse()
            .unwrap(),
        "s3.amazonaws.com".to_string(),
        signed_headers(&waiter_auth()),
        cache_key.clone(),
        1,
        Arc::clone(&cache_manager),
        s3_client,
        Arc::clone(&inflight_tracker),
        Arc::clone(&range_handler),
        std::sync::Arc::new(s3_proxy::config::Config::default()),
        true,
        wait_timeout,
        None,
        &ResolvedSettings::default(),
        &None,
        // Test harness has no request-concurrency permit to thread.
        None,
    )
    .await
    .unwrap();

    assert_eq!(response.status(), StatusCode::FORBIDDEN);

    assert_eq!(
        flights_registered(&inflight_tracker, &cache_key),
        0,
        "flight key should be removed after part fetcher error"
    );
}

// =========================================================================
// Inline full-object expired revalidation (task 6):
// config.cache.download_coordination.enabled=false bypasses the wrapper
// Validates: Requirements 3.7
// =========================================================================

#[tokio::test]
async fn coordination_disabled_bypasses_inflight_tracker_full_object() {
    let config = coordination_disabled_config();
    let (_temp_dir, cache_manager, disk_cache_manager) = make_cache_infra(&config).await;
    let range_handler = Arc::new(RangeHandler::new(
        Arc::clone(&cache_manager),
        Arc::clone(&disk_cache_manager),
    ));
    let inflight_tracker = Arc::new(InFlightTracker::new());
    let cache_key = "bucket/disabled-full.bin".to_string();

    let stub =
        StubS3Client::new().with_default(StubResponse::ok(Bytes::from_static(b"DIRECT-BODY")));
    let s3_client = stub.clone().into_trait_object();

    let wait_timeout = Duration::from_secs(10);
    let response = HttpProxy::forward_get_head_with_coordination(
        Method::GET,
        "/bucket/disabled-full.bin".parse().unwrap(),
        "s3.amazonaws.com".to_string(),
        signed_headers(&waiter_auth()),
        cache_key.clone(),
        Arc::clone(&cache_manager),
        s3_client,
        Arc::clone(&inflight_tracker),
        Arc::clone(&range_handler),
        Arc::clone(&config),
        false, // coordination_enabled = false
        wait_timeout,
        None,
        &ResolvedSettings::default(),
        &None,
        // Test harness has no request-concurrency permit to thread.
        None,
    )
    .await
    .unwrap();

    assert_eq!(response.status(), StatusCode::OK);
    let body = response.into_body().collect().await.unwrap().to_bytes();
    assert_eq!(body.as_ref(), b"DIRECT-BODY");

    // InFlightTracker should never have been called
    assert_eq!(
        flights_registered(&inflight_tracker, &cache_key),
        0,
        "InFlightTracker should not be used when coordination is disabled"
    );

    // Verify the stub received the request directly (no conditional headers)
    let captured = stub.captured();
    assert_eq!(captured.len(), 1);
    assert_eq!(captured[0].authorization(), Some(waiter_auth().as_str()));
    // No If-None-Match should be present (direct forward, not conditional)
    assert_eq!(captured[0].if_none_match(), None);
}

// =========================================================================
// Inline range expired revalidation (task 7):
// config.cache.download_coordination.enabled=false bypasses the wrapper
// Validates: Requirements 3.7
// =========================================================================

#[tokio::test]
async fn coordination_disabled_bypasses_inflight_tracker_range() {
    let config = coordination_disabled_config();
    let (_temp_dir, cache_manager, disk_cache_manager) = make_cache_infra(&config).await;
    let range_handler = Arc::new(RangeHandler::new(
        Arc::clone(&cache_manager),
        Arc::clone(&disk_cache_manager),
    ));
    let inflight_tracker = Arc::new(InFlightTracker::new());
    let cache_key = "bucket/disabled-range.bin".to_string();
    let range_spec = RangeSpec { start: 0, end: 49 };
    let overlap = s3_proxy::range_handler::RangeOverlap::all_missing(&range_spec);

    let stub = StubS3Client::new().with_default(
        StubResponse::with_status(StatusCode::PARTIAL_CONTENT)
            .with_body(Bytes::from(vec![0u8; 50]))
            .with_header("content-range", "bytes 0-49/50"),
    );
    let s3_client = stub.clone().into_trait_object();

    let response = HttpProxy::forward_range_with_coordination(
        Method::GET,
        "/bucket/disabled-range.bin".parse().unwrap(),
        "s3.amazonaws.com".to_string(),
        signed_range_headers(&waiter_auth(), 0, 49),
        cache_key.clone(),
        range_spec,
        overlap,
        Arc::clone(&cache_manager),
        Arc::clone(&range_handler),
        s3_client,
        Arc::clone(&config),
        true,
        None,
        Arc::clone(&inflight_tracker),
        None,
        &ResolvedSettings::default(),
        &None,
        // Test harness has no request-concurrency permit to thread.
        None,
    )
    .await
    .unwrap();

    assert!(
        response.status().is_success() || response.status() == StatusCode::PARTIAL_CONTENT,
        "expected success, got {}",
        response.status()
    );

    // InFlightTracker should never have been called
    assert_eq!(
        flights_registered(&inflight_tracker, &cache_key),
        0,
        "InFlightTracker should not be used when coordination is disabled (range)"
    );
}

// =========================================================================
// The full-object waiter streams a 200 and drops a superseded entry
// =========================================================================

mod full_object_waiter_followups {
    use super::*;

    use std::net::SocketAddr;

    use async_trait::async_trait;
    use http_body_util::Full;
    use hyper_util::rt::TokioExecutor;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    use s3_proxy::cache_types::ObjectMetadata;
    use s3_proxy::connection_pool::ConnectionPoolManager;
    use s3_proxy::{Result, S3ClientApi, S3RequestContext, S3Response, S3ResponseBody};

    /// Bytes the stalling body server sends before it stops writing.
    const FIRST_CHUNK: usize = 4096;
    /// The `content-length` it declares: far more than it will ever send.
    const DECLARED: u64 = 1 << 30;

    /// Answer every connection with a `200` declaring `DECLARED` bytes, write
    /// `FIRST_CHUNK` of them, then hold the socket open without writing more: an
    /// object far larger than memory, or an origin that is slow to finish one.
    async fn spawn_stalling_body_server() -> SocketAddr {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let addr = listener.local_addr().expect("addr");
        tokio::spawn(async move {
            while let Ok((mut stream, _)) = listener.accept().await {
                tokio::spawn(async move {
                    let mut buf = [0u8; 4096];
                    let _ = stream.read(&mut buf).await;
                    let head = format!("HTTP/1.1 200 OK\r\ncontent-length: {DECLARED}\r\n\r\n");
                    let _ = stream.write_all(head.as_bytes()).await;
                    let _ = stream.write_all(&vec![b'N'; FIRST_CHUNK]).await;
                    let _ = stream.flush().await;
                    tokio::time::sleep(Duration::from_secs(120)).await;
                });
            }
        });
        addr
    }

    /// An origin whose object has changed: every request gets a `200` with a new
    /// ETag and a streamed body from the stalling server.
    #[derive(Clone)]
    struct ChangedObjectOrigin {
        body_server: SocketAddr,
        delegate: StubS3Client,
    }

    #[async_trait]
    impl S3ClientApi for ChangedObjectOrigin {
        async fn forward_request(&self, context: S3RequestContext) -> Result<S3Response> {
            let mut headers = HashMap::new();
            headers.insert("etag".to_string(), "\"changed-etag\"".to_string());
            headers.insert("content-length".to_string(), DECLARED.to_string());
            headers.insert(
                "content-type".to_string(),
                "application/octet-stream".to_string(),
            );
            let body = if context.allow_streaming {
                let client = hyper_util::client::legacy::Client::builder(TokioExecutor::new())
                    .build_http::<Full<Bytes>>();
                let response = client
                    .get(
                        format!("http://{}/", self.body_server)
                            .parse()
                            .expect("uri"),
                    )
                    .await
                    .expect("body server");
                Some(S3ResponseBody::Streaming(response.into_body()))
            } else {
                // A buffered context would collect the whole declared body in the
                // client; that is the defect, so stand in with what arrived first.
                Some(S3ResponseBody::Buffered(Bytes::from(vec![
                    b'N';
                    FIRST_CHUNK
                ])))
            };
            Ok(S3Response {
                status: StatusCode::OK,
                headers,
                body,
                request_duration: Duration::ZERO,
            })
        }

        fn extract_metadata_from_response(
            &self,
            headers: &HashMap<String, String>,
        ) -> CacheMetadata {
            self.delegate.extract_metadata_from_response(headers)
        }

        fn extract_object_metadata_from_response(
            &self,
            headers: &HashMap<String, String>,
        ) -> ObjectMetadata {
            self.delegate.extract_object_metadata_from_response(headers)
        }

        fn get_connection_pool(&self) -> Arc<tokio::sync::RwLock<ConnectionPoolManager>> {
            self.delegate.get_connection_pool()
        }

        async fn set_metrics_manager(
            &self,
            _metrics_manager: Arc<tokio::sync::RwLock<MetricsManager>>,
        ) {
        }

        async fn register_endpoint(&self, _endpoint: &str) {}

        async fn refresh_dns(&self) -> Result<()> {
            Ok(())
        }

        fn get_inflight_ledger(&self) -> Arc<s3_proxy::inflight_ledger::InflightLedger> {
            self.delegate.get_inflight_ledger()
        }
    }

    /// A waiter whose revalidation finds the object changed gets S3's `200` streamed:
    /// its response is returned, and its first bytes readable, while the origin is still
    /// sending. Collecting the body first held the whole object in memory with no
    /// in-flight ledger reservation, and returned nothing until the origin finished.
    #[tokio::test]
    async fn full_get_waiter_200_is_streamed_not_collected() {
        let config = zero_ttl_config();
        let (_temp_dir, cache_manager, disk_cache_manager) = make_cache_infra(&config).await;
        let range_handler = Arc::new(RangeHandler::new(
            Arc::clone(&cache_manager),
            Arc::clone(&disk_cache_manager),
        ));
        let cache_key = "bucket/scn1-full-200-stream.bin".to_string();
        prime_cache(&cache_manager, &cache_key).await;
        let origin = ChangedObjectOrigin {
            body_server: spawn_stalling_body_server().await,
            delegate: StubS3Client::new(),
        };
        let s3_client: Arc<dyn S3ClientApi + Send + Sync> = Arc::new(origin);

        let resolved = ResolvedSettings::default();
        let serve = HttpProxy::serve_from_cache_validated(
            Method::GET,
            "/bucket/scn1-full-200-stream.bin".parse().unwrap(),
            "s3.amazonaws.com".to_string(),
            signed_headers(&waiter_auth()),
            cache_key.clone(),
            Arc::clone(&cache_manager),
            Arc::clone(&range_handler),
            s3_client,
            Arc::clone(&config),
            Some(make_metrics()),
            &resolved,
            &None,
            None,
        );
        let response = tokio::time::timeout(Duration::from_secs(5), serve)
            .await
            .expect(
                "the waiter's 200 was not returned while the origin was still sending: \
                 its body is being collected before the response",
            )
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let mut body = response.into_body();
        let frame = tokio::time::timeout(Duration::from_secs(5), body.frame())
            .await
            .expect("first frame within 5s")
            .expect("a frame")
            .expect("frame ok");
        let data = frame.into_data().expect("a data frame");
        assert!(
            !data.is_empty() && data.iter().all(|b| *b == b'N'),
            "the first bytes are S3's: {} bytes",
            data.len()
        );
    }

    /// When the client's own `If-None-Match: *` gets a `304` naming another ETag than the
    /// cached one, the object was overwritten: the client gets S3's `304` and the
    /// superseded entry is invalidated, as the range waiter does in the same case.
    #[tokio::test]
    async fn full_get_waiter_304_naming_another_etag_invalidates_the_entry() {
        let config = zero_ttl_config();
        let (_temp_dir, cache_manager, disk_cache_manager) = make_cache_infra(&config).await;
        let range_handler = Arc::new(RangeHandler::new(
            Arc::clone(&cache_manager),
            Arc::clone(&disk_cache_manager),
        ));
        let cache_key = "bucket/scn1-full-304-other.bin".to_string();
        prime_cache(&cache_manager, &cache_key).await;
        assert!(
            cache_manager
                .get_metadata_from_disk(&cache_key)
                .await
                .ok()
                .flatten()
                .is_some(),
            "fixture: the primed entry is visible"
        );

        let stub = StubS3Client::new()
            .with_default(StubResponse::not_modified_with_etag("\"overwritten-etag\""));
        let s3_client = stub.clone().into_trait_object();
        let mut headers = signed_headers(&waiter_auth());
        headers.insert("if-none-match".to_string(), "*".to_string());

        let response = HttpProxy::serve_from_cache_validated(
            Method::GET,
            "/bucket/scn1-full-304-other.bin".parse().unwrap(),
            "s3.amazonaws.com".to_string(),
            headers,
            cache_key.clone(),
            Arc::clone(&cache_manager),
            Arc::clone(&range_handler),
            s3_client,
            Arc::clone(&config),
            Some(make_metrics()),
            &ResolvedSettings::default(),
            &None,
            None,
        )
        .await
        .unwrap();

        assert_eq!(response.status(), StatusCode::NOT_MODIFIED);
        assert!(
            cache_manager
                .get_metadata_from_disk(&cache_key)
                .await
                .ok()
                .flatten()
                .is_none(),
            "a 304 naming another ETag left the superseded entry in place"
        );
    }

    /// Control: a `304` to the client's own conditional naming the cached ETag leaves
    /// the entry in place.
    #[tokio::test]
    async fn control_full_get_waiter_304_naming_the_cached_etag_keeps_the_entry() {
        let config = zero_ttl_config();
        let (_temp_dir, cache_manager, disk_cache_manager) = make_cache_infra(&config).await;
        let range_handler = Arc::new(RangeHandler::new(
            Arc::clone(&cache_manager),
            Arc::clone(&disk_cache_manager),
        ));
        let cache_key = "bucket/scn1-full-304-same.bin".to_string();
        prime_cache(&cache_manager, &cache_key).await;

        let stub =
            StubS3Client::new().with_default(StubResponse::not_modified_with_etag(CACHED_ETAG));
        let s3_client = stub.clone().into_trait_object();
        let mut headers = signed_headers(&waiter_auth());
        headers.insert("if-none-match".to_string(), CACHED_ETAG.to_string());

        let response = HttpProxy::serve_from_cache_validated(
            Method::GET,
            "/bucket/scn1-full-304-same.bin".parse().unwrap(),
            "s3.amazonaws.com".to_string(),
            headers,
            cache_key.clone(),
            Arc::clone(&cache_manager),
            Arc::clone(&range_handler),
            s3_client,
            Arc::clone(&config),
            Some(make_metrics()),
            &ResolvedSettings::default(),
            &None,
            None,
        )
        .await
        .unwrap();

        assert_eq!(response.status(), StatusCode::NOT_MODIFIED);
        assert!(cache_manager
            .get_metadata_from_disk(&cache_key)
            .await
            .ok()
            .flatten()
            .is_some());
    }
}

/// How many flights are registered under any key shape this fixture's requests can produce:
/// the full-object key, the range keys the tests ask for (the whole-body ranges of the two
/// bodies, which are also the page key a page-widened fill of an object that size registers,
/// and the 100- and 50-byte ones) and part 1.
fn flights_registered(tracker: &InFlightTracker, cache_key: &str) -> usize {
    let keys = [
        InFlightTracker::make_full_key(cache_key),
        InFlightTracker::make_range_key(cache_key, 0, 99),
        InFlightTracker::make_range_key(cache_key, 0, 49),
        InFlightTracker::make_range_key(cache_key, 0, CACHED_BODY.len() as u64 - 1),
        InFlightTracker::make_range_key(cache_key, 0, S3_FRESH_BODY.len() as u64 - 1),
        InFlightTracker::make_part_key(cache_key, 1),
    ];
    crate::inflight_tracker::registered(
        tracker,
        &keys.iter().map(String::as_str).collect::<Vec<_>>(),
    )
}
// =========================================================================
// The proxy's Referer on each coalescing waiter's revalidation
// =========================================================================
/// The Referer the requests below are sent with, as `server.add_referer_header` builds it.
const PROXY_REFERER: &str = "s3-hybrid-cache/waiter-test-host";
/// The `Referer` of each request `stub` received, if it carried one, with `(none)` for a
/// request that carried no `If-None-Match` (not a revalidation).
fn captured_referer(stub: &StubS3Client) -> Vec<Option<String>> {
    stub.captured()
        .iter()
        .map(|req| {
            if req.if_none_match().is_none() {
                return Some("(none: not a revalidation)".to_string());
            }
            req.headers
                .iter()
                .find(|(k, _)| k.eq_ignore_ascii_case("referer"))
                .map(|(_, v)| v.clone())
        })
        .collect()
}
/// With `add_referer_header` on, the conditional request each coalescing waiter sends to
/// revalidate its cached copy carries the proxy's Referer, as every other request the proxy
/// forwards does, so an S3 access-log query that groups by Referer counts it as proxied. One
/// arm each: the full-object waiter and the range waiter. The proxy supplied the validator
/// on both, so the Referer carries the revalidation mark.
///
/// Red side: both waiters built their conditional request from the client's headers and
/// sent it with no Referer (S3 answered the revalidations `304`, and the access log recorded
/// them without one).
#[tokio::test]
async fn validated_waiter_revalidations_carry_the_proxy_referer() {
    let referer = Some(PROXY_REFERER.to_string());
    let want = vec![Some(format!("{PROXY_REFERER} revalidation"))];
    let config = zero_ttl_config();
    let (_temp_dir, cache_manager, disk_cache_manager) = make_cache_infra(&config).await;
    let range_handler = Arc::new(RangeHandler::new(
        Arc::clone(&cache_manager),
        Arc::clone(&disk_cache_manager),
    ));
    let mut wrong = Vec::new();
    // The full-object waiter.
    let cache_key = "bucket/referer-full.bin".to_string();
    prime_cache(&cache_manager, &cache_key).await;
    let stub =
        StubS3Client::new().with_response_for_etag(CACHED_ETAG, StubResponse::not_modified());
    let _ = HttpProxy::serve_from_cache_validated(
        Method::GET,
        "/bucket/referer-full.bin".parse().unwrap(),
        "s3.amazonaws.com".to_string(),
        signed_headers(&waiter_auth()),
        cache_key,
        Arc::clone(&cache_manager),
        Arc::clone(&range_handler),
        stub.clone().into_trait_object(),
        Arc::clone(&config),
        None,
        &ResolvedSettings::default(),
        &referer,
        None,
    )
    .await
    .unwrap();
    if captured_referer(&stub) != want {
        wrong.push(format!(
            "serve_from_cache_validated: {:?}",
            captured_referer(&stub)
        ));
    }
    // The range waiter.
    let cache_key = "bucket/referer-range.bin".to_string();
    prime_cache(&cache_manager, &cache_key).await;
    let stub = StubS3Client::new().with_response_for_etag(
        CACHED_ETAG,
        StubResponse::not_modified_with_etag(CACHED_ETAG),
    );
    let _ = HttpProxy::serve_range_from_cache_validated(
        Method::GET,
        "/bucket/referer-range.bin".parse().unwrap(),
        "s3.amazonaws.com".to_string(),
        signed_range_headers(&waiter_auth(), 0, CACHED_BODY.len() as u64 - 1),
        cache_key,
        RangeSpec {
            start: 0,
            end: CACHED_BODY.len() as u64 - 1,
        },
        Arc::clone(&cache_manager),
        Arc::clone(&range_handler),
        stub.clone().into_trait_object(),
        Arc::clone(&config),
        true,
        None,
        &ResolvedSettings::default(),
        &referer,
        None,
    )
    .await
    .unwrap();
    if captured_referer(&stub) != want {
        wrong.push(format!(
            "serve_range_from_cache_validated: {:?}",
            captured_referer(&stub)
        ));
    }
    assert!(
        wrong.is_empty(),
        "A WAITER'S REVALIDATION REACHED S3 WITHOUT THE PROXY'S REFERER (want {want:?}):\n{}",
        wrong.join("\n")
    );
}
