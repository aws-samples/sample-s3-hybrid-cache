//! The coalescing part waiter (`serve_cached_part_validated`) revalidates its cached part with
//! the proxy's own `If-None-Match`, and that request carries the marked Referer
//! `<proxy referer> revalidation`. A waiter whose client sent its own `If-None-Match` sends the
//! plain value.
use super::support::StoreResponseExt as _;
use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, SystemTime};

use hyper::Method;
use tempfile::TempDir;

use super::common::{StubResponse, StubS3Client};
use s3_proxy::bucket_settings::ResolvedSettings;
use s3_proxy::cache::{CacheEvictionAlgorithm, CacheManager};
use s3_proxy::cache_types::CacheMetadata;
use s3_proxy::config::Config;
use s3_proxy::http_proxy::HttpProxy;
use s3_proxy::metrics::MetricsManager;
use s3_proxy::range_handler::RangeHandler;

const CACHED_BODY: &[u8] = b"CACHED-OBJECT-BODY-DATA";
const PART_BODY: &[u8] = b"PART-1-DATA-CONTENT";
const CACHED_ETAG: &str = "\"part-waiter-etag\"";
const CACHED_LAST_MODIFIED: &str = "Wed, 01 Jan 2025 00:00:00 GMT";
/// The Referer the requests below are sent with, as `server.add_referer_header` builds it.
const PROXY_REFERER: &str = "Hybrid Cache for Amazon S3/3.0.8 (part-waiter-test-host)";
const MARKED: &str = "Hybrid Cache for Amazon S3/3.0.8 (part-waiter-test-host) revalidation";

fn waiter_headers() -> HashMap<String, String> {
    let mut headers = HashMap::new();
    headers.insert(
        "authorization".to_string(),
        "AWS4-HMAC-SHA256 Credential=AKIA-WAITER/20250101/us-east-1/s3/aws4_request, \
         SignedHeaders=host;x-amz-date, Signature=waiter01"
            .to_string(),
    );
    headers.insert("host".to_string(), "s3.amazonaws.com".to_string());
    headers.insert("x-amz-date".to_string(), "20250101T000000Z".to_string());
    headers
}

/// A config whose `get_ttl` agrees with `ResolvedSettings::default()`, so the part lookup
/// finds the stored part.
fn config() -> Arc<Config> {
    let mut config = Config::default();
    config.cache.get_ttl = ResolvedSettings::default().get_ttl;
    config.cache.head_ttl = Duration::from_secs(0);
    config.cache.download_coordination.enabled = true;
    config.cache.download_coordination.wait_timeout_secs = 10;
    config.cache.ram_cache_enabled = false;
    Arc::new(config)
}

async fn cache_with_part(
    config: &Arc<Config>,
    cache_key: &str,
) -> (TempDir, Arc<CacheManager>, Arc<RangeHandler>) {
    let temp_dir = TempDir::new().expect("tempdir");
    let cache_manager = Arc::new(CacheManager::new_with_shared_storage(
        temp_dir.path().to_path_buf(),
        config.cache.ram_cache_enabled,
        config.cache.max_ram_cache_size,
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
        64,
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
    let mut object_headers = headers.clone();
    object_headers.insert("content-length".to_string(), CACHED_BODY.len().to_string());
    cache_manager
        .store_response_with_headers(
            cache_key,
            CACHED_BODY,
            object_headers,
            CacheMetadata {
                etag: CACHED_ETAG.to_string(),
                last_modified: CACHED_LAST_MODIFIED.to_string(),
                content_length: CACHED_BODY.len() as u64,
                part_number: None,
                cache_control: None,
                access_count: 0,
                last_accessed: SystemTime::now(),
            },
        )
        .await
        .expect("prime cache");
    headers.insert("content-length".to_string(), PART_BODY.len().to_string());
    let content_range = format!("bytes 0-{}/{}", PART_BODY.len() - 1, PART_BODY.len());
    let _ = cache_manager
        .store_part_as_range_witnessed(
            cache_key,
            1,
            &content_range,
            &headers,
            PART_BODY,
            cache_manager.capture_fill_witness(cache_key).await,
        )
        .await;
    let range_handler = Arc::new(RangeHandler::new(
        Arc::clone(&cache_manager),
        Arc::clone(&disk_cache_manager),
    ));
    (temp_dir, cache_manager, range_handler)
}

/// The waiter's revalidation as `stub` received it: `(If-None-Match, Referer)` of each request.
fn captured(stub: &StubS3Client) -> Vec<(Option<String>, Option<String>)> {
    stub.captured()
        .iter()
        .map(|req| {
            let referer = req
                .headers
                .iter()
                .find(|(k, _)| k.eq_ignore_ascii_case("referer"))
                .map(|(_, v)| v.clone());
            (req.if_none_match().map(str::to_string), referer)
        })
        .collect()
}

/// One arm each: a waiter whose client sent no validator (the proxy injects the cached ETag,
/// so the request is marked), and one whose client sent its own `If-None-Match` (plain). S3
/// answers both `304`; `waiter_conditional_304` moving is the precondition that the
/// revalidation inside `serve_cached_part_validated` ran rather than a forward.
///
/// Red side (before the mark): the proxy-injected arm carried the plain value.
#[tokio::test]
async fn the_part_waiter_revalidation_carries_the_marked_referer() {
    let config = config();
    let referer = Some(PROXY_REFERER.to_string());
    let mut wrong = Vec::new();
    for (arm, client_etag, want) in [
        ("proxy-injected validator", None, MARKED),
        (
            "client's own If-None-Match",
            Some(CACHED_ETAG),
            PROXY_REFERER,
        ),
    ] {
        let cache_key = format!("bucket/part-waiter-{}.bin", client_etag.is_some());
        let (_dir, cache_manager, range_handler) = cache_with_part(&config, &cache_key).await;
        let stub = StubS3Client::new().with_response_for_etag(
            CACHED_ETAG,
            StubResponse::not_modified_with_etag(CACHED_ETAG),
        );
        let mm = Arc::new(tokio::sync::RwLock::new(MetricsManager::new()));
        let mut headers = waiter_headers();
        if let Some(etag) = client_etag {
            headers.insert("if-none-match".to_string(), etag.to_string());
        }
        let response = HttpProxy::serve_cached_part_validated(
            Method::GET,
            format!("/{cache_key}?partNumber=1").parse().unwrap(),
            "s3.amazonaws.com".to_string(),
            headers,
            cache_key.clone(),
            1,
            cache_manager,
            range_handler,
            stub.clone().into_trait_object(),
            Arc::clone(&config),
            Some(Arc::clone(&mm)),
            &ResolvedSettings::default(),
            &referer,
            None,
        )
        .await
        .unwrap();
        let c304 = mm
            .read()
            .await
            .collect_metrics()
            .await
            .coalescing
            .expect("coalescing metrics")
            .waiter_conditional_304;
        assert_eq!(
            c304,
            1,
            "PRECONDITION ({arm}): the part waiter must revalidate and be answered 304 (status \
             {}, requests {:?})",
            response.status(),
            captured(&stub)
        );
        let seen = captured(&stub);
        let referers: Vec<Option<String>> = seen
            .iter()
            .filter(|(inm, _)| inm.as_deref() == Some(CACHED_ETAG))
            .map(|(_, r)| r.clone())
            .collect();
        if referers.is_empty() || referers.iter().any(|r| r.as_deref() != Some(want)) {
            wrong.push(format!("{arm}: want {want:?}, requests {seen:?}"));
        }
    }
    assert!(
        wrong.is_empty(),
        "THE PART WAITER'S REVALIDATION CARRIED THE WRONG REFERER:\n{}",
        wrong.join("\n")
    );
}
