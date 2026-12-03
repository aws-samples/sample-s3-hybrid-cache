//! A coalescing waiter whose client sent its own `If-None-Match` passes that conditional through
//! (`serve_from_cache_validated`, `serve_range_from_cache_validated`), and the request carries
//! the plain Referer: the proxy supplied no validator, so it is not a revalidation the proxy built
//! and takes no mark. `part_waiter_revalidation_referer_test` holds the part waiter's arm.
use super::common::{StubResponse, StubS3Client};
use super::support::StoreResponseExt as _;
use hyper::Method;
use s3_proxy::bucket_settings::ResolvedSettings;
use s3_proxy::cache::{CacheEvictionAlgorithm, CacheManager};
use s3_proxy::cache_types::CacheMetadata;
use s3_proxy::config::Config;
use s3_proxy::http_proxy::HttpProxy;
use s3_proxy::metrics::MetricsManager;
use s3_proxy::range_handler::{RangeHandler, RangeSpec};
use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, SystemTime};
use tempfile::TempDir;
const CACHED_BODY: &[u8] = b"CACHED-OBJECT-BODY-DATA";
const CACHED_ETAG: &str = "\"client-conditional-etag\"";
const CACHED_LAST_MODIFIED: &str = "Wed, 01 Jan 2025 00:00:00 GMT";
/// The Referer the requests below are sent with, as `server.add_referer_header` builds it.
const PROXY_REFERER: &str = "Hybrid Cache for Amazon S3/3.0.8 (client-conditional-test-host)";
/// A waiter's client headers, signed, with the client's own `If-None-Match`.
fn client_conditional_headers() -> HashMap<String, String> {
    let mut headers = HashMap::new();
    headers.insert(
        "authorization".to_string(),
        "AWS4-HMAC-SHA256 Credential=AKIA-WAITER/20250101/us-east-1/s3/aws4_request, \
         SignedHeaders=host;if-none-match;x-amz-date, Signature=waiter01"
            .to_string(),
    );
    headers.insert("host".to_string(), "s3.amazonaws.com".to_string());
    headers.insert("x-amz-date".to_string(), "20250101T000000Z".to_string());
    headers.insert("if-none-match".to_string(), CACHED_ETAG.to_string());
    headers
}
fn config() -> Arc<Config> {
    let mut config = Config::default();
    config.cache.get_ttl = Duration::from_secs(0);
    config.cache.head_ttl = Duration::from_secs(0);
    config.cache.download_coordination.enabled = true;
    config.cache.download_coordination.wait_timeout_secs = 10;
    config.cache.ram_cache_enabled = false;
    Arc::new(config)
}
/// A cache holding `cache_key` as a whole object, and a range handler over it.
async fn cache_with_object(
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
    headers.insert("content-length".to_string(), CACHED_BODY.len().to_string());
    cache_manager
        .store_response_with_headers(
            cache_key,
            CACHED_BODY,
            headers,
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
    let range_handler = Arc::new(RangeHandler::new(
        Arc::clone(&cache_manager),
        Arc::clone(&disk_cache_manager),
    ));
    (temp_dir, cache_manager, range_handler)
}
/// `(If-None-Match, Referer)` of each request `stub` received.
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
/// `waiter_conditional_304` of `mm`: the precondition that the waiter's own conditional request
/// ran, rather than a forward.
async fn conditional_304(mm: &Arc<tokio::sync::RwLock<MetricsManager>>) -> u64 {
    mm.read()
        .await
        .collect_metrics()
        .await
        .coalescing
        .expect("coalescing metrics")
        .waiter_conditional_304
}
/// One arm each: the full-object waiter and the range waiter, each with the client's own
/// `If-None-Match`, which S3 answers `304`. Each request carries the plain Referer.
///
/// Red side (lever: `add_revalidation_referer` marks whenever the outgoing request carries a
/// validator, ignoring the client's): both arms carry the marked value.
#[tokio::test]
async fn a_waiter_passing_the_clients_conditional_through_sends_the_plain_referer() {
    let config = config();
    let referer = Some(PROXY_REFERER.to_string());
    let mut wrong = Vec::new();
    for arm in [
        "serve_from_cache_validated",
        "serve_range_from_cache_validated",
    ] {
        let cache_key = format!("bucket/client-conditional-{arm}.bin");
        let uri: hyper::Uri = format!("/{cache_key}").parse().unwrap();
        let (_dir, cache_manager, range_handler) = cache_with_object(&config, &cache_key).await;
        let stub = StubS3Client::new().with_response_for_etag(
            CACHED_ETAG,
            StubResponse::not_modified_with_etag(CACHED_ETAG),
        );
        let mm = Arc::new(tokio::sync::RwLock::new(MetricsManager::new()));
        let status = if arm == "serve_from_cache_validated" {
            HttpProxy::serve_from_cache_validated(
                Method::GET,
                uri,
                "s3.amazonaws.com".to_string(),
                client_conditional_headers(),
                cache_key.clone(),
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
            .unwrap()
            .status()
        } else {
            let end = CACHED_BODY.len() as u64 - 1;
            let mut headers = client_conditional_headers();
            headers.insert("range".to_string(), format!("bytes=0-{end}"));
            HttpProxy::serve_range_from_cache_validated(
                Method::GET,
                uri,
                "s3.amazonaws.com".to_string(),
                headers,
                cache_key.clone(),
                RangeSpec { start: 0, end },
                cache_manager,
                range_handler,
                stub.clone().into_trait_object(),
                Arc::clone(&config),
                true,
                Some(Arc::clone(&mm)),
                &ResolvedSettings::default(),
                &referer,
                None,
            )
            .await
            .unwrap()
            .status()
        };
        let seen = captured(&stub);
        assert_eq!(
            conditional_304(&mm).await,
            1,
            "PRECONDITION ({arm}): the waiter must send the client's conditional and be \
             answered 304 (status {status}, requests {seen:?})"
        );
        let referers: Vec<Option<String>> = seen
            .iter()
            .filter(|(inm, _)| inm.as_deref() == Some(CACHED_ETAG))
            .map(|(_, r)| r.clone())
            .collect();
        if referers.is_empty() || referers.iter().any(|r| r.as_deref() != Some(PROXY_REFERER)) {
            wrong.push(format!("{arm}: requests (If-None-Match, Referer) {seen:?}"));
        }
    }
    assert!(
        wrong.is_empty(),
        "A WAITER PASSING THE CLIENT'S OWN CONDITIONAL THROUGH SENT THE MARKED REFERER (want \
         {PROXY_REFERER:?}):\n{}",
        wrong.join("\n")
    );
}
