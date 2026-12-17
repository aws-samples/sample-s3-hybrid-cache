//! The GET-miss commit backlog is an overload valve: with every slot held, a streamed GET miss
//! is served whole from S3, caches nothing, is counted in
//! `cache.get_miss_commit_backlog_full_total`, and leaves no request-concurrency permit held
//! once its response has completed.
//!
//! Its own target: it holds every slot of the process-wide backlog, which would skip the fills
//! of any other test in the same process.
#[path = "common/common.rs"]
mod common;
use async_trait::async_trait;
use bytes::Bytes;
use hyper::{Method, StatusCode};
use s3_proxy::bucket_settings::ResolvedSettings;
use s3_proxy::cache::{CacheEvictionAlgorithm, CacheManager};
use s3_proxy::cache_types::{CacheMetadata, ObjectMetadata};
use s3_proxy::config::Config;
use s3_proxy::connection_pool::ConnectionPoolManager;
use s3_proxy::http_proxy::HttpProxy;
use s3_proxy::range_handler::RangeHandler;
use s3_proxy::s3_client::S3ResponseBody;
use s3_proxy::upstream_overrides::UpstreamOverrides;
use s3_proxy::{Result, S3ClientApi, S3RequestContext, S3Response};
use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, SystemTime};
use tempfile::TempDir;

const BODY: usize = 8192;

/// An S3 client that streams `BODY` bytes of `0xCD`, as `S3Client` answers a GET that allows
/// streaming.
struct StreamingClient;

#[async_trait]
impl S3ClientApi for StreamingClient {
    async fn forward_request(&self, context: S3RequestContext) -> Result<S3Response> {
        let data = vec![0xCDu8; BODY];
        let mut headers = HashMap::new();
        headers.insert("content-length".to_string(), BODY.to_string());
        headers.insert(
            "content-type".to_string(),
            "application/octet-stream".to_string(),
        );
        headers.insert("etag".to_string(), "\"backlog-etag\"".to_string());
        Ok(S3Response {
            status: StatusCode::OK,
            headers,
            body: Some(if context.allow_streaming {
                S3ResponseBody::Streaming(common::loopback_incoming(Bytes::from(data)).await)
            } else {
                S3ResponseBody::Buffered(Bytes::from(data))
            }),
            request_duration: Duration::from_millis(10),
        })
    }
    fn extract_metadata_from_response(&self, headers: &HashMap<String, String>) -> CacheMetadata {
        CacheMetadata {
            content_length: headers
                .get("content-length")
                .and_then(|v| v.parse().ok())
                .unwrap_or(0),
            etag: headers.get("etag").cloned().unwrap_or_default(),
            last_modified: String::new(),
            part_number: None,
            cache_control: None,
            access_count: 0,
            last_accessed: SystemTime::now(),
        }
    }
    fn extract_object_metadata_from_response(
        &self,
        headers: &HashMap<String, String>,
    ) -> ObjectMetadata {
        ObjectMetadata {
            content_length: headers
                .get("content-length")
                .and_then(|v| v.parse().ok())
                .unwrap_or(0),
            etag: headers.get("etag").cloned().unwrap_or_default(),
            ..Default::default()
        }
    }
    fn get_connection_pool(&self) -> Arc<tokio::sync::RwLock<ConnectionPoolManager>> {
        Arc::new(tokio::sync::RwLock::new(
            ConnectionPoolManager::new_with_config(
                s3_proxy::config::ConnectionPoolConfig::default(),
            )
            .unwrap(),
        ))
    }
    fn get_upstream_overrides(&self) -> Arc<UpstreamOverrides> {
        Arc::new(UpstreamOverrides::from_config(&HashMap::new()))
    }
    async fn set_metrics_manager(
        &self,
        _metrics_manager: Arc<tokio::sync::RwLock<s3_proxy::metrics::MetricsManager>>,
    ) {
    }
    async fn register_endpoint(&self, _endpoint: &str) {}
    async fn refresh_dns(&self) -> Result<()> {
        Ok(())
    }
}

async fn make_test_cache(config: &Config) -> (TempDir, Arc<CacheManager>, Arc<RangeHandler>) {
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
    (temp_dir, cache_manager, range_handler)
}

/// Files under `dir` whose path names `needle`, and journal lines that do. The key's
/// write-order marker (`{object}.wtok`) is not counted: the request's fill witness creates it
/// before the S3 request, whatever the backlog, and removes it once no publisher consults it,
/// and to every reader a key with only a marker has no cached object.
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

/// Red sides: the commit task holding a share of the request permit and caching whatever the
/// backlog holds, as before the backlog. The key's slot lock is held by the test, so a commit
/// that does run parks at its slot wait, still holding what it holds, and the permit assertion
/// reads it. And the fill cached with the backlog full, holding no permit and counted as
/// skipped (`try_take_get_miss_commit_slot`'s `None` counted but wrapped in `Some`): the cache
/// trace assertion reads it. A fill that is not skipped starts its range file while the body
/// streams, before its commit waits on the slot, so a trace exists by the time the body is
/// collected and the poll's bound does not depend on how long a commit takes. Vacuity: the
/// backlog must be full before the request, and the body must be whole.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_get_miss_with_the_commit_backlog_full_is_served_whole_uncached_and_holds_no_permit() {
    let config = Arc::new(Config::default());
    let s3_client: Arc<dyn S3ClientApi + Send + Sync> = Arc::new(StreamingClient);
    let (temp_dir, cache_manager, range_handler) = make_test_cache(&config).await;
    let key = "test-bucket/backlog-full.bin";
    let slot = s3_proxy::metadata_lock_manager::try_acquire_slot_lock(temp_dir.path(), key)
        .expect("fixture: the key's slot lock");
    let backlog = s3_proxy::disk_cache::get_miss_commit_backlog();
    let held = Arc::clone(backlog)
        .acquire_many_owned(s3_proxy::disk_cache::GET_MISS_COMMIT_BACKLOG as u32)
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
    let resolved = ResolvedSettings::default();
    let response = HttpProxy::forward_get_head_to_s3_and_cache(
        Method::GET,
        "/test-bucket/backlog-full.bin".parse().unwrap(),
        "s3.amazonaws.com".to_string(),
        HashMap::new(),
        key.to_string(),
        cache_manager.clone(),
        s3_client,
        range_handler.clone(),
        config.clone(),
        &resolved,
        &None,
        None,
        Some(permit),
    )
    .await
    .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    let body = http_body_util::BodyExt::collect(response.into_body())
        .await
        .expect("the body streams")
        .to_bytes();
    assert!(
        body.len() == BODY && body.iter().all(|b| *b == 0xCD),
        "THE RESPONSE WAS NOT SERVED WHOLE: {} of {BODY} bytes",
        body.len()
    );
    // The fill's task was spawned before the body was served, so by now it holds what it holds
    // or has exited.
    tokio::time::sleep(Duration::from_millis(200)).await;
    let available = requests.available_permits();
    let skipped = s3_proxy::disk_cache::get_miss_commit_backlog_full_total() - skipped_before;
    println!("request permits available {available}; skipped fills {skipped}");
    assert_eq!(
        available, 1,
        "THE REQUEST PERMIT IS STILL HELD AFTER THE RESPONSE COMPLETED: the fill's commit holds \
         a share of it"
    );
    assert_eq!(skipped, 1, "THE SKIPPED FILL WAS NOT COUNTED");
    drop(slot);
    // Polled for 3 s, stopping at the first trace: a commit released from the slot wait writes
    // its range file and journal line within milliseconds on a local temp dir.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(3);
    let traces = loop {
        let traces = cached_traces(temp_dir.path(), "backlog-full");
        if !traces.is_empty() || tokio::time::Instant::now() >= deadline {
            break traces;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    };
    assert!(
        traces.is_empty(),
        "A FILL SERVED WITH THE BACKLOG FULL LEFT CACHE STATE: {traces:?}"
    );
    drop(held);
}
