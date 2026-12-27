//! A GET and a HEAD for the same key take one step on S3's answer
//! (`HttpProxy::act_on_origin_answer_at_headers`), and a `304` naming another ETag acts as a
//! `200` naming it does. Every test sends real HTTP requests through `HttpProxy::handle_request`
//! on a loopback port, gives a GET and a HEAD the same S3 answer for a key whose version one is
//! cached and published, and then reads which version a later GET and a later HEAD are served,
//! or whether each went to S3.
//!
//! Vacuity traps. An adjacent value: every assertion reads what a later GET and HEAD receive
//! (whether they reached S3, the status and the ETag), never the step's return value, a counter
//! or the HEAD store's result. A fixture that never reaches the guard: each seed asserts that
//! version one is published and that a repeat GET is answered without reaching S3, and each
//! driver asserts that it reached S3 and got the answer under test. The seed is filled by a GET
//! only, so a plain HEAD has no fresh HEAD entry and reaches S3 rather than being answered from
//! RAM inside `head_ttl`. The slot-lock test asserts that the lock was held, by this test, for
//! the whole of the driver request.

use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use bytes::Bytes;
use http_body_util::{BodyExt, Full};
use hyper::{Method, Request, StatusCode};

use super::common::expired_fixture::{
    signed_authorization_without_range, test_config_full_object_checks_with_ttls, Fixture,
    ProxyServer,
};
use super::common::StubS3Client;
use super::support::StoreRangeExt as _;
use crate::bucket_settings::ResolvedSettings;
use crate::cache_types::{CacheMetadata, ObjectMetadata, UploadState};
use crate::connection_pool::ConnectionPoolManager;
use crate::http_proxy::HttpProxy;
use crate::{Result, S3ClientApi, S3RequestContext, S3Response, S3ResponseBody};

const LEN: usize = 4096;
const ETAG_V1: &str = "\"11111111111111111111111111111111\"";
const ETAG_V2: &str = "\"22222222222222222222222222222222\"";
const LM_V1: &str = "Wed, 21 Oct 2015 07:28:00 GMT";
/// Version two's `Last-Modified`, later than version one's, as S3 orders a key's writes.
const LM_V2: &str = "Thu, 22 Oct 2015 07:28:00 GMT";
const TEST_BOUND: Duration = Duration::from_secs(120);

fn etag_of(v: u8) -> &'static str {
    if v == 1 {
        ETAG_V1
    } else {
        ETAG_V2
    }
}

fn last_modified_of(v: u8) -> &'static str {
    if v == 1 {
        LM_V1
    } else {
        LM_V2
    }
}

/// Work the stub runs when a request reaches it, before answering.
type Hook = Box<dyn FnOnce() + Send>;

/// S3 for one key: the current version, or nothing (`404`). A conditional whose
/// `If-None-Match` names the current ETag gets `304` with `ETag` and `Last-Modified`, as
/// Amazon S3 answers it.
struct Origin {
    inner: StubS3Client,
    current: Mutex<Option<u8>>,
    requests: AtomicUsize,
    on_request: Mutex<Option<Hook>>,
}

impl Origin {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            inner: StubS3Client::new(),
            current: Mutex::new(Some(1)),
            requests: AtomicUsize::new(0),
            on_request: Mutex::new(None),
        })
    }

    fn set(&self, v: Option<u8>) {
        *self.current.lock().unwrap() = v;
    }

    fn requests(&self) -> usize {
        self.requests.load(Ordering::SeqCst)
    }

    /// Run `f` when the next request reaches S3, before it is answered.
    fn on_next_request(&self, f: impl FnOnce() + Send + 'static) {
        *self.on_request.lock().unwrap() = Some(Box::new(f));
    }
}

#[async_trait]
impl S3ClientApi for Origin {
    async fn forward_request(&self, context: S3RequestContext) -> Result<S3Response> {
        self.requests.fetch_add(1, Ordering::SeqCst);
        let hook = self.on_request.lock().unwrap().take();
        if let Some(hook) = hook {
            hook();
        }
        let inm = context
            .headers
            .iter()
            .find(|(k, _)| k.eq_ignore_ascii_case("if-none-match"))
            .map(|(_, v)| v.clone());
        let current = *self.current.lock().unwrap();
        let mut headers = HashMap::new();
        let Some(v) = current else {
            headers.insert("content-type".to_string(), "application/xml".to_string());
            return Ok(S3Response {
                status: StatusCode::NOT_FOUND,
                headers,
                body: None,
                request_duration: Duration::from_millis(0),
            });
        };
        let etag = etag_of(v);
        headers.insert("etag".to_string(), etag.to_string());
        headers.insert("last-modified".to_string(), last_modified_of(v).to_string());
        if inm
            .as_deref()
            .is_some_and(|i| i.trim_matches('"') == etag.trim_matches('"'))
        {
            return Ok(S3Response {
                status: StatusCode::NOT_MODIFIED,
                headers,
                body: None,
                request_duration: Duration::from_millis(0),
            });
        }
        headers.insert("content-length".to_string(), LEN.to_string());
        headers.insert(
            "content-type".to_string(),
            "application/octet-stream".to_string(),
        );
        let body = (context.method != Method::HEAD)
            .then(|| S3ResponseBody::Buffered(Bytes::from(vec![v; LEN])));
        Ok(S3Response {
            status: StatusCode::OK,
            headers,
            body,
            request_duration: Duration::from_millis(0),
        })
    }

    fn extract_metadata_from_response(&self, headers: &HashMap<String, String>) -> CacheMetadata {
        self.inner.extract_metadata_from_response(headers)
    }

    fn extract_object_metadata_from_response(
        &self,
        headers: &HashMap<String, String>,
    ) -> ObjectMetadata {
        self.inner.extract_object_metadata_from_response(headers)
    }

    fn get_connection_pool(&self) -> Arc<tokio::sync::RwLock<ConnectionPoolManager>> {
        self.inner.get_connection_pool()
    }

    async fn set_metrics_manager(
        &self,
        _metrics_manager: Arc<tokio::sync::RwLock<crate::metrics::MetricsManager>>,
    ) {
    }

    async fn register_endpoint(&self, _endpoint: &str) {}

    async fn refresh_dns(&self) -> Result<()> {
        Ok(())
    }
}

/// What a client received: whether the request reached S3, the status, the `ETag`.
type Seen = (bool, u16, Option<String>);

/// A read that takes S3's answer under test: its label, method and extra headers.
type Driver = (
    &'static str,
    Method,
    &'static [(&'static str, &'static str)],
);

async fn send(
    addr: SocketAddr,
    origin: &Origin,
    method: Method,
    key: &str,
    headers: &[(&str, &str)],
) -> Seen {
    use hyper_util::client::legacy::Client;
    use hyper_util::rt::TokioExecutor;
    let before = origin.requests();
    let client = Client::builder(TokioExecutor::new()).build_http::<Full<Bytes>>();
    let mut builder = Request::builder()
        .method(method)
        .uri(format!("http://{}/{}", addr, key))
        .header("authorization", signed_authorization_without_range());
    for (k, v) in headers {
        builder = builder.header(*k, *v);
    }
    let resp = tokio::time::timeout(
        Duration::from_secs(60),
        client.request(builder.body(Full::new(Bytes::new())).unwrap()),
    )
    .await
    .expect("the request must not hang")
    .expect("proxy request failed");
    let status = resp.status().as_u16();
    let etag = resp
        .headers()
        .get("etag")
        .and_then(|v| v.to_str().ok())
        .map(str::to_string);
    let _ = resp.into_body().collect().await;
    (origin.requests() > before, status, etag)
}

/// A proxy with version one of `key` filled through the production range writer over the
/// whole object and published by a fold, and a GET answered from the cache without reaching
/// S3. The stub origin's bodies are buffered, which the proxy forwards and does not store, so
/// no read in these tests fills the cache after the seed.
async fn seeded(key: &str) -> (Fixture, Arc<Origin>, ProxyServer) {
    let fixture = Fixture::new(test_config_full_object_checks_with_ttls(
        LEN as u64,
        Duration::from_secs(3600),
        Duration::from_secs(3600),
    ))
    .await;
    let origin = Origin::new();
    let server = fixture.spawn_proxy(origin.clone()).await;
    fixture
        .cache_manager
        .create_configured_disk_cache_manager()
        .store_range(
            key,
            0,
            LEN as u64 - 1,
            &vec![1u8; LEN],
            ObjectMetadata {
                etag: ETAG_V1.to_string(),
                content_length: LEN as u64,
                last_modified: LM_V1.to_string(),
                upload_state: UploadState::Complete,
                cumulative_size: LEN as u64,
                ..Default::default()
            },
            Duration::from_secs(3600),
            true,
        )
        .await
        .expect("fixture: the range fill");
    super::support::align_witness_tokens(&fixture.cache_manager.get_new_metadata_file_path(key));
    fixture
        .cache_manager
        .get_journal_consolidator()
        .await
        .expect("fixture: the journal consolidator must be wired")
        .consolidate_object(key)
        .await
        .expect("fixture: the fold");
    fixture.invalidate_metadata_cache(key).await;
    let published = fixture
        .read_meta(key)
        .is_some_and(|m| !m.ranges.is_empty() && m.object_metadata.etag == ETAG_V1);
    let repeat = send(server.addr, &origin, Method::GET, key, &[]).await;
    assert_eq!(
        (published, repeat),
        (true, (false, 200, Some(ETAG_V1.to_string()))),
        "fixture: (version one published by a fold, a GET answered from the cache)"
    );
    (fixture, origin, server)
}

/// A later GET, then a later HEAD. The HEAD comes second because a HEAD that reaches S3 stores
/// its answer's headers, which would hide from the GET what the driver left.
async fn later(addr: SocketAddr, origin: &Origin, key: &str) -> (Seen, Seen) {
    let get = send(addr, origin, Method::GET, key, &[]).await;
    let head = send(addr, origin, Method::HEAD, key, &[]).await;
    (get, head)
}

fn seen(reached: bool, status: u16, v: Option<u8>) -> Seen {
    (reached, status, v.map(|v| etag_of(v).to_string()))
}

async fn bounded<F: std::future::Future<Output = ()>>(f: F) {
    tokio::time::timeout(TEST_BOUND, f)
        .await
        .expect("the test must finish within its bound");
}

/// S3 answers `404` for a cached key, to a plain HEAD, a `no-cache` HEAD and a `no-cache` GET.
/// Each removes the cached copy, so a later GET and HEAD both go to S3 and get the `404`.
/// Red on the base, where a HEAD's `404` acted nowhere and the later GET was served version one
/// from the cache.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_head_s3_answers_404_removes_the_cached_copy_as_a_get_does() {
    bounded(async {
        let drivers: [Driver; 3] = [
            ("plain HEAD", Method::HEAD, &[]),
            (
                "no-cache HEAD",
                Method::HEAD,
                &[("cache-control", "no-cache")],
            ),
            (
                "no-cache GET",
                Method::GET,
                &[("cache-control", "no-cache")],
            ),
        ];
        let mut results = Vec::new();
        for (i, (what, method, headers)) in drivers.into_iter().enumerate() {
            let key = format!("test-bucket/hg/404-{}.bin", i);
            let (_fixture, origin, server) = seeded(&key).await;
            origin.set(None);
            let driver = send(server.addr, &origin, method, &key, headers).await;
            assert_eq!(
                driver,
                seen(true, 404, None),
                "fixture: the {} reached S3 and got its 404",
                what
            );
            results.push((what, later(server.addr, &origin, &key).await));
        }
        let gone = (seen(true, 404, None), seen(true, 404, None));
        assert_eq!(
            results,
            vec![
                ("plain HEAD", gone.clone()),
                ("no-cache HEAD", gone.clone()),
                ("no-cache GET", gone)
            ],
            "after S3 answered 404 to each read: (a later GET, a later HEAD) as (reached S3, \
             status, ETag); a cached copy served after it is version one"
        );
    })
    .await;
}

/// S3 names a later version two to a HEAD and to a `no-cache` GET while another task holds the
/// key's slot lock. The step cannot take the lock, so it removes the cached version as the GET
/// step does when "the slot lock was not taken" (the key forwards while the removal is pending),
/// and a later GET and HEAD go to S3 and get version two. Red on the base, where the HEAD store
/// skipped on contention and the later GET was served version one from the cache.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_head_naming_a_later_version_while_the_slot_lock_is_held_removes_the_cached_copy_as_a_get_does(
) {
    bounded(async {
        let drivers: [Driver; 2] = [
            ("plain HEAD", Method::HEAD, &[]),
            (
                "no-cache GET",
                Method::GET,
                &[("cache-control", "no-cache")],
            ),
        ];
        let mut results = Vec::new();
        for (i, (what, method, headers)) in drivers.into_iter().enumerate() {
            let key = format!("test-bucket/hg/contended-{}.bin", i);
            let (fixture, origin, server) = seeded(&key).await;
            origin.set(Some(2));
            let held = fixture
                .cache_manager
                .metadata_lock_manager()
                .acquire_lock(&key)
                .await
                .expect("fixture: this test takes the key's slot lock");
            let driver = send(server.addr, &origin, method, &key, headers).await;
            let held_throughout = held.lock_file_path().exists();
            drop(held);
            assert_eq!(
                (driver, held_throughout),
                (seen(true, 200, Some(2)), true),
                "fixture: the {} reached S3 and got version two while this test held the \
                 key's slot lock",
                what
            );
            results.push((what, later(server.addr, &origin, &key).await));
        }
        let current = (seen(true, 200, Some(2)), seen(true, 200, Some(2)));
        assert_eq!(
            results,
            vec![("plain HEAD", current.clone()), ("no-cache GET", current)],
            "after S3 named version two while the slot lock was held: (a later GET, a later \
             HEAD) as (reached S3, status, ETag); a read not reaching S3 with version one's ETag \
             was served the cached version one"
        );
    })
    .await;
}

/// A client that already holds version two sends a conditional GET or HEAD with
/// `If-None-Match` naming it; S3 answers `304` naming version two. The cached version one is
/// removed, so a later GET and HEAD go to S3 and get version two. A `304` naming the cached
/// version's ETag (the control) leaves it cached: the later GET is answered from the cache.
/// Red on the base, where the header step ignored a `304` and the later GET was served version
/// one from the cache.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_304_naming_another_etag_removes_the_cached_copy_for_a_get_and_a_head() {
    bounded(async {
        let cases: [(&str, Method, u8); 4] = [
            ("GET If-None-Match v2", Method::GET, 2),
            ("HEAD If-None-Match v2", Method::HEAD, 2),
            ("GET If-None-Match v1 (control)", Method::GET, 1),
            ("HEAD If-None-Match v1 (control)", Method::HEAD, 1),
        ];
        let mut results = Vec::new();
        for (i, (what, method, v)) in cases.into_iter().enumerate() {
            let key = format!("test-bucket/hg/304-{}.bin", i);
            let (_fixture, origin, server) = seeded(&key).await;
            origin.set(Some(v));
            let driver = send(
                server.addr,
                &origin,
                method,
                &key,
                &[("if-none-match", etag_of(v))],
            )
            .await;
            assert_eq!(
                driver,
                seen(true, 304, Some(v)),
                "fixture: the {} reached S3 and got a 304 naming v{}",
                what,
                v
            );
            results.push((what, later(server.addr, &origin, &key).await));
        }
        let current = (seen(true, 200, Some(2)), seen(true, 200, Some(2)));
        let kept = (seen(false, 200, Some(1)), seen(true, 200, Some(1)));
        assert_eq!(
            results,
            vec![
                ("GET If-None-Match v2", current.clone()),
                ("HEAD If-None-Match v2", current),
                ("GET If-None-Match v1 (control)", kept.clone()),
                ("HEAD If-None-Match v1 (control)", kept),
            ],
            "after S3 answered 304: (a later GET, a later HEAD) as (reached S3, status, ETag); \
             a read not reaching S3 with version one's ETag was served the cached version one"
        );
    })
    .await;
}

/// S3 names a later version two to a HEAD and to a `no-cache` GET, and while the request is at
/// S3 the key's write-order marker is stamped afresh, as an acknowledged write stamps it before
/// it removes the entry. The stamp (`stamp_token_for_test`) removes nothing, so version one is
/// still published when S3 answers and the read's witness no longer holds. The step removes the
/// cached version, as the GET step does when the "witness not held", and a later GET and HEAD
/// go to S3 and get version two. Red on the base, where the HEAD store declined as superseded
/// and removed nothing, so the later GET was served version one from the cache.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_head_naming_a_later_version_after_a_write_was_acknowledged_removes_the_cached_copy_as_a_get_does(
) {
    bounded(async {
        let drivers: [Driver; 2] = [
            ("plain HEAD", Method::HEAD, &[]),
            (
                "no-cache GET",
                Method::GET,
                &[("cache-control", "no-cache")],
            ),
        ];
        let mut results = Vec::new();
        for (i, (what, method, headers)) in drivers.into_iter().enumerate() {
            let key = format!("test-bucket/hg/witness-{}.bin", i);
            let (fixture, origin, server) = seeded(&key).await;
            origin.set(Some(2));
            // Whether version one was still published right after the stamp, at S3.
            let at_s3: Arc<Mutex<Option<bool>>> = Arc::new(Mutex::new(None));
            {
                let cache_manager = Arc::clone(&fixture.cache_manager);
                let meta_path = cache_manager.get_new_metadata_file_path(&key);
                let key = key.clone();
                let at_s3 = Arc::clone(&at_s3);
                origin.on_next_request(move || {
                    let _ = cache_manager.stamp_token_for_test(&key);
                    let v1_published = std::fs::read_to_string(&meta_path)
                        .ok()
                        .and_then(|t| {
                            serde_json::from_str::<crate::cache_types::NewCacheMetadata>(&t).ok()
                        })
                        .is_some_and(|m| !m.ranges.is_empty() && m.object_metadata.etag == ETAG_V1);
                    *at_s3.lock().unwrap() = Some(v1_published);
                });
            }
            let driver = send(server.addr, &origin, method, &key, headers).await;
            let stamped_with_v1_published = *at_s3.lock().unwrap();
            assert_eq!(
                (driver, stamped_with_v1_published),
                (seen(true, 200, Some(2)), Some(true)),
                "fixture: the {} reached S3 and got version two, and the marker was stamped \
                 afresh while it was at S3 with version one still published",
                what
            );
            results.push((what, later(server.addr, &origin, &key).await));
        }
        let current = (seen(true, 200, Some(2)), seen(true, 200, Some(2)));
        assert_eq!(
            results,
            vec![("plain HEAD", current.clone()), ("no-cache GET", current)],
            "after S3 named version two to a read whose witness no longer held: (a later GET, a \
             later HEAD) as (reached S3, status, ETag); a read not reaching S3 with version \
             one's ETag was served the cached version one"
        );
    })
    .await;
}

/// Forty HEADs of keys this proxy has never cached each note their answer's version in the
/// unpublished-fill record (`retire_unpublished_fills_for_answer`). A HEAD's store publishes its
/// HEAD-only `.meta` directly and journals nothing, so with no request in flight one
/// consolidation cycle's sweep resolves and prunes every such entry: the record is empty after
/// it. Vacuity traps: the record's length is the quantity under test (its memory, toward the
/// 262,144-key cap); the fixture shows each HEAD reached S3, that the record held all forty
/// entries before the cycle, and that each HEAD's store published a `.meta`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_burst_of_heads_leaves_the_unpublished_fill_record_empty_after_one_cycle() {
    bounded(async {
        const HEADS: usize = 40;
        let fixture = Fixture::new(test_config_full_object_checks_with_ttls(
            LEN as u64,
            Duration::from_secs(3600),
            Duration::from_secs(3600),
        ))
        .await;
        let origin = Origin::new();
        let server = fixture.spawn_proxy(origin.clone()).await;
        let consolidator = fixture
            .cache_manager
            .get_journal_consolidator()
            .await
            .expect("fixture: the journal consolidator must be wired");
        let mut reached = 0;
        let mut published = 0;
        for i in 0..HEADS {
            let key = format!("test-bucket/ap/head-burst-{}.bin", i);
            if send(server.addr, &origin, Method::HEAD, &key, &[]).await == seen(true, 200, Some(1))
            {
                reached += 1;
            }
            if fixture.read_meta(&key).is_some() {
                published += 1;
            }
        }
        let settled = crate::shutdown::await_credit_work(Duration::from_secs(30)).await;
        let fills = consolidator.journal_manager().unpublished_fills();
        let before = fills.len();
        consolidator
            .run_consolidation_cycle()
            .await
            .expect("the consolidation cycle");
        let after = fills.len();
        assert_eq!(
            (reached, published, before, settled.is_idle()),
            (HEADS, HEADS, HEADS, true),
            "fixture: (HEADs that reached S3 and got v1, HEAD stores that published a .meta, \
             record entries before the cycle, no work still running)"
        );
        assert_eq!(
            after, 0,
            "entries left in the unpublished-fill record after one cycle, of {} HEAD notes",
            HEADS
        );
    })
    .await;
}

/// A coalesced waiter (`HttpProxy::serve_from_cache_validated`, called directly as the download
/// coordinator calls it for a read that waited on another read's fill) revalidates version one
/// with S3, which answers `200` naming a later version two, while this test holds the key's
/// slot lock. The lock is held until the waiter's spawned work has finished
/// (`await_credit_work`), so a HEAD waiter's HEAD store runs under contention. A GET waiter and
/// a HEAD waiter alike remove the cached version (under contention the removal leaves the key
/// pending, so this proxy forwards it), and a later GET and HEAD go to S3 and get version two.
/// Red on the base, where a HEAD waiter's `200` went only to the HEAD store, which skipped on
/// contention and removed nothing, so the later GET was served version one from the cache.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_coalesced_head_waiter_given_a_later_version_while_the_slot_lock_is_held_removes_the_cached_copy_as_a_get_does(
) {
    bounded(async {
        let waiters = [("HEAD waiter", Method::HEAD), ("GET waiter", Method::GET)];
        let mut results = Vec::new();
        for (i, (what, method)) in waiters.into_iter().enumerate() {
            let key = format!("test-bucket/hg/waiter-{}.bin", i);
            let (fixture, origin, server) = seeded(&key).await;
            origin.set(Some(2));
            let held = fixture
                .cache_manager
                .metadata_lock_manager()
                .acquire_lock(&key)
                .await
                .expect("fixture: this test takes the key's slot lock");
            let before = origin.requests();
            let s3: Arc<dyn S3ClientApi + Send + Sync> = origin.clone();
            let response = HttpProxy::serve_from_cache_validated(
                method,
                format!("/{}", key).parse().unwrap(),
                "s3.us-west-2.amazonaws.com".to_string(),
                HashMap::new(),
                key.clone(),
                Arc::clone(&fixture.cache_manager),
                Arc::clone(&fixture.range_handler),
                s3,
                Arc::clone(&fixture.config),
                None,
                &ResolvedSettings::default(),
                &None,
                None,
            )
            .await
            .expect("infallible");
            let status = response.status().as_u16();
            let etag = response
                .headers()
                .get("etag")
                .and_then(|v| v.to_str().ok())
                .map(str::to_string);
            let _ = response.into_body().collect().await;
            // The waiter's spawned work (a HEAD waiter's HEAD store) has finished once nothing
            // but this process's stamp-retry tasks still holds cache work: the removal's retry,
            // which waits for this test's lock, holds one until the lock is released.
            let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
            let (settled, left, retries) = loop {
                let left = crate::shutdown::CreditWorkInFlight::now();
                let retries = crate::cache::write_stamp_retry_active_keys() as usize;
                let settled = left.request_work <= retries
                    && left.get_miss_commits == 0
                    && left.pending_cache_writes == 0;
                if settled || tokio::time::Instant::now() >= deadline {
                    break (settled, left, retries);
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            };
            let held_throughout = held.lock_file_path().exists();
            drop(held);
            assert_eq!(
                (
                    (origin.requests() > before, status, etag),
                    held_throughout,
                    settled
                ),
                (seen(true, 200, Some(2)), true, true),
                "fixture: the {} reached S3 and got version two while this test held the key's \
                 slot lock, and its spawned work (the HEAD store) finished before the lock was \
                 released (work still running: {:?}, stamp-retry tasks: {})",
                what,
                left,
                retries
            );
            results.push((what, later(server.addr, &origin, &key).await));
        }
        let current = (seen(true, 200, Some(2)), seen(true, 200, Some(2)));
        assert_eq!(
            results,
            vec![("HEAD waiter", current.clone()), ("GET waiter", current)],
            "after S3 named version two to a coalesced waiter while the slot lock was held: (a \
             later GET, a later HEAD) as (reached S3, status, ETag); a read not reaching S3 with \
             version one's ETag was served the cached version one"
        );
    })
    .await;
}
