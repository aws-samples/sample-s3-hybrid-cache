//! A GET or HEAD the proxy forwards to S3 without storing, for a key with a cached version,
//! acts on S3's answer through the one step (`HttpProxy::act_on_origin_answer_at_headers`):
//! another ETag or a `404` removes the cached version, and an answer naming the cached ETag
//! removes nothing and stores nothing. Each test caches version one, sends a read the proxy
//! forwards uncached (a multi-range GET, a ranged HEAD past `head_ttl`, `no-store`, a cached
//! read the proxy cannot serve, a page-widened fallback, a response-header override,
//! `HEAD ?partNumber=`, SSE-C), and then reads which version a later GET and a later HEAD are
//! served, or whether each went to S3.
//!
//! Vacuity traps. An adjacent value: every assertion reads what a later GET and HEAD receive
//! (whether they reached S3, the status and the ETag; for `?partNumber=` the length too), never
//! the step's return value, a counter, a log line or the forward's own response. A fixture that
//! never reaches the guard: each seed asserts that version one is published and that a GET is
//! answered from the cache without reaching S3; each driver asserts that it reached S3 and got
//! the answer under test, which names another ETag than the cached one or is a `404` (the
//! controls name the cached ETag); and the cached-read-the-proxy-cannot-serve driver asserts its
//! seam ran. The seed is filled by a GET only, so a plain HEAD has no fresh HEAD entry and
//! reaches S3 rather than being answered from RAM inside `head_ttl`; the one test that reads a
//! fresh HEAD entry seeds it, and asserts a HEAD is answered from it, before its driver.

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
/// The first part's length on S3's answer to `?partNumber=1`.
const PART_LEN: usize = 1024;
const ETAG_V1: &str = "\"11111111111111111111111111111111\"";
const ETAG_V2: &str = "\"22222222222222222222222222222222\"";
/// A version another proxy cached while this request read the cache.
const ETAG_V3: &str = "\"33333333333333333333333333333333\"";
const LM_V1: &str = "Wed, 21 Oct 2015 07:28:00 GMT";
const LM_V2: &str = "Thu, 22 Oct 2015 07:28:00 GMT";
const TEST_BOUND: Duration = Duration::from_secs(120);

fn etag_of(v: u8) -> &'static str {
    match v {
        1 => ETAG_V1,
        2 => ETAG_V2,
        _ => ETAG_V3,
    }
}

/// S3 for one key: the current version, or nothing (`404`). A single `Range` gets `206` with
/// the slice; a multi-range `Range` gets `200` with the whole object, as Amazon S3 answers it;
/// `?partNumber=1` gets `206` with the whole object's ETag and the first part's length and
/// `Content-Range`. An `If-None-Match` naming the current ETag gets `304`.
struct Origin {
    inner: StubS3Client,
    current: Mutex<Option<u8>>,
    requests: AtomicUsize,
    /// A `Range` value S3 answers `503` to.
    failing_range: Mutex<Option<String>>,
    /// Whether S3 answers a request carrying `If-Match` `503`.
    failing_if_match: Mutex<bool>,
    /// How many requests carrying `If-Match` S3 answered `503`.
    if_match_refused: AtomicUsize,
    /// Run once when the next request reaches S3, before it is answered: another proxy's
    /// publish while this request waits on S3.
    on_request: OnRequest,
}

type OnRequest = Mutex<Option<Box<dyn FnOnce() + Send>>>;

impl Origin {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            inner: StubS3Client::new(),
            current: Mutex::new(Some(1)),
            requests: AtomicUsize::new(0),
            failing_range: Mutex::new(None),
            failing_if_match: Mutex::new(false),
            if_match_refused: AtomicUsize::new(0),
            on_request: Mutex::new(None),
        })
    }

    fn set(&self, v: Option<u8>) {
        *self.current.lock().unwrap() = v;
    }

    fn requests(&self) -> usize {
        self.requests.load(Ordering::SeqCst)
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
        let header = |name: &str| {
            context
                .headers
                .iter()
                .find(|(k, _)| k.eq_ignore_ascii_case(name))
                .map(|(_, v)| v.clone())
        };
        let current = *self.current.lock().unwrap();
        let mut headers = HashMap::new();
        if header("range")
            .is_some_and(|r| self.failing_range.lock().unwrap().as_deref() == Some(r.as_str()))
        {
            return Ok(S3Response {
                status: StatusCode::SERVICE_UNAVAILABLE,
                headers,
                body: None,
                request_duration: Duration::from_millis(0),
            });
        }
        if *self.failing_if_match.lock().unwrap() && header("if-match").is_some() {
            self.if_match_refused.fetch_add(1, Ordering::SeqCst);
            return Ok(S3Response {
                status: StatusCode::SERVICE_UNAVAILABLE,
                headers,
                body: None,
                request_duration: Duration::from_millis(0),
            });
        }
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
        headers.insert(
            "last-modified".to_string(),
            if v == 1 { LM_V1 } else { LM_V2 }.to_string(),
        );
        if header("if-none-match").is_some_and(|i| i.trim_matches('"') == etag.trim_matches('"')) {
            return Ok(S3Response {
                status: StatusCode::NOT_MODIFIED,
                headers,
                body: None,
                request_duration: Duration::from_millis(0),
            });
        }
        headers.insert(
            "content-type".to_string(),
            "application/octet-stream".to_string(),
        );
        let part = context
            .uri
            .query()
            .is_some_and(|q| q.split('&').any(|p| p == "partNumber=1"));
        let single_range = header("range").filter(|r| !r.contains(',')).and_then(|r| {
            let spec = r.trim().strip_prefix("bytes=")?.to_string();
            let (a, b) = spec.split_once('-')?;
            let start: usize = a.parse().ok()?;
            let end: usize = b.parse().unwrap_or(LEN - 1).min(LEN - 1);
            Some((start, end))
        });
        let (status, start, end) = if part {
            headers.insert("x-amz-mp-parts-count".to_string(), "4".to_string());
            (StatusCode::PARTIAL_CONTENT, 0, PART_LEN - 1)
        } else if let Some((start, end)) = single_range {
            (StatusCode::PARTIAL_CONTENT, start, end)
        } else {
            (StatusCode::OK, 0, LEN - 1)
        };
        if status == StatusCode::PARTIAL_CONTENT {
            headers.insert(
                "content-range".to_string(),
                format!("bytes {}-{}/{}", start, end, LEN),
            );
        }
        headers.insert("content-length".to_string(), (end - start + 1).to_string());
        let body = (context.method != Method::HEAD)
            .then(|| S3ResponseBody::Buffered(Bytes::from(vec![v; end - start + 1])));
        Ok(S3Response {
            status,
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

/// A read that takes S3's answer under test: its label, method, path suffix and headers.
type Driver = (
    &'static str,
    Method,
    &'static str,
    &'static [(&'static str, &'static str)],
);

/// Send one request; returns what the client saw and the response's `Content-Length`.
async fn send_len(
    addr: SocketAddr,
    origin: &Origin,
    method: Method,
    target: &str,
    headers: &[(&str, &str)],
) -> (Seen, Option<String>) {
    use hyper_util::client::legacy::Client;
    use hyper_util::rt::TokioExecutor;
    let before = origin.requests();
    let client = Client::builder(TokioExecutor::new()).build_http::<Full<Bytes>>();
    let mut builder = Request::builder()
        .method(method)
        .uri(format!("http://{}/{}", addr, target))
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
    let header = |name: &str| {
        resp.headers()
            .get(name)
            .and_then(|v| v.to_str().ok())
            .map(str::to_string)
    };
    let (etag, length) = (header("etag"), header("content-length"));
    let _ = resp.into_body().collect().await;
    ((origin.requests() > before, status, etag), length)
}

async fn send(
    addr: SocketAddr,
    origin: &Origin,
    method: Method,
    target: &str,
    headers: &[(&str, &str)],
) -> Seen {
    send_len(addr, origin, method, target, headers).await.0
}

/// Lay down version one of `key` over bytes `0..=end` through the production range writer,
/// with the whole object's length, and publish it by a fold.
async fn cache_version_one(fixture: &Fixture, key: &str, end: u64) {
    fixture
        .cache_manager
        .create_configured_disk_cache_manager()
        .store_range(
            key,
            0,
            end,
            &vec![1u8; end as usize + 1],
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
}

/// A proxy with version one of `key` cached over the whole object and published, and a GET
/// answered from the cache without reaching S3. The stub's bodies are buffered, which the proxy
/// forwards and does not store, so no read here fills the cache after the seed.
async fn seeded(key: &str) -> (Fixture, Arc<Origin>, ProxyServer) {
    seeded_with_head_ttl(key, Duration::from_secs(3600)).await
}

/// [`seeded`] at `head_ttl`.
async fn seeded_with_head_ttl(
    key: &str,
    head_ttl: Duration,
) -> (Fixture, Arc<Origin>, ProxyServer) {
    let fixture = Fixture::new(test_config_full_object_checks_with_ttls(
        LEN as u64,
        Duration::from_secs(3600),
        head_ttl,
    ))
    .await;
    let origin = Origin::new();
    let server = fixture.spawn_proxy(origin.clone()).await;
    cache_version_one(&fixture, key, LEN as u64 - 1).await;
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

/// A later GET, then a later HEAD (second: a HEAD that reaches S3 stores its answer's headers).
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

/// For each driver: seed version one, set S3 to `answer`, send the driver (asserting it reached
/// S3 with `driver_status`), then read what a later GET and HEAD receive.
async fn run_drivers(
    tag: &str,
    drivers: &[Driver],
    answer: Option<u8>,
    driver_status: &[u16],
) -> Vec<(&'static str, (Seen, Seen))> {
    let mut results = Vec::new();
    for (i, ((what, method, suffix, headers), status)) in
        drivers.iter().zip(driver_status).enumerate()
    {
        let key = format!("test-bucket/ra/{}-{}.bin", tag, i);
        let (_fixture, origin, server) = seeded(&key).await;
        origin.set(answer);
        let target = format!("{}{}", key, suffix);
        let driver = send(server.addr, &origin, method.clone(), &target, headers).await;
        assert_eq!(
            driver,
            seen(true, *status, answer),
            "fixture: the {} reached S3 and got the answer under test",
            what
        );
        results.push((*what, later(server.addr, &origin, &key).await));
    }
    results
}

fn all(labels: &[&'static str], expected: (Seen, Seen)) -> Vec<(&'static str, (Seen, Seen))> {
    labels.iter().map(|l| (*l, expected.clone())).collect()
}

/// A multi-range GET (S3 answers `200` with the whole object) and a ranged HEAD past
/// `head_ttl` (S3 answers `206`), each naming version two. Each removes version one, so a later
/// GET and HEAD go to S3 and get version two. Red before this change, where both forwarded without
/// acting and the later GET was served version one from the cache.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_multi_range_get_and_a_ranged_head_naming_another_etag_remove_the_cached_copy() {
    bounded(async {
        let drivers: [Driver; 2] = [
            (
                "multi-range GET",
                Method::GET,
                "",
                &[("range", "bytes=0-1,4-5")],
            ),
            (
                "multi-range HEAD",
                Method::HEAD,
                "",
                &[("range", "bytes=0-1,4-5")],
            ),
        ];
        let mut results = run_drivers("ranges", &drivers, Some(2), &[200, 200]).await;
        // `head_ttl` 0: every ranged HEAD is past it and goes to S3 (`head_range_not_fresh`).
        let key = "test-bucket/ra/ranged-head.bin";
        let (_fixture, origin, server) = seeded_with_head_ttl(key, Duration::ZERO).await;
        origin.set(Some(2));
        let driver = send(
            server.addr,
            &origin,
            Method::HEAD,
            key,
            &[("range", "bytes=0-99")],
        )
        .await;
        assert_eq!(
            driver,
            seen(true, 206, Some(2)),
            "fixture: the ranged HEAD reached S3 and got version two"
        );
        results.push((
            "ranged HEAD past head_ttl",
            later(server.addr, &origin, key).await,
        ));
        assert_eq!(
            results,
            all(
                &[
                    "multi-range GET",
                    "multi-range HEAD",
                    "ranged HEAD past head_ttl"
                ],
                (seen(true, 200, Some(2)), seen(true, 200, Some(2)))
            ),
            "after S3 named version two: (a later GET, a later HEAD) as (reached S3, status, \
             ETag); a read not reaching S3 with version one's ETag was served the cached copy"
        );
    })
    .await;
}

/// A `Cache-Control: no-store` GET and HEAD, answered with version two and with a `404`. Each
/// removes version one. Red before this change, where the bypass arm forwarded without acting.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_no_store_get_and_head_answered_with_another_etag_or_a_404_remove_the_cached_copy() {
    bounded(async {
        let drivers: [Driver; 2] = [
            (
                "no-store GET",
                Method::GET,
                "",
                &[("cache-control", "no-store")],
            ),
            (
                "no-store HEAD",
                Method::HEAD,
                "",
                &[("cache-control", "no-store")],
            ),
        ];
        let changed = run_drivers("nostore-v2", &drivers, Some(2), &[200, 200]).await;
        let gone = run_drivers("nostore-404", &drivers, None, &[404, 404]).await;
        assert_eq!(
            (changed, gone),
            (
                all(
                    &["no-store GET", "no-store HEAD"],
                    (seen(true, 200, Some(2)), seen(true, 200, Some(2)))
                ),
                all(
                    &["no-store GET", "no-store HEAD"],
                    (seen(true, 404, None), seen(true, 404, None))
                )
            ),
            "after S3 named version two, and after it answered 404: (a later GET, a later HEAD) \
             as (reached S3, status, ETag)"
        );
    })
    .await;
}

/// A response-header override (`?response-content-type=`) GET and HEAD, an SSE-C GET and HEAD,
/// and a `HEAD ?partNumber=1`, each answered naming version two. Each removes version one, and
/// the later whole-object HEAD reports the object's length, never the part's. Red before this
/// change, where each bypass forwarded without acting.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn overrides_sse_c_and_a_part_head_naming_another_etag_remove_the_cached_copy() {
    bounded(async {
        const SSE_C: &[(&str, &str)] = &[
            ("x-amz-server-side-encryption-customer-algorithm", "AES256"),
            (
                "x-amz-server-side-encryption-customer-key",
                "MDEyMzQ1Njc4OWFiY2RlZjAxMjM0NTY3ODlhYmNkZWY=",
            ),
            (
                "x-amz-server-side-encryption-customer-key-md5",
                "zZ5FnqcIqUjVwvWmyog4zw==",
            ),
        ];
        let drivers: [Driver; 5] = [
            (
                "override GET",
                Method::GET,
                "?response-content-type=text%2Fplain",
                &[],
            ),
            (
                "override HEAD",
                Method::HEAD,
                "?response-content-type=text%2Fplain",
                &[],
            ),
            ("SSE-C GET", Method::GET, "", SSE_C),
            ("SSE-C HEAD", Method::HEAD, "", SSE_C),
            ("HEAD ?partNumber=1", Method::HEAD, "?partNumber=1", &[]),
        ];
        let results = run_drivers("bypass", &drivers, Some(2), &[200, 200, 200, 200, 206]).await;
        // The part HEAD, then a whole-object HEAD's length.
        let key = "test-bucket/ra/part-length.bin";
        let (_fixture, origin, server) = seeded(key).await;
        origin.set(Some(2));
        let part = send(
            server.addr,
            &origin,
            Method::HEAD,
            &format!("{}?partNumber=1", key),
            &[],
        )
        .await;
        let (head, length) = send_len(server.addr, &origin, Method::HEAD, key, &[]).await;
        assert_eq!(
            (results, (part, head, length)),
            (
                all(
                    &[
                        "override GET",
                        "override HEAD",
                        "SSE-C GET",
                        "SSE-C HEAD",
                        "HEAD ?partNumber=1"
                    ],
                    (seen(true, 200, Some(2)), seen(true, 200, Some(2)))
                ),
                (
                    seen(true, 206, Some(2)),
                    seen(true, 200, Some(2)),
                    Some(LEN.to_string())
                )
            ),
            "after S3 named version two: (a later GET, a later HEAD) as (reached S3, status, \
             ETag); then a part HEAD and a whole-object HEAD with its Content-Length"
        );
    })
    .await;
}

/// A cached read the proxy cannot serve: between this GET's load of version one's bytes and its
/// read of the head, another proxy publishes version three (the seam rewrites the document), so
/// the head names another version than the bytes and the read is forwarded
/// (`forward_on_version_disagreement`). S3 names version two. The cached version three is
/// removed, so a later GET and HEAD go to S3. Red before this change, where the forward removed
/// nothing and a later GET was served a cached copy.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_cached_read_the_proxy_cannot_serve_answered_with_another_etag_removes_the_cached_copy() {
    bounded(async {
        let key = "test-bucket/ra/disagreement.bin";
        let (fixture, origin, server) = seeded(key).await;
        origin.set(Some(2));
        let meta_path = fixture.cache_manager.get_new_metadata_file_path(key);
        crate::http_proxy::head_listing_seam::set(key, move || {
            fn relabel(v: &mut serde_json::Value) {
                match v {
                    serde_json::Value::String(s) if s == ETAG_V1 => *s = ETAG_V3.to_string(),
                    serde_json::Value::Array(a) => a.iter_mut().for_each(relabel),
                    serde_json::Value::Object(o) => o.values_mut().for_each(relabel),
                    _ => {}
                }
            }
            let text = std::fs::read_to_string(&meta_path).expect("seam: read .meta");
            let mut doc: serde_json::Value = serde_json::from_str(&text).expect("seam: parse");
            relabel(&mut doc);
            std::fs::write(&meta_path, serde_json::to_string(&doc).unwrap())
                .expect("seam: write .meta");
        });
        let driver = send(server.addr, &origin, Method::GET, key, &[]).await;
        let fired = crate::http_proxy::head_listing_seam::fired(key);
        assert_eq!(
            (driver, fired),
            (seen(true, 200, Some(2)), true),
            "fixture: the GET's head named version three, it was forwarded and S3 named two"
        );
        // The RAM copy of version one's document goes, as its `refresh_interval` would, so the
        // later GET reads the volume: on the defect it finds version three, published.
        fixture.invalidate_metadata_cache(key).await;
        assert_eq!(
            later(server.addr, &origin, key).await,
            (seen(true, 200, Some(2)), seen(true, 200, Some(2))),
            "after S3 named version two: (a later GET, a later HEAD) as (reached S3, status, \
             ETag); one not reaching S3 was served a cached copy"
        );
    })
    .await;
}

fn widened_settings() -> ResolvedSettings {
    ResolvedSettings {
        page_widening: true,
        page_size: 1024,
        ..ResolvedSettings::default()
    }
}

/// One ranged read through `HttpProxy::handle_range_request` with page widening on, inside a
/// request's lookup record as production runs it.
async fn widened_read(
    fixture: &Fixture,
    origin: &Arc<Origin>,
    method: Method,
    key: &str,
    range: &str,
) -> Seen {
    ranged_read(
        fixture,
        origin,
        method,
        key,
        range,
        HashMap::new(),
        &widened_settings(),
    )
    .await
}

/// One ranged read through `HttpProxy::handle_range_request` under `settings`, with the
/// client's own `headers`, inside a request's lookup record as production runs it.
async fn ranged_read(
    fixture: &Fixture,
    origin: &Arc<Origin>,
    method: Method,
    key: &str,
    range: &str,
    headers: HashMap<String, String>,
    settings: &ResolvedSettings,
) -> Seen {
    let before = origin.requests();
    let current_etag = fixture
        .cache_manager
        .get_object_etag(key)
        .await
        .ok()
        .flatten();
    let response = crate::cache::with_request_documents(HttpProxy::handle_range_request(
        method,
        key.to_string(),
        range,
        headers,
        Arc::clone(&fixture.cache_manager),
        Arc::clone(&fixture.range_handler),
        origin.clone(),
        "s3.amazonaws.com".to_string(),
        format!("/{}", key).parse().unwrap(),
        Arc::clone(&fixture.config),
        settings,
        current_etag,
        Arc::clone(&fixture.inflight_tracker),
        None,
        &None,
        false,
        None,
    ))
    .await
    .expect("infallible");
    let status = response.status().as_u16();
    let etag = response
        .headers()
        .get("etag")
        .and_then(|v| v.to_str().ok())
        .map(str::to_string);
    let _ = response.into_body().collect().await;
    (origin.requests() > before, status, etag)
}

/// A page-widened read over a cached Page and an uncached one, where S3 answers the Page fetch
/// and the fallback to the client's own range `404`: the fallback's answer removes the cached
/// Page, so a later GET and HEAD of bytes inside it go to S3. Red before this change, where the
/// fallback relayed the `404` and left the Page served from the cache.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_page_widened_fallback_answered_404_removes_the_cached_page() {
    bounded(async {
        let key = "test-bucket/ra/widened.bin";
        let fixture = Fixture::new(test_config_full_object_checks_with_ttls(
            LEN as u64,
            Duration::from_secs(3600),
            Duration::from_secs(3600),
        ))
        .await;
        let origin = Origin::new();
        cache_version_one(&fixture, key, 1023).await;
        let hit = widened_read(&fixture, &origin, Method::GET, key, "bytes=0-99").await;
        assert_eq!(
            hit,
            seen(false, 206, Some(1)),
            "fixture: a read inside the cached Page is answered from the cache"
        );
        origin.set(None);
        let driver = widened_read(&fixture, &origin, Method::GET, key, "bytes=1000-1100").await;
        assert_eq!(
            driver,
            seen(true, 404, None),
            "fixture: the straddling read reached S3 and got its 404"
        );
        let get = widened_read(&fixture, &origin, Method::GET, key, "bytes=0-99").await;
        let head = widened_read(&fixture, &origin, Method::HEAD, key, "bytes=0-99").await;
        assert_eq!(
            (get, head),
            (seen(true, 404, None), seen(true, 404, None)),
            "after S3 answered 404: (a later GET, a later HEAD) of bytes inside the cached Page \
             as (reached S3, status, ETag)"
        );
    })
    .await;
}

/// The controls: each changed route answered with the cached ETag removes nothing and stores
/// nothing. The document is byte-identical after the driver, and a later GET is answered from
/// the cache. Routes: the bypass helper (`no-store`, `HEAD ?partNumber=1`), the acting forward
/// (multi-range GET), and the page-widened fallback's step.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_forward_answered_with_the_cached_etag_removes_nothing_and_stores_nothing() {
    bounded(async {
        let drivers: [Driver; 3] = [
            (
                "no-store GET",
                Method::GET,
                "",
                &[("cache-control", "no-store")],
            ),
            ("HEAD ?partNumber=1", Method::HEAD, "?partNumber=1", &[]),
            (
                "multi-range GET",
                Method::GET,
                "",
                &[("range", "bytes=0-1,4-5")],
            ),
        ];
        let mut results = Vec::new();
        for (i, ((what, method, suffix, headers), status)) in
            drivers.iter().zip([200u16, 206, 200]).enumerate()
        {
            let key = format!("test-bucket/ra/control-{}.bin", i);
            let (fixture, origin, server) = seeded(&key).await;
            let before = std::fs::read(fixture.cache_manager.get_new_metadata_file_path(&key))
                .expect("fixture: .meta");
            let target = format!("{}{}", key, suffix);
            let driver = send(server.addr, &origin, method.clone(), &target, headers).await;
            let after = std::fs::read(fixture.cache_manager.get_new_metadata_file_path(&key))
                .expect("the .meta must still be there");
            assert_eq!(
                driver,
                seen(true, status, Some(1)),
                "fixture: the {} reached S3",
                what
            );
            let get = send(server.addr, &origin, Method::GET, &key, &[]).await;
            results.push((*what, (before == after, get)));
        }
        // The page-widened fallback, answered with version one: the Page fetch fails (`503`)
        // and the fallback to the client's own range gets version one's `206`.
        let key = "test-bucket/ra/control-widened.bin";
        let fixture = Fixture::new(test_config_full_object_checks_with_ttls(
            LEN as u64,
            Duration::from_secs(3600),
            Duration::from_secs(3600),
        ))
        .await;
        let origin = Origin::new();
        cache_version_one(&fixture, key, 1023).await;
        *origin.failing_range.lock().unwrap() = Some("bytes=1024-2047".to_string());
        let before = std::fs::read(fixture.cache_manager.get_new_metadata_file_path(key))
            .expect("fixture: .meta");
        let driver = widened_read(&fixture, &origin, Method::GET, key, "bytes=1000-1100").await;
        let after = std::fs::read(fixture.cache_manager.get_new_metadata_file_path(key))
            .expect("the .meta must still be there");
        assert_eq!(
            driver,
            seen(true, 206, Some(1)),
            "fixture: the straddling read fell back to S3 and got version one"
        );
        let get = widened_read(&fixture, &origin, Method::GET, key, "bytes=0-99").await;
        results.push(("page-widened fallback", (before == after, get)));
        assert_eq!(
            results,
            vec![
                ("no-store GET", (true, seen(false, 200, Some(1)))),
                ("HEAD ?partNumber=1", (true, seen(false, 200, Some(1)))),
                ("multi-range GET", (true, seen(false, 200, Some(1)))),
                ("page-widened fallback", (true, seen(false, 206, Some(1)))),
            ],
            "answered with the cached ETag: (document byte-identical after the driver, a later \
             GET as (reached S3, status, ETag))"
        );
    })
    .await;
}

/// Item 3: `has_cached_ranges` never replaces the request's own lookup with a RAM copy of a
/// document whose `.meta` is gone. The request's lookup found no document; the RAM tier still
/// holds a HEAD-fresh copy of version one; after `has_cached_ranges`, the request's record still
/// says no document was found.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn has_cached_ranges_keeps_the_requests_own_lookup() {
    bounded(async {
        let key = "test-bucket/ra/lookup-record.bin";
        let fixture = Fixture::new(test_config_full_object_checks_with_ttls(
            LEN as u64,
            Duration::from_secs(3600),
            Duration::from_secs(3600),
        ))
        .await;
        cache_version_one(&fixture, key, LEN as u64 - 1).await;
        let doc = fixture
            .read_meta(key)
            .expect("fixture: version one published");
        let mut head_fresh = doc.clone();
        head_fresh.head_expires_at = Some(std::time::SystemTime::now() + Duration::from_secs(3600));
        head_fresh.head_cached_at = Some(std::time::SystemTime::now());
        fixture
            .cache_manager
            .metadata_cache
            .put(
                key,
                head_fresh,
                fixture.cache_manager.resolved_metadata_ttls(key).await,
            )
            .await;
        std::fs::remove_file(fixture.cache_manager.get_new_metadata_file_path(key))
            .expect("fixture: the .meta goes");
        // Outside a request's record a lookup records nothing.
        let ram_copy = fixture
            .cache_manager
            .get_head_cache_entry_unified(key, Duration::MAX)
            .await
            .ok()
            .flatten()
            .map(|entry| entry.metadata.etag);
        let cm = Arc::clone(&fixture.cache_manager);
        let (first, recorded) = crate::cache::with_request_documents(async move {
            let first = cm
                .get_metadata_from_disk(key)
                .await
                .ok()
                .flatten()
                .is_none();
            let _ = cm.has_cached_ranges(key, None).await;
            (first, crate::cache::request_document(key))
        })
        .await;
        assert_eq!(
            (first, ram_copy, recorded.map(|d| d.map(|v| v.etag))),
            (true, Some(ETAG_V1.to_string()), Some(None)),
            "(the request's lookup found no document, the RAM tier holds version one, what the \
             request's record says it found after has_cached_ranges)"
        );
    })
    .await;
}

/// A page-widened read over a cached Page and an uncached one, where the Page fetch fails
/// (`503`) and the fallback to the client's own range names version two: the fallback's answer
/// removes the cached Page, so a later GET and HEAD of bytes inside it go to S3 and get version
/// two. Red before this change, where the fallback relayed version two and left version one's
/// Page served from the cache.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_page_widened_fallback_answered_with_another_etag_removes_the_cached_page() {
    bounded(async {
        let key = "test-bucket/ra/widened-v2.bin";
        let fixture = Fixture::new(test_config_full_object_checks_with_ttls(
            LEN as u64,
            Duration::from_secs(3600),
            Duration::from_secs(3600),
        ))
        .await;
        let origin = Origin::new();
        cache_version_one(&fixture, key, 1023).await;
        let hit = widened_read(&fixture, &origin, Method::GET, key, "bytes=0-99").await;
        assert_eq!(
            hit,
            seen(false, 206, Some(1)),
            "fixture: a read inside the cached Page is answered from the cache"
        );
        *origin.failing_range.lock().unwrap() = Some("bytes=1024-2047".to_string());
        origin.set(Some(2));
        let driver = widened_read(&fixture, &origin, Method::GET, key, "bytes=1000-1100").await;
        assert_eq!(
            driver,
            seen(true, 206, Some(2)),
            "fixture: the straddling read fell back to S3 and got version two"
        );
        let get = widened_read(&fixture, &origin, Method::GET, key, "bytes=0-99").await;
        let head = widened_read(&fixture, &origin, Method::HEAD, key, "bytes=0-99").await;
        assert_eq!(
            (get, head),
            (seen(true, 206, Some(2)), seen(true, 206, Some(2))),
            "after S3 named version two: (a later GET, a later HEAD) of bytes inside the cached \
             Page as (reached S3, status, ETag)"
        );
    })
    .await;
}

/// The cached version also has a fresh HEAD entry: a HEAD reached S3 and stored its headers,
/// and a second HEAD was answered from the cache inside `head_ttl`. After a `no-store` GET, a
/// multi-range GET or a `HEAD ?partNumber=1` names version two, a later HEAD goes to S3 and
/// gets version two rather than the HEAD entry's version one, and so does a later GET. Red
/// before this change, where each forward left both entries served.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_fresh_head_entry_is_not_served_after_a_forward_names_another_etag() {
    bounded(async {
        let drivers: [Driver; 3] = [
            (
                "no-store GET",
                Method::GET,
                "",
                &[("cache-control", "no-store")],
            ),
            (
                "multi-range GET",
                Method::GET,
                "",
                &[("range", "bytes=0-1,4-5")],
            ),
            ("HEAD ?partNumber=1", Method::HEAD, "?partNumber=1", &[]),
        ];
        let mut results = Vec::new();
        for (i, ((what, method, suffix, headers), status)) in
            drivers.iter().zip([200u16, 200, 206]).enumerate()
        {
            let key = format!("test-bucket/ra/head-fresh-{}.bin", i);
            let (_fixture, origin, server) = seeded(&key).await;
            let first = send(server.addr, &origin, Method::HEAD, &key, &[]).await;
            let second = send(server.addr, &origin, Method::HEAD, &key, &[]).await;
            assert_eq!(
                (first, second),
                (seen(true, 200, Some(1)), seen(false, 200, Some(1))),
                "fixture: a HEAD reached S3 and stored its headers, and a second HEAD was \
                 answered from the cache ({})",
                what
            );
            origin.set(Some(2));
            let target = format!("{}{}", key, suffix);
            let driver = send(server.addr, &origin, method.clone(), &target, headers).await;
            assert_eq!(
                driver,
                seen(true, status, Some(2)),
                "fixture: the {} reached S3 and got version two",
                what
            );
            let head = send(server.addr, &origin, Method::HEAD, &key, &[]).await;
            let get = send(server.addr, &origin, Method::GET, &key, &[]).await;
            results.push((*what, (head, get)));
        }
        assert_eq!(
            results,
            all(
                &["no-store GET", "multi-range GET", "HEAD ?partNumber=1"],
                (seen(true, 200, Some(2)), seen(true, 200, Some(2)))
            ),
            "after S3 named version two: (a later HEAD, then a later GET) as (reached S3, \
             status, ETag); a HEAD not reaching S3 with version one's ETag was served the HEAD \
             entry"
        );
    })
    .await;
}

/// A cached range whose `.bin` is gone, so the read refetches it pinned to the cached ETag
/// (`If-Match`). S3 answers that refetch `503`, which `classify_recovery_refetch` calls
/// `Unusable`, so the client's own range is forwarded uncached (`recovery_refetch_fallback`),
/// and S3 names version two. That answer removes version one's document. No read can be
/// served version one's bytes either way (its `.bin` is gone), so this reads the document a
/// later read would load: on the defect it still names version one, and every later read
/// repeats the refetch. Red before this change, where the fallback removed nothing.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_unusable_recovery_refetch_whose_fallback_names_another_etag_removes_the_cached_copy() {
    bounded(async {
        let key = "test-bucket/ra/recovery.bin";
        let fixture = Fixture::new(test_config_full_object_checks_with_ttls(
            32,
            Duration::from_secs(3600),
            Duration::from_secs(3600),
        ))
        .await;
        let origin = Origin::new();
        cache_version_one(&fixture, key, 1023).await;
        let doc = fixture
            .read_meta(key)
            .expect("fixture: version one published");
        let bin = fixture
            .cache_manager
            .get_cache_dir()
            .join("ranges")
            .join(&doc.ranges[0].file_path);
        std::fs::remove_file(&bin).expect("fixture: the range's .bin goes");
        fixture.invalidate_metadata_cache(key).await;
        *origin.failing_if_match.lock().unwrap() = true;
        origin.set(Some(2));
        let mut headers = HashMap::new();
        headers.insert("range".to_string(), "bytes=0-1023".to_string());
        let driver = ranged_read(
            &fixture,
            &origin,
            Method::GET,
            key,
            "bytes=0-1023",
            headers,
            &ResolvedSettings::default(),
        )
        .await;
        let refused = origin.if_match_refused.load(Ordering::SeqCst);
        let after = fixture.read_meta(key).map(|m| m.object_metadata.etag);
        assert_eq!(
            (driver, refused, after),
            (seen(true, 206, Some(2)), 1, None),
            "(the read as (reached S3, status, ETag), pinned refetches S3 refused, the ETag of \
             the document a later read would load)"
        );
    })
    .await;
}

// ---- The answer step's remaining gaps ----
//
// Vacuity traps, as for the tests above. An adjacent value: each assertion reads what a later
// HEAD and GET receive (reached S3, status, ETag) or which document the volume holds, never the
// step's return, a counter or a log line. A fixture that never reaches the guard: each seed has
// a fresh HEAD entry and asserts a HEAD and a GET are answered from the cache; each driver
// asserts it reached S3 with the answer under test; a `versionId` driver carries the parameter;
// the publish-after-lookup drivers assert their hook ran and that the lookup and the published
// document disagree; the marker cases assert the marker's state before the driver.

/// [`seeded`], plus a fresh HEAD entry: a HEAD reached S3 and stored its headers, and a second
/// HEAD and a GET were answered from the cache.
async fn seeded_with_head_entry(key: &str) -> (Fixture, Arc<Origin>, ProxyServer) {
    let (fixture, origin, server) = seeded(key).await;
    let first = send(server.addr, &origin, Method::HEAD, key, &[]).await;
    let second = send(server.addr, &origin, Method::HEAD, key, &[]).await;
    let get = send(server.addr, &origin, Method::GET, key, &[]).await;
    assert_eq!(
        (first, second, get),
        (
            seen(true, 200, Some(1)),
            seen(false, 200, Some(1)),
            seen(false, 200, Some(1))
        ),
        "fixture: a HEAD stored its headers; a second HEAD and a GET were answered from the cache"
    );
    (fixture, origin, server)
}

/// A later HEAD, then a later GET.
async fn later_head_first(addr: SocketAddr, origin: &Origin, key: &str) -> (Seen, Seen) {
    let head = send(addr, origin, Method::HEAD, key, &[]).await;
    let get = send(addr, origin, Method::GET, key, &[]).await;
    (head, get)
}

/// The ETag the key's `.meta` on the volume names, or `None` when there is none.
fn volume_etag(fixture: &Fixture, key: &str) -> Option<String> {
    fixture.read_meta(key).map(|m| m.object_metadata.etag)
}

/// Rewrite every `from` ETag in the key's `.meta` to `to`, as another proxy publishing version
/// `to` of the same length does.
fn relabel_meta(meta_path: &std::path::Path, from: &str, to: &str) {
    fn walk(v: &mut serde_json::Value, from: &str, to: &str) {
        match v {
            serde_json::Value::String(s) if s == from => *s = to.to_string(),
            serde_json::Value::Array(a) => a.iter_mut().for_each(|v| walk(v, from, to)),
            serde_json::Value::Object(o) => o.values_mut().for_each(|v| walk(v, from, to)),
            _ => {}
        }
    }
    let text = std::fs::read_to_string(meta_path).expect("relabel: read .meta");
    let mut doc: serde_json::Value = serde_json::from_str(&text).expect("relabel: parse");
    walk(&mut doc, from, to);
    std::fs::write(meta_path, serde_json::to_string(&doc).unwrap()).expect("relabel: write");
}

/// Wait until this proxy holds no pending stamp or unread-document retry for `key`.
async fn until_settled(fixture: &Fixture, key: &str) -> bool {
    let until = tokio::time::Instant::now() + Duration::from_secs(60);
    while fixture.cache_manager.write_stamp_pending(key) {
        if tokio::time::Instant::now() > until {
            return false;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    true
}

/// Item 1: a request naming a version, answered `404` or naming another ETag, through each
/// bypass that acts on S3's answer ahead of the mainline `versionId` bypass (SSE-C GET and
/// HEAD, a part-scoped HEAD, a response-header override GET and HEAD), leaves the cached
/// current object: a later HEAD and GET are answered from the cache with version one, and the
/// volume still holds it. Red before this change, where each removed the cached object.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_versioned_read_never_acts_on_the_cached_current_object() {
    bounded(async {
        const SSE_C: &[(&str, &str)] = &[
            ("x-amz-server-side-encryption-customer-algorithm", "AES256"),
            (
                "x-amz-server-side-encryption-customer-key",
                "MDEyMzQ1Njc4OWFiY2RlZjAxMjM0NTY3ODlhYmNkZWY=",
            ),
            (
                "x-amz-server-side-encryption-customer-key-md5",
                "zZ5FnqcIqUjVwvWmyog4zw==",
            ),
        ];
        let drivers: [Driver; 6] = [
            ("SSE-C GET", Method::GET, "?versionId=older", SSE_C),
            ("SSE-C HEAD", Method::HEAD, "?versionId=older", SSE_C),
            (
                "HEAD ?versionId&partNumber=1",
                Method::HEAD,
                "?versionId=older&partNumber=1",
                &[],
            ),
            (
                "override GET",
                Method::GET,
                "?versionId=older&response-content-type=text%2Fplain",
                &[],
            ),
            (
                "override HEAD, encoded name",
                Method::HEAD,
                "?version%49d=older&response-content-type=text%2Fplain",
                &[],
            ),
            (
                "no-store GET, encoded name",
                Method::GET,
                "?version%49d=older",
                &[("cache-control", "no-store")],
            ),
        ];
        let mut results = Vec::new();
        for (answer, statuses) in [
            (Some(2u8), [200u16, 200, 206, 200, 200, 200]),
            (None, [404, 404, 404, 404, 404, 404]),
        ] {
            for (i, ((what, method, suffix, headers), status)) in
                drivers.iter().zip(statuses).enumerate()
            {
                let key = format!(
                    "test-bucket/ra2/versioned-{}-{}.bin",
                    answer.unwrap_or(0),
                    i
                );
                let (fixture, origin, server) = seeded_with_head_entry(&key).await;
                origin.set(answer);
                let target = format!("{}{}", key, suffix);
                assert!(
                    target.contains("ersion"),
                    "fixture: the read names a version"
                );
                let driver = send(server.addr, &origin, method.clone(), &target, headers).await;
                assert_eq!(
                    driver,
                    seen(true, status, answer),
                    "fixture: the {} reached S3 and got the answer under test",
                    what
                );
                let (head, get) = later_head_first(server.addr, &origin, &key).await;
                results.push((*what, answer, head, get, volume_etag(&fixture, &key)));
            }
        }
        let want: Vec<_> = [Some(2u8), None]
            .into_iter()
            .flat_map(|answer| {
                drivers.iter().map(move |(what, ..)| {
                    (
                        *what,
                        answer,
                        seen(false, 200, Some(1)),
                        seen(false, 200, Some(1)),
                        Some(ETAG_V1.to_string()),
                    )
                })
            })
            .collect();
        assert_eq!(
            results, want,
            "after a versioned read's answer (another ETag, then 404): (driver, S3's answer, a \
             later HEAD, a later GET as (reached S3, status, ETag), the volume's ETag); one \
             reaching S3 means the versioned answer removed the cached current object"
        );
    })
    .await;
}

/// Item 2: a GET whose `.meta` stays unreadable through the append-md5 probe's retries is
/// forwarded uncached, and S3 names version two. The key stays pending on this proxy until the
/// document reads again; it then names version one, so it is removed, and a later HEAD and GET
/// go to S3 and get version two. The control: S3 names version one, and the document is kept
/// and served. Red before this change, where the forward acted on nothing and the document,
/// readable again, was served.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_entry_that_stays_unreadable_at_the_append_md5_probe_is_judged_once_it_reads() {
    bounded(async {
        let mut results = Vec::new();
        for answer in [2u8, 1] {
            let key = format!("test-bucket/ra2/unreadable-{}.bin", answer);
            let (fixture, origin, server) = seeded_with_head_entry(&key).await;
            let meta_path = fixture.cache_manager.get_new_metadata_file_path(&key);
            let saved = std::fs::read(&meta_path).expect("fixture: .meta");
            std::fs::write(&meta_path, b"").expect("fixture: an empty .meta");
            fixture.invalidate_metadata_cache(&key).await;
            origin.set(Some(answer));
            let driver = send(server.addr, &origin, Method::GET, &key, &[]).await;
            assert_eq!(
                driver,
                seen(true, 200, Some(answer)),
                "fixture: the GET found the entry unreadable, reached S3 and got its answer"
            );
            std::fs::write(&meta_path, &saved).expect("fixture: the .meta reads again");
            fixture.invalidate_metadata_cache(&key).await;
            let settled = until_settled(&fixture, &key).await;
            let volume = volume_etag(&fixture, &key);
            let (head, get) = later_head_first(server.addr, &origin, &key).await;
            results.push((answer, settled, volume, head, get));
        }
        assert_eq!(
            results,
            vec![
                (
                    2,
                    true,
                    None,
                    seen(true, 200, Some(2)),
                    seen(true, 200, Some(2))
                ),
                (
                    1,
                    true,
                    Some(ETAG_V1.to_string()),
                    seen(false, 200, Some(1)),
                    seen(false, 200, Some(1))
                ),
            ],
            "(S3's answer, the key settled on this proxy, the volume's ETag once the document \
             read again, a later HEAD, a later GET as (reached S3, status, ETag))"
        );
    })
    .await;
}

/// Item 3, the case changed: a bucket with no origin marker (entries cached before markers
/// existed). A `no-store` GET answered with version two claims the bucket, as a GET of the key
/// would, and removes version one, so a later HEAD and GET go to S3. Red before this change,
/// where the forward acted on nothing and the next HEAD claimed the bucket and was served
/// version one.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_bucket_with_no_origin_marker_acts_on_the_answer() {
    bounded(async {
        let key = "test-bucket/ra2/no-marker.bin";
        let (fixture, origin, server) = seeded_with_head_entry(key).await;
        let marker = crate::origin_identity::marker_path(
            &fixture.cache_manager.get_cache_dir().join("metadata"),
            "test-bucket",
        );
        std::fs::remove_file(&marker).expect("fixture: the bucket's marker goes");
        fixture.cache_manager.origin_markers.clear();
        origin.set(Some(2));
        let driver = send(
            server.addr,
            &origin,
            Method::GET,
            key,
            &[("cache-control", "no-store")],
        )
        .await;
        assert_eq!(
            driver,
            seen(true, 200, Some(2)),
            "fixture: the no-store GET"
        );
        let volume = volume_etag(&fixture, key);
        let (head, get) = later_head_first(server.addr, &origin, key).await;
        assert_eq!(
            (volume, head, get),
            (None, seen(true, 200, Some(2)), seen(true, 200, Some(2))),
            "after S3 named version two: (the volume's ETag, a later HEAD, a later GET)"
        );
    })
    .await;
}

/// Item 3, the cases kept: the bucket's marker records another origin, or does not parse. A
/// `no-store` GET answered with version two or `404` removes nothing: the volume still holds
/// version one, and once the marker records this origin again a later HEAD and GET are
/// answered from the cache with version one.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn another_origins_answer_leaves_the_recorded_origins_entry() {
    bounded(async {
        let mut results = Vec::new();
        for (case, answer) in [
            ("another origin", Some(2u8)),
            ("another origin", None),
            ("unparseable", Some(2)),
        ] {
            let key = format!(
                "test-bucket/ra2/kept-{}-{}.bin",
                case.replace(' ', "-"),
                answer.unwrap_or(0)
            );
            let (fixture, origin, server) = seeded_with_head_entry(&key).await;
            let marker = crate::origin_identity::marker_path(
                &fixture.cache_manager.get_cache_dir().join("metadata"),
                "test-bucket",
            );
            let saved = std::fs::read(&marker).expect("fixture: the bucket's marker");
            let planted: Vec<u8> = if case == "unparseable" {
                b"{ not a marker".to_vec()
            } else {
                let mut doc: serde_json::Value =
                    serde_json::from_slice(&saved).expect("fixture: marker parses");
                doc["origin"] = serde_json::Value::String("other-origin.example".to_string());
                serde_json::to_vec(&doc).unwrap()
            };
            std::fs::write(&marker, &planted).expect("fixture: plant the marker");
            fixture.cache_manager.origin_markers.clear();
            origin.set(answer);
            let driver = send(
                server.addr,
                &origin,
                Method::GET,
                &key,
                &[("cache-control", "no-store")],
            )
            .await;
            assert!(driver.0, "fixture: the no-store GET reached S3 ({case})");
            let volume = volume_etag(&fixture, &key);
            std::fs::write(&marker, &saved).expect("fixture: restore the marker");
            fixture.cache_manager.origin_markers.clear();
            origin.set(Some(2));
            let (head, get) = later_head_first(server.addr, &origin, &key).await;
            results.push((case, answer, volume, head, get));
        }
        let kept = (
            Some(ETAG_V1.to_string()),
            seen(false, 200, Some(1)),
            seen(false, 200, Some(1)),
        );
        assert_eq!(
            results,
            vec![
                (
                    "another origin",
                    Some(2),
                    kept.0.clone(),
                    kept.1.clone(),
                    kept.2.clone()
                ),
                (
                    "another origin",
                    None,
                    kept.0.clone(),
                    kept.1.clone(),
                    kept.2.clone()
                ),
                (
                    "unparseable",
                    Some(2),
                    kept.0.clone(),
                    kept.1.clone(),
                    kept.2.clone()
                ),
            ],
            "(marker case, S3's answer, the volume's ETag after the driver, then with the \
             recorded origin back: a later HEAD and GET)"
        );
    })
    .await;
}

/// Item 4, the first direction: this request's lookup finds version one, another proxy then
/// publishes version three while the request waits on S3, and S3 names version one. The answer
/// shows version three is not current, so it is removed, and a later HEAD and GET go to S3.
/// Red before this change, where the step compared S3's answer with the lookup only and left
/// version three served.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_answer_naming_the_lookups_version_removes_a_version_published_since() {
    bounded(async {
        let key = "test-bucket/ra2/published-since.bin";
        let (fixture, origin, server) = seeded_with_head_entry(key).await;
        let meta_path = fixture.cache_manager.get_new_metadata_file_path(key);
        let fired = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let hook_fired = Arc::clone(&fired);
        *origin.on_request.lock().unwrap() = Some(Box::new(move || {
            relabel_meta(&meta_path, ETAG_V1, ETAG_V3);
            hook_fired.store(true, Ordering::SeqCst);
        }));
        let driver = send(
            server.addr,
            &origin,
            Method::GET,
            key,
            &[("range", "bytes=0-1,4-5")],
        )
        .await;
        let published = volume_etag(&fixture, key);
        assert_eq!(
            (driver, fired.load(Ordering::SeqCst)),
            (seen(true, 200, Some(1)), true),
            "fixture: the multi-range GET reached S3, which named version one, after the hook \
             published version three"
        );
        // This proxy's RAM copy of version one goes, as its `refresh_interval` would.
        fixture.invalidate_metadata_cache(key).await;
        origin.set(Some(1));
        let (head, get) = later_head_first(server.addr, &origin, key).await;
        assert_eq!(
            (published, head, get),
            (None, seen(true, 200, Some(1)), seen(true, 200, Some(1))),
            "after S3 named version one: (the volume's ETag after the driver, a later HEAD, a \
             later GET); one not reaching S3 with version three's ETag was served it"
        );
    })
    .await;
}

/// Item 4, the second direction: this request's lookup finds version one, another proxy then
/// publishes version two while the request waits on S3, and S3 names version two. Version two
/// is current, so it stays: a later HEAD and GET are answered from the cache with it. Red
/// before this change, where an answer storing nothing removed the key before reading the
/// document published now.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_answer_naming_a_version_published_since_the_lookup_keeps_it() {
    bounded(async {
        let key = "test-bucket/ra2/current-published-since.bin";
        let (fixture, origin, server) = seeded_with_head_entry(key).await;
        let meta_path = fixture.cache_manager.get_new_metadata_file_path(key);
        let fired = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let hook_fired = Arc::clone(&fired);
        *origin.on_request.lock().unwrap() = Some(Box::new(move || {
            relabel_meta(&meta_path, ETAG_V1, ETAG_V2);
            hook_fired.store(true, Ordering::SeqCst);
        }));
        origin.set(Some(2));
        let driver = send(
            server.addr,
            &origin,
            Method::GET,
            key,
            &[("range", "bytes=0-1,4-5")],
        )
        .await;
        assert_eq!(
            (driver, fired.load(Ordering::SeqCst)),
            (seen(true, 200, Some(2)), true),
            "fixture: the multi-range GET reached S3, which named version two, after the hook \
             published version two"
        );
        let published = volume_etag(&fixture, key);
        fixture.invalidate_metadata_cache(key).await;
        let (head, get) = later_head_first(server.addr, &origin, key).await;
        assert_eq!(
            (published, head, get),
            (
                Some(ETAG_V2.to_string()),
                seen(false, 200, Some(2)),
                seen(false, 200, Some(2))
            ),
            "after S3 named version two: (the volume's ETag after the driver, a later HEAD, a \
             later GET); one reaching S3 means the current version was removed"
        );
    })
    .await;
}

/// An empty cached ETag: a document that could not be read when S3's answer arrived, and reads
/// again with no ETag, names no version: the retry removes it, as another version. Red before
/// this change, where a document with no ETag was kept as naming S3's version.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_unread_document_with_no_etag_is_removed_once_it_reads() {
    bounded(async {
        let key = "test-bucket/ra2/unread-no-etag.bin";
        let (fixture, origin, server) = seeded_with_head_entry(key).await;
        let meta_path = fixture.cache_manager.get_new_metadata_file_path(key);
        let mut doc: serde_json::Value =
            serde_json::from_slice(&std::fs::read(&meta_path).expect("fixture: .meta")).unwrap();
        doc["object_metadata"]["etag"] = serde_json::Value::String(String::new());
        let no_etag = serde_json::to_vec(&doc).unwrap();
        std::fs::write(&meta_path, b"").expect("fixture: an empty .meta");
        fixture.invalidate_metadata_cache(key).await;
        origin.set(Some(2));
        let driver = send(
            server.addr,
            &origin,
            Method::GET,
            key,
            &[("cache-control", "no-store")],
        )
        .await;
        let pending = fixture.cache_manager.write_stamp_pending(key);
        assert_eq!(
            (driver, pending),
            (seen(true, 200, Some(2)), true),
            "fixture: the no-store GET reached S3 with the document unreadable, and the key is \
             pending on this proxy"
        );
        std::fs::write(&meta_path, &no_etag).expect("fixture: the document reads, no ETag");
        fixture.invalidate_metadata_cache(key).await;
        let settled = until_settled(&fixture, key).await;
        let volume = fixture.read_meta(key).is_some();
        let (head, get) = later_head_first(server.addr, &origin, key).await;
        assert_eq!(
            (settled, volume, head.0, get.0),
            (true, false, true, true),
            "(settled, the document with no ETag still on the volume, a later HEAD reached S3, \
             a later GET reached S3)"
        );
    })
    .await;
}

/// Item 4, a lookup that found nothing: the key's `.meta` is absent when this multi-range GET
/// looks it up, another proxy publishes version three while the request waits on S3, and S3
/// names version two. Nothing is stored, so no publish compares S3's answer with the volume:
/// the step looks the key up again, finds version three and removes it, and a later HEAD and
/// GET go to S3. Red without the re-lookup, where the step found no document and version three
/// stayed served.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_answer_after_a_lookup_that_found_nothing_removes_a_version_published_since() {
    bounded(async {
        let key = "test-bucket/ra2/absent-then-published.bin";
        // Seeded by a GET only: a fresh HEAD entry would give the lookup version one.
        let (fixture, origin, server) = seeded(key).await;
        let meta_path = fixture.cache_manager.get_new_metadata_file_path(key);
        let saved = std::fs::read(&meta_path).expect("fixture: .meta");
        std::fs::remove_file(&meta_path).expect("fixture: the .meta goes");
        fixture.invalidate_metadata_cache(key).await;
        let absent = fixture.read_meta(key).is_none();
        let fired = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let hook_fired = Arc::clone(&fired);
        let hook_path = meta_path.clone();
        *origin.on_request.lock().unwrap() = Some(Box::new(move || {
            std::fs::write(&hook_path, &saved).expect("hook: publish");
            relabel_meta(&hook_path, ETAG_V1, ETAG_V3);
            hook_fired.store(true, Ordering::SeqCst);
        }));
        origin.set(Some(2));
        let driver = send(
            server.addr,
            &origin,
            Method::GET,
            key,
            &[("range", "bytes=0-1,4-5")],
        )
        .await;
        assert_eq!(
            (absent, driver, fired.load(Ordering::SeqCst)),
            (true, seen(true, 200, Some(2)), true),
            "fixture: the .meta was absent at the lookup; the multi-range GET reached S3, which \
             named version two, after the hook published version three"
        );
        let published = volume_etag(&fixture, key);
        fixture.invalidate_metadata_cache(key).await;
        let (get, head) = later(server.addr, &origin, key).await;
        assert_eq!(
            (published, get, head),
            (None, seen(true, 200, Some(2)), seen(true, 200, Some(2))),
            "after S3 named version two: (the volume's ETag after the driver, a later GET, a \
             later HEAD); one not reaching S3 with version three's ETag was served it"
        );
    })
    .await;
}

/// Item 4, the first direction for a fill whose witness holds: the step is driven as a fill
/// drives it, with a witness captured after this request's lookup found version one. Another
/// proxy then publishes version three, the marker unchanged, and S3 names version one. The
/// document published now names another version, so the version rule removes it under the
/// lock, and a later HEAD and GET go to S3. Red without the published-now re-read, where the
/// answer matched the lookup and version three stayed served.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_fill_whose_witness_holds_removes_a_version_published_since_its_lookup() {
    bounded(async {
        let key = "test-bucket/ra2/fill-published-since.bin";
        let (fixture, origin, server) = seeded_with_head_entry(key).await;
        let meta_path = fixture.cache_manager.get_new_metadata_file_path(key);
        let fixture_ref = &fixture;
        let meta_ref = &meta_path;
        let (loaded, has_token, holds, published) =
            crate::cache::with_request_documents(async move {
                let _ = fixture_ref
                    .cache_manager
                    .metadata_cached_unjudged(key)
                    .await;
                let loaded = crate::cache::request_document(key)
                    .flatten()
                    .map(|d| d.etag.clone());
                let witness = fixture_ref.cache_manager.capture_fill_witness(key).await;
                relabel_meta(meta_ref, ETAG_V1, ETAG_V3);
                let holds = witness
                    .token()
                    .is_some_and(|t| crate::cache::FillWitness::journal_token_holds(meta_ref, t));
                let published = volume_etag(fixture_ref, key);
                let _ = fixture_ref
                    .cache_manager
                    .act_on_origin_answer(
                        key,
                        &witness,
                        crate::cache::OriginAnswer::Version {
                            etag: ETAG_V1,
                            last_modified: Some(LM_V1),
                        },
                    )
                    .await;
                (loaded, witness.token().is_some(), holds, published)
            })
            .await;
        assert_eq!(
            (loaded, has_token, holds, published),
            (
                Some(ETAG_V1.to_string()),
                true,
                true,
                Some(ETAG_V3.to_string())
            ),
            "fixture: (the lookup's ETag, a witness was captured, it holds after the publish, \
             the volume's ETag when the step acts)"
        );
        let volume = volume_etag(&fixture, key);
        fixture.invalidate_metadata_cache(key).await;
        origin.set(Some(1));
        let (head, get) = later_head_first(server.addr, &origin, key).await;
        assert_eq!(
            (volume, head, get),
            (None, seen(true, 200, Some(1)), seen(true, 200, Some(1))),
            "after S3 named version one: (the volume's ETag after the step, a later HEAD, a later \
             GET); one not reaching S3 with version three's ETag was served it"
        );
    })
    .await;
}

/// A read naming a version, through each early bypass that judges the bucket (an SSE-C GET, a
/// part-scoped HEAD, a response-header override HEAD), of an object cached in a bucket with no
/// origin marker: the read claims nothing and removes nothing. The marker is still absent after
/// the read and the volume still holds version one. Red before this change, where the bypass
/// judged the bucket, and so claimed it, before the `versionId` filter dropped the action.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_versioned_read_of_an_unmarked_bucket_claims_nothing() {
    bounded(async {
        const SSE_C: &[(&str, &str)] = &[
            ("x-amz-server-side-encryption-customer-algorithm", "AES256"),
            (
                "x-amz-server-side-encryption-customer-key",
                "MDEyMzQ1Njc4OWFiY2RlZjAxMjM0NTY3ODlhYmNkZWY=",
            ),
            (
                "x-amz-server-side-encryption-customer-key-md5",
                "zZ5FnqcIqUjVwvWmyog4zw==",
            ),
        ];
        let drivers: [(Driver, u16); 3] = [
            (("SSE-C GET", Method::GET, "?versionId=older", SSE_C), 200),
            (
                (
                    "HEAD ?versionId&partNumber=1",
                    Method::HEAD,
                    "?versionId=older&partNumber=1",
                    &[],
                ),
                206,
            ),
            (
                (
                    "override HEAD",
                    Method::HEAD,
                    "?versionId=older&response-content-type=text%2Fplain",
                    &[],
                ),
                200,
            ),
        ];
        let mut results = Vec::new();
        for (i, ((what, method, suffix, headers), status)) in drivers.iter().enumerate() {
            let key = format!("test-bucket/ra2/unmarked-versioned-{}.bin", i);
            let (fixture, origin, server) = seeded_with_head_entry(&key).await;
            let marker = crate::origin_identity::marker_path(
                &fixture.cache_manager.get_cache_dir().join("metadata"),
                "test-bucket",
            );
            std::fs::remove_file(&marker).expect("fixture: the bucket's marker goes");
            fixture.cache_manager.origin_markers.clear();
            assert!(!marker.exists(), "fixture: no marker before the {}", what);
            origin.set(Some(2));
            let driver = send(
                server.addr,
                &origin,
                method.clone(),
                &format!("{}{}", key, suffix),
                headers,
            )
            .await;
            assert_eq!(
                driver,
                seen(true, *status, Some(2)),
                "fixture: the {} reached S3 and got the answer under test",
                what
            );
            results.push((*what, marker.exists(), volume_etag(&fixture, &key)));
        }
        let want: Vec<_> = drivers
            .iter()
            .map(|((what, ..), _)| (*what, false, Some(ETAG_V1.to_string())))
            .collect();
        assert_eq!(
            results, want,
            "after a versioned read of an unmarked bucket: (driver, the bucket's marker exists, \
             the volume's ETag); a marker means the read claimed the bucket"
        );
    })
    .await;
}

// ---------------------------------------------------------------------------------------------
// Another process holds the key's slot lock (a cache volume failing over, as the fleet suite's
// T70g stands in for): S3's answer still reaches the client within the answer step's budget
// (`crate::cache::ORIGIN_ANSWER_STEP_BUDGET`, 1 s) plus `LOCK_HELD_MARGIN`, the key stays
// pending on this proxy, and once the lock is released and the key's retry lands no proxy can
// serve version one from the volume.
//
// Each takes the stamp-retry module tests' lock: its retry lands in the process-wide retry
// table and its counters, which a plain `cargo test` run shares between tests.
//
// Vacuity traps. An adjacent value: each test asserts the client's own response (its status,
// ETag and measured duration) and which version later reads and the volume hold after the
// retry lands, never the step's return, a counter or a log line. A fixture that never reaches
// the guard: each test asserts the lock is held from outside the proxy (a budgeted acquisition
// is refused) before its driver; the pending-stamp test asserts the key is pending before its
// GET; and each driver asserts it reached S3 and got version two, another ETag than the cached
// version one.
// ---------------------------------------------------------------------------------------------

/// What the response may take beyond the step's budget: the stub S3 and the proxy answer in
/// milliseconds, so a second covers scheduling on a loaded host. Waiting on the lock before
/// this change took the slot-acquire budget (5 s) plus the removal's lock retries (about 3 s).
const LOCK_HELD_MARGIN: Duration = Duration::from_secs(1);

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

/// Send one request, returning what the client saw and how long the response took to end.
async fn timed_send(
    addr: SocketAddr,
    origin: &Origin,
    method: Method,
    target: &str,
    headers: &[(&str, &str)],
) -> (Seen, Duration) {
    let started = std::time::Instant::now();
    let seen = send(addr, origin, method, target, headers).await;
    (seen, started.elapsed())
}

/// Wait, on the retry table itself, until the key is no longer pending on this proxy.
async fn wait_until_not_pending(fixture: &Fixture, key: &str) {
    let deadline = std::time::Instant::now() + Duration::from_secs(60);
    while fixture.cache_manager.write_stamp_pending(key) {
        assert!(
            std::time::Instant::now() < deadline,
            "the key's retry must land once the slot lock is released"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

/// Whether the volume's `.meta` for the key names version one.
fn volume_names_version_one(fixture: &Fixture, key: &str) -> bool {
    fixture
        .read_meta(key)
        .is_some_and(|m| m.object_metadata.etag == ETAG_V1)
}

fn within_bound(took: Duration) -> bool {
    took < crate::cache::ORIGIN_ANSWER_STEP_BUDGET + LOCK_HELD_MARGIN
}

/// T70g's shape: a write's stamp is pending on this proxy (its retry cannot take the held slot
/// lock), and a GET of the key is answered with S3's version two within the bound, not after
/// the step waited on the lock. The key stays pending until the lock is released and the
/// retry lands; then the volume holds no version one and later reads get version two from S3.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn lock_held_a_get_of_a_key_with_a_pending_stamp_is_answered_from_s3_within_the_bound() {
    let _serial = crate::cache::stamp_overflow_tests::serial_module_tests().await;
    bounded(async {
        let key = "test-bucket/ra/lock-held-pending-stamp.bin";
        let (fixture, origin, server) = seeded(key).await;
        let dir = fixture.cache_manager.get_cache_dir().to_path_buf();
        let holder = SlotHolder::hold(&dir, key).await;
        fixture.cache_manager.spawn_write_stamp_retry(key);
        let pending_before = fixture.cache_manager.write_stamp_pending(key);
        origin.set(Some(2));
        let (driver, took) = timed_send(server.addr, &origin, Method::GET, key, &[]).await;
        eprintln!("lock-held response: key={} took={:?}", key, took);
        let pending_after = fixture.cache_manager.write_stamp_pending(key);
        drop(holder);
        wait_until_not_pending(&fixture, key).await;
        let after = later(server.addr, &origin, key).await;
        assert_eq!(
            (
                pending_before,
                driver,
                within_bound(took),
                pending_after,
                after,
                volume_names_version_one(&fixture, key),
            ),
            (
                true,
                seen(true, 200, Some(2)),
                true,
                true,
                (seen(true, 200, Some(2)), seen(true, 200, Some(2))),
                false,
            ),
            "(pending before, the GET, answered within the bound, pending after, later GET and \
             HEAD once the retry landed, the volume names version one); the GET took {:?}",
            took
        );
    })
    .await;
}

/// A `no-store` GET and a multi-range GET, each forwarded uncached and acting on S3's answer
/// naming version two, while another process holds the key's slot lock. Each is answered
/// within the bound, the key is pending on this proxy, and once the lock is released and the
/// retry lands the volume holds no version one and later reads get version two from S3.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn lock_held_a_no_store_get_and_a_multi_range_get_naming_another_etag_answer_within_the_bound(
) {
    let _serial = crate::cache::stamp_overflow_tests::serial_module_tests().await;
    bounded(async {
        let drivers: [Driver; 2] = [
            (
                "no-store GET",
                Method::GET,
                "",
                &[("cache-control", "no-store")],
            ),
            (
                "multi-range GET",
                Method::GET,
                "",
                &[("range", "bytes=0-1,4-5")],
            ),
        ];
        let mut results = Vec::new();
        for (i, (what, method, suffix, headers)) in drivers.iter().enumerate() {
            let key = format!("test-bucket/ra/lock-held-uncached-{}.bin", i);
            let (fixture, origin, server) = seeded(&key).await;
            let dir = fixture.cache_manager.get_cache_dir().to_path_buf();
            let holder = SlotHolder::hold(&dir, &key).await;
            origin.set(Some(2));
            let target = format!("{}{}", key, suffix);
            let (driver, took) =
                timed_send(server.addr, &origin, method.clone(), &target, headers).await;
            eprintln!("lock-held response: {} key={} took={:?}", what, key, took);
            let pending_after = fixture.cache_manager.write_stamp_pending(&key);
            drop(holder);
            wait_until_not_pending(&fixture, &key).await;
            let after = later(server.addr, &origin, &key).await;
            results.push((
                *what,
                driver,
                within_bound(took),
                pending_after,
                after,
                volume_names_version_one(&fixture, &key),
                format!("{:?}", took),
            ));
        }
        let durations: Vec<_> = results.iter().map(|r| (r.0, r.6.clone())).collect();
        let verdicts: Vec<_> = results
            .into_iter()
            .map(|(what, driver, bound, pending, after, v1, _)| {
                (what, driver, bound, pending, after, v1)
            })
            .collect();
        let expected = |what| {
            (
                what,
                seen(true, 200, Some(2)),
                true,
                true,
                (seen(true, 200, Some(2)), seen(true, 200, Some(2))),
                false,
            )
        };
        assert_eq!(
            verdicts,
            vec![expected("no-store GET"), expected("multi-range GET")],
            "(driver, the response, answered within the bound, pending after, later GET and HEAD \
             once the retry landed, the volume names version one); durations {:?}",
            durations
        );
    })
    .await;
}

/// A GET of a cached key at `get_ttl: 0s`, revalidated while another process holds the key's
/// slot lock, where S3 answers version two: the removal the answer shows is due holds the
/// response for at most the bound, and finishes in the key's retry once the lock is released.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn lock_held_a_revalidation_naming_another_etag_answers_within_the_bound() {
    let _serial = crate::cache::stamp_overflow_tests::serial_module_tests().await;
    bounded(async {
        let key = "test-bucket/ra/lock-held-revalidation.bin";
        let fixture = Fixture::new(test_config_full_object_checks_with_ttls(
            LEN as u64,
            Duration::ZERO,
            Duration::from_secs(3600),
        ))
        .await;
        let origin = Origin::new();
        let server = fixture.spawn_proxy(origin.clone()).await;
        cache_version_one(&fixture, key, LEN as u64 - 1).await;
        let published = volume_names_version_one(&fixture, key);
        let revalidated = send(server.addr, &origin, Method::GET, key, &[]).await;
        let dir = fixture.cache_manager.get_cache_dir().to_path_buf();
        let holder = SlotHolder::hold(&dir, key).await;
        origin.set(Some(2));
        let (driver, took) = timed_send(server.addr, &origin, Method::GET, key, &[]).await;
        eprintln!("lock-held response: key={} took={:?}", key, took);
        let pending_after = fixture.cache_manager.write_stamp_pending(key);
        drop(holder);
        wait_until_not_pending(&fixture, key).await;
        let after = send(server.addr, &origin, Method::GET, key, &[]).await;
        assert_eq!(
            (
                published,
                revalidated,
                driver,
                within_bound(took),
                pending_after,
                after,
                volume_names_version_one(&fixture, key),
            ),
            (
                true,
                seen(true, 200, Some(1)),
                seen(true, 200, Some(2)),
                true,
                true,
                seen(true, 200, Some(2)),
                false,
            ),
            "(version one published, a revalidated GET, the GET under the held lock, answered \
             within the bound, pending after, a later GET once the retry landed, the volume names \
             version one); the GET took {:?}",
            took
        );
    })
    .await;
}

/// A range GET past the cached extent of version one (a fill: `handle_range_request` through
/// `forward_range_request_to_s3`), answered with version two while another process holds the
/// key's slot lock. The fill's answer step holds the response for at most the bound, the fill
/// declines and the key is pending on this proxy; once the lock is released and the retry lands
/// the volume holds no version one and a read of the cached extent gets version two from S3.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn lock_held_a_range_fill_naming_another_etag_answers_within_the_bound() {
    let _serial = crate::cache::stamp_overflow_tests::serial_module_tests().await;
    bounded(async {
        let key = "test-bucket/ra/lock-held-range-fill.bin";
        let fixture = Fixture::new(test_config_full_object_checks_with_ttls(
            LEN as u64,
            Duration::from_secs(3600),
            Duration::from_secs(3600),
        ))
        .await;
        let origin = Origin::new();
        let server = fixture.spawn_proxy(origin.clone()).await;
        cache_version_one(&fixture, key, 1023).await;
        let published = volume_names_version_one(&fixture, key);
        let hit = send(
            server.addr,
            &origin,
            Method::GET,
            key,
            &[("range", "bytes=0-1023")],
        )
        .await;
        let dir = fixture.cache_manager.get_cache_dir().to_path_buf();
        let holder = SlotHolder::hold(&dir, key).await;
        origin.set(Some(2));
        let (driver, took) = timed_send(
            server.addr,
            &origin,
            Method::GET,
            key,
            &[("range", "bytes=2048-3071")],
        )
        .await;
        eprintln!("lock-held response: range fill key={} took={:?}", key, took);
        let pending_after = fixture.cache_manager.write_stamp_pending(key);
        drop(holder);
        wait_until_not_pending(&fixture, key).await;
        let after = send(
            server.addr,
            &origin,
            Method::GET,
            key,
            &[("range", "bytes=0-1023")],
        )
        .await;
        assert_eq!(
            (
                published,
                hit,
                driver,
                within_bound(took),
                pending_after,
                after,
                volume_names_version_one(&fixture, key),
            ),
            (
                true,
                seen(false, 206, Some(1)),
                seen(true, 206, Some(2)),
                true,
                true,
                seen(true, 206, Some(2)),
                false,
            ),
            "(version one published, the cached extent served from the cache, the range fill \
             under the held lock, answered within the bound, pending after, the cached extent \
             once the retry landed, the volume names version one); the fill took {:?}",
            took
        );
    })
    .await;
}
