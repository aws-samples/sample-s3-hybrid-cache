//! Uncached forwards whose S3 answer the one step acts on (`HttpProxy::act_on_origin_answer_at_headers`)
//! on routes that need a rare state to reach: the size-unknown suffix fallback after a transport
//! error, the over-bound forward of a cached range that cannot be streamed, and the bypass taken
//! while this proxy holds a pending write stamp for the key. For each, a forward answered with
//! another ETag removes the cached version, and one answered with the cached ETag removes
//! nothing. Also: what a later HEAD on this proxy is served after a GET whose lookup found no
//! document while the RAM tier still held one (`has_cached_ranges`' fallback), and after a GET
//! whose RAM copy this proxy loaded from a document another proxy's HEAD gave HEAD headers.
//!
//! Vacuity traps. An adjacent value: every assertion reads what a later GET or HEAD receives
//! (whether it reached S3, the status, the ETag) or the document the volume holds, never the
//! step's return value, a counter or a log line. A fixture that never reaches the guard: each
//! driver asserts the evidence that it took the route under test (the requests S3 saw, the
//! degrade counter of the over-bound forward, the key pending at the driver) and that it got
//! the answer under test.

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
use crate::{ProxyError, Result, S3ClientApi, S3RequestContext, S3Response, S3ResponseBody};

const LEN: usize = 4096;
/// One extent over `BUFFERED_OPERATION_BOUND` (8 MiB), so a range inside it is served by a
/// slice stream and a stream that cannot open takes the over-bound forward.
const BIG: usize = 9 * 1024 * 1024;
const ETAG_V1: &str = "\"11111111111111111111111111111111\"";
const ETAG_V2: &str = "\"22222222222222222222222222222222\"";
const LM_V1: &str = "Wed, 21 Oct 2015 07:28:00 GMT";
const LM_V2: &str = "Thu, 22 Oct 2015 07:28:00 GMT";
const HOUR: Duration = Duration::from_secs(3600);
const TEST_BOUND: Duration = Duration::from_secs(120);

fn etag_of(v: u8) -> &'static str {
    if v == 1 {
        ETAG_V1
    } else {
        ETAG_V2
    }
}

/// A hook run, once, when S3 receives a request with this `Range` value, which then fails in
/// transport (no response).
type TransportFailure = (String, Box<dyn FnOnce() + Send>);

/// S3 for one key of `len` bytes: the current version, or nothing (`404`). A single `Range`
/// (absolute or suffix) gets `206` with the slice; anything else gets `200` with the whole
/// object. Bodies are buffered, which the proxy relays and does not store.
struct Origin {
    inner: StubS3Client,
    len: usize,
    /// Version one is a zero-byte object (version two has `len` bytes).
    empty_v1: bool,
    current: Mutex<Option<u8>>,
    requests: AtomicUsize,
    /// Every `Range` value S3 received, in order.
    ranges: Mutex<Vec<String>>,
    transport_failure: Mutex<Option<TransportFailure>>,
    /// A hook run, once, when S3 receives a request with this `Range` value, which S3 then
    /// answers as usual.
    request_hook: Mutex<Option<TransportFailure>>,
}

impl Origin {
    fn new(len: usize) -> Arc<Self> {
        Arc::new(Self {
            inner: StubS3Client::new(),
            len,
            empty_v1: false,
            current: Mutex::new(Some(1)),
            requests: AtomicUsize::new(0),
            ranges: Mutex::new(Vec::new()),
            transport_failure: Mutex::new(None),
            request_hook: Mutex::new(None),
        })
    }

    /// S3 for a key whose version one is a zero-byte object and whose version two has `len` bytes.
    fn new_empty_v1(len: usize) -> Arc<Self> {
        Arc::new(Self {
            inner: StubS3Client::new(),
            len,
            empty_v1: true,
            current: Mutex::new(Some(1)),
            requests: AtomicUsize::new(0),
            ranges: Mutex::new(Vec::new()),
            transport_failure: Mutex::new(None),
            request_hook: Mutex::new(None),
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
        let range = context
            .headers
            .iter()
            .find(|(k, _)| k.eq_ignore_ascii_case("range"))
            .map(|(_, v)| v.clone());
        if let Some(range) = &range {
            self.ranges.lock().unwrap().push(range.clone());
            let hook = {
                let mut failure = self.transport_failure.lock().unwrap();
                if failure.as_ref().is_some_and(|(want, _)| want == range) {
                    failure.take().map(|(_, hook)| hook)
                } else {
                    None
                }
            };
            if let Some(hook) = hook {
                hook();
                return Err(ProxyError::ConnectionError(
                    "test: the connection was reset".to_string(),
                ));
            }
            let hook = {
                let mut on = self.request_hook.lock().unwrap();
                if on.as_ref().is_some_and(|(want, _)| want == range) {
                    on.take().map(|(_, hook)| hook)
                } else {
                    None
                }
            };
            if let Some(hook) = hook {
                hook();
            }
        }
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
        headers.insert("etag".to_string(), etag_of(v).to_string());
        headers.insert(
            "last-modified".to_string(),
            if v == 1 { LM_V1 } else { LM_V2 }.to_string(),
        );
        headers.insert(
            "content-type".to_string(),
            "application/octet-stream".to_string(),
        );
        let len = if v == 1 && self.empty_v1 { 0 } else { self.len };
        if len == 0 {
            headers.insert("content-length".to_string(), "0".to_string());
            return Ok(S3Response {
                status: StatusCode::OK,
                headers,
                body: (context.method != Method::HEAD)
                    .then(|| S3ResponseBody::Buffered(Bytes::new())),
                request_duration: Duration::from_millis(0),
            });
        }
        let single_range = range.filter(|r| !r.contains(',')).and_then(|r| {
            let spec = r.trim().strip_prefix("bytes=")?.to_string();
            let (a, b) = spec.split_once('-')?;
            if a.is_empty() {
                let n: usize = b.parse().ok()?;
                return Some((len.saturating_sub(n), len - 1));
            }
            let start: usize = a.parse().ok()?;
            let end: usize = b.parse().unwrap_or(len - 1).min(len - 1);
            Some((start, end))
        });
        let (status, start, end) = match single_range {
            Some((start, end)) => (StatusCode::PARTIAL_CONTENT, start, end),
            None => (StatusCode::OK, 0, len - 1),
        };
        if status == StatusCode::PARTIAL_CONTENT {
            headers.insert(
                "content-range".to_string(),
                format!("bytes {}-{}/{}", start, end, len),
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

fn seen(reached: bool, status: u16, v: Option<u8>) -> Seen {
    (reached, status, v.map(|v| etag_of(v).to_string()))
}

async fn bounded<F: std::future::Future<Output = ()>>(f: F) {
    tokio::time::timeout(TEST_BOUND, f)
        .await
        .expect("the test must finish within its bound");
}

/// Send one request through the proxy's listener.
async fn send(
    addr: SocketAddr,
    origin: &Origin,
    method: Method,
    target: &str,
    headers: &[(&str, &str)],
) -> Seen {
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
    let etag = resp
        .headers()
        .get("etag")
        .and_then(|v| v.to_str().ok())
        .map(str::to_string);
    let _ = resp.into_body().collect().await;
    (origin.requests() > before, status, etag)
}

/// Lay down version one of `key` over bytes `0..=end` of a `len`-byte object through the
/// production range writer, and publish it by a fold.
async fn cache_version_one(fixture: &Fixture, key: &str, end: u64, len: u64) {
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
                content_length: len,
                last_modified: LM_V1.to_string(),
                upload_state: UploadState::Complete,
                cumulative_size: len,
                ..Default::default()
            },
            HOUR,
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

/// A proxy for a `len`-byte object with version one of `key` cached over the whole of it and
/// published.
async fn cached(key: &str, len: usize) -> (Fixture, Arc<Origin>, ProxyServer) {
    let fixture = Fixture::new(test_config_full_object_checks_with_ttls(
        len as u64, HOUR, HOUR,
    ))
    .await;
    let origin = Origin::new(len);
    let server = fixture.spawn_proxy(origin.clone()).await;
    cache_version_one(&fixture, key, len as u64 - 1, len as u64).await;
    assert!(
        fixture
            .read_meta(key)
            .is_some_and(|m| !m.ranges.is_empty() && m.object_metadata.etag == ETAG_V1),
        "fixture: version one published by a fold"
    );
    (fixture, origin, server)
}

/// One ranged read through `HttpProxy::handle_range_request` under `settings`, with the
/// client's own `headers` and its `Range` header among them, inside a request's lookup
/// record as production runs it.
async fn ranged_read(
    fixture: &Fixture,
    origin: &Arc<Origin>,
    method: Method,
    key: &str,
    range: &str,
    mut headers: HashMap<String, String>,
    settings: &ResolvedSettings,
) -> Seen {
    headers
        .entry("range".to_string())
        .or_insert_with(|| range.to_string());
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

fn meta_bytes(fixture: &Fixture, key: &str) -> Option<Vec<u8>> {
    std::fs::read(fixture.cache_manager.get_new_metadata_file_path(key)).ok()
}

/// This proxy's RAM metadata copy of `key`, if it holds one younger than `refresh_interval`:
/// (its ETag, whether it is HEAD-fresh, whether it lists ranges).
async fn ram_copy(fixture: &Fixture, key: &str) -> Option<(String, bool, bool)> {
    let now = std::time::SystemTime::now();
    fixture
        .cache_manager
        .metadata_cache
        .get(key)
        .await
        .map(|m| {
            (
                m.object_metadata.etag.clone(),
                m.head_expires_at.is_some_and(|at| at > now),
                !m.ranges.is_empty(),
            )
        })
}

/// What [`ram_copy`] returns for a HEAD-fresh copy of version one that lists its ranges.
fn ram_copy_of_version_one() -> Option<(String, bool, bool)> {
    Some((ETAG_V1.to_string(), true, true))
}

/// A suffix read (`bytes=-100`) whose lookup cannot read the key's document (a transient error,
/// an empty read), so the object's size is unknown and page widening asks S3 for `bytes=-1024`.
/// That fetch fails in transport, the error clears meanwhile, and the fallback to the client's
/// own suffix (`fetch_widened_suffix_size_unknown` → `fallback_original_suffix_range`) gets S3's
/// answer. Answered with version two, version one's document is removed, so a later GET and
/// HEAD go to S3 and get version two; answered with version one, the document is byte-identical
/// and a later GET is served from the cache. Red with the fallback's step call removed (its
/// `act_on` `None`), where the later GET was served version one after S3 named version two. The
/// HEAD column cannot tell the versions apart: the GET-filled document stores no HEAD headers,
/// so a later HEAD reaches S3 in both rows. A plain HEAD before the driver, to store them, made
/// this test pass on 3.1.1 for a reason not established,
/// so the fixture keeps the GET-filled document the finding was observed on.
/// Vacuity traps: an adjacent value (the assertion reads what a later GET and HEAD receive and
/// the document's bytes, not the step's return); a fixture that never reaches the guard (S3 must
/// have seen exactly the widened `bytes=-1024` and then the fallback's `bytes=-100`, so the
/// size-unknown arm and its transport fallback ran, and the driver got the answer under test).
/// Page widening's live-TTL lookup (`DiskCacheManager::get_metadata`) cannot read the document,
/// so it records no absence and the step reads the key itself. Two mechanisms each make this
/// pass: that lookup's record of the absence, and the step looking a key up again when the request's
/// record says no document but the `.meta` may be on the volume. With both removed,
/// the step compared version two with "no document", removed nothing, and a later GET was served
/// version one (observed on a tree without that re-lookup, and again with the
/// re-lookup switched off).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_suffix_fallback_after_an_unreadable_lookup_naming_another_etag_removes_the_cached_copy()
{
    bounded(async {
        let settings = ResolvedSettings {
            page_widening: true,
            page_size: 1024,
            ..ResolvedSettings::default()
        };
        let mut results = Vec::new();
        for (tag, answer) in [("v2", 2u8), ("v1", 1u8)] {
            let key = format!("test-bucket/tt/suffix-{}.bin", tag);
            let (fixture, origin, server) = cached(&key, LEN).await;
            let meta_path = fixture.cache_manager.get_new_metadata_file_path(&key);
            let original = std::fs::read(&meta_path).expect("fixture: the published .meta");
            std::fs::write(&meta_path, b"").expect("fixture: the lookup's read error");
            let (restore, document) = (meta_path.clone(), original.clone());
            *origin.transport_failure.lock().unwrap() = Some((
                "bytes=-1024".to_string(),
                Box::new(move || std::fs::write(&restore, &document).expect("the error clears")),
            ));
            origin.set(Some(answer));
            let driver = ranged_read(
                &fixture,
                &origin,
                Method::GET,
                &key,
                "bytes=-100",
                HashMap::new(),
                &settings,
            )
            .await;
            let ranges = origin.ranges.lock().unwrap().clone();
            assert_eq!(
                (driver, ranges),
                (
                    seen(true, 206, Some(answer)),
                    vec!["bytes=-1024".to_string(), "bytes=-100".to_string()]
                ),
                "fixture: (the suffix read reached S3 and got the answer under test, the Ranges \
                 S3 saw: the widened suffix, then the client's own) for answer {}",
                tag
            );
            let kept = meta_bytes(&fixture, &key) == Some(original);
            let get = send(server.addr, &origin, Method::GET, &key, &[]).await;
            let head = send(server.addr, &origin, Method::HEAD, &key, &[]).await;
            results.push((tag, (kept, get, head)));
        }
        assert_eq!(
            results,
            vec![
                (
                    "v2",
                    (false, seen(true, 200, Some(2)), seen(true, 200, Some(2)))
                ),
                (
                    "v1",
                    (true, seen(false, 200, Some(1)), seen(true, 200, Some(1)))
                ),
            ],
            "after the suffix fallback's answer: (the .meta byte-identical, a later GET, a later \
             HEAD as (reached S3, status, ETag)); a later GET not reaching S3 with version one \
             after S3 named version two was served the replaced version"
        );
    })
    .await;
}

/// A suffix read (`bytes=-100`) of a key whose cached version one is a zero-byte object, so the
/// document states no object length (`content_length` 0, which `handle_range_request` takes for
/// unknown) and page widening asks S3 for `bytes=-1024`. That fetch fails in transport, and the
/// fallback to the client's own suffix (`fetch_widened_suffix_size_unknown` →
/// `fallback_original_suffix_range`) gets S3's answer: version two, which has bytes. Before the
/// driver this proxy holds a HEAD-fresh RAM copy of version one, built as production builds it: a
/// plain HEAD answered by S3 stores the zero-byte document, and a second plain HEAD is answered
/// from the volume. This proxy holds no RAM copy of a document that lists no ranges, so the RAM
/// drop is not under this test. Answered with version two, version one's document is removed, so
/// a later plain HEAD and a later ranged GET and HEAD go to S3 and get version two. S3 answers a suffix read of a zero-byte object `416`, never a `206` that
/// names version one, so the fixture has no row where the answer names the cached ETag. Red with
/// the fallback's step call removed (its `act_on` `None`), where the document was kept and the
/// later plain HEAD was answered from it after S3 named version two. Vacuity traps: an adjacent
/// value (the assertion reads what later reads receive and the document's bytes, not the step's
/// return); a fixture that never reaches the guard (S3 must have seen exactly the widened
/// `bytes=-1024` and then the fallback's `bytes=-100`, so the size-unknown arm and its transport
/// fallback ran, the driver got the answer under test, and a zero-byte document was in place
/// before it).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_size_unknown_suffix_fallback_naming_another_etag_removes_the_cached_copy() {
    bounded(async {
        let widened = ResolvedSettings {
            page_widening: true,
            page_size: 1024,
            ..ResolvedSettings::default()
        };
        let plain = ResolvedSettings::default();
        let key = "test-bucket/tt/suffix-unknown-zero-byte.bin";
        let fixture = Fixture::new(test_config_full_object_checks_with_ttls(
            LEN as u64, HOUR, HOUR,
        ))
        .await;
        let origin = Origin::new_empty_v1(LEN);
        let server = fixture.spawn_proxy(origin.clone()).await;
        let first_head = send(server.addr, &origin, Method::HEAD, key, &[]).await;
        let second_head = send(server.addr, &origin, Method::HEAD, key, &[]).await;
        assert_eq!(
            (
                first_head,
                second_head,
                fixture
                    .read_meta(key)
                    .map(|m| (m.object_metadata.content_length, m.ranges.len())),
                ram_copy(&fixture, key).await
            ),
            (
                seen(true, 200, Some(1)),
                seen(false, 200, Some(1)),
                Some((0, 0)),
                None
            ),
            "fixture: (a plain HEAD answered by S3, a second answered from the volume, the \
             document's (content_length, range count), this proxy's RAM copy, which a document \
             without ranges does not load) for a cached zero-byte version one"
        );
        let original = meta_bytes(&fixture, key).expect("fixture: the .meta");
        *origin.transport_failure.lock().unwrap() =
            Some(("bytes=-1024".to_string(), Box::new(|| ())));
        origin.set(Some(2));
        let driver = ranged_read(
            &fixture,
            &origin,
            Method::GET,
            key,
            "bytes=-100",
            HashMap::new(),
            &widened,
        )
        .await;
        let ranges = origin.ranges.lock().unwrap().clone();
        assert_eq!(
            (driver, ranges),
            (
                seen(true, 206, Some(2)),
                vec!["bytes=-1024".to_string(), "bytes=-100".to_string()]
            ),
            "fixture: (the suffix read reached S3 and got version two, the Ranges S3 saw: the \
             widened suffix, then the client's own)"
        );
        let kept = meta_bytes(&fixture, key) == Some(original);
        let plain_head = send(server.addr, &origin, Method::HEAD, key, &[]).await;
        let get = ranged_read(
            &fixture,
            &origin,
            Method::GET,
            key,
            "bytes=0-99",
            HashMap::new(),
            &plain,
        )
        .await;
        let head = ranged_read(
            &fixture,
            &origin,
            Method::HEAD,
            key,
            "bytes=0-99",
            HashMap::new(),
            &plain,
        )
        .await;
        assert_eq!(
            (kept, plain_head, get, head),
            (
                false,
                seen(true, 200, Some(2)),
                seen(true, 206, Some(2)),
                seen(true, 206, Some(2))
            ),
            "after the suffix fallback's answer: (the .meta byte-identical, a later plain HEAD, \
             a later GET and a later HEAD of bytes=0-99 as (reached S3, status, ETag)); a later \
             read not reaching S3 with version one after S3 named version two was served the \
             replaced version"
        );
    })
    .await;
}
/// A ranged GET inside one cached extent over `BUFFERED_OPERATION_BOUND` whose slice stream
/// cannot open (the range file is unreadable for the read) takes `forward_over_buffered_bound`,
/// which refetches the range through the streamed cache-miss path. Answered with version two,
/// version one's document and this proxy's RAM copy are removed, so a later plain HEAD goes to S3
/// and a later read of the same range gets version two; answered with version one, the document
/// is byte-identical and the later reads are served from the cache. Before the driver this proxy
/// holds a HEAD-fresh RAM copy of version one, loaded by a plain HEAD answered by S3 and confirmed
/// by a second answered from the cache, as production builds it. Red with the step's RAM-copy
/// drops skipped (lever `RAM`, on the uncached forward
/// this path took before it was removed as unreachable). Vacuity traps: an adjacent value (the
/// assertion reads what the later reads receive and the document's bytes, not the refetch's own
/// response); a fixture that never reaches the guard (the `forward_stream_failed` degrade
/// counter and the healing-refetch counter must move during the driver, so the read took the
/// over-bound refetch and not the buffered fallback, the driver got the answer under test, and
/// the RAM copy was in place before it; the plain HEAD is read before the later GET).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_over_bound_refetch_naming_another_etag_removes_the_cached_copy() {
    use std::os::unix::fs::PermissionsExt;
    bounded(async {
        let settings = ResolvedSettings::default();
        let mut results = Vec::new();
        for (tag, answer) in [("v2", 2u8), ("v1", 1u8)] {
            let key = format!("test-bucket/tt/over-bound-{}.bin", tag);
            let (fixture, origin, server) = cached(&key, BIG).await;
            let seeded = (
                send(server.addr, &origin, Method::HEAD, &key, &[]).await,
                send(server.addr, &origin, Method::HEAD, &key, &[]).await,
                ram_copy(&fixture, &key).await,
            );
            assert_eq!(
                seeded,
                (
                    seen(true, 200, Some(1)),
                    seen(false, 200, Some(1)),
                    ram_copy_of_version_one()
                ),
                "fixture: (a plain HEAD answered by S3, a second answered from the cache, this \
                 proxy's RAM copy as (ETag, HEAD-fresh, lists ranges)) for answer {}",
                tag
            );
            let original = meta_bytes(&fixture, &key).expect("fixture: the published .meta");
            let doc = fixture.read_meta(&key).expect("fixture: version one");
            let bin = fixture
                .cache_manager
                .get_cache_dir()
                .join("ranges")
                .join(&doc.ranges[0].file_path);
            let mode = std::fs::metadata(&bin)
                .expect("fixture: the range file")
                .permissions()
                .mode();
            std::fs::set_permissions(&bin, std::fs::Permissions::from_mode(0o000))
                .expect("fixture: the range file cannot be read");
            origin.set(Some(answer));
            let reason = crate::http_proxy::BufferedServeDegradeReason::ForwardStreamFailed;
            let degraded_before = crate::http_proxy::buffered_serve_degraded_total(reason);
            let refetches_before = crate::http_proxy::buffered_serve_healing_refetches_total();
            let driver = ranged_read(
                &fixture,
                &origin,
                Method::GET,
                &key,
                "bytes=0-99",
                HashMap::new(),
                &settings,
            )
            .await;
            let degraded =
                crate::http_proxy::buffered_serve_degraded_total(reason) > degraded_before;
            let refetched =
                crate::http_proxy::buffered_serve_healing_refetches_total() > refetches_before;
            // A removal took the range file with the document; otherwise it reads again.
            let _ = std::fs::set_permissions(&bin, std::fs::Permissions::from_mode(mode));
            assert_eq!(
                (driver, degraded, refetched),
                (seen(true, 206, Some(answer)), true, true),
                "fixture: (the read reached S3 and got the answer under test, the over-bound \
                 degrade counted, the healing refetch counted) for answer {}",
                tag
            );
            let kept = meta_bytes(&fixture, &key) == Some(original);
            let head = send(server.addr, &origin, Method::HEAD, &key, &[]).await;
            let later = ranged_read(
                &fixture,
                &origin,
                Method::GET,
                &key,
                "bytes=0-99",
                HashMap::new(),
                &settings,
            )
            .await;
            results.push((tag, (kept, head, later)));
        }
        assert_eq!(
            results,
            vec![
                (
                    "v2",
                    (false, seen(true, 200, Some(2)), seen(true, 206, Some(2)))
                ),
                (
                    "v1",
                    (true, seen(false, 200, Some(1)), seen(false, 206, Some(1)))
                ),
            ],
            "after the over-bound refetch's answer: (the .meta byte-identical, a later plain \
             HEAD, a later read of bytes=0-99 as (reached S3, status, ETag)); a later read not \
             reaching S3 with version one after S3 named version two was served the replaced \
             version"
        );
    })
    .await;
}

/// A GET of a key for which this proxy holds a pending write stamp (its retry held at its gate,
/// so the stamp has not landed and version one's document is still on the volume) is forwarded
/// by the pending-stamp bypass with no volume work: the pending stamp removes whatever the key
/// holds when it lands, so S3's answer adds nothing to it. Answered with version two or version
/// one, the document is byte-identical while the stamp is pending (R5's allowance (3) for other
/// proxies) and gone once the stamp lands. Every read on this proxy forwards while the key is
/// pending, so the volume is what a later read elsewhere would load. It reads no later HEAD and
/// seeds no RAM copy: a HEAD on this proxy forwards while the key is pending, and the stamp's
/// landing drops this proxy's RAM copy (`invalidate_cache_hierarchy_marked`).
/// Vacuity traps: an adjacent value (the assertion reads the document the volume holds, while
/// the stamp is pending and after it lands, not the step's return or a counter); a fixture that
/// never reaches the guard (the retry started and reached its gate, the key was pending before
/// and after the driver, and the driver reached S3 with the answer under test).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_pending_stamp_bypass_leaves_the_volume_to_the_pending_stamp() {
    let _serial = crate::cache::stamp_overflow_tests::serial_module_tests().await;
    bounded(async {
        let mut results = Vec::new();
        for (tag, answer) in [("v2", 2u8), ("v1", 1u8)] {
            let key = format!("test-bucket/tt/pending-{}.bin", tag);
            let (fixture, origin, server) = cached(&key, LEN).await;
            let repeat = send(server.addr, &origin, Method::GET, &key, &[]).await;
            assert_eq!(
                repeat,
                seen(false, 200, Some(1)),
                "fixture: a GET is answered from the cache before the stamp"
            );
            let original = meta_bytes(&fixture, &key).expect("fixture: the published .meta");
            let manager = Arc::clone(&fixture.cache_manager);
            let gate = crate::cache::write_stamp_retry_gate::arm(&key);
            let spawned = manager.spawn_write_stamp_retry(&key);
            let held = tokio::time::timeout(Duration::from_secs(10), gate.reached.notified())
                .await
                .is_ok();
            let pending_before = manager.write_stamp_pending(&key);
            origin.set(Some(answer));
            let driver = send(server.addr, &origin, Method::GET, &key, &[]).await;
            let pending_after = manager.write_stamp_pending(&key);
            let kept = meta_bytes(&fixture, &key) == Some(original);
            gate.resume.notify_one();
            let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
            while manager.write_stamp_pending(&key) && tokio::time::Instant::now() < deadline {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
            let landed = !manager.write_stamp_pending(&key);
            assert_eq!(
                (spawned, held, pending_before, driver, pending_after, landed),
                (
                    crate::cache::WriteStampRetry::Started,
                    true,
                    true,
                    seen(true, 200, Some(answer)),
                    true,
                    true
                ),
                "fixture: (the stamp retry started, reached its gate, the key pending before the \
                 driver, the driver as (reached S3, status, ETag), the key still pending after, \
                 the stamp landed once resumed) for answer {}",
                tag
            );
            results.push((tag, kept, meta_bytes(&fixture, &key).is_none()));
        }
        assert_eq!(
            results,
            vec![("v2", true, true), ("v1", true, true)],
            "(answer, version one's .meta byte-identical while the stamp is pending, no .meta \
             once it landed); a .meta left after the landing leaves the replaced version on the \
             volume for every proxy"
        );
    })
    .await;
}
/// A key whose answer step could not read its document is pending on this proxy for a retry
/// that compares the document with S3's answer then (version one), held at its gate. A GET of
/// the key, forwarded by the pending-stamp bypass and answered with version two, tells that
/// retry in memory (`CacheManager::note_origin_answer_while_pending`): the two answers disagree,
/// so the retry removes the document when it lands instead of keeping version one. Answered
/// with version one, the retry keeps it. Red with the bypass's answer not passed to the retry,
/// where version one stayed on the volume after S3 named version two. Vacuity traps: an adjacent
/// value (the assertion reads the document the volume holds after the retry landed, not the
/// retry table or a counter); a fixture that never reaches the guard (the retry started and
/// reached its gate, the key was pending before and after the driver, and the driver reached S3
/// with the answer under test).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_pending_stamp_bypass_answer_reaches_a_pending_document_comparison() {
    let _serial = crate::cache::stamp_overflow_tests::serial_module_tests().await;
    bounded(async {
        let mut results = Vec::new();
        for (tag, answer) in [("v2", 2u8), ("v1", 1u8)] {
            let key = format!("test-bucket/tt/pending-compare-{}.bin", tag);
            let (fixture, origin, server) = cached(&key, LEN).await;
            let original = meta_bytes(&fixture, &key).expect("fixture: the published .meta");
            let manager = Arc::clone(&fixture.cache_manager);
            let gate = crate::cache::write_stamp_retry_gate::arm(&key);
            let spawned = manager.spawn_unread_document_retry(
                &key,
                crate::cache::UnreadAnswer::Version(ETAG_V1.trim_matches('"').to_string()),
            );
            let held = tokio::time::timeout(Duration::from_secs(10), gate.reached.notified())
                .await
                .is_ok();
            let pending_before = manager.write_stamp_pending(&key);
            origin.set(Some(answer));
            let driver = send(server.addr, &origin, Method::GET, &key, &[]).await;
            let pending_after = manager.write_stamp_pending(&key);
            gate.resume.notify_one();
            let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
            while manager.write_stamp_pending(&key) && tokio::time::Instant::now() < deadline {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
            let landed = !manager.write_stamp_pending(&key);
            assert_eq!(
                (spawned, held, pending_before, driver, pending_after, landed),
                (
                    crate::cache::WriteStampRetry::Started,
                    true,
                    true,
                    seen(true, 200, Some(answer)),
                    true,
                    true
                ),
                "fixture: (the comparison retry started, reached its gate, the key pending \
                 before the driver, the driver as (reached S3, status, ETag), the key still \
                 pending after, the retry landed once resumed) for answer {}",
                tag
            );
            results.push((tag, meta_bytes(&fixture, &key) == Some(original)));
        }
        assert_eq!(
            results,
            vec![("v2", false), ("v1", true)],
            "(answer, version one's .meta byte-identical after the comparison landed); true \
             after S3 named version two leaves the replaced version on the volume for every proxy"
        );
    })
    .await;
}
/// Another origin's answer to a key pending scope-wide. The retry scope is pending as a whole: a write's failed stamp
/// found every retry task busy, the overflow queue full, no node-local log and the untracked set
/// at its bound, so it was abandoned (`spawn_write_stamp_retry` returning
/// `WriteStampRetry::Abandoned`) and the set's overflow marked the scope
/// (`WriteStampRetryDir::untracked_overflow`), as production marks it. Version one is cached
/// and the bucket's origin marker records origin A, claimed by a GET hit through A's host. A
/// second proxy over the same volume and retry scope has judged no bucket, so the key is pending
/// there and its bucket unjudged. It takes a GET of the key through the host of another
/// S3-compatible origin B, answered `404`. B's answer is not about A's object, so A's copy stays:
/// version one's `.meta` is byte-identical once the judgement has landed and no retry holds the
/// key, and a later GET and HEAD through a third proxy over the volume, with its own retry scope
/// (a node-local log), are answered as they would be with A's copy cached. Through A's host (the
/// recorded origin, the control), the same driver removes the copy, so the third proxy's GET
/// reaches S3. Red before this change, where the unjudged bucket's answer acted and B's `404`
/// removed A's copy. The HEAD column does not tell the cases apart: the GET-filled document
/// stores no HEAD headers, so the third proxy's HEAD reaches S3 in both. Vacuity traps: an
/// adjacent value (the assertion reads the document the volume holds and what the third proxy's
/// GET is served, never the step's return, a counter or a log line); a fixture that never
/// reaches the guard (the scope overflowed, the key pending on the second proxy before and after
/// the driver and not on the third, the bucket unjudged on the second proxy before the driver,
/// A's marker permitting A and refusing B, and the driver reaching S3 with the `404`).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_foreign_origins_answer_to_a_scope_pending_key_leaves_the_recorded_origins_copy() {
    use crate::cache::{
        lock_write_stamp_retries, CacheManager, WriteStampRetry,
        WRITE_STAMP_OVERFLOW_MAX_BYTES_OVERRIDE, WRITE_STAMP_RETRY_MAX_TASKS_OVERRIDE,
        WRITE_STAMP_UNTRACKED_MAX_BYTES_OVERRIDE,
    };
    let _serial = crate::cache::stamp_overflow_tests::serial_module_tests().await;
    bounded(async {
        let mut results = Vec::new();
        for (tag, foreign) in [("foreign", true), ("recorded", false)] {
            let key = format!("test-bucket/tt/scope-pending-{}.bin", tag);
            let (fixture, origin, server) = cached(&key, LEN).await;
            let hit = send(server.addr, &origin, Method::GET, &key, &[]).await;
            let host_a = format!("127.0.0.1:{}", server.addr.port());
            let host_b = format!("127.0.0.2:{}", server.addr.port());
            let marker = (
                fixture
                    .cache_manager
                    .origin_verdict_memoised(&key, &host_a)
                    .is_some_and(|v| v.permits_cache()),
                fixture
                    .cache_manager
                    .origin_verdict_memoised(&key, &host_b)
                    .is_some_and(|v| v.permits_cache()),
            );
            let original = meta_bytes(&fixture, &key).expect("fixture: the published .meta");
            let second = peer(&fixture).await;
            let second_server = second.spawn_proxy(origin.clone()).await;
            let log = tempfile::TempDir::new().expect("fixture: the third proxy's log directory");
            let third = peer(&fixture).await;
            third.cache_manager.open_stamp_backlog(log.path());
            let third_server = third.spawn_proxy(origin.clone()).await;
            let abandoned_key = format!("test-bucket/tt/scope-pending-{}-abandoned.bin", tag);
            WRITE_STAMP_RETRY_MAX_TASKS_OVERRIDE.with(|c| c.set(Some(0)));
            WRITE_STAMP_OVERFLOW_MAX_BYTES_OVERRIDE.with(|c| c.set(Some(0)));
            WRITE_STAMP_UNTRACKED_MAX_BYTES_OVERRIDE.with(|c| c.set(Some(0)));
            let abandoned = second.cache_manager.spawn_write_stamp_retry(&abandoned_key);
            WRITE_STAMP_UNTRACKED_MAX_BYTES_OVERRIDE.with(|c| c.set(None));
            WRITE_STAMP_OVERFLOW_MAX_BYTES_OVERRIDE.with(|c| c.set(None));
            WRITE_STAMP_RETRY_MAX_TASKS_OVERRIDE.with(|c| c.set(None));
            let scope = second.cache_manager.stamp_retry_scope();
            let overflowed = lock_write_stamp_retries()
                .dirs
                .get(&scope)
                .is_some_and(|d| d.untracked_overflow);
            let driver_host = if foreign { &host_b } else { &host_a };
            let unjudged = second
                .cache_manager
                .origin_verdict_memoised(&key, driver_host)
                .is_none();
            let pending_before = (
                second.cache_manager.write_stamp_pending(&key),
                third.cache_manager.write_stamp_pending(&key),
            );
            origin.set(None);
            let driver = send(
                second_server.addr,
                &origin,
                Method::GET,
                &key,
                &[("host", driver_host.as_str())],
            )
            .await;
            let pending_after = second.cache_manager.write_stamp_pending(&key);
            // Wait for what the driver set going: the judgement landing on the second proxy, or
            // a removal of the document, and then for no retry to hold the key.
            let slot = CacheManager::stamp_retry_slot(&scope, &key);
            let held = || {
                let st = lock_write_stamp_retries();
                st.keys.contains_key(&*slot)
                    || st.untracked.contains_key(&*slot)
                    || st.removing.contains_key(&*slot)
            };
            let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
            loop {
                let judged = second
                    .cache_manager
                    .origin_verdict_memoised(&key, driver_host)
                    .is_some();
                let removed = meta_bytes(&fixture, &key).is_none();
                let done = if foreign {
                    (judged || removed) && !held()
                } else {
                    removed && !held()
                };
                if done || tokio::time::Instant::now() >= deadline {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
            let kept = meta_bytes(&fixture, &key) == Some(original);
            let later_get = send(third_server.addr, &origin, Method::GET, &key, &[]).await;
            let later_head = send(third_server.addr, &origin, Method::HEAD, &key, &[]).await;
            assert_eq!(
                (
                    hit,
                    marker,
                    abandoned,
                    overflowed,
                    unjudged,
                    pending_before,
                    driver,
                    pending_after
                ),
                (
                    seen(false, 200, Some(1)),
                    (true, false),
                    WriteStampRetry::Abandoned,
                    true,
                    true,
                    (true, false),
                    seen(true, 404, None),
                    true
                ),
                "fixture: (the GET hit through A's host, A's marker as (permits A, permits B), \
                 the other write's retry, the scope overflowed, the bucket unjudged on the second \
                 proxy, the key pending as (on the second proxy, on the third), the driver as \
                 (reached S3, status, ETag), the key still pending on the second proxy) for {}",
                tag
            );
            results.push((tag, kept, later_get, later_head));
        }
        assert_eq!(
            results,
            vec![
                (
                    "foreign",
                    true,
                    seen(false, 200, Some(1)),
                    seen(true, 404, None)
                ),
                (
                    "recorded",
                    false,
                    seen(true, 404, None),
                    seen(true, 404, None)
                ),
            ],
            "(driver's origin, version one's .meta byte-identical, a later GET and HEAD through \
             the third proxy as (reached S3, status, ETag)); foreign false means origin B's \
             answer removed origin A's cached copy"
        );
    })
    .await;
}
/// A recorded origin's answer that arrives before the bucket's judgement lands. A second proxy
/// over the volume has judged no bucket, and the key is pending there for a retry comparing its
/// document with version one, held at its gate. A GET through the recorded origin's host takes
/// the pending-stamp bypass and starts the judgement beside the forward. The judgement is held
/// before its marker read (`origin_judgement_gate`), so S3's `404` arrives first and the response
/// is sent while the judgement still runs. Once it lands, the answer is acted on in the
/// background (`act_on_answer_once_judged`'s spawned arm): it tells the retry, which then removes
/// the document instead of keeping version one, and a later GET through a third proxy reaches
/// S3. Red with that arm not acting, where version one stayed on the volume. Vacuity traps: an
/// adjacent value (the assertion reads the document the volume holds and what the third proxy's
/// GET is served); a fixture that never reaches the guard (the bucket unjudged on the second
/// proxy, the retry started and reached its gate, the judgement reached its gate and still held
/// the key after the driver's response, so the inline arm could not run, and the driver reached
/// S3 with the `404`).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_recorded_origins_answer_before_the_judgement_lands_is_acted_on_once_it_does() {
    use crate::cache::{lock_write_stamp_retries, CacheManager};
    let _serial = crate::cache::stamp_overflow_tests::serial_module_tests().await;
    bounded(async {
        let key = "test-bucket/tt/late-judgement.bin".to_string();
        let (fixture, origin, server) = cached(&key, LEN).await;
        let hit = send(server.addr, &origin, Method::GET, &key, &[]).await;
        let host_a = format!("127.0.0.1:{}", server.addr.port());
        let second = peer(&fixture).await;
        let second_server = second.spawn_proxy(origin.clone()).await;
        let unjudged = second
            .cache_manager
            .origin_verdict_memoised(&key, &host_a)
            .is_none();
        let retry_gate = crate::cache::write_stamp_retry_gate::arm(&key);
        let spawned = second.cache_manager.spawn_unread_document_retry(
            &key,
            crate::cache::UnreadAnswer::Version(ETAG_V1.trim_matches('"').to_string()),
        );
        let retry_held =
            tokio::time::timeout(Duration::from_secs(10), retry_gate.reached.notified())
                .await
                .is_ok();
        let judgement_gate = crate::cache::origin_judgement_gate::arm(&key);
        origin.set(None);
        let driver = send(
            second_server.addr,
            &origin,
            Method::GET,
            &key,
            &[("host", host_a.as_str())],
        )
        .await;
        let judgement_held =
            tokio::time::timeout(Duration::from_secs(10), judgement_gate.reached.notified())
                .await
                .is_ok();
        let slot = CacheManager::stamp_retry_slot(&second.cache_manager.stamp_retry_scope(), &key);
        let judging = || lock_write_stamp_retries().judging.contains_key(&*slot);
        let judging_after_driver = judging();
        judgement_gate.resume.notify_one();
        let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
        while judging() && tokio::time::Instant::now() < deadline {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        let acted = !judging();
        retry_gate.resume.notify_one();
        let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
        while second.cache_manager.write_stamp_pending(&key)
            && tokio::time::Instant::now() < deadline
        {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        let landed = !second.cache_manager.write_stamp_pending(&key);
        let removed = meta_bytes(&fixture, &key).is_none();
        let third = peer(&fixture).await;
        let third_server = third.spawn_proxy(origin.clone()).await;
        let later = send(third_server.addr, &origin, Method::GET, &key, &[]).await;
        assert_eq!(
            (
                hit,
                unjudged,
                spawned,
                retry_held,
                driver,
                judgement_held,
                judging_after_driver,
                acted,
                landed
            ),
            (
                seen(false, 200, Some(1)),
                true,
                crate::cache::WriteStampRetry::Started,
                true,
                seen(true, 404, None),
                true,
                true,
                true,
                true
            ),
            "fixture: (the GET hit through the recorded origin's host, the bucket unjudged on the \
             second proxy, the comparison retry started, it reached its gate, the driver as \
             (reached S3, status, ETag), the judgement reached its gate, it still held the key \
             after the driver's response, the hold ended once resumed, the retry landed)"
        );
        assert_eq!(
            (removed, later),
            (true, seen(true, 404, None)),
            "(version one's .meta gone, a later GET through a third proxy as (reached S3, status, \
             ETag)); false means the recorded origin's answer, which arrived before the judgement \
             landed, was never acted on"
        );
    })
    .await;
}
/// The RAM tier holds a HEAD-fresh copy of version one that lists its
/// ranges, loaded by a plain HEAD through the listener that S3 answers, as production builds it.
/// Another proxy then removed the `.meta` (R5 allowance (1) for this proxy's RAM copy), so a
/// whole-object GET on this proxy finds no document on the volume. S3 answers the GET with
/// version two, so R5 requires this proxy to stop answering from version one's RAM copy: a later
/// HEAD and GET reach S3 and get version two. Red with the removal's RAM-copy drops skipped
/// (lever `RAM`). This test's first fixture built the RAM
/// entry by hand with no stored HEAD headers, which no product path builds, and there the later
/// HEAD was answered from the cache with no ETag. Vacuity traps: an adjacent value (the
/// assertion reads what the later HEAD and GET receive); a fixture that never reaches the guard
/// (the RAM copy of version one was in place before the driver, the driver reached S3 and got
/// version two, and the `.meta` is gone, so only the RAM copy can answer from the cache).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_head_after_a_get_whose_lookup_fell_back_to_ram_is_not_served_the_replaced_version() {
    bounded(async {
        let key = "test-bucket/tt/ram-fallback.bin";
        let (fixture, origin, server) = cached(key, LEN).await;
        let seeded = send(server.addr, &origin, Method::HEAD, key, &[]).await;
        assert_eq!(
            (seeded, ram_copy(&fixture, key).await),
            (seen(true, 200, Some(1)), ram_copy_of_version_one()),
            "fixture: (a plain HEAD answered by S3, this proxy's RAM copy as (ETag, HEAD-fresh, \
             lists ranges))"
        );
        std::fs::remove_file(fixture.cache_manager.get_new_metadata_file_path(key))
            .expect("fixture: another proxy removed the .meta");
        origin.set(Some(2));
        let driver = send(server.addr, &origin, Method::GET, key, &[]).await;
        let after_driver = (
            ram_copy(&fixture, key).await,
            meta_bytes(&fixture, key).is_some(),
        );
        let head = send(server.addr, &origin, Method::HEAD, key, &[]).await;
        let get = send(server.addr, &origin, Method::GET, key, &[]).await;
        println!(
            "RAM-COPY-AFTER-REMOVAL driver={driver:?} after_driver(ram_copy, meta_present)={after_driver:?} \
             head={head:?} get={get:?}"
        );
        assert_eq!(
            (driver, head, get),
            (
                seen(true, 200, Some(2)),
                seen(true, 200, Some(2)),
                seen(true, 200, Some(2))
            ),
            "after a GET on this proxy was answered version two: (the GET, a later HEAD, a later \
             GET) as (reached S3, status, ETag); a HEAD not reaching S3 with version one was \
             served the RAM copy of the replaced version"
        );
    })
    .await;
}

/// A second proxy sharing `fixture`'s cache volume: its own `CacheManager`, RAM metadata cache,
/// range handler and in-flight tracker over the same cache directory.
async fn peer(fixture: &Fixture) -> Fixture {
    let config = Arc::clone(&fixture.config);
    let cache_manager = Arc::new(crate::cache::CacheManager::new_with_shared_storage(
        fixture.cache_manager.get_cache_dir().to_path_buf(),
        config.cache.max_cache_size,
        crate::cache::CacheEvictionAlgorithm::TinyLFU,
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
    cache_manager.initialize().await.expect("peer: cache init");
    disk_cache_manager
        .write()
        .await
        .initialize()
        .await
        .expect("peer: disk cache init");
    let range_handler = Arc::new(crate::range_handler::RangeHandler::new(
        Arc::clone(&cache_manager),
        Arc::clone(&disk_cache_manager),
    ));
    Fixture {
        _temp_dir: tempfile::TempDir::new().expect("peer: its own scratch directory"),
        config,
        cache_manager,
        range_handler,
        disk_cache_manager,
        inflight_tracker: Arc::new(crate::inflight_tracker::InFlightTracker::new()),
    }
}

/// Evicts every range of `key`'s document through `peer`'s `CacheManager::batch_evict_ranges`,
/// as an eviction pass does, which unlinks the `.meta` once its last range is gone. Eviction
/// does not stamp the key's write-order marker (D92 kept those arms non-stamping), so another
/// proxy's version witness taken before it still holds. Returns whether every range left the
/// disk and the identity check passed.
async fn evict_every_range(peer: &Fixture, key: &str) -> bool {
    let metadata = peer.read_meta(key).expect("fixture: the document to evict");
    let ranges_dir = peer.cache_manager.get_cache_dir().join("ranges");
    let identity = Arc::new(crate::disk_cache::ExpectedObjectIdentity::of(&metadata));
    let candidates: Vec<crate::cache::RangeEvictionCandidate> = metadata
        .ranges
        .iter()
        .map(|range| crate::cache::RangeEvictionCandidate {
            cache_key: key.to_string(),
            range_start: range.start,
            range_end: range.end,
            last_accessed: range.last_accessed,
            size: range.compressed_size,
            compressed_size: range.compressed_size,
            access_count: range.access_count,
            bin_file_path: ranges_dir.join(&range.file_path),
            is_write_cached: metadata.object_metadata.is_write_cached,
            staged: range.staged,
            expires_at: crate::cache::CacheManager::stored_expiry_of(&metadata),
            object_range_count: Some(metadata.ranges.len() as u64),
            identity: Some(Arc::clone(&identity)),
        })
        .collect();
    let eviction = peer
        .cache_manager
        .batch_evict_ranges(key, &candidates)
        .await
        .expect("fixture: B's eviction");
    !candidates.is_empty()
        && !eviction.identity_skipped
        && eviction.unlinked.len() == candidates.len()
}

/// This proxy (A) holds a HEAD-fresh RAM copy of version
/// one that it loaded by a GET answered from the cache, from a document another proxy's (B's)
/// plain HEAD gave HEAD headers; A never sent a HEAD. A's own GET is then answered by S3 with
/// version two: a `no-store` GET (a forward that stores nothing, with the document on the
/// volume), or a plain GET after B removed the document (A's lookup finds none and falls back
/// to its RAM tier; B's byte eviction removes it, which does not stamp the write-order marker, so
/// A's witness still holds). R5 requires A to stop answering from version one's RAM copy: a later HEAD
/// and GET on A get version two. Red with the step's drop of that copy removed
/// (`act_on_published_document`'s no-document arm): in the second case A's
/// later HEAD was answered version one from the copy without reaching S3 (observed
/// with the removal through B's eviction). Vacuity traps: an adjacent value (the assertion reads what A's
/// later HEAD and GET receive); a fixture that never reaches the guard (B's HEAD reached S3 and
/// its HEAD headers are on the shared document, A's GET was answered from the cache and left
/// the RAM copy HEAD-fresh and listing ranges before the driver, and the driver reached S3 and
/// got version two).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_ram_copy_a_get_hit_loaded_from_a_peers_head_headers_is_dropped_by_this_proxys_answer() {
    bounded(async {
        let mut results = Vec::new();
        for tag in ["no-store", "peer-removed"] {
            let key = format!("test-bucket/ra3/peer-head-{}.bin", tag);
            let (fixture, origin, server) = cached(&key, LEN).await;
            let b = peer(&fixture).await;
            let server_b = b.spawn_proxy(origin.clone()).await;
            let b_head = send(server_b.addr, &origin, Method::HEAD, &key, &[]).await;
            let head_headers = fixture
                .read_meta(&key)
                .is_some_and(|m| m.head_expires_at.is_some());
            fixture.invalidate_metadata_cache(&key).await;
            let a_get = send(server.addr, &origin, Method::GET, &key, &[]).await;
            assert_eq!(
                (b_head, head_headers, a_get, ram_copy(&fixture, &key).await),
                (
                    seen(true, 200, Some(1)),
                    true,
                    seen(false, 200, Some(1)),
                    ram_copy_of_version_one()
                ),
                "fixture: (B's plain HEAD answered by S3, its HEAD headers on the shared \
                 document, A's GET answered from the cache, A's RAM copy as (ETag, HEAD-fresh, \
                 lists ranges)) for {}",
                tag
            );
            origin.set(Some(2));
            let driver = if tag == "no-store" {
                send(
                    server.addr,
                    &origin,
                    Method::GET,
                    &key,
                    &[("cache-control", "no-store")],
                )
                .await
            } else {
                let evicted = evict_every_range(&b, &key).await;
                assert_eq!(
                    (evicted, fixture.read_meta(&key).is_none()),
                    (true, true),
                    "fixture: (B's byte eviction unlinked every range, the document is gone)"
                );
                send(server.addr, &origin, Method::GET, &key, &[]).await
            };
            let after_driver = (
                ram_copy(&fixture, &key).await,
                fixture.read_meta(&key).map(|m| m.object_metadata.etag),
            );
            let head = send(server.addr, &origin, Method::HEAD, &key, &[]).await;
            let after_head = (
                ram_copy(&fixture, &key).await,
                fixture.read_meta(&key).map(|m| m.object_metadata.etag),
            );
            let get = send(server.addr, &origin, Method::GET, &key, &[]).await;
            println!(
                "HEAD-FRESH-RAM-COPY {tag} driver={driver:?} after_driver(ram_copy, meta_etag)={after_driver:?} \
                 head={head:?} after_head={after_head:?} get={get:?}"
            );
            // Which version A answered with, and its status; whether a version-two answer came
            // from S3 or from A's own fill of it is not what this test judges.
            let version = |s: Seen| (s.1, s.2);
            results.push((tag, (driver, version(head), version(get))));
        }
        let v2 = (200, Some(ETAG_V2.to_string()));
        assert_eq!(
            results,
            vec![
                (
                    "no-store",
                    (seen(true, 200, Some(2)), v2.clone(), v2.clone())
                ),
                ("peer-removed", (seen(true, 200, Some(2)), v2.clone(), v2)),
            ],
            "after A's own GET was answered version two: (the GET as (reached S3, status, \
             ETag), A's later HEAD and GET as (status, ETag)); version one was served from A's \
             RAM copy of the replaced version"
        );
    })
    .await;
}
