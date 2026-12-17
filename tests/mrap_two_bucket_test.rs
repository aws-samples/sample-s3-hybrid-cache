//! A Multi-Region Access Point answers one key from different buckets, and the bytes a client
//! receives stay wholly one version.
//!
//! An origin that answers from replicas can return version X to one request and version Y to
//! the next. This file puts a real `HttpProxy` behind an MRAP hostname
//! (`<id>.mrap.accesspoint.s3-global.amazonaws.com`) in front of a loopback origin that
//! answers each request from the version the test chooses, with that version's ETag, and
//! checks every response a client receives: the body is all of X or all of Y over the range
//! asked, and the `ETag` header names the version the body came from.
//!
//! These tests pin behaviour the proxy already has, so they owe no red side. Each names the
//! guard its assertion exercises.
use std::collections::VecDeque;
use std::net::SocketAddr;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use bytes::Bytes;
use http_body_util::{BodyExt, Full};
use hyper::body::Incoming;
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper::{Method, Request, Response, StatusCode};
use hyper_util::rt::TokioIo;
use tempfile::TempDir;
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{oneshot, Semaphore};

use s3_proxy::cache::{CacheEvictionAlgorithm, CacheManager};
use s3_proxy::config::{Config, UpstreamOverrideConfig, UpstreamScheme};
use s3_proxy::http_proxy::HttpProxy;
use s3_proxy::inflight_tracker::InFlightTracker;
use s3_proxy::range_handler::RangeHandler;
use s3_proxy::s3_client::S3Client;
use s3_proxy::S3ClientApi;

const MRAP_HOST: &str = "mfzwi23gnjvgw.mrap.accesspoint.s3-global.amazonaws.com";
const OBJECT_PATH: &str = "/mrap-object.bin";
const OBJECT_LEN: usize = 4096;
const AUTH: &str = "AWS4-HMAC-SHA256 Credential=AKIAIOSFODNN7EXAMPLE/20260101/us-east-1/s3/aws4_request, SignedHeaders=host;x-amz-date, Signature=0000"; // gitleaks:allow
/// Bound on one request or one wait for a fill to land.
const STEP: Duration = Duration::from_secs(20);

/// The two versions of the object. Their bytes differ at every offset, so a body stitched from
/// both, or read from the wrong offset, equals neither.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Version {
    X,
    Y,
}

impl Version {
    fn etag(self) -> &'static str {
        match self {
            Version::X => "\"etag-version-x\"",
            Version::Y => "\"etag-version-y\"",
        }
    }

    fn bytes(self) -> Vec<u8> {
        (0..OBJECT_LEN)
            .map(|i| match self {
                Version::X => ((i % 251) as u8).wrapping_mul(3),
                Version::Y => ((i % 251) as u8).wrapping_mul(5).wrapping_add(1),
            })
            .collect()
    }
}

/// One request that reached the origin.
#[derive(Clone, Debug)]
struct Seen {
    method: String,
    if_match: Option<String>,
    if_none_match: Option<String>,
    served: Version,
}

struct MockState {
    /// The version answered when `script` is empty.
    current: Version,
    /// Versions answered to the next requests, in order, ahead of `current`.
    script: VecDeque<Version>,
    seen: Vec<Seen>,
}

/// The origin: one object, [`OBJECT_PATH`], answered from whichever version the test chose.
#[derive(Clone)]
struct MockOrigin {
    state: Arc<Mutex<MockState>>,
}

impl MockOrigin {
    fn new(current: Version) -> Self {
        Self {
            state: Arc::new(Mutex::new(MockState {
                current,
                script: VecDeque::new(),
                seen: Vec::new(),
            })),
        }
    }

    fn set_current(&self, version: Version) {
        self.state.lock().unwrap().current = version;
    }

    fn script(&self, versions: &[Version]) {
        self.state.lock().unwrap().script = versions.iter().copied().collect();
    }

    fn seen(&self) -> Vec<Seen> {
        self.state.lock().unwrap().seen.clone()
    }

    async fn handle(self, req: Request<Incoming>) -> Result<Response<Full<Bytes>>, hyper::Error> {
        let header = |name: &str| {
            req.headers()
                .get(name)
                .and_then(|v| v.to_str().ok())
                .map(str::to_string)
        };
        let method = req.method().clone();
        let range = header("range");
        let if_match = header("if-match");
        let if_none_match = header("if-none-match");
        let path = req.uri().path().to_string();
        let served = {
            let mut st = self.state.lock().unwrap();
            let served = st.script.pop_front().unwrap_or(st.current);
            st.seen.push(Seen {
                method: method.to_string(),
                if_match: if_match.clone(),
                if_none_match: if_none_match.clone(),
                served,
            });
            served
        };
        let empty = |status: StatusCode| {
            Response::builder()
                .status(status)
                .header("etag", served.etag())
                .header("content-length", "0")
                .body(Full::new(Bytes::new()))
                .unwrap()
        };
        if (method != Method::GET && method != Method::HEAD) || path != OBJECT_PATH {
            return Ok(empty(StatusCode::NOT_FOUND));
        }
        if if_match.as_deref().is_some_and(|m| m != served.etag()) {
            return Ok(empty(StatusCode::PRECONDITION_FAILED));
        }
        if if_none_match.as_deref() == Some(served.etag()) {
            return Ok(empty(StatusCode::NOT_MODIFIED));
        }
        let data = served.bytes();
        let (status, start, end) = match range.as_deref().and_then(parse_range) {
            Some((start, end)) => (StatusCode::PARTIAL_CONTENT, start, end.min(OBJECT_LEN - 1)),
            None => (StatusCode::OK, 0, OBJECT_LEN - 1),
        };
        let body = Bytes::copy_from_slice(&data[start..=end]);
        let mut builder = Response::builder()
            .status(status)
            .header("content-length", body.len().to_string())
            .header("etag", served.etag())
            .header("last-modified", "Wed, 01 Jan 2025 00:00:00 GMT")
            .header("content-type", "application/octet-stream")
            .header("accept-ranges", "bytes");
        if status == StatusCode::PARTIAL_CONTENT {
            builder = builder.header("content-range", format!("bytes {start}-{end}/{OBJECT_LEN}"));
        }
        let body = if method == Method::HEAD {
            Bytes::new()
        } else {
            body
        };
        Ok(builder.body(Full::new(body)).unwrap())
    }

    async fn spawn(self) -> (SocketAddr, oneshot::Sender<()>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind mock");
        let addr = listener.local_addr().unwrap();
        let (tx, mut rx) = oneshot::channel::<()>();
        tokio::spawn(async move {
            loop {
                tokio::select! {
                    accept = listener.accept() => {
                        let Ok((stream, _)) = accept else { break };
                        let mock = self.clone();
                        tokio::spawn(async move {
                            let service = service_fn(move |req| mock.clone().handle(req));
                            let _ = http1::Builder::new()
                                .serve_connection(TokioIo::new(stream), service)
                                .await;
                        });
                    }
                    _ = &mut rx => break,
                }
            }
        });
        (addr, tx)
    }
}

/// `bytes=A-B` and `bytes=A-`.
fn parse_range(spec: &str) -> Option<(usize, usize)> {
    let (first, last) = spec.trim().strip_prefix("bytes=")?.split_once('-')?;
    let start = first.trim().parse::<usize>().ok()?;
    let end = if last.trim().is_empty() {
        OBJECT_LEN - 1
    } else {
        last.trim().parse::<usize>().ok()?
    };
    (start < OBJECT_LEN && start <= end).then_some((start, end))
}

/// What a client received.
struct Answer {
    status: StatusCode,
    etag: Option<String>,
    body: Bytes,
}

struct Harness {
    dir: TempDir,
    mock: MockOrigin,
    proxy: SocketAddr,
    host_header: String,
    cache_manager: Arc<CacheManager>,
    _mock_shutdown: oneshot::Sender<()>,
    _proxy_shutdown: oneshot::Sender<()>,
}

/// A proxy that reaches [`MRAP_HOST`] at the loopback origin: the host resolves through
/// `endpoint_overrides` and its `host:port` takes plaintext through `upstream_overrides`.
async fn harness(initial: Version, get_ttl: Duration, rules: Option<&str>) -> Harness {
    let _ = rustls::crypto::ring::default_provider().install_default();
    let mock = MockOrigin::new(initial);
    let (mock_addr, mock_shutdown) = mock.clone().spawn().await;
    let host_header = format!("{MRAP_HOST}:{}", mock_addr.port());
    let dir = TempDir::new().unwrap();
    if let Some(rules) = rules {
        std::fs::write(dir.path().join("cache_rules.json"), rules).unwrap();
    }
    let mut config = Config::default();
    config.cache.cache_dir = dir.path().to_path_buf();
    config.cache.write_cache_enabled = true;
    config.cache.read_cache_enabled = true;
    config.cache.download_coordination.enabled = false;
    config.cache.get_ttl = get_ttl;
    config.cache.head_ttl = Duration::from_secs(3600);
    config.cache.bucket_settings_staleness_threshold = Duration::ZERO;
    config
        .connection_pool
        .endpoint_overrides
        .insert(MRAP_HOST.to_string(), vec!["127.0.0.1".to_string()]);
    config.connection_pool.upstream_overrides.insert(
        host_header.clone(),
        UpstreamOverrideConfig {
            scheme: UpstreamScheme::Http,
            validate_tls: true,
        },
    );
    let config = Arc::new(config);
    let cache_manager = Arc::new(CacheManager::new_with_shared_storage(
        config.cache.cache_dir.clone(),
        config.cache.max_cache_size,
        CacheEvictionAlgorithm::TinyLFU,
        config.compression.threshold,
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
        config.cache.ram_cache_flush_interval,
        config.connection_pool.upstream_first_byte_timeout,
    ));
    let inflight_ledger = Arc::new(s3_proxy::inflight_ledger::InflightLedger::new(
        config.server.max_inflight_buffer_bytes,
    ));
    let s3_client: Arc<dyn S3ClientApi + Send + Sync> = Arc::new(
        S3Client::new(&config.connection_pool, None)
            .expect("s3 client")
            .with_inflight_ledger(Arc::clone(&inflight_ledger)),
    );
    let disk = Arc::new(tokio::sync::RwLock::new(
        cache_manager.create_configured_disk_cache_manager(),
    ));
    cache_manager.initialize().await.expect("cache init");
    disk.write().await.initialize().await.expect("disk init");
    let range_handler = Arc::new(RangeHandler::new(
        Arc::clone(&cache_manager),
        Arc::clone(&disk),
    ));
    if let Some(consolidator) = cache_manager.get_journal_consolidator().await {
        tokio::spawn(async move {
            let mut interval = tokio::time::interval(Duration::from_millis(100));
            loop {
                interval.tick().await;
                let _ = consolidator.run_consolidation_cycle().await;
            }
        });
    }
    let inflight_tracker = Arc::new(InFlightTracker::new());
    let request_semaphore = Arc::new(Semaphore::new(config.server.max_concurrent_requests));
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind proxy");
    let proxy = listener.local_addr().unwrap();
    let (proxy_shutdown, mut rx) = oneshot::channel::<()>();
    let serve_cache_manager = Arc::clone(&cache_manager);
    let metrics = Arc::new(tokio::sync::RwLock::new(
        s3_proxy::metrics::MetricsManager::new(),
    ));
    tokio::spawn(async move {
        loop {
            tokio::select! {
                accept = listener.accept() => {
                    let Ok((stream, peer)) = accept else { break };
                    let config = Arc::clone(&config);
                    let cache_manager = Arc::clone(&serve_cache_manager);
                    let range_handler = Arc::clone(&range_handler);
                    let s3_client = Arc::clone(&s3_client);
                    let inflight_tracker = Arc::clone(&inflight_tracker);
                    let request_semaphore = Arc::clone(&request_semaphore);
                    let metrics = Arc::clone(&metrics);
                    tokio::spawn(async move {
                        let service = service_fn(move |req: Request<Incoming>| {
                            let config = Arc::clone(&config);
                            let cache_manager = Arc::clone(&cache_manager);
                            let range_handler = Arc::clone(&range_handler);
                            let s3_client = Arc::clone(&s3_client);
                            let inflight_tracker = Arc::clone(&inflight_tracker);
                            let request_semaphore = Arc::clone(&request_semaphore);
                            let inflight_ledger = s3_client.get_inflight_ledger();
                            let metrics = Arc::clone(&metrics);
                            async move {
                                HttpProxy::handle_request(
                                    req, peer, config, cache_manager, s3_client, range_handler,
                                    request_semaphore, Some(metrics), None, inflight_tracker,
                                    None, None, None, inflight_ledger,
                                )
                                .await
                            }
                        });
                        let _ = http1::Builder::new()
                            .serve_connection(TokioIo::new(stream), service)
                            .await;
                    });
                }
                _ = &mut rx => break,
            }
        }
    });
    Harness {
        dir,
        mock,
        proxy,
        host_header,
        cache_manager,
        _mock_shutdown: mock_shutdown,
        _proxy_shutdown: proxy_shutdown,
    }
}

impl Harness {
    /// A signed GET of the object through the proxy, whole or `bytes=first-last`.
    async fn get(&self, range: Option<(usize, usize)>) -> Answer {
        let fut = async {
            let stream = TcpStream::connect(self.proxy).await.expect("connect");
            let (mut sender, conn) = hyper::client::conn::http1::handshake(TokioIo::new(stream))
                .await
                .expect("handshake");
            tokio::spawn(async move {
                let _ = conn.await;
            });
            let mut builder = Request::builder()
                .method("GET")
                .uri(OBJECT_PATH)
                .header("host", self.host_header.as_str())
                .header("authorization", AUTH);
            if let Some((first, last)) = range {
                builder = builder.header("range", format!("bytes={first}-{last}"));
            }
            let resp = sender
                .send_request(builder.body(Full::new(Bytes::new())).unwrap())
                .await
                .expect("proxy request");
            let status = resp.status();
            let etag = resp
                .headers()
                .get("etag")
                .and_then(|v| v.to_str().ok())
                .map(str::to_string);
            let body = resp.into_body().collect().await.expect("body").to_bytes();
            Answer { status, etag, body }
        };
        tokio::time::timeout(STEP, fut)
            .await
            .unwrap_or_else(|_| panic!("GET {range:?} timed out"))
    }

    fn cache_key() -> String {
        CacheManager::generate_cache_key(OBJECT_PATH, Some(MRAP_HOST))
    }

    /// The ETag of the cached entry, once it has a `.meta`.
    async fn cached_etag(&self) -> Option<String> {
        self.cache_manager
            .get_metadata_from_disk(&Self::cache_key())
            .await
            .ok()
            .flatten()
            .map(|m| m.object_metadata.etag)
    }

    /// Wait until the `.meta` lists a range covering `first..=last`.
    async fn wait_listed(&self, first: u64, last: u64) {
        let until = tokio::time::Instant::now() + STEP;
        loop {
            let listed = self
                .cache_manager
                .get_metadata_from_disk(&Self::cache_key())
                .await
                .ok()
                .flatten()
                .is_some_and(|m| m.ranges.iter().any(|r| r.start <= first && r.end >= last));
            if listed {
                return;
            }
            assert!(
                tokio::time::Instant::now() < until,
                "the .meta never listed {first}-{last} of the MRAP object within {STEP:?}"
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }
}

/// The version `answer` is wholly, asserting that its status is `200` or `206`, its body is every
/// byte of one version over `range`, and its `ETag` names that version.
fn wholly_one_version(answer: &Answer, range: Option<(usize, usize)>, what: &str) -> Version {
    assert!(
        answer.status == StatusCode::OK || answer.status == StatusCode::PARTIAL_CONTENT,
        "{what}: status {} with a {} byte body",
        answer.status,
        answer.body.len()
    );
    let (first, last) = range.unwrap_or((0, OBJECT_LEN - 1));
    let matches = |v: Version| answer.body[..] == v.bytes()[first..=last];
    let version = match (matches(Version::X), matches(Version::Y)) {
        (true, false) => Version::X,
        (false, true) => Version::Y,
        _ => panic!(
            "{what}: the body ({} bytes over {first}-{last}) is neither all of version X nor all \
             of version Y",
            answer.body.len()
        ),
    };
    assert_eq!(
        answer.etag.as_deref(),
        Some(version.etag()),
        "{what}: the body is version {version:?} and the ETag served with it names another"
    );
    version
}

fn origin_gets(mock: &MockOrigin) -> usize {
    mock.seen().iter().filter(|s| s.method == "GET").count()
}

/// Whole and ranged GETs after the origin flips to Y are served from the cached X, wholly.
///
/// Guard exercised: a fresh whole-object entry answers the request, with the ETag it was cached
/// under (`find_cached_ranges` and the cached `.meta`); the origin sees no request.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_cached_version_is_served_wholly_after_the_origin_answers_another() {
    let h = harness(Version::X, Duration::from_secs(3600), None).await;
    let first = h.get(None).await;
    assert_eq!(
        wholly_one_version(&first, None, "cold whole GET"),
        Version::X
    );
    h.wait_listed(0, (OBJECT_LEN - 1) as u64).await;
    let after_fill = origin_gets(&h.mock);
    h.mock.set_current(Version::Y);
    let whole = h.get(None).await;
    let ranged = h.get(Some((100, 1999))).await;
    assert_eq!(
        (
            wholly_one_version(&whole, None, "whole GET after the flip"),
            wholly_one_version(&ranged, Some((100, 1999)), "ranged GET after the flip"),
            origin_gets(&h.mock) - after_fill,
        ),
        (Version::X, Version::X, 0),
        "(version of the whole GET, version of the ranged GET, origin GETs after the flip)"
    );
}

/// A ranged GET whose gap the origin fills with another version is answered wholly from one.
///
/// Guard exercised: the gap fetch is pinned to the cached ETag with `If-Match`
/// (`build_conditional_headers_for_range`), the origin's `412` becomes `ChangedObject`
/// (`classify_recovery_refetch`) and the original request is forwarded uncached.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_gap_fetched_from_another_version_never_mixes_into_a_ranged_answer() {
    let h = harness(Version::X, Duration::from_secs(3600), None).await;
    let seed = h.get(Some((0, 1023))).await;
    assert_eq!(
        wholly_one_version(&seed, Some((0, 1023)), "seeding range"),
        Version::X
    );
    h.wait_listed(0, 1023).await;
    let before = h.mock.seen().len();
    h.mock.set_current(Version::Y);
    let asked = Some((0, 2047));
    let answer = h.get(asked).await;
    let version = wholly_one_version(
        &answer,
        asked,
        "ranged GET over a cached and a missing part",
    );
    let pinned: Vec<Seen> = h.mock.seen()[before..]
        .iter()
        .filter(|s| s.if_match.is_some())
        .cloned()
        .collect();
    assert_eq!(
        (
            pinned.first().and_then(|s| s.if_match.clone()),
            pinned.first().map(|s| s.served),
            version,
        ),
        (
            Some(Version::X.etag().to_string()),
            Some(Version::Y),
            Version::Y
        ),
        "(If-Match on the gap fetch, the version that answered it, the version the client got)"
    );
}

/// A read across two Pages is one version.
///
/// Guard exercised: `serve_widened_pages` takes the first labelled Page's ETag as the version
/// and pins every later Page's fetch with `If-Match`, so a Page the origin answers from the
/// other version is refused (`412`) and the client's range comes from S3 whole.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_read_across_two_pages_is_one_version() {
    let rules =
        r#"{"rules":[{"pattern":"**","page_widening":true,"page_size":1024,"get_ttl":"1h"}]}"#;
    let h = harness(Version::X, Duration::from_secs(3600), Some(rules)).await;
    // Page 0 comes from X, then the origin answers from Y: the Page 1 fetch, and the read the
    // proxy then forwards for the client's range.
    h.mock.script(&[Version::X, Version::Y]);
    h.mock.set_current(Version::Y);
    let straddle = Some((1000, 1100));
    let answer = h.get(straddle).await;
    let version = wholly_one_version(&answer, straddle, "cold read across the Page boundary");
    let seen = h.mock.seen();
    let second_fetch = seen.get(1).cloned();
    assert_eq!(
        (
            second_fetch.as_ref().and_then(|s| s.if_match.clone()),
            second_fetch.map(|s| s.served),
            version,
        ),
        (
            Some(Version::X.etag().to_string()),
            Some(Version::Y),
            Version::Y
        ),
        "(If-Match on the second Page's fetch, the version that answered it, the version the \
         client got)"
    );
    // A Page cached as one version next to a Page the origin now answers as the other.
    let fresh = harness(Version::X, Duration::from_secs(3600), Some(rules)).await;
    let seed = fresh.get(Some((0, 99))).await;
    assert_eq!(
        wholly_one_version(&seed, Some((0, 99)), "seeding Page 0"),
        Version::X
    );
    fresh.wait_listed(0, 1023).await;
    fresh.mock.set_current(Version::Y);
    let across = fresh.get(straddle).await;
    wholly_one_version(
        &across,
        straddle,
        "read across a cached Page and a changed one",
    );
}

/// A revalidation the origin answers `200` with another version replaces the cached entry with
/// that whole version, even when it is the older one. This is the bounded staleness the docs
/// describe for an origin answering from replicas.
///
/// Guard exercised: `revalidation::classify` reads the answer's ETag, not its status. The
/// origin treats the proxy's `If-None-Match` as true (it holds another version), sends a whole
/// `200`, the entry is invalidated and the older version is cached under its own ETag.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_revalidation_answered_by_the_older_version_replaces_the_cached_entry() {
    // `get_ttl` is wall-clock time: the entry must age past it before a read revalidates.
    let ttl = Duration::from_secs(3);
    let h = harness(Version::Y, ttl, None).await;
    let first = h.get(None).await;
    assert_eq!(
        wholly_one_version(&first, None, "cold whole GET"),
        Version::Y
    );
    h.wait_listed(0, (OBJECT_LEN - 1) as u64).await;
    h.mock.set_current(Version::X);
    tokio::time::sleep(ttl + Duration::from_millis(500)).await;
    let before = h.mock.seen().len();
    let revalidated = h.get(None).await;
    let version = wholly_one_version(&revalidated, None, "whole GET after the entry expired");
    let sent_inm = h.mock.seen()[before..]
        .iter()
        .find(|s| s.method == "GET")
        .and_then(|s| s.if_none_match.clone());
    assert_eq!(
        (version, sent_inm),
        (Version::X, Some(Version::Y.etag().to_string())),
        "(version the client got, If-None-Match the proxy sent)"
    );
    // The entry is now the older version: the origin's current answer does not move it.
    let until = tokio::time::Instant::now() + STEP;
    while h.cached_etag().await.as_deref() != Some(Version::X.etag()) {
        assert!(
            tokio::time::Instant::now() < until,
            "the cached entry never became the older version, it holds {:?}",
            h.cached_etag().await
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    h.mock.set_current(Version::Y);
    let after = origin_gets(&h.mock);
    let again = h.get(None).await;
    assert_eq!(
        (
            wholly_one_version(&again, None, "whole GET within the new entry's TTL"),
            origin_gets(&h.mock) - after,
        ),
        (Version::X, 0),
        "(version served from the replaced entry, origin GETs while it was fresh)"
    );
    let _ = &h.dir;
}
