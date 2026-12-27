//! Two object keys that share one `.meta` path are each served their own bytes and headers.
//!
//! `SHORT` is a root key of exactly 64 lowercase hex characters, whose file name is itself.
//! `long_key()` is longer than 200 bytes after encoding, so its file name is the hex of its
//! BLAKE3 hash, which is `SHORT`, and the two keys' shard prefixes are equal. Both derive one
//! `.meta` and one set of range file names. Every test sends real requests through
//! `HttpProxy::handle_request` to a loopback mock S3 that holds a different object under each
//! key, caches one key, then asks for the other and asserts what the client receives.
//!
//! Vacuity traps named for every test:
//!
//! * a fixture that never reaches the guard: the seeded key must be a cache hit first
//!   (`Harness::cache` waits for a repeat that does not reach the mock and for its `.meta`), and
//!   the asked key's request must reach the mock, so the test cannot pass on a proxy that
//!   cached nothing or forwarded everything;
//! * an adjacent value: the two objects differ in every byte, in length and in ETag, so a body
//!   or a header taken from the other key cannot equal the one asserted.

use std::collections::HashMap;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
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

const BUCKET: &str = "ck-bucket";
const AUTH: &str = "AWS4-HMAC-SHA256 Credential=AKIAIOSFODNN7EXAMPLE/20260101/us-east-1/s3/aws4_request, SignedHeaders=host;x-amz-date, Signature=0000"; // gitleaks:allow
const STEP: Duration = Duration::from_secs(20);
/// The root key whose name is the BLAKE3 hex of [`long_key`].
const SHORT: &str = "f1fe2921d178efa3af52cfa67c4043187fc7b6969d5d227579f8b7e33a30e706";
/// Each object is two parts of this many bytes.
const PART: usize = 2048;

fn long_key() -> String {
    format!("{}2175954", "a".repeat(201))
}

/// Object bytes that differ between the two keys at every offset (`generation` differs) and
/// within one key between offsets.
fn object_bytes(generation: u8, len: usize) -> Bytes {
    Bytes::from(
        (0..len)
            .map(|i| ((i % 251) as u8).wrapping_mul(3).wrapping_add(generation))
            .collect::<Vec<u8>>(),
    )
}

// ── Mock S3 ─────────────────────────────────────────────────────────────────

#[derive(Default)]
struct MockState {
    /// Object key -> (bytes, ETag).
    objects: HashMap<String, (Bytes, String)>,
    /// Request path -> how many GET/HEAD requests reached the mock for it.
    gets: HashMap<String, usize>,
}

#[derive(Clone, Default)]
struct MockS3 {
    state: Arc<Mutex<MockState>>,
}

fn parse_range(spec: &str, total: usize) -> Option<(usize, usize)> {
    let spec = spec.trim().strip_prefix("bytes=")?;
    let (first, last) = spec.split_once('-')?;
    let start = first.trim().parse::<usize>().ok()?;
    let end = if last.trim().is_empty() {
        total - 1
    } else {
        last.trim().parse::<usize>().ok()?.min(total - 1)
    };
    (start < total && start <= end).then_some((start, end))
}

impl MockS3 {
    /// The pair and an ordinary key. Each object is two parts long, and the pair's objects
    /// differ in every byte and in ETag.
    fn with_pair() -> Self {
        let mock = Self::default();
        {
            let mut st = mock.state.lock().unwrap();
            st.objects.insert(
                SHORT.to_string(),
                (object_bytes(1, 2 * PART), "\"short-etag-2\"".to_string()),
            );
            st.objects.insert(
                long_key(),
                (object_bytes(101, 2 * PART), "\"long-etag-2\"".to_string()),
            );
            st.objects.insert(
                "plain.bin".to_string(),
                (object_bytes(51, 2 * PART), "\"plain-etag-2\"".to_string()),
            );
        }
        mock
    }

    fn object(&self, key: &str) -> (Bytes, String) {
        self.state
            .lock()
            .unwrap()
            .objects
            .get(key)
            .cloned()
            .expect("object")
    }

    fn gets(&self, raw_path: &str) -> usize {
        *self.state.lock().unwrap().gets.get(raw_path).unwrap_or(&0)
    }

    async fn handle(self, req: Request<Incoming>) -> Result<Response<Full<Bytes>>, hyper::Error> {
        let method = req.method().clone();
        let path = req.uri().path().to_string();
        let query = req.uri().query().unwrap_or("").to_string();
        let range = req
            .headers()
            .get("range")
            .and_then(|v| v.to_str().ok())
            .map(|s| s.to_string());
        let _body = req.into_body().collect().await?.to_bytes();
        let key = path
            .strip_prefix(&format!("/{}/", BUCKET))
            .unwrap_or("")
            .to_string();
        if method != Method::GET && method != Method::HEAD {
            return Ok(Response::builder()
                .status(StatusCode::NOT_IMPLEMENTED)
                .body(Full::new(Bytes::new()))
                .unwrap());
        }
        let chosen = {
            let mut st = self.state.lock().unwrap();
            *st.gets.entry(path.clone()).or_insert(0) += 1;
            st.objects.get(&key).cloned()
        };
        let Some((data, etag)) = chosen else {
            return Ok(Response::builder()
                .status(StatusCode::NOT_FOUND)
                .header("content-length", "0")
                .body(Full::new(Bytes::new()))
                .unwrap());
        };
        let total = data.len();
        let part = query
            .split('&')
            .find_map(|p| p.strip_prefix("partNumber="))
            .and_then(|n| n.parse::<usize>().ok());
        let span = match (part, range.as_deref()) {
            (Some(n), _) if (1..=2).contains(&n) => Some(((n - 1) * PART, n * PART - 1)),
            (Some(_), _) => {
                return Ok(Response::builder()
                    .status(StatusCode::RANGE_NOT_SATISFIABLE)
                    .header("content-length", "0")
                    .body(Full::new(Bytes::new()))
                    .unwrap())
            }
            (None, Some(spec)) => parse_range(spec, total),
            (None, None) => None,
        };
        let (status, body, content_range) = match span {
            Some((start, end)) => (
                StatusCode::PARTIAL_CONTENT,
                data.slice(start..=end),
                Some(format!("bytes {}-{}/{}", start, end, total)),
            ),
            None => (StatusCode::OK, data.clone(), None),
        };
        let mut builder = Response::builder()
            .status(status)
            .header("content-length", body.len().to_string())
            .header("etag", etag.as_str())
            .header("last-modified", "Wed, 01 Jan 2025 00:00:00 GMT")
            .header("content-type", "application/octet-stream")
            .header("accept-ranges", "bytes");
        if part.is_some() {
            builder = builder.header("x-amz-mp-parts-count", "2");
        }
        if let Some(cr) = content_range {
            builder = builder.header("content-range", cr);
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

// ── Proxy under test ────────────────────────────────────────────────────────

struct Harness {
    _mock_shutdown: oneshot::Sender<()>,
    _proxy_shutdown: oneshot::Sender<()>,
    _consolidator_stop: oneshot::Sender<()>,
    cache_dir: PathBuf,
    mock: MockS3,
    mock_host: String,
    proxy: SocketAddr,
}

/// A proxy over `cache_dir` and its own mock holding the pair.
async fn harness(cache_dir: &Path, trust_unverified_ranges: bool) -> Harness {
    let _ = rustls::crypto::ring::default_provider().install_default();
    let mock = MockS3::with_pair();
    let (mock_addr, mock_shutdown) = mock.clone().spawn().await;
    let mock_host = format!("127.0.0.1:{}", mock_addr.port());

    let mut config = Config::default();
    config.cache.cache_dir = cache_dir.to_path_buf();
    config.cache.read_cache_enabled = true;
    config.cache.download_coordination.enabled = false;
    config.cache.get_ttl = Duration::from_secs(3600);
    config.cache.head_ttl = Duration::from_secs(3600);
    config.cache.bucket_settings_staleness_threshold = Duration::ZERO;
    config.cache.trust_unverified_ranges = trust_unverified_ranges;
    if trust_unverified_ranges {
        s3_proxy::disk_cache::set_trust_unverified_ranges(true);
    }
    config.connection_pool.upstream_overrides.insert(
        mock_host.clone(),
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
    let disk_cache_manager = Arc::new(tokio::sync::RwLock::new(
        cache_manager.create_configured_disk_cache_manager(),
    ));
    cache_manager.initialize().await.expect("cache init");
    disk_cache_manager
        .write()
        .await
        .initialize()
        .await
        .expect("disk init");
    let range_handler = Arc::new(RangeHandler::new(
        Arc::clone(&cache_manager),
        Arc::clone(&disk_cache_manager),
    ));
    let (consolidator_stop, mut stop) = oneshot::channel::<()>();
    if let Some(consolidator) = cache_manager.get_journal_consolidator().await {
        tokio::spawn(async move {
            let mut interval = tokio::time::interval(Duration::from_millis(100));
            loop {
                tokio::select! {
                    _ = interval.tick() => {
                        let _ = consolidator.run_consolidation_cycle().await;
                    }
                    _ = &mut stop => break,
                }
            }
        });
    }
    let inflight_tracker = Arc::new(InFlightTracker::new());
    let request_semaphore = Arc::new(Semaphore::new(config.server.max_concurrent_requests));

    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind proxy");
    let proxy = listener.local_addr().unwrap();
    let (proxy_shutdown, mut rx) = oneshot::channel::<()>();
    tokio::spawn(async move {
        loop {
            tokio::select! {
                accept = listener.accept() => {
                    let Ok((stream, peer)) = accept else { break };
                    let config = Arc::clone(&config);
                    let cache_manager = Arc::clone(&cache_manager);
                    let range_handler = Arc::clone(&range_handler);
                    let s3_client = Arc::clone(&s3_client);
                    let inflight_tracker = Arc::clone(&inflight_tracker);
                    let request_semaphore = Arc::clone(&request_semaphore);
                    tokio::spawn(async move {
                        let service = service_fn(move |req: Request<Incoming>| {
                            let config = Arc::clone(&config);
                            let cache_manager = Arc::clone(&cache_manager);
                            let range_handler = Arc::clone(&range_handler);
                            let s3_client = Arc::clone(&s3_client);
                            let inflight_tracker = Arc::clone(&inflight_tracker);
                            let request_semaphore = Arc::clone(&request_semaphore);
                            let inflight_ledger = s3_client.get_inflight_ledger();
                            async move {
                                HttpProxy::handle_request(
                                    req, peer, config, cache_manager, s3_client, range_handler,
                                    request_semaphore, None, None, inflight_tracker, None, None,
                                    None, inflight_ledger,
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
        _mock_shutdown: mock_shutdown,
        _proxy_shutdown: proxy_shutdown,
        _consolidator_stop: consolidator_stop,
        cache_dir: cache_dir.to_path_buf(),
        mock,
        mock_host,
        proxy,
    }
}

/// What a client received: status, body and headers, and whether the request reached S3.
struct Answer {
    reached_s3: bool,
    status: StatusCode,
    body: Bytes,
    headers: HashMap<String, String>,
}

impl Harness {
    async fn send(&self, method: &str, key: &str, query: &str, range: Option<&str>) -> Answer {
        let raw = format!("/{}/{}", BUCKET, key);
        let before = self.mock.gets(&raw);
        let uri = if query.is_empty() {
            raw.clone()
        } else {
            format!("{}?{}", raw, query)
        };
        let fut = async {
            let stream = TcpStream::connect(self.proxy).await.expect("connect");
            let (mut sender, conn) = hyper::client::conn::http1::handshake(TokioIo::new(stream))
                .await
                .expect("handshake");
            tokio::spawn(async move {
                let _ = conn.await;
            });
            let mut builder = Request::builder()
                .method(method)
                .uri(uri.as_str())
                .header("host", self.mock_host.as_str())
                .header("authorization", AUTH)
                .header("content-length", "0");
            if let Some(spec) = range {
                builder = builder.header("range", spec);
            }
            let resp = sender
                .send_request(builder.body(Full::new(Bytes::new())).unwrap())
                .await
                .expect("proxy request");
            let status = resp.status();
            let headers: HashMap<String, String> = resp
                .headers()
                .iter()
                .map(|(k, v)| (k.to_string(), v.to_str().unwrap_or("").to_string()))
                .collect();
            let body = resp.into_body().collect().await.expect("body").to_bytes();
            (status, body, headers)
        };
        let (status, body, headers) = tokio::time::timeout(STEP, fut)
            .await
            .unwrap_or_else(|_| panic!("{} {} timed out", method, uri));
        Answer {
            reached_s3: self.mock.gets(&raw) > before,
            status,
            body,
            headers,
        }
    }

    /// Send until a repeat does not reach the mock, then wait for a `.meta` naming `key`.
    async fn cache(&self, method: &str, key: &str, query: &str, range: Option<&str>) -> Answer {
        let first = self.send(method, key, query, range).await;
        assert!(
            first.status.is_success(),
            "seed {} {}: {}",
            method,
            key,
            first.status
        );
        for _ in 0..100 {
            let again = self.send(method, key, query, range).await;
            assert_eq!(again.status, first.status);
            assert_eq!(again.body, first.body);
            if !again.reached_s3 {
                assert!(
                    self.meta_within(key, STEP).await,
                    "{} {} was a hit but no .meta names it",
                    method,
                    key
                );
                return again;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        panic!("{} {} never became a cache hit", method, key);
    }

    /// The document at `key`'s `.meta` path, if one there names `key`.
    fn document_for(&self, key: &str) -> Option<serde_json::Value> {
        let want = format!("{}/{}", BUCKET, key);
        walkdir::WalkDir::new(self.cache_dir.join("metadata"))
            .into_iter()
            .filter_map(|e| e.ok())
            .filter(|e| e.path().extension().is_some_and(|x| x == "meta"))
            .filter_map(|e| std::fs::read_to_string(e.path()).ok())
            .filter_map(|s| serde_json::from_str::<serde_json::Value>(&s).ok())
            .find(|v| v.get("cache_key").and_then(|k| k.as_str()) == Some(want.as_str()))
    }

    async fn meta_within(&self, key: &str, deadline: Duration) -> bool {
        let until = tokio::time::Instant::now() + deadline;
        loop {
            if self.document_for(key).is_some() {
                return true;
            }
            if tokio::time::Instant::now() >= until {
                return false;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }
}

fn assert_own_object(asked: &str, got: &Answer, want_body: &[u8], want_etag: &str, what: &str) {
    assert!(
        got.reached_s3,
        "{what} of {asked}: answered from the cache after the other key was cached \
         (status {}, etag {:?}, {} bytes)",
        got.status,
        got.headers.get("etag"),
        got.body.len()
    );
    assert_eq!(
        got.body.as_ref(),
        want_body,
        "{what} of {asked}: the body is not {asked}'s"
    );
    assert_eq!(
        got.headers.get("etag").map(String::as_str),
        Some(want_etag),
        "{what} of {asked}: the ETag is not {asked}'s"
    );
}

async fn get_case(seeded: &str, asked: &str) {
    let dir = TempDir::new().unwrap();
    let h = harness(dir.path(), false).await;
    h.cache("GET", seeded, "", None).await;
    let (body, etag) = h.mock.object(asked);
    let got = h.send("GET", asked, "", None).await;
    assert_eq!(got.status, StatusCode::OK);
    assert_own_object(asked, &got, &body, &etag, "GET");
}

#[tokio::test]
async fn get_of_the_long_key_is_never_served_the_short_keys_cached_object() {
    get_case(SHORT, &long_key()).await;
}

#[tokio::test]
async fn get_of_the_short_key_is_never_served_the_long_keys_cached_object() {
    get_case(&long_key(), SHORT).await;
}

async fn range_case(seeded: &str, asked: &str) {
    let dir = TempDir::new().unwrap();
    let h = harness(dir.path(), false).await;
    h.cache("GET", seeded, "", Some("bytes=0-99")).await;
    let (body, etag) = h.mock.object(asked);
    let got = h.send("GET", asked, "", Some("bytes=0-99")).await;
    assert_eq!(got.status, StatusCode::PARTIAL_CONTENT);
    assert_own_object(asked, &got, &body[..100], &etag, "Range GET");
}

#[tokio::test]
async fn range_get_of_the_long_key_is_never_served_the_short_keys_cached_bytes() {
    range_case(SHORT, &long_key()).await;
}

#[tokio::test]
async fn range_get_of_the_short_key_is_never_served_the_long_keys_cached_bytes() {
    range_case(&long_key(), SHORT).await;
}

async fn head_case(seeded: &str, asked: &str) {
    let dir = TempDir::new().unwrap();
    let h = harness(dir.path(), false).await;
    h.cache("GET", seeded, "", None).await;
    h.cache("HEAD", seeded, "", None).await;
    let (body, etag) = h.mock.object(asked);
    let got = h.send("HEAD", asked, "", None).await;
    assert_eq!(got.status, StatusCode::OK);
    assert!(
        got.reached_s3,
        "HEAD of {asked}: answered from the cache with etag {:?}",
        got.headers.get("etag")
    );
    assert_eq!(
        got.headers.get("etag").map(String::as_str),
        Some(etag.as_str())
    );
    assert_eq!(
        got.headers.get("content-length").map(String::as_str),
        Some(body.len().to_string().as_str())
    );
}

#[tokio::test]
async fn head_of_the_long_key_is_never_answered_with_the_short_keys_headers() {
    head_case(SHORT, &long_key()).await;
}

#[tokio::test]
async fn head_of_the_short_key_is_never_answered_with_the_long_keys_headers() {
    head_case(&long_key(), SHORT).await;
}

async fn part_case(seeded: &str, asked: &str) {
    let dir = TempDir::new().unwrap();
    let h = harness(dir.path(), false).await;
    h.cache("GET", seeded, "partNumber=1", None).await;
    let (body, etag) = h.mock.object(asked);
    let got = h.send("GET", asked, "partNumber=1", None).await;
    assert_eq!(got.status, StatusCode::PARTIAL_CONTENT);
    assert_own_object(asked, &got, &body[..PART], &etag, "Part GET");
}

#[tokio::test]
async fn part_get_of_the_long_key_is_never_served_the_short_keys_cached_part() {
    part_case(SHORT, &long_key()).await;
}

#[tokio::test]
async fn part_get_of_the_short_key_is_never_served_the_long_keys_cached_part() {
    part_case(&long_key(), SHORT).await;
}

#[tokio::test]
async fn an_ordinary_key_is_still_a_hit() {
    let dir = TempDir::new().unwrap();
    let h = harness(dir.path(), false).await;
    let (body, _) = h.mock.object("plain.bin");
    let hit = h.cache("GET", "plain.bin", "", None).await;
    assert!(!hit.reached_s3);
    assert_eq!(hit.body, body);
    let hit = h.cache("GET", "plain.bin", "", Some("bytes=0-99")).await;
    assert!(!hit.reached_s3);
    assert_eq!(hit.body.as_ref(), &body[..100]);
}

/// With `cache.trust_unverified_ranges` on, a listing with no file identity (what every 2.x
/// release wrote) is served without a check of its file. The other key's fill renames its file
/// over the shared path. The listing must then be refused, not served with the other key's
/// bytes. The state is built from two real fills: the short key's listing in one cache with its
/// identity removed, as a 2.x writer left it, and the long key's file from a second cache copied
/// over the shared path, as its fill's rename leaves it.
#[tokio::test]
async fn an_unverified_listing_whose_file_two_keys_share_is_refused() {
    const SPEC: &str = "bytes=1000-1099";
    let short_dir = TempDir::new().unwrap();
    let long_dir = TempDir::new().unwrap();
    let rel = {
        let h = harness(short_dir.path(), true).await;
        h.cache("GET", SHORT, "", Some(SPEC)).await;
        let doc = h.document_for(SHORT).expect("the short key's .meta");
        doc["ranges"]
            .as_array()
            .and_then(|r| r.iter().find(|r| r["start"] == 1000))
            .and_then(|r| r["file_path"].as_str())
            .expect("a listing for 1000-1099")
            .to_string()
    };
    {
        let h = harness(long_dir.path(), true).await;
        h.cache("GET", &long_key(), "", Some(SPEC)).await;
    }
    let short_bin = short_dir.path().join("ranges").join(&rel);
    let long_bin = long_dir.path().join("ranges").join(&rel);
    assert!(
        long_bin.exists(),
        "PRECONDITION: the long key's fill wrote the same range file name ({})",
        rel
    );
    assert_eq!(
        std::fs::metadata(&short_bin).unwrap().len(),
        std::fs::metadata(&long_bin).unwrap().len(),
        "PRECONDITION: the two files are one length, so no size check refuses the listing"
    );
    // The short key's listing as a 2.x writer left it: no file identity.
    let meta_path = walkdir::WalkDir::new(short_dir.path().join("metadata"))
        .into_iter()
        .filter_map(|e| e.ok())
        .find(|e| e.path().extension().is_some_and(|x| x == "meta"))
        .expect("the .meta")
        .path()
        .to_path_buf();
    let mut doc: serde_json::Value =
        serde_json::from_str(&std::fs::read_to_string(&meta_path).unwrap()).unwrap();
    for r in doc["ranges"].as_array_mut().unwrap() {
        r.as_object_mut().unwrap().remove("file_identity");
    }
    std::fs::write(&meta_path, serde_json::to_vec(&doc).unwrap()).unwrap();
    std::fs::copy(&long_bin, &short_bin).unwrap();

    let h = harness(short_dir.path(), true).await;
    let (body, etag) = h.mock.object(SHORT);
    let got = h.send("GET", SHORT, "", Some(SPEC)).await;
    assert_eq!(got.status, StatusCode::PARTIAL_CONTENT);
    assert_own_object(
        SHORT,
        &got,
        &body[1000..1100],
        &etag,
        "Range GET (unverified listing)",
    );
}
