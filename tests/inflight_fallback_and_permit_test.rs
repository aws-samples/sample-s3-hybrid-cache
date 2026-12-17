//! A partly cached range, a whole object served from the cache, and a `page_widening` read the
//! in-flight ceiling cannot hold.
//!
//! The merged range of a partly cached GET and a whole object served from the cache hold their
//! `server.max_concurrent_requests` permit until hyper has sent the body, as the permit's
//! contract says; 3.0.8 released both when the handler returned. A widened read whose Page the
//! in-flight ceiling refuses (the ceiling below `page_size`, or momentarily full) is served as
//! the client sent it, by the un-widened range path, and counted in
//! `inflight_memory.page_widening_served_unwidened_total`; 3.1.0 before this answered it
//! `503 SlowDown`. Driven through a real `HttpProxy` and `S3Client` in front of a loopback
//! origin that records the `Range` of every GET it receives.
//!
//! Vacuity traps, guarded in every test:
//! - The permit assertions read the proxy's own semaphore, `max_concurrent_requests` minus its
//!   available permits, sampled eight times while the client has read only the response head
//!   and after the handler has returned (the head is on the wire); a permit released when the
//!   handler returns reads 0 in every sample. The stalled body (8 MiB) is far larger than
//!   hyper's write queue plus both socket buffers (the client's receive buffer is 16 KiB), so
//!   it cannot complete while the client stalls; the test then drains it, compares every byte
//!   with the object and waits for the figure to return to 0.
//! - Each permit test asserts the path under test served it: the merge fetched the hole from
//!   the origin, and the whole-object read reached the origin with no request at all.
//! - Each fallback test asserts the origin received the client's own range and not a Page,
//!   that `page_cache.widened_requests` and the ledger's `rejected_total` (the fallback is not
//!   a shed) did not move, and that the counter moved by exactly one; the momentarily-full test then frees the ceiling and shows the same proxy widening the
//!   next read to its Page, so the rule was in force. The counter is process-wide, so the tests
//!   that read it hold `COUNTER_LOCK`.
//! - The known-size test asserts the fixture learned the object's size before its read, and that
//!   the origin received a fetch from the Page's start rather than the client's own range, with
//!   `widened_requests` up by one and the fallback counter unmoved.

#[path = "common/proxy_rig.rs"]
mod proxy_rig;
use bytes::Bytes;
use http_body_util::{BodyExt, Full};
use hyper::body::Incoming;
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper::{Method, Request, Response, StatusCode};
use hyper_util::rt::TokioIo;
use s3_proxy::cache::{CacheEvictionAlgorithm, CacheManager};
use s3_proxy::cache_types::RangeLookupPurpose;
use s3_proxy::config::{Config, UpstreamOverrideConfig, UpstreamScheme};
use s3_proxy::disk_cache::DiskCacheManager;
use s3_proxy::http_proxy::HttpProxy;
use s3_proxy::inflight_ledger::InflightLedger;
use s3_proxy::inflight_tracker::InFlightTracker;
use s3_proxy::metrics::MetricsManager;
use s3_proxy::range_handler::RangeHandler;
use s3_proxy::s3_client::S3Client;
use s3_proxy::S3ClientApi;
use std::net::SocketAddr;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tempfile::TempDir;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{oneshot, Semaphore};

const MIB: usize = 1024 * 1024;
const PATH: &str = "/bucket/bl-object.bin";
/// Bound on one request or one wait.
const STEP: Duration = Duration::from_secs(30);
/// A widening rule with 16 MiB Pages.
const WIDENING_RULE: &str =
    r#"{"rules":[{"pattern":"**","page_widening":true,"page_size":16777216,"get_ttl":"1h"}]}"#;

/// What the origin received.
#[derive(Default)]
struct OriginState {
    object: Bytes,
    /// The `Range` header of each GET, in order (`None` for none).
    gets: Vec<Option<String>>,
}

/// A loopback origin holding one object at every path. Clone shares state.
#[derive(Clone, Default)]
struct Origin(Arc<Mutex<OriginState>>);

/// `bytes=A-B`, `bytes=A-` and `bytes=-N` against a known length.
fn parse_range(spec: &str, total: usize) -> Option<(usize, usize)> {
    let spec = spec.trim().strip_prefix("bytes=")?;
    let (first, last) = spec.split_once('-')?;
    let (start, end) = match (first.trim().is_empty(), last.trim().is_empty()) {
        (false, false) => (
            first.trim().parse::<usize>().ok()?,
            last.trim().parse::<usize>().ok()?.min(total - 1),
        ),
        (false, true) => (first.trim().parse::<usize>().ok()?, total - 1),
        (true, false) => (
            total.saturating_sub(last.trim().parse::<usize>().ok()?),
            total - 1,
        ),
        (true, true) => return None,
    };
    (start < total && start <= end).then_some((start, end))
}

impl Origin {
    fn gets(&self) -> Vec<Option<String>> {
        self.0.lock().unwrap().gets.clone()
    }
    async fn handle(self, req: Request<Incoming>) -> Result<Response<Full<Bytes>>, hyper::Error> {
        let method = req.method().clone();
        let range = req
            .headers()
            .get("range")
            .and_then(|v| v.to_str().ok())
            .map(str::to_string);
        let _ = req.into_body().collect().await?;
        let object = {
            let mut st = self.0.lock().unwrap();
            if method == Method::GET {
                st.gets.push(range.clone());
            }
            st.object.clone()
        };
        let total = object.len();
        let (status, body, content_range) = match range.as_deref().map(|r| parse_range(r, total)) {
            Some(Some((start, end))) => (
                StatusCode::PARTIAL_CONTENT,
                object.slice(start..=end),
                Some(format!("bytes {}-{}/{}", start, end, total)),
            ),
            Some(None) => {
                return Ok(Response::builder()
                    .status(StatusCode::RANGE_NOT_SATISFIABLE)
                    .header("content-range", format!("bytes */{}", total))
                    .header("content-length", "0")
                    .body(Full::new(Bytes::new()))
                    .unwrap())
            }
            None => (StatusCode::OK, object, None),
        };
        let mut builder = Response::builder()
            .status(status)
            .header("content-length", body.len().to_string())
            .header("etag", "\"bl-etag\"")
            .header("last-modified", "Wed, 01 Jan 2025 00:00:00 GMT")
            .header("content-type", "application/octet-stream")
            .header("accept-ranges", "bytes");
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
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind origin");
        let addr = listener.local_addr().unwrap();
        let (tx, mut rx) = oneshot::channel::<()>();
        tokio::spawn(async move {
            loop {
                tokio::select! {
                    accept = listener.accept() => {
                        let Ok((stream, _)) = accept else { break };
                        let serving = self.clone();
                        tokio::spawn(async move {
                            let service = service_fn(move |req| serving.clone().handle(req));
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

/// A proxy on loopback in front of an [`Origin`], with its own ledger.
struct Proxy {
    _dir: TempDir,
    origin: Origin,
    object: Bytes,
    host: String,
    addr: SocketAddr,
    ledger: Arc<InflightLedger>,
    disk: Arc<tokio::sync::RwLock<DiskCacheManager>>,
    cache_manager: Arc<CacheManager>,
    /// The proxy's `server.max_concurrent_requests` semaphore and its size.
    semaphore: Arc<Semaphore>,
    max_concurrent: usize,
    metrics: Arc<tokio::sync::RwLock<MetricsManager>>,
    _origin_shutdown: oneshot::Sender<()>,
    _proxy_shutdown: oneshot::Sender<()>,
}

impl Proxy {
    /// `ceiling` is `server.max_inflight_buffer_bytes`; `rules` is the `cache_rules.json` text.
    async fn new(ceiling: u64, object_len: usize, rules: Option<&str>) -> Proxy {
        let _ = rustls::crypto::ring::default_provider().install_default();
        let object = proxy_rig::object_bytes(object_len);
        let origin = Origin::default();
        origin.0.lock().unwrap().object = object.clone();
        let (origin_addr, origin_shutdown) = origin.clone().spawn().await;
        let host = format!("127.0.0.1:{}", origin_addr.port());
        let dir = TempDir::new().unwrap();
        if let Some(rules) = rules {
            std::fs::write(dir.path().join("cache_rules.json"), rules).unwrap();
        }
        let mut config = Config::default();
        config.cache.cache_dir = dir.path().to_path_buf();
        config.cache.read_cache_enabled = true;
        config.cache.download_coordination.enabled = false;
        config.cache.get_ttl = Duration::from_secs(3600);
        config.cache.head_ttl = Duration::from_secs(3600);
        config.cache.bucket_settings_staleness_threshold = Duration::ZERO;
        config.server.max_inflight_buffer_bytes = ceiling;
        config.connection_pool.upstream_overrides.insert(
            host.clone(),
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
        let ledger = Arc::new(InflightLedger::new(ceiling));
        let s3_client: Arc<dyn S3ClientApi + Send + Sync> = Arc::new(
            S3Client::new(&config.connection_pool, None)
                .expect("s3 client")
                .with_inflight_ledger(Arc::clone(&ledger)),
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
        let semaphore = Arc::clone(&request_semaphore);
        let max_concurrent = config.server.max_concurrent_requests;
        let metrics = Arc::new(tokio::sync::RwLock::new(MetricsManager::new()));
        let serve_metrics = Arc::clone(&metrics);
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind proxy");
        let addr = listener.local_addr().unwrap();
        let (proxy_shutdown, mut rx) = oneshot::channel::<()>();
        let serve_cache_manager = Arc::clone(&cache_manager);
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
                        let metrics = Arc::clone(&serve_metrics);
                        tokio::spawn(async move {
                            let service = service_fn(move |req: Request<Incoming>| {
                                let config = Arc::clone(&config);
                                let cache_manager = Arc::clone(&cache_manager);
                                let range_handler = Arc::clone(&range_handler);
                                let s3_client = Arc::clone(&s3_client);
                                let inflight_tracker = Arc::clone(&inflight_tracker);
                                let request_semaphore = Arc::clone(&request_semaphore);
                                let metrics = Arc::clone(&metrics);
                                let inflight_ledger = s3_client.get_inflight_ledger();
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
        Proxy {
            _dir: dir,
            origin,
            object,
            host,
            addr,
            ledger,
            disk,
            cache_manager,
            semaphore,
            max_concurrent,
            metrics,
            _origin_shutdown: origin_shutdown,
            _proxy_shutdown: proxy_shutdown,
        }
    }

    /// A signed GET of [`PATH`] with `range`: status, `Retry-After`, body.
    async fn get(&self, range: &str) -> (StatusCode, Option<String>, Bytes) {
        let fut = async {
            let stream = TcpStream::connect(self.addr).await.expect("connect");
            let (mut sender, conn) = hyper::client::conn::http1::handshake(TokioIo::new(stream))
                .await
                .expect("handshake");
            tokio::spawn(async move {
                let _ = conn.await;
            });
            let request = Request::builder()
                .method("GET")
                .uri(PATH)
                .header("host", self.host.as_str())
                .header("authorization", proxy_rig::AUTH)
                .header("range", range)
                .body(Full::new(Bytes::new()))
                .unwrap();
            let resp = sender.send_request(request).await.expect("proxy request");
            let status = resp.status();
            let retry_after = resp
                .headers()
                .get("retry-after")
                .and_then(|v| v.to_str().ok())
                .map(str::to_string);
            let body = resp.into_body().collect().await.expect("body").to_bytes();
            (status, retry_after, body)
        };
        tokio::time::timeout(STEP, fut)
            .await
            .unwrap_or_else(|_| panic!("GET {range} timed out"))
    }

    /// Cache `start..=end` through a ranged GET that misses, and wait until the `.meta` lists it.
    async fn seed_range(&self, start: usize, end: usize) {
        let (status, _, body) = self.get(&format!("bytes={}-{}", start, end)).await;
        assert_eq!(
            status,
            StatusCode::PARTIAL_CONTENT,
            "fixture: seeding {start}-{end}"
        );
        assert_eq!(
            body,
            self.object.slice(start..=end),
            "fixture: seeding {start}-{end}"
        );
        let cache_key = CacheManager::generate_cache_key(PATH, None);
        let until = tokio::time::Instant::now() + STEP;
        loop {
            let found = self
                .disk
                .read()
                .await
                .find_cached_ranges(
                    &cache_key,
                    start as u64,
                    end as u64,
                    None,
                    RangeLookupPurpose::FreshServe,
                )
                .await
                .map(|o| {
                    o.ranges
                        .iter()
                        .any(|r| r.start == start as u64 && r.end == end as u64)
                })
                .unwrap_or(false);
            let folded = self
                .cache_manager
                .get_metadata_from_disk(&cache_key)
                .await
                .ok()
                .flatten()
                .is_some_and(|m| {
                    m.ranges
                        .iter()
                        .any(|r| r.start == start as u64 && r.end == end as u64)
                });
            if found && folded {
                break;
            }
            assert!(
                tokio::time::Instant::now() < until,
                "fixture: {start}-{end} not listed within {STEP:?}"
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        self.wait_reserved(0, "fixture: the seeding GET's reservations to end")
            .await;
    }

    async fn wait_reserved(&self, want: u64, what: &str) {
        let until = tokio::time::Instant::now() + STEP;
        while self.ledger.reserved_bytes() != want {
            assert!(
                tokio::time::Instant::now() < until,
                "{what}: reserved_bytes {} after {STEP:?}, waiting for {want}",
                self.ledger.reserved_bytes()
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }

    /// Send a GET of [`PATH`] with `range` (none for `None`) from a client with a 16 KiB receive
    /// buffer, read the response head only, and return the open stream, the body bytes read
    /// with the head, the status and the `content-length`.
    async fn stalled_get(&self, range: Option<&str>) -> (TcpStream, Vec<u8>, u16, usize) {
        let socket = tokio::net::TcpSocket::new_v4().expect("client socket");
        socket
            .set_recv_buffer_size(16 * 1024)
            .expect("pin the client receive buffer small");
        let mut stream = tokio::time::timeout(STEP, socket.connect(self.addr))
            .await
            .expect("connect timed out")
            .expect("connect");
        let range_line = range.map_or(String::new(), |r| format!("range: {r}\r\n"));
        let request = format!(
            "GET {PATH} HTTP/1.1\r\nhost: {}\r\nauthorization: {}\r\n{range_line}\r\n",
            self.host,
            proxy_rig::AUTH
        );
        stream.write_all(request.as_bytes()).await.expect("write");
        let mut buf = Vec::new();
        let mut chunk = [0u8; 8192];
        let head_end = loop {
            let n = tokio::time::timeout(STEP, stream.read(&mut chunk))
                .await
                .expect("response head timed out")
                .expect("read head");
            assert!(n > 0, "connection closed before the response head");
            buf.extend_from_slice(&chunk[..n]);
            if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
                break pos + 4;
            }
        };
        let head = String::from_utf8_lossy(&buf[..head_end]).to_lowercase();
        let status = head
            .split_whitespace()
            .nth(1)
            .and_then(|s| s.parse().ok())
            .expect("status in the response head");
        let content_length = head
            .lines()
            .find_map(|l| l.strip_prefix("content-length:"))
            .and_then(|v| v.trim().parse().ok())
            .unwrap_or(0);
        (stream, buf[head_end..].to_vec(), status, content_length)
    }
}

/// Read the rest of a stalled body and return it whole.
async fn drain(mut stream: TcpStream, mut body: Vec<u8>, len: usize) -> Bytes {
    let mut chunk = vec![0u8; 64 * 1024];
    while body.len() < len {
        let n = tokio::time::timeout(STEP, stream.read(&mut chunk))
            .await
            .expect("drain timed out")
            .expect("drain");
        assert!(n > 0, "connection closed before the body completed");
        body.extend_from_slice(&chunk[..n]);
    }
    Bytes::from(body)
}

/// The counter tests read a process-wide figure; one at a time under plain `cargo test`.
static COUNTER_LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

impl Proxy {
    /// Permits of `server.max_concurrent_requests` held now.
    fn permits_held(&self) -> usize {
        self.max_concurrent - self.semaphore.available_permits()
    }

    /// `permits_held` sampled eight times over about 1.5 s, after 0.5 s.
    async fn permit_samples(&self) -> Vec<usize> {
        tokio::time::sleep(Duration::from_millis(500)).await;
        let mut samples = Vec::new();
        for _ in 0..8 {
            samples.push(self.permits_held());
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
        samples
    }

    async fn wait_permits(&self, want: usize, what: &str) {
        let until = tokio::time::Instant::now() + STEP;
        while self.permits_held() != want {
            assert!(
                tokio::time::Instant::now() < until,
                "{what}: permits_held {} after {STEP:?}, waiting for {want}",
                self.permits_held()
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }

    /// A `/metrics` figure by its JSON path, `None` when the payload has no such field.
    async fn metric(&self, section: &str, field: &str) -> Option<u64> {
        let metrics = self.metrics.read().await.collect_metrics().await;
        serde_json::to_value(&metrics).expect("metrics serialise")[section][field].as_u64()
    }

    /// Cache the whole object through a no-`Range` GET that misses, and wait until it is listed.
    async fn seed_whole_object(&self) {
        let (status, _, body) = self.get_no_range().await;
        assert_eq!(status, StatusCode::OK, "fixture: seeding the whole object");
        assert_eq!(body, self.object, "fixture: seeding the whole object");
        let cache_key = CacheManager::generate_cache_key(PATH, None);
        let last = self.object.len() as u64 - 1;
        let until = tokio::time::Instant::now() + STEP;
        loop {
            let folded = self
                .cache_manager
                .get_metadata_from_disk(&cache_key)
                .await
                .ok()
                .flatten()
                .is_some_and(|m| m.ranges.iter().any(|r| r.start == 0 && r.end == last));
            if folded {
                break;
            }
            assert!(
                tokio::time::Instant::now() < until,
                "fixture: the whole object not listed within {STEP:?}"
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        self.wait_reserved(0, "fixture: the seeding GET's reservations to end")
            .await;
    }

    /// A signed GET of [`PATH`] with no `Range`: status, `Retry-After`, body.
    async fn get_no_range(&self) -> (StatusCode, Option<String>, Bytes) {
        let fut = async {
            let stream = TcpStream::connect(self.addr).await.expect("connect");
            let (mut sender, conn) = hyper::client::conn::http1::handshake(TokioIo::new(stream))
                .await
                .expect("handshake");
            tokio::spawn(async move {
                let _ = conn.await;
            });
            let request = Request::builder()
                .method("GET")
                .uri(PATH)
                .header("host", self.host.as_str())
                .header("authorization", proxy_rig::AUTH)
                .body(Full::new(Bytes::new()))
                .unwrap();
            let resp = sender.send_request(request).await.expect("proxy request");
            let status = resp.status();
            let retry_after = resp
                .headers()
                .get("retry-after")
                .and_then(|v| v.to_str().ok())
                .map(str::to_string);
            let body = resp.into_body().collect().await.expect("body").to_bytes();
            (status, retry_after, body)
        };
        tokio::time::timeout(STEP, fut)
            .await
            .unwrap_or_else(|_| panic!("GET with no Range timed out"))
    }
}

/// A stalled request for `range` on `proxy`, answered `status` with `expected`: one permit held
/// in every sample while the client stalls, then the drained body and no permit after it.
async fn assert_permit_held_until_sent(
    proxy: &Proxy,
    range: Option<&str>,
    status: u16,
    expected: Bytes,
    what: &str,
) {
    proxy
        .wait_permits(
            0,
            &format!("fixture: {what}: no permit held before the request"),
        )
        .await;
    let (stream, leftover, got_status, content_length) = proxy.stalled_get(range).await;
    assert_eq!(
        (got_status, content_length),
        (status, expected.len()),
        "fixture: {what}: the stalled request's status and length"
    );
    let samples = proxy.permit_samples().await;
    assert!(
        samples.iter().all(|&s| s == 1),
        "{what}: WHILE THE CLIENT STALLED MID-BODY, permits_held READ {samples:?}, NOT 1 THROUGHOUT"
    );
    let body = drain(stream, leftover, content_length).await;
    assert!(
        body == expected,
        "{what}: the drained body is not the object's bytes"
    );
    proxy
        .wait_permits(
            0,
            &format!("{what}: the permit to end once the body was sent"),
        )
        .await;
}

/// The merged range of a partly cached GET holds its request permit until hyper has sent it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_merged_range_holds_its_request_permit_until_it_is_sent() {
    let proxy = Proxy::new(64 * MIB as u64, 9 * MIB, None).await;
    proxy.seed_range(0, MIB - 1).await;
    proxy.seed_range(7 * MIB, 8 * MIB - 1).await;
    let gets = proxy.origin.gets().len();
    let expected = proxy.object.slice(0..8 * MIB);
    assert_permit_held_until_sent(&proxy, Some("bytes=0-8388607"), 206, expected, "merge").await;
    // The hole, consolidated with the cached extent after it under the default gap threshold.
    assert!(
        proxy.origin.gets()[gets..].iter().any(|g| g
            .as_deref()
            .is_some_and(|r| r.starts_with(&format!("bytes={}-", MIB)))),
        "fixture: the merge did not fetch the hole: {:?}",
        proxy.origin.gets()
    );
}

/// A whole object served from the cache for a GET with no `Range` holds its request permit
/// until hyper has sent it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_whole_object_served_from_the_cache_holds_its_request_permit_until_it_is_sent() {
    let proxy = Proxy::new(64 * MIB as u64, 8 * MIB, None).await;
    proxy.seed_whole_object().await;
    let gets = proxy.origin.gets().len();
    let expected = proxy.object.clone();
    assert_permit_held_until_sent(&proxy, None, 200, expected, "whole object").await;
    assert_eq!(
        proxy.origin.gets()[gets..].to_vec(),
        Vec::<Option<String>>::new(),
        "fixture: the whole object was not served from the cache"
    );
}

/// A widened read under a ceiling below `page_size` (8 MiB against 16 MiB Pages): byte-exact
/// answers to the client's own range, fetched as the client sent it, and counted.
async fn assert_served_unwidened(proxy: &Proxy, range: &str, expected: Bytes, what: &str) {
    let gets = proxy.origin.gets().len();
    let widened = proxy.metric("page_cache", "widened_requests").await;
    let before = proxy
        .metric("inflight_memory", "page_widening_served_unwidened_total")
        .await;
    let rejected = proxy.ledger.rejected_total();
    let (status, _, body) = proxy.get(range).await;
    let after = proxy
        .metric("inflight_memory", "page_widening_served_unwidened_total")
        .await;
    assert_eq!(
        (
            status,
            body == expected,
            proxy.origin.gets()[gets..].to_vec(),
            proxy.metric("page_cache", "widened_requests").await == widened,
            after.zip(before).map(|(a, b)| a - b),
            proxy.ledger.rejected_total() - rejected,
        ),
        (
            StatusCode::PARTIAL_CONTENT,
            true,
            vec![Some(range.to_string())],
            true,
            Some(1),
            0,
        ),
        "{what}: (status, byte-exact, GETs at the origin, widened_requests unmoved, \
         page_widening_served_unwidened_total delta, rejected_total delta)"
    );
}

/// A size-unknown suffix under a ceiling below `page_size` is served unwidened.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_widened_suffix_under_a_ceiling_below_page_size_is_served_unwidened() {
    let _lock = COUNTER_LOCK.lock().await;
    let proxy = Proxy::new(8 * MIB as u64, 32 * MIB, Some(WIDENING_RULE)).await;
    let expected = proxy.object.slice(31 * MIB..);
    assert_served_unwidened(&proxy, "bytes=-1048576", expected, "suffix below page_size").await;
}

/// An absolute range under a ceiling below `page_size` is served unwidened.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_widened_page_under_a_ceiling_below_page_size_is_served_unwidened() {
    let _lock = COUNTER_LOCK.lock().await;
    let proxy = Proxy::new(8 * MIB as u64, 32 * MIB, Some(WIDENING_RULE)).await;
    let expected = proxy.object.slice(0..MIB);
    assert_served_unwidened(&proxy, "bytes=0-1048575", expected, "page below page_size").await;
}

/// With the ceiling momentarily full, a widened suffix and a widened absolute range are served
/// unwidened; once the ceiling has room, the same proxy widens the next read to its Page.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn widened_reads_while_the_ceiling_is_full_are_served_unwidened() {
    let _lock = COUNTER_LOCK.lock().await;
    let proxy = Proxy::new(64 * MIB as u64, 32 * MIB, Some(WIDENING_RULE)).await;
    let hold = proxy
        .ledger
        .try_reserve(60 * MIB as u64)
        .expect("fixture: hold 60 MiB of the 64 MiB ceiling");
    assert_served_unwidened(
        &proxy,
        "bytes=-1048576",
        proxy.object.slice(31 * MIB..),
        "suffix, ceiling full",
    )
    .await;
    assert_served_unwidened(
        &proxy,
        "bytes=0-1048575",
        proxy.object.slice(0..MIB),
        "page, ceiling full",
    )
    .await;
    drop(hold);
    proxy
        .wait_reserved(
            0,
            "fixture: the hold and the fallbacks' reservations to end",
        )
        .await;
    // A read in the second Page (16-32 MiB), whose cached tail is the suffix served above: the
    // Page's missing bytes are fetched from the Page's start, not from the client's 17 MiB.
    let gets = proxy.origin.gets().len();
    let (status, _, body) = proxy.get("bytes=17825792-18874367").await;
    let fetched = proxy.origin.gets()[gets..].to_vec();
    assert_eq!(
        (
            status,
            body == proxy.object.slice(17 * MIB..18 * MIB),
            fetched.len() == 1
                && fetched[0]
                    .as_deref()
                    .is_some_and(|r| r.starts_with("bytes=16777216-")),
        ),
        (StatusCode::PARTIAL_CONTENT, true, true),
        "fixture: with the ceiling free, the rule widens a read to its Page: GETs {fetched:?}"
    );
}

/// Under a rule whose `page_size` (16 MiB) exceeds the ceiling (8 MiB), a read of an object of
/// known size whose Page, cut short at the object's end (4 MiB), fits under the ceiling is still
/// widened: the reservation is the clamped Page, not `page_size`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_known_size_page_that_fits_under_the_ceiling_is_still_widened() {
    let _lock = COUNTER_LOCK.lock().await;
    let proxy = Proxy::new(8 * MIB as u64, 4 * MIB, Some(WIDENING_RULE)).await;
    // The seeding read's size is unknown, so its 16 MiB Page does not fit and it is served
    // unwidened; its answer teaches the cache the object's size.
    proxy.seed_range(3 * MIB, 4 * MIB - 1).await;
    let cache_key = CacheManager::generate_cache_key(PATH, None);
    let size = proxy
        .cache_manager
        .get_metadata_from_disk(&cache_key)
        .await
        .ok()
        .flatten()
        .map(|m| m.object_metadata.content_length);
    assert_eq!(
        size,
        Some(4 * MIB as u64),
        "fixture: the object's size is known before the read"
    );
    let gets = proxy.origin.gets().len();
    let widened = proxy.metric("page_cache", "widened_requests").await;
    let before = proxy
        .metric("inflight_memory", "page_widening_served_unwidened_total")
        .await;
    let (status, _, body) = proxy.get("bytes=0-1048575").await;
    let fetched = proxy.origin.gets()[gets..].to_vec();
    let after = proxy
        .metric("inflight_memory", "page_widening_served_unwidened_total")
        .await;
    assert_eq!(
        (
            status,
            body == proxy.object.slice(0..MIB),
            fetched.len() == 1
                && fetched[0]
                    .as_deref()
                    .is_some_and(|r| r.starts_with("bytes=0-") && r != "bytes=0-1048575"),
            proxy
                .metric("page_cache", "widened_requests")
                .await
                .zip(widened)
                .map(|(a, b)| a - b),
            after.zip(before).map(|(a, b)| a - b),
        ),
        (StatusCode::PARTIAL_CONTENT, true, true, Some(1), Some(0)),
        "known-size Page under the ceiling: (status, byte-exact, fetched from the Page's start, \
         widened_requests delta, page_widening_served_unwidened_total delta): GETs {fetched:?}"
    );
}
