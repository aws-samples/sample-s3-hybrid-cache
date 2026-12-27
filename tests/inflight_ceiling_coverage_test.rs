//! `server.max_inflight_buffer_bytes` on the read paths that fetch a range into memory: the
//! partial-cache merge, the size-unknown suffix widening and the widened Pages.
//!
//! Each such buffer holds a reservation from before it is filled until hyper has sent the
//! bytes built from it, and a merge whose buffer would pass the ceiling is answered
//! `503 SlowDown` with `Retry-After` before any request reaches the origin. A widened read whose
//! Page would pass it is served unwidened instead (`inflight_fallback_and_permit_test`). A merge
//! whose complete refetch fetches the same range again counts it once. A widened fetch the origin
//! answers `200` with the whole object, larger than the Page the read reserved, counts the
//! excess until it is sent, or is answered `503 SlowDown` when the excess does not fit. A
//! widened suffix whose answer does not cover the client's suffix, or whose body is shorter than
//! its `Content-Range`, drops that answer, uncached, before it fetches the client's own range. Driven
//! through a real `HttpProxy` and `S3Client` in front of a loopback origin that counts the
//! connections and the GET requests it receives. The origin answers `200` with the whole object
//! to a GET whose `If-Range` is not its current ETag, as S3 does, or to every GET once told to
//! ignore ranges.
//!
//! Vacuity traps, guarded in every test:
//! - The stall assertions read the ledger's live `reserved_bytes`, the figure `try_reserve`
//!   admits against, sampled repeatedly while the client has read only the response head; not
//!   `peak_reserved_bytes`, which a reservation dropped at hyper's first poll would still have
//!   raised.
//! - Every stalled body (8 MiB or 12 MiB) is far larger than hyper's write queue plus both
//!   socket buffers (the client's receive buffer is 16 KiB), so the body cannot complete, and
//!   the reservation drop honestly, while the client stalls. Each test then drains the body and
//!   compares every byte with the object, and waits for the figure to return to 0.
//! - Each test asserts the origin received the fetch the path under test makes (the hole, the
//!   widened suffix, the Page or the complete refetch), so a green cannot come from another
//!   path; the refusal test asserts the origin received nothing. It first
//!   closes the connections its seeding GETs left in the proxy's pool, so the request it refuses
//!   would need a new connection and a connection count of 0 is not a pooled connection's.
//! - The whole-object tests compare the ledger's live `reserved_bytes` with the length of the
//!   buffered body the client is receiving, not with the status or the bytes served. Each first
//!   asserts that the client is receiving the origin's `200` (an origin answering `206` would
//!   never reach the excess) and that the origin received the widened fetch, and each runs
//!   under a configured ceiling, without which the ledger reserves nothing.
//! - The Page and merge refusal tests compare the ledger's refusal count, which `try_reserve`
//!   raises when it refuses, not the status alone: a merge hole's refusal leaves the client's
//!   answer unchanged. Each first asserts the origin received the fetch it answers `200`.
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
/// [`WIDENING_RULE`] with conditions evaluated from the cache, so an `If-Range` matching the
/// cached ETag is widened and sent to the origin.
const MODE_B_WIDENING_RULE: &str = r#"{"rules":[{"pattern":"**","page_widening":true,"page_size":16777216,"get_ttl":"1h","evaluate_conditions_from_cache":true}]}"#;
/// The widened fetch of a size-unknown suffix under [`WIDENING_RULE`].
const PAGE_SUFFIX: &str = "bytes=-16777216";
/// The origin's ETag until [`Origin::replace`].
const ETAG: &str = "\"bl-etag\"";

/// What the origin received.
#[derive(Default)]
struct OriginState {
    object: Bytes,
    /// The current object's ETag.
    etag: String,
    /// Answer every GET `200` with the whole object, as an origin that ignores `Range` may.
    ignore_range: bool,
    /// `Some((len, claimed, delay))`: answer a GET of [`PAGE_SUFFIX`] `206` with the object's
    /// first `len` bytes under `Content-Range: bytes 0-<claimed - 1>/<total>`, and hold every
    /// other GET's answer back for `delay`. A `claimed` short of the object's end stops short of
    /// the end the suffix asks for; a `claimed` past `len` claims more than the body holds.
    uncovering_page_suffix: Option<(usize, usize, Duration)>,
    connections: usize,
    /// Connections accepted and not yet ended.
    live: usize,
    /// The `Range` header of each GET, in order (`None` for none).
    gets: Vec<Option<String>>,
}

/// A loopback origin holding one object at every path. Clone shares state; the `Notify`
/// closes every open connection ([`Origin::close_connections`]).
#[derive(Clone, Default)]
struct Origin(Arc<Mutex<OriginState>>, Arc<tokio::sync::Notify>);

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
    fn connections(&self) -> usize {
        self.0.lock().unwrap().connections
    }

    fn gets(&self) -> Vec<Option<String>> {
        self.0.lock().unwrap().gets.clone()
    }

    /// Overwrite the object: later GETs see `object` under `etag`.
    fn replace(&self, object: Bytes, etag: &str) {
        let mut st = self.0.lock().unwrap();
        st.object = object;
        st.etag = etag.to_string();
    }

    /// Answer every later GET `200` with the whole object.
    fn ignore_ranges(&self) {
        self.0.lock().unwrap().ignore_range = true;
    }
    /// Close every open connection, wait until each has ended, then give the proxy's pool time
    /// to see the close, so the proxy's next request to the origin needs a new connection.
    async fn close_connections(&self) {
        self.1.notify_waiters();
        let until = tokio::time::Instant::now() + STEP;
        loop {
            let live = self.0.lock().unwrap().live;
            if live == 0 {
                break;
            }
            assert!(
                tokio::time::Instant::now() < until,
                "fixture: {live} origin connections still open after {STEP:?}"
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        tokio::time::sleep(Duration::from_millis(500)).await;
    }

    async fn handle(self, req: Request<Incoming>) -> Result<Response<Full<Bytes>>, hyper::Error> {
        let method = req.method().clone();
        let range = req
            .headers()
            .get("range")
            .and_then(|v| v.to_str().ok())
            .map(str::to_string);
        let if_range = req
            .headers()
            .get("if-range")
            .and_then(|v| v.to_str().ok())
            .map(str::to_string);
        let _ = req.into_body().collect().await?;
        let (object, etag, range, uncovering) = {
            let mut st = self.0.lock().unwrap();
            if method == Method::GET {
                st.gets.push(range.clone());
            }
            // An `If-Range` that is not the current ETag turns the Range off (RFC 9110 13.1.5).
            let whole = st.ignore_range || if_range.is_some_and(|v| v != st.etag);
            (
                st.object.clone(),
                st.etag.clone(),
                range.filter(|_| !whole),
                st.uncovering_page_suffix,
            )
        };
        let total = object.len();
        let uncovering_len = uncovering
            .filter(|_| range.as_deref() == Some(PAGE_SUFFIX))
            .map(|(len, claimed, _)| (len, claimed));
        if let (Some((_, _, delay)), None) = (uncovering, uncovering_len) {
            if method == Method::GET {
                tokio::time::sleep(delay).await;
            }
        }
        let parsed = range.as_deref().map(|r| parse_range(r, total));
        let (status, body, content_range) = match (uncovering_len, parsed) {
            (Some((len, claimed)), _) => (
                StatusCode::PARTIAL_CONTENT,
                object.slice(..len),
                Some(format!("bytes 0-{}/{}", claimed - 1, total)),
            ),
            (None, Some(Some((start, end)))) => (
                StatusCode::PARTIAL_CONTENT,
                object.slice(start..=end),
                Some(format!("bytes {}-{}/{}", start, end, total)),
            ),
            (None, Some(None)) => {
                return Ok(Response::builder()
                    .status(StatusCode::RANGE_NOT_SATISFIABLE)
                    .header("content-range", format!("bytes */{}", total))
                    .header("content-length", "0")
                    .body(Full::new(Bytes::new()))
                    .unwrap())
            }
            (None, None) => (StatusCode::OK, object, None),
        };
        let mut builder = Response::builder()
            .status(status)
            .header("content-length", body.len().to_string())
            .header("etag", etag)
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
                        {
                            let mut state = self.0.lock().unwrap();
                            state.connections += 1;
                            state.live += 1;
                        }
                        let origin = self.clone();
                        tokio::spawn(async move {
                            let serving = origin.clone();
                            let service = service_fn(move |req| serving.clone().handle(req));
                            tokio::select! {
                                _ = http1::Builder::new()
                                    .serve_connection(TokioIo::new(stream), service) => {}
                                _ = origin.1.notified() => {}
                            }
                            origin.0.lock().unwrap().live -= 1;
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
    _origin_shutdown: oneshot::Sender<()>,
    _proxy_shutdown: oneshot::Sender<()>,
}

impl Proxy {
    /// `ceiling` is `server.max_inflight_buffer_bytes`; `rules` is the `cache_rules.json` text.
    async fn new(ceiling: u64, object_len: usize, rules: Option<&str>) -> Proxy {
        let _ = rustls::crypto::ring::default_provider().install_default();
        let object = proxy_rig::object_bytes(object_len);
        let origin = Origin::default();
        {
            let mut st = origin.0.lock().unwrap();
            st.object = object.clone();
            st.etag = ETAG.to_string();
        }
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
                                        request_semaphore, None, None, inflight_tracker,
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

    /// The range file of `start..=end`.
    async fn range_file(&self, start: usize, end: usize) -> std::path::PathBuf {
        let cache_key = CacheManager::generate_cache_key(PATH, None);
        self.disk
            .read()
            .await
            .get_new_range_file_path(&cache_key, start as u64, end as u64)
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

    /// Send a GET of [`PATH`] with `range`, and `if_range` as `If-Range` when given, from a
    /// client with a 16 KiB receive buffer, read the response head only, and return the open
    /// stream, the body bytes read with the head, the status and the `content-length`.
    async fn stalled_get(
        &self,
        range: &str,
        if_range: Option<&str>,
    ) -> (TcpStream, Vec<u8>, u16, usize) {
        let socket = tokio::net::TcpSocket::new_v4().expect("client socket");
        socket
            .set_recv_buffer_size(16 * 1024)
            .expect("pin the client receive buffer small");
        let mut stream = tokio::time::timeout(STEP, socket.connect(self.addr))
            .await
            .expect("connect timed out")
            .expect("connect");
        let if_range = if_range
            .map(|v| format!("if-range: {v}\r\n"))
            .unwrap_or_default();
        let request = format!(
            "GET {PATH} HTTP/1.1\r\nhost: {}\r\nauthorization: {}\r\nrange: {range}\r\n{if_range}\r\n",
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

    /// `reserved_bytes` sampled eight times over about 1.5 s, after 0.5 s.
    async fn samples_while_stalled(&self) -> Vec<u64> {
        tokio::time::sleep(Duration::from_millis(500)).await;
        let mut samples = Vec::new();
        for _ in 0..8 {
            samples.push(self.ledger.reserved_bytes());
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
        samples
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

/// A stalled request on `proxy` for `range`, whose response is `expected` and whose buffer is
/// `reserved` bytes: the figure while the client stalls, then the drained body and the figure
/// after it.
async fn assert_held_until_sent(
    proxy: &Proxy,
    range: &str,
    expected: Bytes,
    reserved: u64,
    what: &str,
) {
    let (stream, leftover, status, content_length) = proxy.stalled_get(range, None).await;
    assert_eq!(
        (status, content_length),
        (206, expected.len()),
        "{what}: the stalled request was not answered with the range"
    );
    let samples = proxy.samples_while_stalled().await;
    assert!(
        samples.iter().all(|&s| s == reserved),
        "{what}: WHILE THE CLIENT STALLED MID-BODY, reserved_bytes READ {samples:?}, NOT {reserved} THROUGHOUT"
    );
    let body = drain(stream, leftover, content_length).await;
    assert!(
        body == expected,
        "{what}: the drained body is not the object's bytes for {range}"
    );
    proxy
        .wait_reserved(
            0,
            &format!("{what}: the reservation to end once the body was sent"),
        )
        .await;
}

/// The merged range of a partly cached GET holds its reservation until hyper has sent it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_merged_range_holds_its_reservation_until_it_is_sent() {
    let proxy = Proxy::new(64 * MIB as u64, 9 * MIB, None).await;
    proxy.seed_range(0, MIB - 1).await;
    proxy.seed_range(7 * MIB, 8 * MIB - 1).await;
    let expected = proxy.object.slice(0..8 * MIB);
    assert_held_until_sent(&proxy, "bytes=0-8388607", expected, 8 * MIB as u64, "merge").await;
    // The hole, consolidated with the cached extent after it under the default gap threshold.
    assert!(
        proxy.origin.gets().iter().any(|g| g
            .as_deref()
            .is_some_and(|r| r.starts_with(&format!("bytes={}-", MIB)))),
        "fixture: the origin never received the hole fetch: {:?}",
        proxy.origin.gets()
    );
}

/// A merge whose range would pass the ceiling is refused before any request reaches the origin.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_merge_over_the_ceiling_is_shed_before_the_origin_is_asked() {
    let proxy = Proxy::new(4 * MIB as u64, 9 * MIB, None).await;
    proxy.seed_range(0, MIB - 1).await;
    proxy.seed_range(7 * MIB, 8 * MIB - 1).await;
    proxy.origin.close_connections().await;
    let (gets, connections) = (proxy.origin.gets().len(), proxy.origin.connections());
    let (status, retry_after, body) = proxy.get("bytes=0-8388607").await;
    assert_eq!(
        (
            status,
            String::from_utf8_lossy(&body).contains("<Code>SlowDown</Code>"),
            retry_after.is_some(),
            proxy.origin.gets().len() - gets,
            proxy.origin.connections() - connections,
        ),
        (StatusCode::SERVICE_UNAVAILABLE, true, true, 0, 0),
        "(status, SlowDown, Retry-After, GETs at the origin, connections at the origin) for an 8 MiB merge under a 4 MiB ceiling"
    );
}

/// A widened `bytes=-P` suffix holds its `page_size` reservation until the slice is sent.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_widened_suffix_holds_its_page_reservation_until_it_is_sent() {
    let proxy = Proxy::new(64 * MIB as u64, 32 * MIB, Some(WIDENING_RULE)).await;
    let expected = proxy.object.slice(20 * MIB..);
    assert_held_until_sent(
        &proxy,
        "bytes=-12582912",
        expected,
        16 * MIB as u64,
        "suffix",
    )
    .await;
    assert_eq!(
        proxy.origin.gets().first().cloned().flatten().as_deref(),
        Some("bytes=-16777216"),
        "fixture: the suffix was not widened: {:?}",
        proxy.origin.gets()
    );
}

/// A widened absolute range holds its Page's reservation until the slice is sent.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_widened_page_holds_its_reservation_until_the_slice_is_sent() {
    let proxy = Proxy::new(64 * MIB as u64, 32 * MIB, Some(WIDENING_RULE)).await;
    let expected = proxy.object.slice(0..12 * MIB);
    assert_held_until_sent(
        &proxy,
        "bytes=0-12582911",
        expected,
        16 * MIB as u64,
        "page",
    )
    .await;
    assert_eq!(
        proxy.origin.gets().first().cloned().flatten().as_deref(),
        Some("bytes=0-16777215"),
        "fixture: the range was not widened to its Page: {:?}",
        proxy.origin.gets()
    );
}

/// A merge that loses a cached range file refetches the whole range through its complete-refetch
/// fallback, and counts the range once: under a 12 MiB ceiling an 8 MiB merge whose fallback
/// fetched 8 MiB again would need 16 MiB if each took its own reservation.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_merge_that_refetches_its_range_counts_it_once() {
    let proxy = Proxy::new(12 * MIB as u64, 9 * MIB, None).await;
    proxy.seed_range(0, MIB - 1).await;
    proxy.seed_range(7 * MIB, 8 * MIB - 1).await;
    let lost = proxy.range_file(0, MIB - 1).await;
    std::fs::remove_file(&lost).unwrap_or_else(|e| panic!("fixture: remove {lost:?}: {e}"));
    let expected = proxy.object.slice(0..8 * MIB);
    assert_held_until_sent(
        &proxy,
        "bytes=0-8388607",
        expected,
        8 * MIB as u64,
        "refetch",
    )
    .await;
    assert!(
        proxy
            .origin
            .gets()
            .contains(&Some("bytes=0-8388607".to_string())),
        "fixture: the merge did not refetch the whole range: {:?}",
        proxy.origin.gets()
    );
}

/// A stalled GET on `proxy` for `range`, with `if_range` as `If-Range` when given, which the
/// origin answers `200` with `object`, after the origin received `widened`, the widened fetch:
/// while the client stalls, `reserved_bytes` covers the whole buffered body, and the body is
/// `object`.
async fn assert_whole_object_reserved_until_sent(
    proxy: &Proxy,
    range: &str,
    if_range: Option<&str>,
    widened: &str,
    object: &Bytes,
    what: &str,
) {
    let gets_before = proxy.origin.gets().len();
    let (stream, leftover, status, content_length) = proxy.stalled_get(range, if_range).await;
    let gets = proxy.origin.gets()[gets_before..].to_vec();
    assert_eq!(
        (status, content_length, gets.first().cloned().flatten()),
        (200, object.len(), Some(widened.to_string())),
        "{what}: fixture: (status, content-length, the origin's first GET) are not the whole-object answer to the widened fetch; GETs {gets:?}"
    );
    let samples = proxy.samples_while_stalled().await;
    assert!(
        samples.iter().all(|&s| s >= content_length as u64),
        "{what}: WHILE THE CLIENT STALLED ON A {content_length}-BYTE BUFFERED BODY, reserved_bytes READ {samples:?}, LESS THAN THE BODY"
    );
    let body = drain(stream, leftover, content_length).await;
    assert!(
        body == *object,
        "{what}: the drained body is not the object"
    );
    proxy
        .wait_reserved(
            0,
            &format!("{what}: the reservation to end once the body was sent"),
        )
        .await;
}

/// A widened `bytes=-P` suffix that an origin ignoring `Range` answers `200` with a 32 MiB
/// object, twice the 16 MiB Page the read reserved, counts the whole body until it is sent.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_whole_object_answer_to_a_widened_suffix_is_reserved_until_it_is_sent() {
    let proxy = Proxy::new(64 * MIB as u64, 32 * MIB, Some(WIDENING_RULE)).await;
    proxy.origin.ignore_ranges();
    let object = proxy.object.clone();
    assert_whole_object_reserved_until_sent(
        &proxy,
        "bytes=-1048576",
        None,
        "bytes=-16777216",
        &object,
        "suffix",
    )
    .await;
}

/// With conditions evaluated from the cache, an `If-Range` matching the cached ETag is widened to
/// its Page and sent to the origin. When the object has been overwritten since it was cached, the
/// origin answers `200` with the whole new object, twice the Page the read reserved, and the
/// read counts the whole body until it is sent.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_whole_object_answer_to_a_widened_page_is_reserved_until_it_is_sent() {
    let proxy = Proxy::new(64 * MIB as u64, 32 * MIB, Some(MODE_B_WIDENING_RULE)).await;
    let (status, _, _) = proxy.get("bytes=0-1048575").await;
    assert_eq!(status, StatusCode::PARTIAL_CONTENT, "fixture: seeding GET");
    let cache_key = CacheManager::generate_cache_key(PATH, None);
    let until = tokio::time::Instant::now() + STEP;
    while !proxy
        .cache_manager
        .get_metadata_from_disk(&cache_key)
        .await
        .ok()
        .flatten()
        .is_some_and(|m| m.object_metadata.etag == ETAG)
    {
        assert!(
            tokio::time::Instant::now() < until,
            "fixture: the seeded ETag was not on disk within {STEP:?}"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    proxy
        .wait_reserved(0, "fixture: the seeding GET's reservations to end")
        .await;
    let overwritten: Bytes = proxy.object.iter().map(|b| !b).collect::<Vec<u8>>().into();
    proxy.origin.replace(overwritten.clone(), "\"bl-etag-2\"");
    assert_whole_object_reserved_until_sent(
        &proxy,
        "bytes=0-1048575",
        Some(ETAG),
        "bytes=0-16777215",
        &overwritten,
        "page",
    )
    .await;
}

/// When the whole object does not fit under the ceiling, the client is answered `503 SlowDown`
/// with `Retry-After`, after the widened fetch and its unwidened fallback both reached the
/// origin, and nothing stays reserved.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_whole_object_answer_over_the_ceiling_is_refused() {
    let proxy = Proxy::new(20 * MIB as u64, 32 * MIB, Some(WIDENING_RULE)).await;
    proxy.origin.ignore_ranges();
    let (status, retry_after, body) = proxy.get("bytes=-1048576").await;
    assert_eq!(
        (
            status,
            String::from_utf8_lossy(&body).contains("<Code>SlowDown</Code>"),
            retry_after.is_some(),
            body.len() < MIB,
        ),
        (StatusCode::SERVICE_UNAVAILABLE, true, true, true),
        "(status, SlowDown, Retry-After, body under 1 MiB) for a 32 MiB whole-object answer under a 20 MiB ceiling"
    );
    assert_eq!(
        proxy.origin.gets(),
        vec![
            Some("bytes=-16777216".to_string()),
            Some("bytes=-1048576".to_string())
        ],
        "fixture: the widened fetch and its fallback did not both reach the origin"
    );
    proxy
        .wait_reserved(0, "the refused read's reservations to end")
        .await;
}

/// A widened Page fetch that an origin ignoring `Range` answers `200` with the whole 32 MiB object
/// does not fit a 20 MiB ceiling beside the 16 MiB Page reservation, and neither does the `200`
/// to the fallback fetch of the client's own range. The ledger refuses, the client is answered
/// `503 SlowDown` with `Retry-After`, and nothing stays reserved.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_whole_object_answer_to_a_widened_page_over_the_ceiling_is_refused() {
    let proxy = Proxy::new(20 * MIB as u64, 32 * MIB, Some(WIDENING_RULE)).await;
    proxy.origin.ignore_ranges();
    let rejected = proxy.ledger.rejected_total();
    let (status, retry_after, body) = proxy.get("bytes=0-1048575").await;
    let gets = proxy.origin.gets();
    assert_eq!(
        gets,
        vec![
            Some("bytes=0-16777215".to_string()),
            Some("bytes=0-1048575".to_string())
        ],
        "fixture: the widened Page fetch and its fallback did not both reach the origin"
    );
    let refusals = proxy.ledger.rejected_total() - rejected;
    assert_eq!(
        (
            refusals >= 1,
            status,
            String::from_utf8_lossy(&body).contains("<Code>SlowDown</Code>"),
            retry_after.is_some(),
        ),
        (true, StatusCode::SERVICE_UNAVAILABLE, true, true),
        "(ledger refused, status, SlowDown, Retry-After) for a 32 MiB whole-object answer to a widened Page and to its fallback under a 20 MiB ceiling; {refusals} refusals"
    );
    proxy
        .wait_reserved(0, "the refused read's reservations to end")
        .await;
}

/// A partly cached 8 MiB range whose hole fetch the origin answers `200` with the whole 32 MiB
/// object does not fit a 20 MiB ceiling beside the merge's 8 MiB reservation, so the hole fetch
/// is refused before its body is read. The client's range is then fetched again and streamed,
/// so the client receives the origin's `200` either way, and nothing stays reserved.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_whole_object_answer_to_a_merge_hole_over_the_ceiling_is_refused() {
    let proxy = Proxy::new(20 * MIB as u64, 32 * MIB, None).await;
    proxy.seed_range(0, MIB - 1).await;
    proxy.seed_range(7 * MIB, 8 * MIB - 1).await;
    proxy.origin.ignore_ranges();
    let (rejected, gets_before) = (proxy.ledger.rejected_total(), proxy.origin.gets().len());
    let (status, _, body) = proxy.get("bytes=0-8388607").await;
    let gets = proxy.origin.gets()[gets_before..].to_vec();
    assert!(
        gets.first()
            .cloned()
            .flatten()
            .is_some_and(|r| r.starts_with(&format!("bytes={}-", MIB))),
        "fixture: the origin's first GET was not the hole fetch: {gets:?}"
    );
    assert_eq!(
        (
            proxy.ledger.rejected_total() - rejected,
            status,
            body == proxy.object,
        ),
        (1, StatusCode::OK, true),
        "(ledger refusals, status, body is the object) for a 32 MiB whole-object answer to an 8 MiB merge's hole under a 20 MiB ceiling; GETs {gets:?}"
    );
    proxy
        .wait_reserved(0, "the merge's reservations to end")
        .await;
}

/// `bytes=0-18446744073709551615` (last byte `u64::MAX`) on a cold key under a widening rule:
/// the proxy does not know the object's size, so it cannot clamp the range, and a range of that
/// length does not fit in a `u64`. A length computed `end - start + 1` wraps to 0 in a release
/// build, which let the read past the widening gate and sent the client's range to the origin as
/// the fallback of a one-Page reservation, so the whole 32 MiB answer was buffered under 16 MiB.
/// While the client stalls on the answer, the ledger holds either every byte of a buffered body
/// or nothing, with the origin having received only the client's own range, which the proxy
/// forwards uncached and streams. Vacuity traps: the samples are the ledger's live
/// `reserved_bytes` against the body's length, not the status or the bytes served; the key has
/// no known size (a known one clamps the range); a ceiling is configured; and the test is built
/// `--release`, where the subtraction wraps instead of panicking. The `0` branch would also pass
/// a buffered forward that reserved nothing; the forward it names streams
/// (`build_s3_request_context` sets `allow_streaming`).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_range_to_the_last_u64_offset_of_an_unknown_size_is_never_held_under_a_page() {
    const RANGE: &str = "bytes=0-18446744073709551615";
    let proxy = Proxy::new(64 * MIB as u64, 32 * MIB, Some(WIDENING_RULE)).await;
    let (stream, leftover, status, content_length) = proxy.stalled_get(RANGE, None).await;
    assert_eq!(
        (status, content_length),
        (206, proxy.object.len()),
        "fixture: the stalled request was not answered with the whole object; GETs {:?}",
        proxy.origin.gets()
    );
    let samples = proxy.samples_while_stalled().await;
    let gets = proxy.origin.gets();
    let counted = samples.iter().all(|&s| s >= content_length as u64);
    let forwarded = samples.iter().all(|&s| s == 0) && gets == vec![Some(RANGE.to_string())];
    assert!(
        counted || forwarded,
        "WHILE THE CLIENT STALLED ON A {content_length}-BYTE ANSWER TO {RANGE}, reserved_bytes READ {samples:?}: NEITHER THE WHOLE BODY NOR 0 WITH ONLY THE CLIENT'S RANGE FORWARDED; GETs {gets:?}"
    );
    let body = drain(stream, leftover, content_length).await;
    assert!(body == proxy.object, "the drained body is not the object");
    proxy
        .wait_reserved(0, "the read's reservations to end once the body was sent")
        .await;
}
/// A widened suffix whose `206` does not cover the client's suffix falls back to the client's
/// own range: the widened answer is not cached, and its buffer ends before the fallback fetches.
/// The origin answers [`PAGE_SUFFIX`] with the first 20 MiB of a 24 MiB object, 4 MiB more than
/// the 16 MiB Page reserved, so the ledger counts those 4 MiB for as long as that buffer lives,
/// and holds its answer to the fallback back for 2 s. Vacuity traps: the samples are the ledger's
/// live `reserved_bytes` while the origin holds the fallback back, not its peak, which the
/// widened answer raised before the fallback began; and the test asserts the origin received the
/// widened suffix and then the client's own, so a widened answer that covered, with no fallback,
/// cannot pass.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_widened_suffix_that_falls_back_drops_its_answer_uncached() {
    let (proxy, samples, cached) = fall_back_from_widened_suffix(WIDENED).await;
    assert_eq!(
        (samples.clone(), cached),
        (vec![16 * MIB as u64; 8], false),
        "WHILE THE ORIGIN HELD THE FALLBACK BACK, reserved_bytes READ {samples:?} (THE PAGE IS 16777216, THE WIDENED ANSWER HOLDS 4194304 MORE), AND THE WIDENED 0-20971519 WAS CACHED: {cached}"
    );
    proxy
        .wait_reserved(0, "the reservation to end once the fallback was sent")
        .await;
}
/// A widened suffix whose `206` covers the client's suffix but whose body is shorter than its
/// `Content-Range` falls back to the client's own range the same way. The origin answers
/// [`PAGE_SUFFIX`] with the first 20 MiB of the 24 MiB object under `Content-Range: bytes
/// 0-25165823/25165824`, so the slice of the client's last 1 MiB lies past the body's end. The
/// vacuity traps are [`a_widened_suffix_that_falls_back_drops_its_answer_uncached`]'s.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_widened_suffix_shorter_than_its_content_range_drops_its_answer_uncached() {
    let (proxy, samples, cached) = fall_back_from_widened_suffix(24 * MIB).await;
    assert_eq!(
        (samples.clone(), cached),
        (vec![16 * MIB as u64; 8], false),
        "WHILE THE ORIGIN HELD THE FALLBACK BACK, reserved_bytes READ {samples:?} (THE PAGE IS 16777216, THE 20971520-BYTE ANSWER CLAIMING 0-25165823 HOLDS 4194304 MORE), AND IT WAS CACHED: {cached}"
    );
    proxy
        .wait_reserved(0, "the reservation to end once the fallback was sent")
        .await;
}
/// The bytes an uncovering widened answer holds: 4 MiB past the 16 MiB Page.
const WIDENED: usize = 20 * MIB;
/// GET the last 1 MiB of a 24 MiB object under [`WIDENING_RULE`] while the origin answers
/// [`PAGE_SUFFIX`] with its first [`WIDENED`] bytes under `Content-Range: bytes
/// 0-<claimed - 1>/<total>` and holds the fallback's answer back for 2 s. Returns the proxy, eight
/// samples of the ledger's live `reserved_bytes` taken while the origin holds the fallback back,
/// and whether any of the widened answer was cached. Asserts that the client got its own suffix
/// and that the origin received the widened suffix and then the client's own.
async fn fall_back_from_widened_suffix(claimed: usize) -> (Proxy, Vec<u64>, bool) {
    let proxy = Proxy::new(64 * MIB as u64, 24 * MIB, Some(WIDENING_RULE)).await;
    proxy.origin.0.lock().unwrap().uncovering_page_suffix =
        Some((WIDENED, claimed, Duration::from_secs(2)));
    let sampling = async {
        let until = tokio::time::Instant::now() + STEP;
        while proxy.origin.gets().len() < 2 {
            assert!(
                tokio::time::Instant::now() < until,
                "fixture: the origin never received the fallback: {:?}",
                proxy.origin.gets()
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        let mut samples = Vec::new();
        for _ in 0..8 {
            samples.push(proxy.ledger.reserved_bytes());
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        samples
    };
    let ((status, _, body), samples) = tokio::join!(proxy.get("bytes=-1048576"), sampling);
    assert_eq!(
        (status, body == proxy.object.slice(23 * MIB..)),
        (StatusCode::PARTIAL_CONTENT, true),
        "fixture: the client was not answered with its own suffix"
    );
    assert_eq!(
        proxy.origin.gets(),
        vec![
            Some(PAGE_SUFFIX.to_string()),
            Some("bytes=-1048576".to_string())
        ],
        "fixture: the origin did not receive the widened suffix and then the fallback"
    );
    let cache_key = CacheManager::generate_cache_key(PATH, None);
    let mut cached = false;
    for _ in 0..30 {
        let listed = proxy
            .disk
            .read()
            .await
            .find_cached_ranges(
                &cache_key,
                0,
                WIDENED as u64 - 1,
                None,
                RangeLookupPurpose::FreshServe,
            )
            .await
            .map(|o| !o.ranges.is_empty())
            .unwrap_or(false);
        let folded = proxy
            .cache_manager
            .get_metadata_from_disk(&cache_key)
            .await
            .ok()
            .flatten()
            .is_some_and(|m| m.ranges.iter().any(|r| r.start < WIDENED as u64));
        if listed || folded {
            cached = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    (proxy, samples, cached)
}
