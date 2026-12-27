//! Access-log records under contention, object subresources and unrecognised queries on
//! GET and HEAD, `Content-MD5` on reads, multi-range bypass counting, and the request
//! vocabulary a host that is not Amazon S3 is cached under.
//!
//! The harness: real requests through `HttpProxy::handle_request` to a loopback
//! mock S3 over a plaintext upstream override, optionally with a logger and a metrics
//! manager wired in. A request is only treated as cached once a repeat of it has been
//! served without the mock seeing it, so the "before" state is observed rather than assumed.

use std::collections::HashMap;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use bytes::Bytes;
use http_body_util::{BodyExt, Full};
use hyper::body::Incoming;
use hyper::header::HeaderMap;
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper::{Request, Response, StatusCode};
use hyper_util::rt::TokioIo;
use tempfile::TempDir;
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{oneshot, Semaphore};

use s3_proxy::cache::{CacheEvictionAlgorithm, CacheManager};
use s3_proxy::config::{Config, UpstreamOverrideConfig, UpstreamScheme};
use s3_proxy::http_proxy::HttpProxy;
use s3_proxy::inflight_tracker::InFlightTracker;
use s3_proxy::logging::LoggerManager;
use s3_proxy::metrics::MetricsManager;
use s3_proxy::range_handler::RangeHandler;
use s3_proxy::s3_client::S3Client;
use s3_proxy::S3ClientApi;

#[path = "common/common.rs"]
mod common;
use common::expired_fixture::{proxy_get, test_config, Fixture, ProxyServer};
use common::{StubResponse, StubS3Client};

const BUCKET: &str = "scn1-bucket";
const AUTH: &str = "AWS4-HMAC-SHA256 Credential=AKIAIOSFODNN7EXAMPLE/20260101/us-east-1/s3/aws4_request, SignedHeaders=host;x-amz-date, Signature=0000"; // gitleaks:allow
const STEP: Duration = Duration::from_secs(20);
/// Time for a detached cache store (and the 100 ms consolidation loop) to land, so a
/// defective store has published before the next request looks.
const SETTLE: Duration = Duration::from_millis(1500);
const OBJECT_TYPE: &str = "application/octet-stream";

// ── Mock S3 ─────────────────────────────────────────────────────────────────

#[derive(Default)]
struct MockState {
    /// Key -> every version's body, oldest first. Absent means the object does not exist.
    versions: HashMap<String, Vec<Bytes>>,
    /// Raw request path -> GET/HEAD count.
    gets: HashMap<String, usize>,
}

#[derive(Clone, Default)]
struct MockS3 {
    state: Arc<Mutex<MockState>>,
}

fn percent_decode(input: &str) -> String {
    let bytes = input.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%' && i + 2 < bytes.len() {
            if let Ok(b) = u8::from_str_radix(&input[i + 1..i + 3], 16) {
                out.push(b);
                i += 3;
                continue;
            }
        }
        out.push(bytes[i]);
        i += 1;
    }
    String::from_utf8(out).expect("utf8")
}

/// Query parameters, names percent-decoded and lowercased, values percent-decoded.
fn query_map(query: &str) -> HashMap<String, String> {
    query
        .split('&')
        .filter(|p| !p.is_empty())
        .map(|pair| {
            let mut parts = pair.splitn(2, '=');
            let name = percent_decode(parts.next().unwrap_or("")).to_ascii_lowercase();
            let value = percent_decode(parts.next().unwrap_or(""));
            (name, value)
        })
        .collect()
}

fn etag_of(version: usize) -> String {
    format!("\"etag-v{}\"", version)
}

impl MockS3 {
    /// Write a new version of `key` directly, as another client would.
    fn put(&self, key: &str, body: &str) {
        self.state
            .lock()
            .unwrap()
            .versions
            .entry(key.to_string())
            .or_default()
            .push(Bytes::from(body.to_string()));
    }

    fn gets(&self, raw_path: &str) -> usize {
        *self.state.lock().unwrap().gets.get(raw_path).unwrap_or(&0)
    }

    async fn handle(self, req: Request<Incoming>) -> Result<Response<Full<Bytes>>, hyper::Error> {
        let method = req.method().clone();
        let headers = req.headers().clone();
        let path = req.uri().path().to_string();
        let raw_query = req.uri().query().unwrap_or("").to_string();
        let query = query_map(&raw_query);
        let body = req.into_body().collect().await?.to_bytes();
        let prefix = format!("/{}/", BUCKET);
        let key = percent_decode(path.strip_prefix(&prefix).unwrap_or(""));
        let header = |name: &str| {
            headers
                .get(name)
                .and_then(|v| v.to_str().ok())
                .map(str::to_string)
        };

        if method == hyper::Method::PUT {
            let mut st = self.state.lock().unwrap();
            if query.contains_key("partnumber") && query.contains_key("uploadid") {
                // UploadPart or UploadPartCopy. This origin sends the part's ETag as a header
                // on both, so a wrongly staged copy part would carry a matching ETag.
                let copy = header("x-amz-copy-source").is_some();
                let xml = if copy {
                    "<CopyPartResult><ETag>\"part-copy-etag\"</ETag></CopyPartResult>"
                } else {
                    ""
                };
                return Ok(Response::builder()
                    .status(StatusCode::OK)
                    .header(
                        "etag",
                        if copy {
                            "\"part-copy-etag\""
                        } else {
                            "\"part-etag\""
                        },
                    )
                    .header("content-length", xml.len().to_string())
                    .body(Full::new(Bytes::from_static(xml.as_bytes())))
                    .unwrap());
            }
            if query.contains_key("tagging") || query.contains_key("acl") {
                // The object is unchanged. This origin echoes the object's current ETag.
                let current = st.versions.get(&key).map_or(0, Vec::len);
                return Ok(Response::builder()
                    .status(StatusCode::OK)
                    .header("etag", etag_of(current))
                    .header("content-length", "0")
                    .body(Full::new(Bytes::new()))
                    .unwrap());
            }
            if let Some(source) = header("x-amz-copy-source") {
                // `bucket/key` or `/bucket/key`, optionally `?versionId=vN`.
                let source = percent_decode(source.trim_start_matches('/'));
                let (source_path, version) = match source.split_once("?versionId=v") {
                    Some((p, v)) => (p.to_string(), Some(v.parse::<usize>().unwrap())),
                    None => (source, None),
                };
                let source_key = source_path
                    .strip_prefix(&format!("{}/", BUCKET))
                    .expect("same-bucket copy")
                    .to_string();
                let versions = st.versions.get(&source_key).expect("copy source exists");
                let copied = match version {
                    Some(v) => versions[v - 1].clone(),
                    None => versions.last().unwrap().clone(),
                };
                let target = st.versions.entry(key.clone()).or_default();
                target.push(copied);
                let new_etag = etag_of(target.len());
                let xml = format!(
                    "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n<CopyObjectResult><ETag>{}</ETag></CopyObjectResult>",
                    new_etag
                );
                return Ok(Response::builder()
                    .status(StatusCode::OK)
                    .header("etag", new_etag)
                    .header("content-type", "application/xml")
                    .header("content-length", xml.len().to_string())
                    .body(Full::new(Bytes::from(xml)))
                    .unwrap());
            }
            let versions = st.versions.entry(key.clone()).or_default();
            versions.push(body);
            let mut builder = Response::builder()
                .status(StatusCode::OK)
                .header("content-length", "0");
            if !key.contains("noetag") {
                builder = builder.header("etag", etag_of(versions.len()));
            }
            return Ok(builder.body(Full::new(Bytes::new())).unwrap());
        }

        if method == hyper::Method::GET || method == hyper::Method::HEAD {
            let mut st = self.state.lock().unwrap();
            *st.gets.entry(path.clone()).or_insert(0) += 1;
            if query.contains_key("uploadid") {
                // ListParts: the upload's part list, with no ETag or Last-Modified.
                let xml = format!(
                    "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n<ListPartsResult><Key>{}</Key></ListPartsResult>",
                    key
                );
                let body = if method == hyper::Method::HEAD {
                    Bytes::new()
                } else {
                    Bytes::from(xml.clone())
                };
                return Ok(Response::builder()
                    .status(StatusCode::OK)
                    .header("content-type", "application/xml")
                    .header("content-length", xml.len().to_string())
                    .body(Full::new(body))
                    .unwrap());
            }
            // MinIO: `x-minio-extract: true` on `<archive>.zip/<member>` answers the member,
            // with no ETag unless the archive's name holds `etagged`. Without the header the
            // key holds nothing.
            if header("x-minio-extract").is_some_and(|v| v.eq_ignore_ascii_case("true")) {
                if let Some((archive, member)) = key.split_once(".zip/") {
                    let zip = format!("{}.zip", archive);
                    if st.versions.contains_key(&zip) {
                        let body = Bytes::from(format!("member {} of {}", member, zip));
                        let mut builder = Response::builder()
                            .status(StatusCode::OK)
                            .header("content-length", body.len().to_string())
                            .header("last-modified", "Wed, 01 Jan 2025 00:00:00 GMT")
                            .header("content-type", "text/csv");
                        if archive.contains("etagged") {
                            builder = builder.header("etag", "\"member-etag\"");
                        }
                        let body = if method == hyper::Method::HEAD {
                            Bytes::new()
                        } else {
                            body
                        };
                        return Ok(builder.body(Full::new(body)).unwrap());
                    }
                }
            }
            // Huawei OBS SSE-C: an `obs-ssec` object is readable only with its key, sent as a
            // header or as a query parameter.
            if key.starts_with("obs-ssec")
                && header("x-obs-server-side-encryption-customer-key").is_none()
                && !query.contains_key("x-obs-server-side-encryption-customer-key")
            {
                return Ok(Response::builder()
                    .status(StatusCode::FORBIDDEN)
                    .header("content-length", "0")
                    .body(Full::new(Bytes::new()))
                    .unwrap());
            }
            let Some(versions) = st.versions.get(&key) else {
                return Ok(Response::builder()
                    .status(StatusCode::NOT_FOUND)
                    .header("content-length", "0")
                    .body(Full::new(Bytes::new()))
                    .unwrap());
            };
            let etag = etag_of(versions.len());
            let data = versions.last().unwrap().clone();
            // Alibaba OSS: an `x-` query name of the store's own on an `xq-` object answers a
            // processed body. Google Cloud Storage: a `gz-` object is stored gzip-coded and
            // sent as stored to a client that accepts gzip.
            let processed = if key.starts_with("xq-") {
                query
                    .keys()
                    .find(|n| n.starts_with("x-") && n.as_str() != "x-id")
                    .map(|name| format!("processed by {}: ", name))
            } else {
                None
            };
            let gzip = key.starts_with("gz-")
                && header("accept-encoding")
                    .is_some_and(|v| v.to_ascii_lowercase().contains("gzip"));
            if processed.is_some() || gzip {
                let prefix = processed.unwrap_or_else(|| "gzip-coded ".to_string());
                let body = Bytes::from(format!("{}{}", prefix, String::from_utf8_lossy(&data)));
                let mut builder = Response::builder()
                    .status(StatusCode::OK)
                    .header("content-length", body.len().to_string())
                    .header("etag", etag)
                    .header("last-modified", "Wed, 01 Jan 2025 00:00:00 GMT")
                    .header("content-type", OBJECT_TYPE);
                if gzip {
                    builder = builder.header("content-encoding", "gzip");
                }
                let body = if method == hyper::Method::HEAD {
                    Bytes::new()
                } else {
                    body
                };
                return Ok(builder.body(Full::new(body)).unwrap());
            }
            if header("if-none-match").is_some_and(|v| v == etag) {
                return Ok(Response::builder()
                    .status(StatusCode::NOT_MODIFIED)
                    .header("etag", etag)
                    .header("last-modified", "Wed, 01 Jan 2025 00:00:00 GMT")
                    .body(Full::new(Bytes::new()))
                    .unwrap());
            }
            let content_type = query
                .get("response-content-type")
                .cloned()
                .unwrap_or_else(|| OBJECT_TYPE.to_string());
            let mut builder = Response::builder()
                .status(StatusCode::OK)
                .header("content-length", data.len().to_string())
                .header("etag", etag)
                .header("last-modified", "Wed, 01 Jan 2025 00:00:00 GMT")
                .header("content-type", content_type);
            if let Some(disposition) = query.get("response-content-disposition") {
                builder = builder.header("content-disposition", disposition.as_str());
            }
            let body = if method == hyper::Method::HEAD {
                Bytes::new()
            } else {
                data
            };
            return Ok(builder.body(Full::new(body)).unwrap());
        }

        Ok(Response::builder()
            .status(StatusCode::NOT_IMPLEMENTED)
            .body(Full::new(Bytes::new()))
            .unwrap())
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
    dir: TempDir,
    _mock_shutdown: oneshot::Sender<()>,
    _proxy_shutdown: oneshot::Sender<()>,
    mock: MockS3,
    mock_host: String,
    proxy: SocketAddr,
}

struct Answer {
    status: StatusCode,
    headers: HeaderMap,
    body: Bytes,
}

impl Answer {
    fn header(&self, name: &str) -> Option<&str> {
        self.headers.get(name).and_then(|v| v.to_str().ok())
    }
}

async fn harness() -> Harness {
    harness_with(None, None).await
}

async fn harness_with(
    logger: Option<Arc<tokio::sync::Mutex<LoggerManager>>>,
    metrics: Option<Arc<tokio::sync::RwLock<MetricsManager>>>,
) -> Harness {
    let _ = rustls::crypto::ring::default_provider().install_default();
    let mock = MockS3::default();
    let (mock_addr, mock_shutdown) = mock.clone().spawn().await;
    let mock_host = format!("127.0.0.1:{}", mock_addr.port());

    let dir = TempDir::new().unwrap();
    let mut config = Config::default();
    config.cache.cache_dir = dir.path().to_path_buf();
    config.cache.write_cache_enabled = true;
    config.cache.read_cache_enabled = true;
    config.cache.download_coordination.enabled = false;
    config.cache.get_ttl = Duration::from_secs(3600);
    config.cache.head_ttl = Duration::from_secs(3600);
    config.cache.bucket_settings_staleness_threshold = Duration::ZERO;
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
    // A signed write waits at most `PUT_ROUTER_READ_BOUND` (250 ms) for its bucket's origin-marker
    // claim, the bucket rules and the first PUT capacity snapshot, and past any of them it is
    // forwarded uncached, which skips the write-cache arm the write-through tests' stored entries
    // come from. Settle all three before serving, as `HttpProxy` startup takes the snapshot before
    // it serves.
    {
        let warm_up_bound = std::time::Duration::from_secs(30);
        for key in [&format!("{BUCKET}/warm-up")] {
            assert_eq!(
                cache_manager
                    .origin_verdict_within(key, &mock_host, warm_up_bound)
                    .await,
                s3_proxy::origin_identity::OriginVerdict::Matches,
                "fixture: the origin-marker claim for {key} settles as this origin's within \
                 {warm_up_bound:?}"
            );
            cache_manager.resolve_settings(key).await;
        }
        cache_manager.start_put_usage_refresher().await;
        let warm_up_deadline = std::time::Instant::now() + warm_up_bound;
        while cache_manager.put_capacity_usage().await.is_none() {
            assert!(
                std::time::Instant::now() < warm_up_deadline,
                "fixture: no PUT capacity snapshot within {warm_up_bound:?}"
            );
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
    }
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
                    let logger = logger.clone();
                    let metrics = metrics.clone();
                    tokio::spawn(async move {
                        let service = service_fn(move |req: Request<Incoming>| {
                            let config = Arc::clone(&config);
                            let cache_manager = Arc::clone(&cache_manager);
                            let range_handler = Arc::clone(&range_handler);
                            let s3_client = Arc::clone(&s3_client);
                            let inflight_tracker = Arc::clone(&inflight_tracker);
                            let request_semaphore = Arc::clone(&request_semaphore);
                            let inflight_ledger = s3_client.get_inflight_ledger();
                            let logger = logger.clone();
                            let metrics = metrics.clone();
                            async move {
                                HttpProxy::handle_request(
                                    req, peer, config, cache_manager, s3_client, range_handler,
                                    request_semaphore, metrics, logger, inflight_tracker, None, None,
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
        dir,
        _mock_shutdown: mock_shutdown,
        _proxy_shutdown: proxy_shutdown,
        mock,
        mock_host,
        proxy,
    }
}

impl Harness {
    async fn send(
        &self,
        method: &str,
        path_and_query: &str,
        headers: &[(&str, &str)],
        body: Bytes,
    ) -> Answer {
        self.send_with(method, path_and_query, headers, body, true)
            .await
    }

    /// [`Self::send`], with or without the `Authorization` header (a presigned URL has none).
    async fn send_with(
        &self,
        method: &str,
        path_and_query: &str,
        headers: &[(&str, &str)],
        body: Bytes,
        auth: bool,
    ) -> Answer {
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
                .uri(path_and_query)
                .header("host", self.mock_host.as_str())
                .header("content-length", body.len().to_string());
            if auth {
                builder = builder.header("authorization", AUTH);
            }
            for (k, v) in headers {
                builder = builder.header(*k, *v);
            }
            let resp = sender
                .send_request(builder.body(Full::new(body)).unwrap())
                .await
                .expect("proxy request");
            let status = resp.status();
            let headers = resp.headers().clone();
            let body = resp.into_body().collect().await.expect("body").to_bytes();
            Answer {
                status,
                headers,
                body,
            }
        };
        tokio::time::timeout(STEP, fut)
            .await
            .unwrap_or_else(|_| panic!("{} {} timed out", method, path_and_query))
    }

    fn raw(key: &str) -> String {
        format!("/{}/{}", BUCKET, key)
    }

    /// GET (or HEAD) `key` with `query`, reporting whether it reached the mock.
    async fn probe(&self, method: &str, key: &str, query: &str) -> (bool, Answer) {
        let raw = Self::raw(key);
        let before = self.mock.gets(&raw);
        let target = if query.is_empty() {
            raw.clone()
        } else {
            format!("{}?{}", raw, query)
        };
        let answer = self.send(method, &target, &[], Bytes::new()).await;
        (self.mock.gets(&raw) > before, answer)
    }

    /// GET `key` until a repeat is answered without reaching the mock: the entry is cached.
    async fn cache(&self, key: &str) -> Bytes {
        let (_, first) = self.probe("GET", key, "").await;
        assert_eq!(first.status, StatusCode::OK, "seed GET {}", key);
        for _ in 0..100 {
            let (reached, answer) = self.probe("GET", key, "").await;
            assert_eq!(answer.status, StatusCode::OK);
            assert_eq!(answer.body, first.body);
            if !reached {
                return first.body;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        panic!("{} never became a cache hit", key);
    }

    async fn put(&self, key: &str, query: &str, headers: &[(&str, &str)], body: &str) -> Answer {
        let target = if query.is_empty() {
            Self::raw(key)
        } else {
            format!("{}?{}", Self::raw(key), query)
        };
        self.send("PUT", &target, headers, Bytes::from(body.to_string()))
            .await
    }

    /// Files under `cache_dir/<tree>` with extension `ext` whose name contains `key`.
    fn cache_files(&self, tree: &str, key: &str, ext: &str) -> Vec<PathBuf> {
        fn walk(dir: &Path, key: &str, ext: &str, out: &mut Vec<PathBuf>) {
            let Ok(entries) = std::fs::read_dir(dir) else {
                return;
            };
            for entry in entries.flatten() {
                let path = entry.path();
                if path.is_dir() {
                    walk(&path, key, ext, out);
                } else if path.extension().is_some_and(|e| e == ext)
                    && path
                        .file_name()
                        .is_some_and(|n| n.to_string_lossy().contains(key))
                {
                    out.push(path);
                }
            }
        }
        let mut out = Vec::new();
        walk(&self.dir.path().join(tree), key, ext, &mut out);
        out
    }

    /// HEAD `key` until a repeat is answered without reaching the mock: the HEAD is cached.
    async fn cache_head(&self, key: &str) {
        let (_, first) = self.probe("HEAD", key, "").await;
        assert_eq!(first.status, StatusCode::OK, "seed HEAD {}", key);
        for _ in 0..100 {
            let (reached, answer) = self.probe("HEAD", key, "").await;
            assert_eq!(answer.status, StatusCode::OK);
            if !reached {
                return;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        panic!("HEAD {} never became a cache hit", key);
    }
}

/// Every access-log line under `dir/access`, after flushing the buffer.
async fn access_log_lines(
    logger: &Arc<tokio::sync::Mutex<LoggerManager>>,
    dir: &Path,
) -> Vec<String> {
    {
        logger.lock().await.force_flush().await.expect("flush");
        fn walk(dir: &Path, out: &mut Vec<String>) {
            let Ok(entries) = std::fs::read_dir(dir) else {
                return;
            };
            for entry in entries.flatten() {
                let path = entry.path();
                if path.is_dir() {
                    walk(&path, out);
                } else {
                    let text = std::fs::read_to_string(&path).unwrap_or_default();
                    out.extend(text.lines().map(str::to_string));
                }
            }
        }
        let mut out = Vec::new();
        walk(&dir.join("access"), &mut out);
        out
    }
}

fn logger_in(dir: &Path) -> Arc<tokio::sync::Mutex<LoggerManager>> {
    let mut logger = LoggerManager::new(s3_proxy::logging::LoggingConfig {
        access_log_dir: dir.join("access"),
        app_log_dir: dir.join("app"),
        access_log_enabled: true,
        access_log_mode: s3_proxy::logging::AccessLogMode::All,
        hostname: "scn1-host".to_string(),
        log_level: "info".to_string(),
        // Long enough that only the test's own flush writes the file.
        access_log_flush_interval: Duration::from_secs(3600),
        access_log_buffer_size: 1000,
        access_log_retention_days: 30,
        app_log_retention_days: 30,
        log_cleanup_interval: Duration::from_secs(86400),
        access_log_file_rotation_interval: Duration::from_secs(300),
    });
    logger.initialize().expect("logger init");
    Arc::new(tokio::sync::Mutex::new(logger))
}

// ── Fix 1: an access-log record is written when the logger is busy ─────────

/// Red side: a request that completes while something else holds the logger is still logged.
#[tokio::test]
async fn a_request_finishing_while_the_logger_is_held_is_still_logged() {
    let logs = TempDir::new().unwrap();
    let logger = logger_in(logs.path());
    let h = harness_with(Some(Arc::clone(&logger)), None).await;
    h.mock.put("logged-a", "first logged body");
    h.mock.put("logged-b", "second logged body");

    // Stand-in for a concurrent request holding the logger (its flush, or the log sweep).
    let held = logger.lock().await;
    let (reached_a, a) = h.probe("GET", "logged-a", "").await;
    assert!(reached_a, "fixture: request A is a miss");
    assert_eq!(
        a.status,
        StatusCode::OK,
        "request A is answered while the logger is held"
    );
    drop(held);
    let (_, b) = h.probe("GET", "logged-b", "").await;
    assert_eq!(b.status, StatusCode::OK);

    let a_path = Harness::raw("logged-a");
    let b_path = Harness::raw("logged-b");
    let mut lines = Vec::new();
    for _ in 0..50 {
        lines = access_log_lines(&logger, logs.path()).await;
        if lines.iter().any(|l| l.contains(&a_path)) && lines.iter().any(|l| l.contains(&b_path)) {
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    let found = (
        lines.iter().filter(|l| l.contains(&a_path)).count(),
        lines.iter().filter(|l| l.contains(&b_path)).count(),
    );
    assert_eq!(
        found,
        (1, 1),
        "both requests must be logged once, including A, which finished while the logger was \
         held (records for A, B); lines: {:?}",
        lines
    );
}

// ── Fix 2: object subresources and unrecognised queries bypass the cache ────

/// Red side (a): a HEAD `?tagging` of a key whose HEAD is cached must reach S3.
#[tokio::test]
async fn a_head_with_tagging_of_a_cached_head_reaches_s3() {
    let h = harness().await;
    h.mock.put("head-tagged", "head tagged body");
    h.cache_head("head-tagged").await;
    let (reached, got) = h.probe("HEAD", "head-tagged", "tagging").await;
    assert_eq!(got.status, StatusCode::OK);
    assert!(
        reached,
        "a HEAD naming the tagging subresource must be forwarded, not answered from the \
         object's cached HEAD"
    );
}

/// Red side (b): a HEAD `?acl` on a miss must not leave a HEAD entry for the object.
#[tokio::test]
async fn a_head_with_acl_on_a_miss_stores_no_head_entry() {
    let h = harness().await;
    h.mock.put("head-acl", "head acl body");
    let (reached, _) = h.probe("HEAD", "head-acl", "acl").await;
    assert!(reached, "fixture: the HEAD ?acl is a miss");
    tokio::time::sleep(SETTLE).await;
    let (reached, plain) = h.probe("HEAD", "head-acl", "").await;
    assert_eq!(plain.status, StatusCode::OK);
    assert!(
        reached,
        "a plain HEAD after HEAD ?acl must reach S3 (false means the subresource HEAD was \
         cached as the object's)"
    );
}

/// Red side (c): a GET naming a query parameter the proxy does not recognise as part of an
/// object read is forwarded, not answered from the cached object.
#[tokio::test]
async fn a_get_with_an_unrecognised_query_of_a_cached_key_reaches_s3() {
    let h = harness().await;
    h.mock.put("unknown-query", "unknown query body");
    h.cache("unknown-query").await;
    let (reached, got) = h.probe("GET", "unknown-query", "restore-status").await;
    assert_eq!(got.status, StatusCode::OK);
    assert!(
        reached,
        "a GET with an unrecognised query parameter must be forwarded (fail closed)"
    );
}

/// Positive control: a signed GET carrying the SDK's `x-id` is still cached.
#[tokio::test]
async fn a_signed_get_with_x_id_is_still_cached() {
    let h = harness().await;
    h.mock.put("x-id-object", "x-id body");
    let (reached, first) = h.probe("GET", "x-id-object", "x-id=GetObject").await;
    assert!(reached, "fixture: the first GET is a miss");
    assert_eq!(first.status, StatusCode::OK);
    let mut hit = false;
    for _ in 0..100 {
        let (reached, again) = h.probe("GET", "x-id-object", "x-id=GetObject").await;
        assert_eq!(again.body, first.body);
        if !reached {
            hit = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(
        hit,
        "a signed GET with x-id=GetObject must become a cache hit"
    );
}

/// Positive control: a presigned GET is served from the cache an ordinary signed GET filled.
#[tokio::test]
async fn a_presigned_get_of_a_cached_key_is_a_hit() {
    let h = harness().await;
    h.mock.put("presigned-object", "presigned body");
    let body = h.cache("presigned-object").await;
    let now = chrono::Utc::now().format("%Y%m%dT%H%M%SZ").to_string();
    let query = format!(
        "X-Amz-Algorithm=AWS4-HMAC-SHA256&X-Amz-Credential=AKIAIOSFODNN7EXAMPLE%2F20260101%2Fus-east-1%2Fs3%2Faws4_request&X-Amz-Date={}&X-Amz-Expires=3600&X-Amz-SignedHeaders=host&X-Amz-Signature=0000", // gitleaks:allow
        now
    );
    let raw = Harness::raw("presigned-object");
    let before = h.mock.gets(&raw);
    let got = h
        .send_with(
            "GET",
            &format!("{}?{}", raw, query),
            &[],
            Bytes::new(),
            false,
        )
        .await;
    assert_eq!(got.status, StatusCode::OK);
    assert_eq!(
        (h.mock.gets(&raw) > before, got.body),
        (false, body),
        "a presigned GET of a cached key must be served from the cache"
    );
}

// ── Fix 5: Content-MD5 is not served on reads ───────────────────────────────

/// Red side: a write-through PUT that carried `Content-MD5` must not have it served on a hit.
#[tokio::test]
async fn a_write_through_hit_does_not_serve_the_puts_content_md5() {
    let h = harness().await;
    let put = h
        .put(
            "md5-object",
            "",
            &[
                ("content-md5", "Q2hlY2sgSW50ZWdyaXR5IQ=="),
                ("x-amz-content-sha256", "UNSIGNED-PAYLOAD"),
            ],
            "md5 body",
        )
        .await;
    assert_eq!(put.status, StatusCode::OK, "fixture: S3 accepts the PUT");
    // Observe that the write-through store kept the request's Content-MD5, so a hit could
    // serve it: the mock never sends one.
    let mut stored = String::new();
    for _ in 0..200 {
        stored = h
            .cache_files("metadata", "md5-object", "meta")
            .iter()
            .map(|p| std::fs::read_to_string(p).unwrap_or_default())
            .collect();
        if stored.to_ascii_lowercase().contains("content-md5") {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(
        stored.to_ascii_lowercase().contains("content-md5"),
        "fixture: the PUT's entry does not hold Content-MD5 (apparatus, verdict UNKNOWN); \
         .meta: {:?}",
        stored
    );
    let mut hit = None;
    for _ in 0..100 {
        let (reached, got) = h.probe("GET", "md5-object", "").await;
        assert_eq!(got.status, StatusCode::OK);
        assert_eq!(got.body, Bytes::from_static(b"md5 body"));
        if !reached {
            hit = Some(got);
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let hit = hit.expect("the PUT's entry never served a cache hit (apparatus, verdict UNKNOWN)");
    assert_eq!(
        hit.header("content-md5"),
        None,
        "S3 does not return Content-MD5 on GET; a cache hit must not either"
    );
}

// ── Fix 6: multi-range forwards are counted ─────────────────────────────────

/// Red side: a multi-range GET is counted under `cache_bypasses_by_reason`.
#[tokio::test]
async fn a_multi_range_get_is_counted_as_a_bypass() {
    let metrics = Arc::new(tokio::sync::RwLock::new(MetricsManager::new()));
    let h = harness_with(None, Some(Arc::clone(&metrics))).await;
    h.mock.put("multi-range", "0123456789abcdefghij");
    let raw = Harness::raw("multi-range");
    let got = h
        .send("GET", &raw, &[("range", "bytes=0-1,5-6")], Bytes::new())
        .await;
    assert_eq!(
        got.status,
        StatusCode::OK,
        "fixture: forwarded, S3 answers 200"
    );
    let mut count = 0;
    for _ in 0..40 {
        count = metrics
            .read()
            .await
            .get_cache_bypass_count("multi_range")
            .await;
        if count > 0 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert_eq!(
        count, 1,
        "one multi-range GET must record one cache_bypasses_by_reason.multi_range"
    );
}

// ── fail-closed GET bypasses are counted; invalid partNumber is not an object read ──

/// Poll `cache_bypasses_by_reason[reason]` until it is non-zero (the count is recorded on a
/// detached task) and return it.
async fn bypass_count(metrics: &Arc<tokio::sync::RwLock<MetricsManager>>, reason: &str) -> u64 {
    let mut count = 0;
    for _ in 0..40 {
        count = metrics.read().await.get_cache_bypass_count(reason).await;
        if count > 0 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    count
}

/// Red side: a GET with `?foo=1` is forwarded and counted under `unrecognised_query`.
#[tokio::test]
async fn a_get_with_an_unrecognised_query_is_counted_as_a_bypass() {
    let metrics = Arc::new(tokio::sync::RwLock::new(MetricsManager::new()));
    let h = harness_with(None, Some(Arc::clone(&metrics))).await;
    h.mock.put("counted-unknown", "counted unknown body");
    let (reached, got) = h.probe("GET", "counted-unknown", "foo=1").await;
    assert_eq!(got.status, StatusCode::OK);
    assert!(reached, "fixture: the GET is forwarded");
    assert_eq!(
        bypass_count(&metrics, "unrecognised_query").await,
        1,
        "one GET with an unrecognised parameter must record one \
         cache_bypasses_by_reason.unrecognised_query"
    );
}

/// A HEAD with an unrecognised parameter uses the same key as the GET.
#[tokio::test]
async fn a_head_with_an_unrecognised_query_uses_the_same_bypass_key() {
    let metrics = Arc::new(tokio::sync::RwLock::new(MetricsManager::new()));
    let h = harness_with(None, Some(Arc::clone(&metrics))).await;
    h.mock
        .put("counted-unknown-head", "counted unknown head body");
    let (reached, got) = h.probe("HEAD", "counted-unknown-head", "foo=1").await;
    assert_eq!(got.status, StatusCode::OK);
    assert!(reached, "fixture: the HEAD is forwarded");
    assert_eq!(
        bypass_count(&metrics, "unrecognised_query").await,
        1,
        "a HEAD with an unrecognised parameter must record unrecognised_query too"
    );
}

/// Control: a plain GET records no `unrecognised_query` count.
#[tokio::test]
async fn a_plain_get_records_no_unrecognised_query_count() {
    let metrics = Arc::new(tokio::sync::RwLock::new(MetricsManager::new()));
    let h = harness_with(None, Some(Arc::clone(&metrics))).await;
    h.mock.put("plain-counted", "plain counted body");
    h.cache("plain-counted").await;
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(
        metrics
            .read()
            .await
            .get_cache_bypass_count("unrecognised_query")
            .await,
        0
    );
}

/// Red side: `?partNumber=0` and `?partNumber=abc` on a cached key reach S3.
#[tokio::test]
async fn a_get_with_an_invalid_part_number_of_a_cached_key_reaches_s3() {
    let h = harness().await;
    h.mock.put("bad-part", "bad part body");
    h.cache("bad-part").await;
    for query in ["partNumber=0", "partNumber=abc", "partNumber=10001"] {
        let (reached, _) = h.probe("GET", "bad-part", query).await;
        assert!(
            reached,
            "a GET with ?{} must be forwarded to S3, not served from the cached object",
            query
        );
    }
}

/// Red side: an invalid `partNumber` on a miss must not fill the whole-object entry.
#[tokio::test]
async fn a_get_with_an_invalid_part_number_on_a_miss_fills_no_entry() {
    let h = harness().await;
    h.mock.put("bad-part-miss", "bad part miss body");
    let (reached, _) = h.probe("GET", "bad-part-miss", "partNumber=abc").await;
    assert!(reached, "fixture: the GET is a miss");
    tokio::time::sleep(SETTLE).await;
    let (reached, _) = h.probe("GET", "bad-part-miss", "").await;
    assert!(
        reached,
        "a plain GET after ?partNumber=abc must reach S3 (false means the invalid-part GET \
         filled the object's cache entry)"
    );
}

// ── Helpers for the `x-` query rows ──────────────────────────────────────────

fn x_cache(answer: &Answer) -> Option<&str> {
    answer.header("x-cache")
}

/// Poll `cache_bypasses_by_reason[reason]` until it reaches `want` (the count is recorded on
/// a detached task) and return it.
async fn bypass_count_reaches(
    metrics: &Arc<tokio::sync::RwLock<MetricsManager>>,
    reason: &str,
    want: u64,
) -> u64 {
    let mut count = 0;
    for _ in 0..40 {
        count = metrics.read().await.get_cache_bypass_count(reason).await;
        if count >= want {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    count
}

/// `cache_bypasses_by_reason[reason]` after the detached recording had time to land.
async fn settled_bypass_count(
    metrics: &Arc<tokio::sync::RwLock<MetricsManager>>,
    reason: &str,
) -> u64 {
    tokio::time::sleep(Duration::from_millis(300)).await;
    metrics.read().await.get_cache_bypass_count(reason).await
}

/// Response headers that differ between two answers of one object for reasons that are not
/// the query: the date and the age of the response.
fn comparable_headers(answer: &Answer) -> Vec<(String, String)> {
    let mut out: Vec<(String, String)> = answer
        .headers
        .iter()
        .filter(|(name, _)| !matches!(name.as_str(), "date" | "age"))
        .map(|(name, value)| {
            (
                name.as_str().to_string(),
                value.to_str().unwrap_or("").to_string(),
            )
        })
        .collect();
    out.sort();
    out
}

const PRESIGNED_FIXED: &str = "X-Amz-Algorithm=AWS4-HMAC-SHA256&X-Amz-Credential=AKIAIOSFODNN7EXAMPLE%2F20260101%2Fus-east-1%2Fs3%2Faws4_request&X-Amz-SignedHeaders=host&X-Amz-Signature=0000"; // gitleaks:allow

// ── On Amazon S3, custom access log parameters (`x-` names) read and fill the cache ──

/// A path-style Amazon S3 host: `is_aws_s3_endpoint` accepts it, so the `x-` query rule and
/// the request-vocabulary gate treat a request through it as Amazon S3's.
const AWS_HOST: &str = "s3.us-east-1.amazonaws.com";
const AWS_BUCKET: &str = "bucket";
const AWS_BODY: &str = "amazon s3 object body";

/// The real proxy in front of a `StubS3Client` that answers every request with [`AWS_BODY`],
/// reached through [`AWS_HOST`].
struct AwsRig {
    _fixture: Fixture,
    stub: StubS3Client,
    server: ProxyServer,
}

async fn aws_rig() -> AwsRig {
    aws_rig_with(None, None).await
}

async fn aws_rig_with(
    logger: Option<Arc<tokio::sync::Mutex<LoggerManager>>>,
    metrics: Option<Arc<tokio::sync::RwLock<MetricsManager>>>,
) -> AwsRig {
    let _ = rustls::crypto::ring::default_provider().install_default();
    assert_eq!(
        s3_proxy::origin_identity::origin_identity(AWS_HOST).as_deref(),
        Some("amazonaws.com"),
        "fixture: {} must be an Amazon S3 host",
        AWS_HOST
    );
    let mut config = Config::default();
    config.cache.download_coordination.enabled = false;
    config.cache.get_ttl = Duration::from_secs(3600);
    config.cache.head_ttl = Duration::from_secs(3600);
    let fixture = Fixture::new(Arc::new(config)).await;
    let stub = StubS3Client::new().with_default(
        StubResponse::ok(AWS_BODY)
            .with_header("etag", "\"aws-etag\"")
            .with_header("last-modified", "Wed, 01 Jan 2025 00:00:00 GMT")
            .with_header("content-type", OBJECT_TYPE),
    );
    let server = fixture
        .spawn_proxy_with(stub.clone().into_trait_object(), metrics, logger)
        .await;
    if let Some(consolidator) = fixture.cache_manager.get_journal_consolidator().await {
        tokio::spawn(async move {
            let mut interval = tokio::time::interval(Duration::from_millis(100));
            loop {
                interval.tick().await;
                let _ = consolidator.run_consolidation_cycle().await;
            }
        });
    }
    AwsRig {
        _fixture: fixture,
        stub,
        server,
    }
}

/// One request to the proxy at `proxy` with `Host: host`.
async fn send_to(
    proxy: SocketAddr,
    host: &str,
    method: &str,
    path_and_query: &str,
    headers: &[(&str, &str)],
    auth: bool,
) -> Answer {
    let fut = async {
        let stream = TcpStream::connect(proxy).await.expect("connect");
        let (mut sender, conn) = hyper::client::conn::http1::handshake(TokioIo::new(stream))
            .await
            .expect("handshake");
        tokio::spawn(async move {
            let _ = conn.await;
        });
        let mut builder = Request::builder()
            .method(method)
            .uri(path_and_query)
            .header("host", host)
            .header("content-length", "0");
        if auth {
            builder = builder.header("authorization", AUTH);
        }
        for (k, v) in headers {
            builder = builder.header(*k, *v);
        }
        let resp = sender
            .send_request(builder.body(Full::new(Bytes::new())).unwrap())
            .await
            .expect("proxy request");
        let status = resp.status();
        let headers = resp.headers().clone();
        let body = resp.into_body().collect().await.expect("body").to_bytes();
        Answer {
            status,
            headers,
            body,
        }
    };
    tokio::time::timeout(STEP, fut)
        .await
        .unwrap_or_else(|_| panic!("{} {} timed out", method, path_and_query))
}

impl AwsRig {
    fn raw(key: &str) -> String {
        format!("/{}/{}", AWS_BUCKET, key)
    }

    /// Requests that reached S3 so far.
    fn to_s3(&self) -> usize {
        self.stub.captured().len()
    }

    async fn send(&self, method: &str, path_and_query: &str, headers: &[(&str, &str)]) -> Answer {
        send_to(
            self.server.addr,
            AWS_HOST,
            method,
            path_and_query,
            headers,
            true,
        )
        .await
    }

    async fn send_with(
        &self,
        method: &str,
        path_and_query: &str,
        headers: &[(&str, &str)],
        auth: bool,
    ) -> Answer {
        send_to(
            self.server.addr,
            AWS_HOST,
            method,
            path_and_query,
            headers,
            auth,
        )
        .await
    }

    /// GET (or HEAD) `key` with `query` and `headers`, reporting whether it reached S3.
    async fn probe_with(
        &self,
        method: &str,
        key: &str,
        query: &str,
        headers: &[(&str, &str)],
    ) -> (bool, Answer) {
        let raw = Self::raw(key);
        let before = self.to_s3();
        let target = if query.is_empty() {
            raw
        } else {
            format!("{}?{}", raw, query)
        };
        let answer = self.send(method, &target, headers).await;
        (self.to_s3() > before, answer)
    }

    async fn probe(&self, method: &str, key: &str, query: &str) -> (bool, Answer) {
        self.probe_with(method, key, query, &[]).await
    }

    /// GET `key` until a repeat is answered without reaching S3: the entry is cached.
    async fn cache(&self, key: &str) -> Bytes {
        let (_, first) = self.probe("GET", key, "").await;
        assert_eq!(first.status, StatusCode::OK, "seed GET {}", key);
        for _ in 0..100 {
            let (reached, answer) = self.probe("GET", key, "").await;
            assert_eq!(answer.status, StatusCode::OK);
            assert_eq!(answer.body, first.body);
            if !reached {
                return first.body;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        panic!("{} never became a cache hit", key);
    }

    /// HEAD `key` until a repeat is answered without reaching S3: the HEAD is cached.
    async fn cache_head(&self, key: &str) {
        let (_, first) = self.probe("HEAD", key, "").await;
        assert_eq!(first.status, StatusCode::OK, "seed HEAD {}", key);
        for _ in 0..100 {
            let (reached, answer) = self.probe("HEAD", key, "").await;
            assert_eq!(answer.status, StatusCode::OK);
            if !reached {
                return;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        panic!("HEAD {} never became a cache hit", key);
    }
}

/// Acceptance 1: on Amazon S3, a GET with `?x-corr=abc` of a cached key is a hit, and is not
/// counted as a bypass.
#[tokio::test]
async fn a_get_with_an_x_query_of_a_cached_key_is_a_hit() {
    let metrics = Arc::new(tokio::sync::RwLock::new(MetricsManager::new()));
    let h = aws_rig_with(None, Some(Arc::clone(&metrics))).await;
    let plain = h.cache("x-hit").await;
    let (reached, got) = h.probe("GET", "x-hit", "x-corr=abc").await;
    assert_eq!(got.status, StatusCode::OK);
    assert_eq!(got.body, plain);
    assert!(
        !reached,
        "a GET with ?x-corr=abc of a cached key must be served without reaching S3"
    );
    assert_eq!(x_cache(&got), Some("HIT"));
    assert_eq!(
        settled_bypass_count(&metrics, "unrecognised_query").await,
        0,
        "an x- query must not count as unrecognised_query"
    );
}

/// Acceptance 2: on Amazon S3, after a plain GET fills a key, GETs with different `x-corr`
/// values are hits whose bodies and headers equal the plain hit's.
#[tokio::test]
async fn gets_with_different_x_values_are_hits_equal_to_the_plain_hit() {
    let h = aws_rig().await;
    h.cache("x-equal").await;
    let (plain_reached, plain) = h.probe("GET", "x-equal", "").await;
    assert!(!plain_reached, "fixture: the plain GET is a hit");
    for query in ["x-corr=1", "x-corr=2"] {
        let (reached, got) = h.probe("GET", "x-equal", query).await;
        assert!(!reached, "a GET with ?{} must be a hit", query);
        assert_eq!(got.status, plain.status);
        assert_eq!(got.body, plain.body, "?{}: body", query);
        assert_eq!(
            comparable_headers(&got),
            comparable_headers(&plain),
            "?{}: headers",
            query
        );
    }
}

/// Acceptance 3: on Amazon S3, a miss with an encoded `x-` value reaches S3 with the client's
/// query byte for byte, and the next plain GET of the key is a hit.
#[tokio::test]
async fn a_miss_with_an_x_query_forwards_the_query_unchanged_and_fills() {
    let h = aws_rig().await;
    let query = "x-corr=a%20b%22c%26d";
    let (reached, got) = h.probe("GET", "x-miss", query).await;
    assert!(reached, "fixture: the first GET is a miss");
    assert_eq!(got.status, StatusCode::OK);
    let uris: Vec<String> = h.stub.captured().iter().map(|r| r.uri.clone()).collect();
    assert_eq!(uris.len(), 1, "one request to S3: {:?}", uris);
    assert!(
        uris[0].ends_with(&format!("{}?{}", AwsRig::raw("x-miss"), query)),
        "S3 must see the client's query byte for byte: {:?}",
        uris
    );
    // One plain GET, after the fill had time to land: a repeat loop would let this GET fill the
    // entry itself and turn the second into a hit whatever the x- request did.
    tokio::time::sleep(SETTLE).await;
    let (reached, again) = h.probe("GET", "x-miss", "").await;
    assert_eq!(again.body, got.body);
    assert!(
        !reached,
        "the next plain GET of the key must be a hit: the ?x-corr GET filled the entry"
    );
}

/// Acceptance 4: on Amazon S3, a HEAD with `?x-corr=1` of a key whose HEAD is cached is
/// answered from the cache.
#[tokio::test]
async fn a_head_with_an_x_query_of_a_cached_head_is_a_hit() {
    let h = aws_rig().await;
    h.cache_head("x-head").await;
    let (reached, got) = h.probe("HEAD", "x-head", "x-corr=1").await;
    assert_eq!(got.status, StatusCode::OK);
    assert!(
        !reached,
        "a HEAD with ?x-corr=1 of a cached HEAD must not reach S3"
    );
}

/// Acceptance 5: on Amazon S3, a `Cache-Control: no-cache` GET with an `x-` name of an uncached
/// key reaches S3 and fills the entry, so the next plain GET is a hit.
#[tokio::test]
async fn a_no_cache_get_with_an_x_query_reaches_s3_and_leaves_a_hit() {
    let h = aws_rig().await;
    let raw = AwsRig::raw("x-no-cache");
    let before = h.to_s3();
    let got = h
        .send(
            "GET",
            &format!("{}?x-corr=1", raw),
            &[("cache-control", "no-cache")],
        )
        .await;
    assert_eq!(got.status, StatusCode::OK);
    assert!(
        h.to_s3() > before,
        "a no-cache GET must reach S3 whatever its query"
    );
    // The key was not cached before the no-cache GET. One plain GET after the fill landed.
    tokio::time::sleep(SETTLE).await;
    let (reached, _) = h.probe("GET", "x-no-cache", "").await;
    assert!(
        !reached,
        "the next plain GET must be a hit: the no-cache ?x-corr GET refreshed the entry"
    );
}

/// Acceptance 6 (guard): on Amazon S3, each of these names still reaches S3 when the key is
/// cached, and counts `unrecognised_query` once.
#[tokio::test]
async fn names_that_are_not_custom_log_params_still_reach_s3() {
    let metrics = Arc::new(tokio::sync::RwLock::new(MetricsManager::new()));
    let h = aws_rig_with(None, Some(Arc::clone(&metrics))).await;
    h.cache("x-guard").await;
    let queries = [
        "x-amz-corr=1",
        "x-Amz-Corr=1",
        "x-AMZN-trace-id=1",
        "X-Corr=1",
        "x-corr%41=1",
        "x-a+b=1",
        "x-=1",
        "x-amz-server-side-encryption-customer-algorithm=AES256",
        "x-amz-checksum-mode=ENABLED",
    ];
    for (i, query) in queries.iter().enumerate() {
        let (reached, got) = h.probe("GET", "x-guard", query).await;
        assert_eq!(got.status, StatusCode::OK, "?{}", query);
        assert!(
            reached,
            "?{} must reach S3 although the key is cached",
            query
        );
        let want = (i + 1) as u64;
        assert_eq!(
            bypass_count_reaches(&metrics, "unrecognised_query", want).await,
            want,
            "?{} must count under unrecognised_query",
            query
        );
    }
}

/// Acceptance 7 (guard): on Amazon S3, an `x-` name does not change how another parameter is
/// decided.
#[tokio::test]
async fn an_x_query_beside_another_parameter_leaves_that_decision_alone() {
    let metrics = Arc::new(tokio::sync::RwLock::new(MetricsManager::new()));
    let h = aws_rig_with(None, Some(Arc::clone(&metrics))).await;
    h.cache("x-beside").await;
    h.cache_head("x-beside").await;
    for query in [
        "x-corr=1&versionId=v1",
        "x-corr=1&response-content-type=text%2Fplain",
        "x-corr=1&tagging",
    ] {
        let (reached, got) = h.probe("GET", "x-beside", query).await;
        assert_eq!(got.status, StatusCode::OK, "?{}", query);
        assert!(
            reached,
            "?{} must reach S3 although the key is cached",
            query
        );
        let last = h.stub.captured().last().map(|r| r.uri.clone());
        assert!(
            last.as_deref().is_some_and(|u| u.ends_with(query)),
            "?{}: S3 must be sent the client's query: {:?}",
            query,
            last
        );
    }
    let (reached, _) = h.probe("HEAD", "x-beside", "x-corr=1&partNumber=1").await;
    assert!(
        reached,
        "a HEAD ?x-corr=1&partNumber=1 must reach S3 although the key's HEAD is cached"
    );
    assert_eq!(
        settled_bypass_count(&metrics, "unrecognised_query").await,
        0,
        "each of these bypasses under its own reason, not unrecognised_query"
    );
}

/// Acceptance 8: on Amazon S3, an expired presigned GET carrying an `x-` name is answered `403`
/// by the proxy (guard), and a current one of a cached key is a hit.
#[tokio::test]
async fn a_presigned_get_with_an_x_query_is_checked_for_expiry_and_hits_when_current() {
    let h = aws_rig().await;
    let body = h.cache("x-presigned").await;
    let raw = AwsRig::raw("x-presigned");
    let before = h.to_s3();
    let expired = h
        .send_with(
            "GET",
            &format!(
                "{}?{}&X-Amz-Date=20200101T000000Z&X-Amz-Expires=60&x-corr=1",
                raw, PRESIGNED_FIXED
            ),
            &[],
            false,
        )
        .await;
    assert_eq!(expired.status, StatusCode::FORBIDDEN);
    assert_eq!(
        h.to_s3(),
        before,
        "an expired presigned URL is refused by the proxy"
    );
    let now = chrono::Utc::now().format("%Y%m%dT%H%M%SZ").to_string();
    let got = h
        .send_with(
            "GET",
            &format!(
                "{}?{}&X-Amz-Date={}&X-Amz-Expires=3600&x-corr=1",
                raw, PRESIGNED_FIXED, now
            ),
            &[],
            false,
        )
        .await;
    assert_eq!(got.status, StatusCode::OK);
    assert_eq!(
        (h.to_s3() > before, got.body),
        (false, body),
        "a current presigned GET with ?x-corr=1 of a cached key must be a hit"
    );
}

/// Acceptance 9 (R1 half): on Amazon S3, a bucket-root request with an `x-` name is forwarded
/// uncached and counted under `unshardable_cache_key`, not `unrecognised_query`.
#[tokio::test]
async fn a_bucket_root_get_with_an_x_query_counts_as_unshardable() {
    let metrics = Arc::new(tokio::sync::RwLock::new(MetricsManager::new()));
    let h = aws_rig_with(None, Some(Arc::clone(&metrics))).await;
    let root = format!("/{}", AWS_BUCKET);
    let _ = h.send("GET", &format!("{}?x-corr=1", root), &[]).await;
    assert!(h.to_s3() > 0, "fixture: the request reaches S3");
    assert_eq!(
        bypass_count_reaches(&metrics, "unshardable_cache_key", 1).await,
        1
    );
    assert_eq!(
        settled_bypass_count(&metrics, "unrecognised_query").await,
        0
    );
}

/// Acceptance 10: on Amazon S3, the access-log record of a hit with `?x-corr=abc` carries the
/// parameter.
#[tokio::test]
async fn the_access_log_record_of_an_x_query_hit_keeps_the_query() {
    let logs = TempDir::new().unwrap();
    let logger = logger_in(logs.path());
    let h = aws_rig_with(Some(Arc::clone(&logger)), None).await;
    h.cache("x-logged").await;
    let (reached, got) = h.probe("GET", "x-logged", "x-corr=abc").await;
    assert_eq!(got.status, StatusCode::OK);
    assert!(!reached, "fixture: the GET with ?x-corr=abc is a hit");
    let needle = format!("{}?x-corr=abc", AwsRig::raw("x-logged"));
    let mut lines = Vec::new();
    for _ in 0..50 {
        lines = access_log_lines(&logger, logs.path()).await;
        if lines.iter().any(|l| l.contains(&needle)) {
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert!(
        lines.iter().any(|l| l.contains(&needle)),
        "the hit's access-log record must keep ?x-corr=abc; lines: {:?}",
        lines
    );
}

/// SP composition: `//bucket/key` names an empty bucket when split before it is decoded
/// (RFC 3986), so the proxy sends it to S3 uncached, with or without a query, even through
/// an AWS path-style host after a plain GET of `/bucket/key` filled the object's entry.
#[tokio::test]
async fn a_doubled_slash_get_with_an_x_query_is_sent_to_s3_uncached() {
    const AWS_PATH_STYLE_HOST: &str = "s3.us-east-1.amazonaws.com";
    let body: &[u8] = b"composition body";
    let fixture = Fixture::new(test_config(body.len() as u64)).await;
    let stub = StubS3Client::new().with_default(
        StubResponse::ok(body.to_vec())
            .with_header("etag", "\"composition-etag\"")
            .with_header("last-modified", "Wed, 01 Jan 2025 00:00:00 GMT"),
    );
    let server = fixture.spawn_proxy(stub.clone().into_trait_object()).await;
    let host = [("host", AWS_PATH_STYLE_HOST)];
    let (status, _, plain) = proxy_get(server.addr, "/bucket/key", &host).await;
    assert_eq!(status, hyper::StatusCode::OK);
    assert_eq!(plain, body);
    let key =
        s3_proxy::cache::CacheManager::generate_cache_key("/bucket/key", Some(AWS_PATH_STYLE_HOST));
    common::wait_for_fill(&fixture.cache_manager, &key).await;
    let to_s3 = stub.captured().len();
    assert_eq!(to_s3, 1, "fixture: the plain GET reached S3 once");
    let (status, _, got) = proxy_get(server.addr, "//bucket/key", &host).await;
    assert_eq!(status, hyper::StatusCode::OK);
    assert_eq!(got, body);
    assert_eq!(
        stub.captured().len(),
        to_s3 + 1,
        "GET //bucket/key without a query must reach S3; requests to S3: {:?}",
        stub.captured()
            .iter()
            .map(|r| r.uri.clone())
            .collect::<Vec<_>>()
    );
    let (status, headers, got) = proxy_get(server.addr, "//bucket/key?x-corr=1", &host).await;
    assert_eq!(status, hyper::StatusCode::OK);
    assert_eq!(got, body);
    assert_eq!(
        stub.captured().len(),
        to_s3 + 2,
        "GET //bucket/key?x-corr=1 must reach S3; requests to S3: {:?}",
        stub.captured()
            .iter()
            .map(|r| r.uri.clone())
            .collect::<Vec<_>>()
    );
    assert_ne!(
        headers.get("x-cache").and_then(|v| v.to_str().ok()),
        Some("HIT")
    );
}

// ── To a host that is not Amazon S3, S3's request vocabulary only ───────────

/// Fixture check: the harness's origin is not an Amazon S3 host, so the request-vocabulary
/// gate and the `x-` query rule judge its requests.
fn assert_not_amazon_s3(h: &Harness) {
    assert_ne!(
        s3_proxy::origin_identity::origin_identity(&h.mock_host).as_deref(),
        Some("amazonaws.com"),
        "fixture: {} must not be an Amazon S3 host",
        h.mock_host
    );
}

/// GET or HEAD `key` with `query` and `headers`, reporting whether it reached the origin.
async fn probe_with(
    h: &Harness,
    method: &str,
    key: &str,
    query: &str,
    headers: &[(&str, &str)],
) -> (bool, Answer) {
    let raw = Harness::raw(key);
    let before = h.mock.gets(&raw);
    let target = if query.is_empty() {
        raw.clone()
    } else {
        format!("{}?{}", raw, query)
    };
    let answer = h.send(method, &target, headers, Bytes::new()).await;
    (h.mock.gets(&raw) > before, answer)
}

/// Red side (a): to a host that is not Amazon S3, `GET ?x-corr=1` of a cached key reaches the
/// origin, which answers it with a processed body, and the next plain GET is still served the
/// original. On a cold key the `x-` GET fills nothing.
#[tokio::test]
async fn an_x_query_to_a_host_that_is_not_amazon_s3_reaches_the_origin_and_fills_nothing() {
    let metrics = Arc::new(tokio::sync::RwLock::new(MetricsManager::new()));
    let h = harness_with(None, Some(Arc::clone(&metrics))).await;
    assert_not_amazon_s3(&h);
    h.mock.put("xq-cached", "xq original body");
    let plain = h.cache("xq-cached").await;
    let (reached, got) = h.probe("GET", "xq-cached", "x-corr=1").await;
    assert_eq!(got.status, StatusCode::OK);
    assert!(
        reached,
        "GET ?x-corr=1 to a host that is not Amazon S3 must reach the origin, not the cached entry"
    );
    assert_ne!(
        got.body, plain,
        "fixture: the origin answers the x- GET with other bytes"
    );
    tokio::time::sleep(SETTLE).await;
    let (reached, again) = h.probe("GET", "xq-cached", "").await;
    assert_eq!(
        (reached, again.body),
        (false, plain),
        "the next plain GET must be the original entry's hit"
    );

    h.mock.put("xq-cold", "xq cold body");
    let (reached, processed) = h.probe("GET", "xq-cold", "x-corr=1").await;
    assert!(reached, "fixture: the cold x- GET reaches the origin");
    assert_ne!(processed.body, Bytes::from_static(b"xq cold body"));
    tokio::time::sleep(SETTLE).await;
    let (reached, plain) = h.probe("GET", "xq-cold", "").await;
    assert_eq!(plain.body, Bytes::from_static(b"xq cold body"));
    assert!(
        reached,
        "a plain GET after a cold x- GET must reach the origin: the x- answer filled nothing"
    );
    assert_eq!(
        bypass_count_reaches(&metrics, "unrecognised_query", 2).await,
        2,
        "both x- GETs count under unrecognised_query"
    );
}

/// The archive-member GET that MinIO's `x-minio-extract` makes, then a plain GET of the same
/// path, which MinIO answers `404`.
async fn assert_extract_fills_nothing(archive: &str) {
    let metrics = Arc::new(tokio::sync::RwLock::new(MetricsManager::new()));
    let h = harness_with(None, Some(Arc::clone(&metrics))).await;
    assert_not_amazon_s3(&h);
    h.mock.put(&format!("{}.zip", archive), "zip archive bytes");
    let member = format!("{}.zip/m.csv", archive);
    let (reached, got) = probe_with(&h, "GET", &member, "", &[("x-minio-extract", "true")]).await;
    assert!(reached, "fixture: the extract GET reaches the origin");
    assert_eq!(
        got.status,
        StatusCode::OK,
        "fixture: the origin answers the member"
    );
    assert!(
        String::from_utf8_lossy(&got.body).starts_with("member m.csv"),
        "fixture: the member's bytes: {:?}",
        got.body
    );
    tokio::time::sleep(SETTLE).await;
    let (reached, plain) = h.probe("GET", &member, "").await;
    assert_eq!(
        (reached, plain.status),
        (true, StatusCode::NOT_FOUND),
        "a plain GET of {} must reach the origin and get its 404: the member filled nothing",
        member
    );
    assert_eq!(
        bypass_count_reaches(&metrics, "nonstandard_header", 1).await,
        1,
        "the extract GET counts under nonstandard_header"
    );
}

/// Red side (b), MinIO community: the member carries no ETag.
#[tokio::test]
async fn an_x_minio_extract_get_to_a_host_that_is_not_amazon_s3_fills_nothing() {
    assert_extract_fills_nothing("a").await;
}

/// Red side (b), a member that carries an ETag.
#[tokio::test]
async fn an_x_minio_extract_get_of_a_member_with_an_etag_fills_nothing() {
    assert_extract_fills_nothing("etagged").await;
}

/// Red side (c), header form: to a host that is not Amazon S3, a GET carrying Huawei OBS's
/// SSE-C key header fills nothing, so a GET without the key gets the origin's `403`.
#[tokio::test]
async fn an_obs_sse_c_key_header_to_a_host_that_is_not_amazon_s3_fills_nothing() {
    let h = harness().await;
    assert_not_amazon_s3(&h);
    h.mock.put("obs-ssec-header", "decrypted obs body");
    let (reached, got) = probe_with(
        &h,
        "GET",
        "obs-ssec-header",
        "",
        &[("x-obs-server-side-encryption-customer-key", "a2V5a2V5a2V5")],
    )
    .await;
    assert!(reached, "fixture: the keyed GET reaches the origin");
    assert_eq!(got.status, StatusCode::OK);
    tokio::time::sleep(SETTLE).await;
    let (reached, keyless) = h.probe("GET", "obs-ssec-header", "").await;
    assert_eq!(
        (reached, keyless.status),
        (true, StatusCode::FORBIDDEN),
        "a GET without the key must reach the origin and get its 403"
    );
}

/// Red side (c), query form: the same key as a query parameter fills nothing either.
#[tokio::test]
async fn an_obs_sse_c_key_query_to_a_host_that_is_not_amazon_s3_fills_nothing() {
    let h = harness().await;
    assert_not_amazon_s3(&h);
    h.mock.put("obs-ssec-query", "decrypted obs body");
    let (reached, got) = h
        .probe(
            "GET",
            "obs-ssec-query",
            "x-obs-server-side-encryption-customer-key=a2V5a2V5a2V5",
        )
        .await;
    assert!(reached, "fixture: the keyed GET reaches the origin");
    assert_eq!(got.status, StatusCode::OK);
    tokio::time::sleep(SETTLE).await;
    let (reached, keyless) = h.probe("GET", "obs-ssec-query", "").await;
    assert_eq!(
        (reached, keyless.status),
        (true, StatusCode::FORBIDDEN),
        "a GET without the key must reach the origin and get its 403"
    );
}

/// Red side (d): to a host that is not Amazon S3, a GET with `Accept-Encoding: gzip` fills
/// nothing; the next `identity` GET is a miss that fills, and the one after it a hit.
#[tokio::test]
async fn an_accept_encoding_gzip_get_to_a_host_that_is_not_amazon_s3_fills_nothing() {
    let metrics = Arc::new(tokio::sync::RwLock::new(MetricsManager::new()));
    let h = harness_with(None, Some(Arc::clone(&metrics))).await;
    assert_not_amazon_s3(&h);
    h.mock.put("gz-object", "gz plain body");
    let (reached, coded) =
        probe_with(&h, "GET", "gz-object", "", &[("accept-encoding", "gzip")]).await;
    assert!(reached, "fixture: the gzip GET reaches the origin");
    assert_eq!(
        coded.header("content-encoding"),
        Some("gzip"),
        "fixture: the origin answers a gzip reader with the gzip coding"
    );
    tokio::time::sleep(SETTLE).await;
    let identity = [("accept-encoding", "identity")];
    let (reached, first) = probe_with(&h, "GET", "gz-object", "", &identity).await;
    assert_eq!(first.body, Bytes::from_static(b"gz plain body"));
    assert_eq!(first.header("content-encoding"), None);
    assert!(
        reached,
        "the identity GET after the gzip GET must be a miss: the gzip answer filled nothing"
    );
    assert_eq!(
        bypass_count_reaches(&metrics, "nonstandard_header", 1).await,
        1,
        "the gzip GET counts under nonstandard_header"
    );
    let mut hit = None;
    for _ in 0..100 {
        let (reached, again) = probe_with(&h, "GET", "gz-object", "", &identity).await;
        if !reached {
            hit = Some(again);
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let hit = hit.expect("the identity GET's fill never served a hit");
    assert_eq!(hit.body, Bytes::from_static(b"gz plain body"));
    assert_eq!(hit.header("content-encoding"), None);
    assert_eq!(
        settled_bypass_count(&metrics, "nonstandard_header").await,
        1,
        "identity GETs are not counted"
    );
}

/// Each client's GetObject and HeadObject headers, less `host`,
/// `authorization` and `content-length`, which every request here carries. The `Range` and
/// `If-Match` lines some of them send are left to the unit rows, because this origin answers
/// every GET whole.
const CLIENT_GET_HEADERS: &[(&str, &[(&str, &str)])] = &[
    (
        "aws cli s3api",
        &[
            ("accept-encoding", "identity"),
            ("x-amz-checksum-mode", "ENABLED"),
            (
                "user-agent",
                "aws-cli/2.37.5 md/awscrt#0.27.6 ua/2.1 os/linux",
            ),
            (
                "amz-sdk-invocation-id",
                "6f0c6ba4-7e5c-4a48-9d55-2a2d21a5b0d1",
            ),
            ("amz-sdk-request", "attempt=1"),
            ("x-amz-date", "20261218T190100Z"),
            (
                "x-amz-content-sha256",
                "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855",
            ),
        ],
    ),
    (
        "aws cli s3 cp (CRT)",
        &[
            ("x-amz-checksum-mode", "enabled"),
            (
                "amz-sdk-invocation-id",
                "a1d5e8f2-2f1b-4c9a-8f0e-7b1c2d3e4f50",
            ),
            ("amz-sdk-request", "attempt=1; max=3"),
            (
                "user-agent",
                "aws-cli/2.37.5 md/awscrt#0.27.6 ft/s3-transfer",
            ),
            ("x-amz-content-sha256", "UNSIGNED-PAYLOAD"),
            ("x-amz-date", "20261218T190100Z"),
        ],
    ),
    (
        "boto3",
        &[
            ("Accept-Encoding", "identity"),
            ("X-Amz-Checksum-Mode", "ENABLED"),
            (
                "User-Agent",
                "Boto3/1.43.3 md/Botocore#1.45.3 ua/2.1 os/linux",
            ),
            (
                "Amz-Sdk-Invocation-Id",
                "0b1f2e3d-4c5b-6a79-8897-a6b5c4d3e2f1",
            ),
            ("Amz-Sdk-Request", "attempt=1; max=3"),
            ("X-Amz-Date", "20261218T190100Z"),
            ("X-Amz-Content-SHA256", "UNSIGNED-PAYLOAD"),
            ("X-Amz-Security-Token", "IQoJb3JpZ2luX2VjEXAMPLE"),
        ],
    ),
    (
        "aws sdk for rust",
        &[
            ("user-agent", "aws-sdk-rust/1.3.0 os/linux lang/rust/1.98.0"),
            ("x-amz-user-agent", "aws-sdk-rust/1.3.0 api/s3/1.100.0"),
            (
                "amz-sdk-invocation-id",
                "3c2b1a09-8f7e-4d6c-b5a4-938271605f4e",
            ),
            ("amz-sdk-request", "attempt=1; max=3"),
            ("x-amz-checksum-mode", "ENABLED"),
            ("x-amz-date", "20261218T190100Z"),
            (
                "x-amz-content-sha256",
                "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855",
            ),
        ],
    ),
    (
        "aws sdk for java v2",
        &[
            (
                "user-agent",
                "aws-sdk-java/2.31.0 Linux/6.1 OpenJDK_64-Bit_Server_VM/21",
            ),
            (
                "amz-sdk-invocation-id",
                "7e6d5c4b-3a29-1807-f6e5-d4c3b2a19087",
            ),
            ("amz-sdk-request", "attempt=1; max=4"),
            ("x-amz-checksum-mode", "ENABLED"),
            ("x-amz-date", "20261218T190100Z"),
            ("x-amz-content-sha256", "UNSIGNED-PAYLOAD"),
        ],
    ),
    (
        "aws sdk for go v2",
        &[
            ("accept-encoding", "identity"),
            (
                "user-agent",
                "aws-sdk-go-v2/1.36.0 ua/2.1 os/linux lang/go#1.24",
            ),
            (
                "amz-sdk-invocation-id",
                "9a8b7c6d-5e4f-3a2b-1c0d-e9f8a7b6c5d4",
            ),
            ("amz-sdk-request", "attempt=1; max=3"),
            ("x-amz-checksum-mode", "ENABLED"),
            ("x-amz-date", "20261218T190100Z"),
            (
                "x-amz-content-sha256",
                "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855",
            ),
        ],
    ),
    (
        "aws sdk for javascript v3 on node",
        &[
            (
                "user-agent",
                "aws-sdk-js/3.800.0 ua/2.1 os/linux lang/js md/nodejs#24.22.1",
            ),
            ("x-amz-user-agent", "aws-sdk-js/3.800.0"),
            (
                "amz-sdk-invocation-id",
                "1f2e3d4c-5b6a-7980-8a9b-0c1d2e3f4a5b",
            ),
            ("amz-sdk-request", "attempt=1; max=3"),
            ("x-amz-checksum-mode", "ENABLED"),
            ("x-amz-date", "20261218T190100Z"),
            ("x-amz-content-sha256", "UNSIGNED-PAYLOAD"),
        ],
    ),
    (
        "mountpoint for amazon s3",
        &[
            ("accept", "*/*"),
            ("x-amz-checksum-mode", "enabled"),
            (
                "user-agent",
                "mountpoint-s3/1.19.0 mountpoint-s3-client/0.15.0",
            ),
            ("x-amz-request-payer", "requester"),
            ("x-amz-expected-bucket-owner", "111122223333"),
            (
                "amz-sdk-invocation-id",
                "5d4c3b2a-1908-f7e6-d5c4-b3a291807f6e",
            ),
            ("amz-sdk-request", "attempt=1; max=10"),
            ("x-amz-date", "20261218T190100Z"),
            ("x-amz-content-sha256", "UNSIGNED-PAYLOAD"),
        ],
    ),
];

/// Each client's HeadObject headers where they differ from its GetObject's (no
/// `x-amz-checksum-mode`; Mountpoint's `accept: application/xml`).
const CLIENT_HEAD_HEADERS: &[(&str, &[(&str, &str)])] = &[
    (
        "aws cli s3api / s3 cp / boto3",
        &[
            ("accept-encoding", "identity"),
            (
                "user-agent",
                "Boto3/1.43.3 md/Botocore#1.45.3 ua/2.1 os/linux",
            ),
            (
                "amz-sdk-invocation-id",
                "0b1f2e3d-4c5b-6a79-8897-a6b5c4d3e2f2",
            ),
            ("amz-sdk-request", "attempt=1; max=3"),
            ("x-amz-date", "20261218T190100Z"),
            (
                "x-amz-content-sha256",
                "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855",
            ),
        ],
    ),
    (
        "aws sdk for go v2",
        &[
            ("accept-encoding", "identity"),
            (
                "user-agent",
                "aws-sdk-go-v2/1.36.0 ua/2.1 os/linux lang/go#1.24",
            ),
            (
                "amz-sdk-invocation-id",
                "9a8b7c6d-5e4f-3a2b-1c0d-e9f8a7b6c5d5",
            ),
            ("amz-sdk-request", "attempt=1; max=3"),
            ("x-amz-date", "20261218T190100Z"),
        ],
    ),
    (
        "mountpoint for amazon s3",
        &[
            ("accept", "application/xml"),
            ("x-amz-checksum-mode", "ENABLED"),
            (
                "user-agent",
                "mountpoint-s3/1.19.0 mountpoint-s3-client/0.15.0",
            ),
            (
                "amz-sdk-invocation-id",
                "5d4c3b2a-1908-f7e6-d5c4-b3a291807f6f",
            ),
            ("amz-sdk-request", "attempt=1; max=10"),
            ("x-amz-date", "20261218T190100Z"),
        ],
    ),
];

/// Send `method` with `headers` until a repeat is answered without reaching the origin, and
/// return whether the first one reached it.
async fn cached_with(h: &Harness, method: &str, key: &str, headers: &[(&str, &str)]) -> bool {
    let (first_reached, first) = probe_with(h, method, key, "", headers).await;
    assert_eq!(first.status, StatusCode::OK, "{} {}", method, key);
    for _ in 0..100 {
        let (reached, _) = probe_with(h, method, key, "", headers).await;
        if !reached {
            return first_reached;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    panic!(
        "{} {} with its client's headers never became a cache hit",
        method, key
    );
}

/// Green rows: to a host that is not Amazon S3, each SDK's, the CLI's and Mountpoint's GET
/// and HEAD fill the cache from their own miss and are then served from it, `x-id=GetObject`
/// included, and none counts under `nonstandard_header`.
#[tokio::test]
async fn sdk_cli_and_mountpoint_reads_to_a_host_that_is_not_amazon_s3_are_cached() {
    let metrics = Arc::new(tokio::sync::RwLock::new(MetricsManager::new()));
    let h = harness_with(None, Some(Arc::clone(&metrics))).await;
    assert_not_amazon_s3(&h);
    for (i, (client, headers)) in CLIENT_GET_HEADERS.iter().enumerate() {
        let key = format!("client-get-{}", i);
        h.mock.put(&key, "client body");
        assert!(
            cached_with(&h, "GET", &key, headers).await,
            "{}: fixture: its first GET is a miss",
            client
        );
    }
    for (i, (client, headers)) in CLIENT_HEAD_HEADERS.iter().enumerate() {
        let key = format!("client-head-{}", i);
        h.mock.put(&key, "client body");
        assert!(
            cached_with(&h, "HEAD", &key, headers).await,
            "{}: fixture: its first HEAD is a miss",
            client
        );
    }
    h.mock.put("client-x-id", "client body");
    let (reached, _) = h.probe("GET", "client-x-id", "x-id=GetObject").await;
    assert!(reached, "fixture: the first x-id GET is a miss");
    tokio::time::sleep(SETTLE).await;
    let (reached, _) = h.probe("GET", "client-x-id", "x-id=GetObject").await;
    assert!(!reached, "GET ?x-id=GetObject must be a hit");
    assert_eq!(
        settled_bypass_count(&metrics, "nonstandard_header").await,
        0
    );
    assert_eq!(
        settled_bypass_count(&metrics, "unrecognised_query").await,
        0
    );
}

/// To a host that is not Amazon S3, an entry a plain GET filled is not served to a GET
/// carrying a store header, `Forwarded`, an unlisted `x-amz-` or `x-forwarded-` name, or an
/// `Accept-Encoding` that allows compression: each reaches the
/// origin, and the next plain GET is still the entry's hit.
#[tokio::test]
async fn a_cached_plain_entry_is_not_served_to_a_store_header_get_to_a_host_that_is_not_amazon_s3()
{
    let metrics = Arc::new(tokio::sync::RwLock::new(MetricsManager::new()));
    let h = harness_with(None, Some(Arc::clone(&metrics))).await;
    assert_not_amazon_s3(&h);
    h.mock.put("sv-cached", "sv original body");
    let plain = h.cache("sv-cached").await;
    for headers in [
        &[("x-minio-extract", "true")][..],
        &[("accept-encoding", "gzip")][..],
        // A gateway can pick the bucket by `x-forwarded-host`; a store can read an `x-amz-`
        // name the proxy does not list. Neither is admitted by prefix.
        &[("x-forwarded-host", "other-bucket.example.com")][..],
        // RFC 7239 `Forwarded: host=` carries the same datum.
        &[("forwarded", "host=other-bucket.example.com")][..],
        &[("x-amz-unlisted-name", "1")][..],
    ] {
        let (reached, _) = probe_with(&h, "GET", "sv-cached", "", headers).await;
        assert!(
            reached,
            "a GET with {:?} to a host that is not Amazon S3 must reach the origin, not the cached plain entry",
            headers
        );
    }
    tokio::time::sleep(SETTLE).await;
    let (reached, again) = h.probe("GET", "sv-cached", "").await;
    assert_eq!(
        (reached, again.body),
        (false, plain),
        "the next plain GET must be the original entry's hit"
    );
    assert_eq!(
        bypass_count_reaches(&metrics, "nonstandard_header", 5).await,
        5,
        "all five GETs count under nonstandard_header"
    );
}
/// To a host that is not Amazon S3, curl's GET through `HTTP_PROXY` (absolute-form, with the
/// `Proxy-Connection: Keep-Alive` curl adds for a proxy) fills the cache from its miss and its
/// repeat is a hit.
#[tokio::test]
async fn a_curl_get_through_http_proxy_to_a_host_that_is_not_amazon_s3_is_cached() {
    let metrics = Arc::new(tokio::sync::RwLock::new(MetricsManager::new()));
    let h = harness_with(None, Some(Arc::clone(&metrics))).await;
    assert_not_amazon_s3(&h);
    h.mock.put("fp-curl", "forward proxy body");
    let raw = Harness::raw("fp-curl");
    let absolute = format!("http://{}{}", h.mock_host, raw);
    let curl = [
        ("user-agent", "curl/8.3.0"),
        ("accept", "*/*"),
        ("proxy-connection", "Keep-Alive"),
    ];
    let before = h.mock.gets(&raw);
    let first = h.send("GET", &absolute, &curl, Bytes::new()).await;
    assert_eq!(first.status, StatusCode::OK);
    assert_eq!(first.body, Bytes::from_static(b"forward proxy body"));
    assert_eq!(
        h.mock.gets(&raw),
        before + 1,
        "fixture: the first absolute-form GET reaches the origin"
    );
    let mut hit = false;
    for _ in 0..100 {
        let seen = h.mock.gets(&raw);
        let again = h.send("GET", &absolute, &curl, Bytes::new()).await;
        assert_eq!(again.body, Bytes::from_static(b"forward proxy body"));
        if h.mock.gets(&raw) == seen {
            hit = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(
        hit,
        "curl's GET through HTTP_PROXY to a host that is not Amazon S3 must become a cache hit"
    );
    assert_eq!(
        settled_bypass_count(&metrics, "nonstandard_header").await,
        0
    );
}
/// On Amazon S3 nothing changes: `?x-corr=1`, `x-minio-extract` and `Accept-Encoding: gzip`
/// are served from the entry a plain GET filled, a cold GET carrying them fills it, and none
/// is counted as a bypass.
#[tokio::test]
async fn on_amazon_s3_x_queries_store_headers_and_gzip_are_cached_as_before() {
    let metrics = Arc::new(tokio::sync::RwLock::new(MetricsManager::new()));
    let h = aws_rig_with(None, Some(Arc::clone(&metrics))).await;
    let plain = h.cache("aws-object").await;
    for (query, headers) in [
        ("x-corr=1", &[][..]),
        ("", &[("x-minio-extract", "true")][..]),
        ("", &[("accept-encoding", "gzip")][..]),
        ("", &[("accept-encoding", "gzip, deflate, br, zstd")][..]),
        (
            "x-oss-process=image%2Fresize%2Cw_300",
            &[("origin", "https://example.com")][..],
        ),
    ] {
        let (reached, got) = h.probe_with("GET", "aws-object", query, headers).await;
        assert_eq!(
            (reached, got.body),
            (false, plain.clone()),
            "?{} {:?} on Amazon S3 must be a hit",
            query,
            headers
        );
    }
    let (reached, _) = h
        .probe_with(
            "GET",
            "aws-cold",
            "x-corr=1",
            &[("x-minio-extract", "true"), ("accept-encoding", "gzip")],
        )
        .await;
    assert!(reached, "fixture: the cold GET is a miss");
    tokio::time::sleep(SETTLE).await;
    let (reached, _) = h.probe("GET", "aws-cold", "").await;
    assert!(!reached, "on Amazon S3 the cold GET filled the entry");
    assert_eq!(
        settled_bypass_count(&metrics, "nonstandard_header").await,
        0
    );
    assert_eq!(
        settled_bypass_count(&metrics, "unrecognised_query").await,
        0
    );
}
/// A `Cache-Control: no-cache` GET skips the cache lookup.
/// When S3 answers it `404` for a key this proxy has cached, the answer removes the cached copy,
/// so the next plain GET reaches S3 and is answered `404`. Red on a header-time step that treated
/// a request with no recorded lookup as having found nothing. Vacuity traps: the assertion reads
/// what the next plain GET is answered and whether it reached S3, not a counter; the fixture shows
/// the key was a cache hit with its `.meta` folded before the delete and that the no-cache GET
/// reached S3 and got its `404`, so the answer reached the no-cache arm with the copy published.
#[tokio::test]
async fn a_no_cache_get_answered_404_removes_the_cached_copy() {
    let h = harness().await;
    let key = "fx3-no-cache-404";
    h.mock.put(key, "version one body");
    let cached = h.cache(key).await;
    // Wait for the fold, so the copy is published and not only this proxy's unfolded fill.
    let mut published = false;
    for _ in 0..200 {
        if !h.cache_files("metadata", key, "meta").is_empty() {
            published = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    h.mock.state.lock().unwrap().versions.remove(key);
    let raw = Harness::raw(key);
    let before = h.mock.gets(&raw);
    let no_cache = h
        .send("GET", &raw, &[("cache-control", "no-cache")], Bytes::new())
        .await;
    let reached = h.mock.gets(&raw) > before;
    let (next_reached, next) = h.probe("GET", key, "").await;
    assert_eq!(
        (cached.is_empty(), published, reached, no_cache.status),
        (false, true, true, StatusCode::NOT_FOUND),
        "fixture: (the cached body is empty, the copy was folded, the no-cache GET reached S3, \
         its status)"
    );
    assert_eq!(
        (next_reached, next.status),
        (true, StatusCode::NOT_FOUND),
        "the next plain GET was served the deleted object's cached copy: (reached S3, status)"
    );
}
