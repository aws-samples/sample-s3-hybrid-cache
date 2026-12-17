//! A widened ranged GET of a key that no `.meta` describes yet answers with the origin's object
//! headers, taken from the S3 response or the journal `Add` its bytes came with, and never with
//! another version's.
//!
//! No consolidator runs in these harnesses, so no `.meta` can appear between a fill and the read
//! that follows it, and each test checks that none did: the head the client receives can only
//! have come with the Page's bytes. Requests are anonymous (no `Authorization`), so their `Range`
//! is unsigned and the proxy widens it to the 1024-byte page the `cache_rules.json` rule names.
//! The origin sends headers the requests never carry (`x-amz-meta-owner`, `x-amz-version-id`,
//! `content-disposition` and the rest), so an assertion on one of them reads a value only the
//! origin's head can supply.
use std::net::SocketAddr;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use bytes::Bytes;
use http_body_util::{BodyExt, Full};
use hyper::body::Incoming;
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper::{HeaderMap, Method, Request, Response, StatusCode};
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

const ORIGIN_HOST: &str = "w1031widen.mrap.accesspoint.s3-global.amazonaws.com";
const OBJECT_PATH: &str = "/widened-object.bin";
const OBJECT_LEN: usize = 4096;
const PAGE: usize = 1024;
const RULES: &str =
    r#"{"rules":[{"pattern":"**","page_widening":true,"page_size":1024,"get_ttl":"1h"}]}"#;
/// Bound on one request.
const STEP: Duration = Duration::from_secs(20);

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Version {
    X,
    Y,
}

impl Version {
    fn etag(self) -> &'static str {
        match self {
            Version::X => "\"etag-w1031-x\"",
            Version::Y => "\"etag-w1031-y\"",
        }
    }

    fn last_modified(self) -> &'static str {
        match self {
            Version::X => "Wed, 01 Jan 2025 00:00:00 GMT",
            Version::Y => "Thu, 02 Jan 2025 00:00:00 GMT",
        }
    }

    fn version_id(self) -> &'static str {
        match self {
            Version::X => "w1031-version-x",
            Version::Y => "w1031-version-y",
        }
    }

    /// Bytes that differ between the versions at every offset.
    fn bytes(self) -> Vec<u8> {
        (0..OBJECT_LEN)
            .map(|i| match self {
                Version::X => ((i % 251) as u8).wrapping_mul(3),
                Version::Y => ((i % 251) as u8).wrapping_mul(5).wrapping_add(1),
            })
            .collect()
    }

    /// The object headers the origin sends with this version, beyond the per-response ones.
    fn object_headers(self) -> Vec<(&'static str, &'static str)> {
        vec![
            ("etag", self.etag()),
            ("last-modified", self.last_modified()),
            ("content-type", "application/x-w1031"),
            ("cache-control", "max-age=60"),
            ("content-disposition", "attachment; filename=\"w1031.bin\""),
            ("content-encoding", "x-w1031"),
            ("expires", "Thu, 01 Jan 2099 00:00:00 GMT"),
            ("x-amz-version-id", self.version_id()),
            ("x-amz-meta-owner", "w1031"),
            ("x-amz-server-side-encryption", "AES256"),
        ]
    }
}

/// One request that reached the origin.
#[derive(Clone, Debug)]
struct Seen {
    method: String,
    range: Option<String>,
    if_match: Option<String>,
}

type Hook = Box<dyn FnOnce() + Send>;

struct MockState {
    current: Version,
    seen: Vec<Seen>,
    /// Run once, when the origin receives a GET whose `Range` is exactly this, after the
    /// version that request is answered with was chosen.
    hook: Option<(String, Hook)>,
}

#[derive(Clone)]
struct MockOrigin {
    state: Arc<Mutex<MockState>>,
}

impl MockOrigin {
    fn new(current: Version) -> Self {
        Self {
            state: Arc::new(Mutex::new(MockState {
                current,
                seen: Vec::new(),
                hook: None,
            })),
        }
    }

    fn set_current(&self, version: Version) {
        self.state.lock().unwrap().current = version;
    }

    fn on_range(&self, range: &str, hook: Hook) {
        self.state.lock().unwrap().hook = Some((range.to_string(), hook));
    }

    fn seen(&self) -> Vec<Seen> {
        self.state.lock().unwrap().seen.clone()
    }

    fn gets(&self) -> Vec<Seen> {
        self.seen()
            .into_iter()
            .filter(|s| s.method == "GET")
            .collect()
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
        let path = req.uri().path().to_string();
        let (served, hook) = {
            let mut st = self.state.lock().unwrap();
            let served = st.current;
            st.seen.push(Seen {
                method: method.to_string(),
                range: range.clone(),
                if_match: if_match.clone(),
            });
            let fire = method == Method::GET
                && st
                    .hook
                    .as_ref()
                    .is_some_and(|(r, _)| Some(r.as_str()) == range.as_deref());
            let hook = if fire { st.hook.take() } else { None };
            (served, hook)
        };
        if let Some((_, hook)) = hook {
            hook();
        }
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
        let data = served.bytes();
        let (status, start, end) = match range.as_deref().and_then(parse_range) {
            Some((start, end)) => (StatusCode::PARTIAL_CONTENT, start, end),
            None => (StatusCode::OK, 0, OBJECT_LEN - 1),
        };
        let body = Bytes::copy_from_slice(&data[start..=end]);
        let mut builder = Response::builder()
            .status(status)
            .header("content-length", body.len().to_string())
            .header("accept-ranges", "bytes");
        for (name, value) in served.object_headers() {
            builder = builder.header(name, value);
        }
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

/// `bytes=A-B`, `bytes=A-` and `bytes=-N`, clamped to the object.
fn parse_range(spec: &str) -> Option<(usize, usize)> {
    let (first, last) = spec.trim().strip_prefix("bytes=")?.split_once('-')?;
    if first.trim().is_empty() {
        let n = last.trim().parse::<usize>().ok()?.min(OBJECT_LEN);
        return (n > 0).then_some((OBJECT_LEN - n, OBJECT_LEN - 1));
    }
    let start = first.trim().parse::<usize>().ok()?;
    let end = if last.trim().is_empty() {
        OBJECT_LEN - 1
    } else {
        last.trim().parse::<usize>().ok()?.min(OBJECT_LEN - 1)
    };
    (start < OBJECT_LEN && start <= end).then_some((start, end))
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

    fn etag(&self) -> Option<&str> {
        self.header("etag")
    }

    /// The version the body is wholly, over `first..=last`, if either.
    fn version(&self, first: usize, last: usize) -> Option<Version> {
        let matches = |v: Version| self.body[..] == v.bytes()[first..=last];
        match (matches(Version::X), matches(Version::Y)) {
            (true, false) => Some(Version::X),
            (false, true) => Some(Version::Y),
            _ => None,
        }
    }

    /// The origin's object headers for `version` that this answer lacks or carries with another
    /// value, as `name (got ...)`.
    fn head_gaps(&self, version: Version) -> Vec<String> {
        version
            .object_headers()
            .into_iter()
            .filter(|(name, want)| self.header(name) != Some(*want))
            .map(|(name, _)| format!("{name} (got {:?})", self.header(name)))
            .collect()
    }
}

struct Harness {
    _dir: TempDir,
    mock: MockOrigin,
    proxy: SocketAddr,
    host_header: String,
    cache_manager: Arc<CacheManager>,
    _mock_shutdown: oneshot::Sender<()>,
    _proxy_shutdown: oneshot::Sender<()>,
}

/// A proxy with a `page_widening` rule in front of the loopback origin, and no consolidator.
async fn harness(initial: Version) -> Harness {
    let _ = rustls::crypto::ring::default_provider().install_default();
    let mock = MockOrigin::new(initial);
    let (mock_addr, mock_shutdown) = mock.clone().spawn().await;
    let host_header = format!("{ORIGIN_HOST}:{}", mock_addr.port());
    let dir = TempDir::new().unwrap();
    std::fs::write(dir.path().join("cache_rules.json"), RULES).unwrap();
    let mut config = Config::default();
    config.cache.cache_dir = dir.path().to_path_buf();
    config.cache.write_cache_enabled = true;
    config.cache.read_cache_enabled = true;
    config.cache.download_coordination.enabled = false;
    config.cache.get_ttl = Duration::from_secs(3600);
    config.cache.head_ttl = Duration::from_secs(3600);
    config.cache.bucket_settings_staleness_threshold = Duration::ZERO;
    config
        .connection_pool
        .endpoint_overrides
        .insert(ORIGIN_HOST.to_string(), vec!["127.0.0.1".to_string()]);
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
        _dir: dir,
        mock,
        proxy,
        host_header,
        cache_manager,
        _mock_shutdown: mock_shutdown,
        _proxy_shutdown: proxy_shutdown,
    }
}

impl Harness {
    /// An anonymous GET of the object through the proxy with `range` (`bytes=...`), and
    /// `if-match` when given.
    async fn get(&self, range: &str, if_match: Option<&str>) -> Answer {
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
                .header("range", range);
            if let Some(etag) = if_match {
                builder = builder.header("if-match", etag);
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
            .unwrap_or_else(|_| panic!("GET {range} timed out"))
    }

    fn cache_key() -> String {
        CacheManager::generate_cache_key(OBJECT_PATH, Some(ORIGIN_HOST))
    }

    /// Whether the key's `.meta` exists on the volume.
    fn meta_exists(&self) -> bool {
        self.cache_manager
            .get_new_metadata_file_path(&Self::cache_key())
            .exists()
    }

    /// What an overwrite acknowledged through another proxy leaves: a fresh token in the key's
    /// write-order marker (`{object}.wtok`), and a `.meta` naming `version` that lists no
    /// ranges. The fresh token makes a fill in flight drop before it reads the `.meta`, so the
    /// `.meta` survives it.
    fn plant_meta(cache_manager: &CacheManager, version: Version) {
        let key = Self::cache_key();
        let meta = s3_proxy::cache_types::NewCacheMetadata {
            cache_key: key.clone(),
            object_metadata: s3_proxy::cache_types::ObjectMetadata {
                etag: version.etag().to_string(),
                last_modified: version.last_modified().to_string(),
                content_length: OBJECT_LEN as u64,
                ..Default::default()
            },
            expires_at: std::time::SystemTime::now() + Duration::from_secs(3600),
            ..Default::default()
        };
        let path = cache_manager.get_new_metadata_file_path(&key);
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        let marker = serde_json::json!({ "token": "w1031-overwrite", "cache_key": key });
        std::fs::write(path.with_extension("wtok"), marker.to_string()).unwrap();
        std::fs::write(&path, serde_json::to_vec(&meta).unwrap()).unwrap();
    }
}

/// Assert `answer` is a `206` of version `version` over `first..=last` carrying every object
/// header the origin sent with that version.
fn assert_origin_head(answer: &Answer, version: Version, first: usize, last: usize, what: &str) {
    assert_eq!(
        answer.status,
        StatusCode::PARTIAL_CONTENT,
        "{what}: status {} with a {} byte body",
        answer.status,
        answer.body.len()
    );
    assert_eq!(
        answer.version(first, last),
        Some(version),
        "{what}: the body ({} bytes over {first}-{last}) is not all of version {version:?}",
        answer.body.len()
    );
    assert_eq!(
        answer.header("content-range"),
        Some(format!("bytes {first}-{last}/{OBJECT_LEN}").as_str()),
        "{what}: content-range"
    );
    let gaps = answer.head_gaps(version);
    assert!(
        gaps.is_empty(),
        "{what}: the response lacks the origin's object headers for the version its bytes are: {}",
        gaps.join(", ")
    );
}

/// A cold widened read: the Page is fetched, journaled and not folded, and the response's head
/// is the fetched response's. The guard is the head `serve_widened_pages` builds when no `.meta`
/// names the bytes' ETag.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_cold_widened_read_carries_the_origins_head() {
    let h = harness(Version::X).await;
    assert!(!h.meta_exists(), "fixture: a .meta exists before the read");
    let answer = h.get("bytes=0-99", None).await;
    let gets = h.mock.gets();
    assert_eq!(
        gets.iter().map(|s| s.range.as_deref()).collect::<Vec<_>>(),
        vec![Some("bytes=0-1023")],
        "fixture: the read was not widened to page 0 in one origin GET"
    );
    assert!(
        !h.meta_exists(),
        "fixture: a .meta appeared, so the head could have come from it"
    );
    assert_origin_head(&answer, Version::X, 0, 99, "cold widened read");
}

/// A widened read served from this instance's journal before any fold: no origin request, no
/// `.meta`, and the head the journal `Add` recorded.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_widened_read_served_from_the_journal_carries_the_origins_head() {
    let h = harness(Version::X).await;
    let seed = h.get("bytes=0-99", None).await;
    assert_eq!(seed.status, StatusCode::PARTIAL_CONTENT, "seed read");
    assert_eq!(
        h.mock.gets().len(),
        1,
        "fixture: the seed read was not one origin GET"
    );
    let answer = h.get("bytes=200-299", None).await;
    assert_eq!(
        h.mock.gets().len(),
        1,
        "fixture: the second read went to the origin, so it was not served from the journal"
    );
    assert!(
        !h.meta_exists(),
        "fixture: a .meta appeared, so the head could have come from it"
    );
    assert_origin_head(&answer, Version::X, 200, 299, "journal-served widened read");
}

/// A size-unknown suffix (`bytes=-N` with no `.meta`) is widened to `bytes=-page_size`, and its
/// response's head is that response's.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_cold_widened_suffix_read_carries_the_origins_head() {
    let h = harness(Version::X).await;
    let answer = h.get("bytes=-100", None).await;
    assert_eq!(
        h.mock
            .gets()
            .iter()
            .map(|s| s.range.as_deref())
            .collect::<Vec<_>>(),
        vec![Some("bytes=-1024")],
        "fixture: the suffix read was not widened to bytes=-1024"
    );
    assert_origin_head(
        &answer,
        Version::X,
        OBJECT_LEN - 100,
        OBJECT_LEN - 1,
        "cold widened suffix read",
    );
}

/// The `.meta` names another version than the Page's bytes: an overwrite to Y is acknowledged
/// through another proxy while the Page of X is being fetched ([`Harness::plant_meta`]). The response must never be X's bytes
/// under Y's head. The guard is the version check after the head is resolved, which sends the
/// read to the origin unwidened (`bytes=0-99`).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_widened_read_never_pairs_the_pages_bytes_with_another_versions_meta() {
    let h = harness(Version::X).await;
    let cache_manager = Arc::clone(&h.cache_manager);
    let mock = h.mock.clone();
    h.mock.on_range(
        "bytes=0-1023",
        Box::new(move || {
            Harness::plant_meta(&cache_manager, Version::Y);
            mock.set_current(Version::Y);
        }),
    );
    let answer = h.get("bytes=0-99", None).await;
    let ranges: Vec<Option<String>> = h.mock.gets().into_iter().map(|s| s.range).collect();
    assert_eq!(
        ranges.first().cloned().flatten().as_deref(),
        Some("bytes=0-1023"),
        "fixture: the read was not widened (origin saw {ranges:?})"
    );
    assert!(
        ranges.iter().any(|r| r.as_deref() == Some("bytes=0-99")),
        "fixture: the version check never sent the read to the origin unwidened, so the \
         mismatch was not reached (origin saw {ranges:?}; answered {} etag {:?} body {:?}; \
         .meta on the volume: {})",
        answer.status,
        answer.etag(),
        answer.version(0, 99),
        h.meta_exists()
    );
    let version = answer.version(0, 99);
    assert!(
        version.is_some(),
        "the body is neither all of X nor all of Y"
    );
    assert_eq!(
        answer.etag(),
        version.map(Version::etag),
        "the body is version {version:?} and the ETag served with it names another"
    );
    assert_eq!(
        answer.header("last-modified"),
        version.map(Version::last_modified),
        "the body is version {version:?} and the Last-Modified served with it names another"
    );
    assert!(
        !h.meta_exists(),
        "fixture: the other version's .meta is still on the volume, so the read reached a \
         generic fallback (which also sends bytes=0-99) and not the version check, whose \
         fallback invalidates the key"
    );
}

/// A download manager that pins later parts with the first part's `ETag` (s3transfer with
/// `when_required`, the Rust transfer manager, the Go v2 `manager` Downloader) reads part 1
/// cold through a widened read; the object is overwritten; it reads part 2 with
/// `If-Match: <part 1's ETag>`. S3 directly answers part 2 with `412`. Through the proxy it must
/// too, never with the new version's bytes.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_downloader_pinning_the_first_parts_etag_gets_412_after_an_overwrite() {
    let h = harness(Version::X).await;
    let part1 = h.get("bytes=0-99", None).await;
    assert_eq!(part1.status, StatusCode::PARTIAL_CONTENT, "part 1");
    assert_eq!(part1.version(0, 99), Some(Version::X), "part 1's body");
    h.mock.set_current(Version::Y);
    let pin = part1.etag().map(str::to_string);
    let part2 = h
        .get(&format!("bytes={}-{}", PAGE, PAGE + 99), pin.as_deref())
        .await;
    let part2_version = (part2.status == StatusCode::PARTIAL_CONTENT)
        .then(|| part2.version(PAGE, PAGE + 99))
        .flatten();
    assert_eq!(
        part2.status,
        StatusCode::PRECONDITION_FAILED,
        "part 2 was sent {} and answered {} with version {:?} bytes after part 1's version X: \
         the downloader assembles a file of two versions",
        match &pin {
            Some(etag) => format!("with If-Match: {etag}"),
            None => "unpinned (part 1 carried no ETag)".to_string(),
        },
        part2.status,
        part2_version
    );
    assert!(
        h.mock
            .gets()
            .iter()
            .any(|s| s.if_match.as_deref() == Some(Version::X.etag())),
        "the origin never saw part 2's If-Match"
    );
}
