//! The result document of a CompleteMultipartUpload, CopyObject or UploadPartCopy that S3 passes
//! head-first reaches the client only after the result's cache work: S3's keep-alive
//! whitespace passes as it arrives, and everything from the first other byte waits for the
//! end of the body and the settle it triggers, even when the origin sends the result in an
//! earlier write than the chunked terminator. These tests also cover the pass-through arms
//! the ordering tests do not reach: the unsigned router's uncached arm, the request-spelling
//! re-settles, UploadPartCopy, a result stamp that runs out of the write's budget, and the
//! completion skip for an upload with no recorded representation headers.
//!
//! The origin is the ordering tests' raw socket: a GET answers the old version until the slow
//! write's result is sent and the new version after; `x-fixture-split-ms` delays the
//! terminator after the result chunk.
use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use bytes::Bytes;
use http_body_util::{BodyExt, Full};
use hyper::body::Incoming;
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper::{Request, StatusCode};
use hyper_util::rt::TokioIo;
use tempfile::TempDir;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{oneshot, Mutex, Semaphore};

use s3_proxy::cache::{CacheEvictionAlgorithm, CacheManager};
use s3_proxy::config::{Config, UpstreamOverrideConfig, UpstreamScheme};
use s3_proxy::http_proxy::HttpProxy;
use s3_proxy::inflight_ledger::InflightLedger;
use s3_proxy::inflight_tracker::InFlightTracker;
use s3_proxy::logging::LoggerManager;
use s3_proxy::range_handler::RangeHandler;
use s3_proxy::s3_client::S3Client;
use s3_proxy::S3ClientApi;

const AUTH: &str = "AWS4-HMAC-SHA256 Credential=AKIAIOSFODNN7EXAMPLE/20260101/us-east-1/s3/aws4_request, SignedHeaders=host;x-amz-date, Signature=0000"; // gitleaks:allow
const TEST_BOUND: Duration = Duration::from_secs(60);
/// The proxy's upstream idle bound: longer than the origin's gap between whitespace bytes.
const PATIENT_IDLE: Duration = Duration::from_secs(2);
/// How long the origin sends whitespace before the result: the window the GETs use.
const WINDOW: Duration = Duration::from_secs(4);
const WHITESPACE_GAP: Duration = Duration::from_millis(250);
const KEY: &str = "/bucket/fixture-object";
const UPLOAD: &str = "UPLOAD1";
const PART_ETAG: &str = "\"0123456789abcdef0123456789abcdef\"";
const COMPLETED_ETAG: &str = "&quot;fedcba9876543210fedcba9876543210-1&quot;";
const COMPLETE_BODY: &str = "<CompleteMultipartUpload><Part><PartNumber>1</PartNumber><ETag>\"0123456789abcdef0123456789abcdef\"</ETag></Part></CompleteMultipartUpload>";
const OLD_BODY: &[u8] = b"fixture object, the replaced version";
const OLD_ETAG: &str = "\"00000000000000000000000000000001\"";
const NEW_BODY: &[u8] = b"fixture object, the version the write made";
const NEW_ETAG: &str = "\"00000000000000000000000000000002\"";

/// The result document S3 sends for the request whose head is `head` (lower-cased).
fn result_document(head: &str) -> String {
    if head.starts_with("post ") {
        format!("<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n<CompleteMultipartUploadResult><Bucket>bucket</Bucket><Key>fixture</Key><ETag>{COMPLETED_ETAG}</ETag></CompleteMultipartUploadResult>")
    } else {
        "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n<CopyObjectResult><ETag>&quot;00000000000000000000000000000002&quot;</ETag><LastModified>2026-01-01T00:00:00.000Z</LastModified></CopyObjectResult>".to_string()
    }
}

fn chunk(data: &[u8]) -> Vec<u8> {
    let mut out = format!("{:x}\r\n", data.len()).into_bytes();
    out.extend_from_slice(data);
    out.extend_from_slice(b"\r\n");
    out
}

/// What the origin has done: whether the slow write has been applied, and how many GETs
/// reached it.
#[derive(Default)]
struct OriginState {
    committed: AtomicBool,
    gets: AtomicUsize,
}

/// An origin that reads each request's head and `Content-Length` body, one request per
/// connection. A GET gets the old version until a slow write is applied and the new one
/// after. CreateMultipartUpload gets [`UPLOAD`]; UploadPart gets [`PART_ETAG`]. A completion
/// or copy gets a chunked `200` head at once, then a one-byte whitespace chunk every
/// [`WHITESPACE_GAP`] for `x-fixture-whitespace-ms`, then what `x-fixture-end` names: `result`
/// (the default: the write is applied, then the result and, after `x-fixture-split-ms`, the
/// terminator are sent), or `silence` (the write is applied and nothing more is sent, the
/// connection held open).
async fn origin(state: Arc<OriginState>) -> SocketAddr {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        while let Ok((mut stream, _)) = listener.accept().await {
            let state = Arc::clone(&state);
            tokio::spawn(async move {
                let mut seen = Vec::new();
                let mut byte = [0u8; 1];
                while !seen.ends_with(b"\r\n\r\n") {
                    if stream.read(&mut byte).await.unwrap_or(0) == 0 {
                        return;
                    }
                    seen.push(byte[0]);
                }
                let head = String::from_utf8_lossy(&seen).to_ascii_lowercase();
                let header = |name: &str| {
                    head.lines()
                        .find_map(|l| l.strip_prefix(&format!("{name}:")))
                        .map(|v| v.trim().to_string())
                };
                let len = header("content-length")
                    .and_then(|v| v.parse::<usize>().ok())
                    .unwrap_or(0);
                let mut body = vec![0u8; len];
                let _ = stream.read_exact(&mut body).await;
                let request_line = head.lines().next().unwrap_or("").to_string();
                let slow = (request_line.starts_with("post ")
                    && request_line.contains("uploadid="))
                    || header("x-amz-copy-source").is_some();
                if request_line.starts_with("get ") {
                    state.gets.fetch_add(1, Ordering::SeqCst);
                    let (body, etag) = if state.committed.load(Ordering::SeqCst) {
                        (NEW_BODY, NEW_ETAG)
                    } else {
                        (OLD_BODY, OLD_ETAG)
                    };
                    let head = format!(
                        "HTTP/1.1 200 OK\r\nETag: {etag}\r\nLast-Modified: Wed, 01 Jan 2026 00:00:00 GMT\r\nContent-Type: application/octet-stream\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                        body.len()
                    );
                    let _ = stream.write_all(head.as_bytes()).await;
                    let _ = stream.write_all(body).await;
                } else if request_line.starts_with("post ") && request_line.contains("?uploads") {
                    let xml = format!("<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n<InitiateMultipartUploadResult><Bucket>bucket</Bucket><Key>fixture</Key><UploadId>{UPLOAD}</UploadId></InitiateMultipartUploadResult>");
                    let head = format!(
                        "HTTP/1.1 200 OK\r\nContent-Type: application/xml\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                        xml.len()
                    );
                    let _ = stream.write_all(head.as_bytes()).await;
                    let _ = stream.write_all(xml.as_bytes()).await;
                } else if slow {
                    let _ = stream
                        .write_all(b"HTTP/1.1 200 OK\r\nContent-Type: application/xml\r\nTransfer-Encoding: chunked\r\nConnection: close\r\n\r\n")
                        .await;
                    let whitespace = header("x-fixture-whitespace-ms")
                        .and_then(|v| v.parse::<u64>().ok())
                        .map(Duration::from_millis)
                        .unwrap_or_default();
                    let started = Instant::now();
                    while started.elapsed() < whitespace {
                        if stream.write_all(&chunk(b" ")).await.is_err() {
                            return;
                        }
                        tokio::time::sleep(WHITESPACE_GAP).await;
                    }
                    state.committed.store(true, Ordering::SeqCst);
                    if header("x-fixture-end").as_deref() == Some("silence") {
                        let _held = stream;
                        std::future::pending::<()>().await;
                        return;
                    }
                    let _ = stream
                        .write_all(&chunk(result_document(&head).as_bytes()))
                        .await;
                    let _ = stream.flush().await;
                    let split = header("x-fixture-split-ms")
                        .and_then(|v| v.parse::<u64>().ok())
                        .map(Duration::from_millis)
                        .unwrap_or_default();
                    tokio::time::sleep(split).await;
                    let _ = stream.write_all(b"0\r\n\r\n").await;
                } else {
                    // UploadPart, and any other write.
                    let head = format!("HTTP/1.1 200 OK\r\nETag: {PART_ETAG}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n");
                    let _ = stream.write_all(head.as_bytes()).await;
                }
            });
        }
    });
    addr
}

struct Proxy {
    _shutdown: oneshot::Sender<()>,
    addr: SocketAddr,
    dir: TempDir,
    origin_host: String,
    origin: Arc<OriginState>,
    cache: Arc<CacheManager>,
}

/// The proxy reaching the origin over plain HTTP with `idle` as its upstream idle bound, the
/// write cache on or off, logging access to `logger` when given.
async fn proxy(
    idle: Duration,
    write_cache_enabled: bool,
    logger: Option<Arc<Mutex<LoggerManager>>>,
) -> Proxy {
    let _ = rustls::crypto::ring::default_provider().install_default();
    let state = Arc::new(OriginState::default());
    let origin = origin(Arc::clone(&state)).await;
    let origin_host = format!("127.0.0.1:{}", origin.port());
    let dir = TempDir::new().unwrap();
    let mut config = Config::default();
    config.cache.cache_dir = dir.path().to_path_buf();
    config.cache.ram_cache_enabled = false;
    config.cache.write_cache_enabled = write_cache_enabled;
    config.cache.read_cache_enabled = true;
    config.cache.download_coordination.enabled = false;
    config.connection_pool.upstream_write_idle_timeout = idle;
    config.connection_pool.upstream_overrides.insert(
        origin_host.clone(),
        UpstreamOverrideConfig {
            scheme: UpstreamScheme::Http,
            validate_tls: true,
        },
    );
    let config = Arc::new(config);
    let cache_manager = Arc::new(CacheManager::new_with_shared_storage(
        config.cache.cache_dir.clone(),
        config.cache.ram_cache_enabled,
        config.cache.max_ram_cache_size,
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
        config.cache.ram_cache_shard_count,
        config.connection_pool.upstream_first_byte_timeout,
    ));
    let cache = Arc::clone(&cache_manager);
    let ledger = Arc::new(InflightLedger::new(64 * 1024 * 1024));
    let s3_client: Arc<dyn S3ClientApi + Send + Sync> = Arc::new(
        S3Client::new(&config.connection_pool, None)
            .expect("s3 client")
            .with_request_timeout(Duration::from_secs(2))
            .with_inflight_ledger(Arc::clone(&ledger)),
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
    let inflight_tracker = Arc::new(InFlightTracker::new());
    let request_semaphore = Arc::new(Semaphore::new(8));
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind proxy");
    let addr = listener.local_addr().unwrap();
    let (shutdown, mut rx) = oneshot::channel::<()>();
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
                            async move {
                                HttpProxy::handle_request(
                                    req, peer, config, cache_manager, s3_client, range_handler,
                                    request_semaphore, None, logger, inflight_tracker, None,
                                    None, None, inflight_ledger,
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
        _shutdown: shutdown,
        addr,
        dir,
        origin_host,
        origin: state,
        cache,
    }
}

/// One request through the proxy: its status and body, or why the body did not complete.
struct Exchange {
    status: Option<StatusCode>,
    body: Result<Bytes, String>,
}

/// Send one request; `head_seen` is told when the response head arrives, before the body is
/// read. A request carrying `x-fixture-presigned` has no `Authorization` header.
async fn exchange(
    p: &Proxy,
    method: &str,
    path_and_query: &str,
    extra: &[(&str, &str)],
    body: Vec<u8>,
    head_seen: Option<oneshot::Sender<()>>,
) -> Exchange {
    let fut = async {
        let stream = TcpStream::connect(p.addr).await.expect("connect");
        let (mut sender, conn) = hyper::client::conn::http1::handshake(TokioIo::new(stream))
            .await
            .expect("handshake");
        tokio::spawn(async move {
            let _ = conn.await;
        });
        let presigned = extra.iter().any(|(name, _)| *name == "x-fixture-presigned");
        let mut req = Request::builder()
            .method(method)
            .uri(path_and_query)
            .header("host", p.origin_host.as_str())
            .header("x-amz-date", "20260101T000000Z")
            .header("content-length", body.len().to_string());
        if !presigned {
            req = req.header("authorization", AUTH);
        }
        for (name, value) in extra {
            req = req.header(*name, *value);
        }
        let req = req.body(Full::new(Bytes::from(body))).unwrap();
        let resp = match sender.send_request(req).await {
            Ok(resp) => resp,
            Err(e) => {
                return Exchange {
                    status: None,
                    body: Err(format!("request failed: {e}")),
                }
            }
        };
        let status = Some(resp.status());
        if let Some(head_seen) = head_seen {
            let _ = head_seen.send(());
        }
        let body = match resp.into_body().collect().await {
            Ok(collected) => Ok(collected.to_bytes()),
            Err(e) => Err(format!("body error: {e}")),
        };
        Exchange { status, body }
    };
    tokio::time::timeout(TEST_BOUND, fut)
        .await
        .expect("the exchange must end within the test bound")
}

/// `path` with a presigned query appended (see `exchange`).
fn presigned(path: &str, extra: &str) -> String {
    let now = chrono::Utc::now().format("%Y%m%dT%H%M%SZ");
    format!(
        "{path}?{extra}&X-Amz-Algorithm=AWS4-HMAC-SHA256&X-Amz-Credential=AKIAIOSFODNN7EXAMPLE%2F20260101%2Fus-east-1%2Fs3%2Faws4_request&X-Amz-Date={now}&X-Amz-Expires=3600&X-Amz-SignedHeaders=host&X-Amz-Signature=0000" // gitleaks:allow
    )
}

/// GET `KEY` through the proxy; return the body and whether it reached the origin.
async fn get(p: &Proxy) -> (Bytes, bool) {
    let before = p.origin.gets.load(Ordering::SeqCst);
    let got = exchange(p, "GET", KEY, &[], Vec::new(), None).await;
    assert_eq!(got.status, Some(StatusCode::OK), "a GET of the fixture");
    (
        got.body.expect("a GET body"),
        p.origin.gets.load(Ordering::SeqCst) != before,
    )
}

/// GET `KEY` until one is served from the cache; return its body.
async fn get_until_hit(p: &Proxy, what: &str) -> Bytes {
    for _ in 0..30 {
        let (body, reached) = get(p).await;
        if !reached {
            return body;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    panic!("precondition: {what}: no GET was served from the cache");
}

/// One slow write.
struct Write<'a> {
    label: &'a str,
    method: &'a str,
    uri: String,
    extra: Vec<(&'a str, &'a str)>,
    body: Vec<u8>,
}

/// The window: start `write`, wait for its `200` head, then GET the key until a GET is served
/// from the cache while the origin still holds the replaced version; then let the write's
/// response end. Returns what the client of the write received.
async fn write_with_a_window_fill(p: &Proxy, write: &Write<'_>) -> Exchange {
    let window_ms = WINDOW.as_millis().to_string();
    let mut extra = write.extra.clone();
    extra.push(("x-fixture-whitespace-ms", window_ms.as_str()));
    let (head_tx, head_rx) = oneshot::channel();
    let writing = exchange(
        p,
        write.method,
        &write.uri,
        &extra,
        write.body.clone(),
        Some(head_tx),
    );
    let window = async {
        tokio::time::timeout(TEST_BOUND, head_rx)
            .await
            .expect("the write's head within the test bound")
            .expect("the write's head");
        let cached = get_until_hit(p, write.label).await;
        assert!(
            !p.origin.committed.load(Ordering::SeqCst),
            "{}: precondition: the window GET must be cached before the write is applied",
            write.label
        );
        assert_eq!(
            String::from_utf8_lossy(&cached),
            String::from_utf8_lossy(OLD_BODY),
            "{}: precondition: the window GET caches the replaced version",
            write.label
        );
    };
    let (got, ()) = tokio::join!(writing, window);
    got
}

/// The red side: a GET once the client has the end of the write's response must not be the
/// replaced version.
async fn assert_window_closed(write: Write<'_>, write_cache_enabled: bool, closing: &str) {
    let p = proxy(PATIENT_IDLE, write_cache_enabled, None).await;
    assert_window_closed_on(&p, write, closing).await;
}
/// [`assert_window_closed`] on a proxy the caller has prepared.
async fn assert_window_closed_on(p: &Proxy, write: Write<'_>, closing: &str) {
    let got = write_with_a_window_fill(p, &write).await;
    assert_eq!(got.status, Some(StatusCode::OK), "{}: status", write.label);
    let body = got
        .body
        .map(|b| String::from_utf8_lossy(&b).into_owned())
        .unwrap_or_else(|why| panic!("{}: the write's body must complete: {why}", write.label));
    assert!(
        body.trim_end().ends_with(closing),
        "{}: the write's body ends with the result: {body:?}",
        write.label
    );
    let (after, reached) = get(p).await;
    assert_ne!(
        String::from_utf8_lossy(&after),
        String::from_utf8_lossy(OLD_BODY),
        "{}: a GET after the client has the write's whole response must not be served the \
         replaced version (served from the cache: {})",
        write.label,
        !reached
    );
}

fn copy_object<'a>(label: &'a str, uri: String, extra: &[(&'a str, &'a str)]) -> Write<'a> {
    let mut all = vec![("x-amz-copy-source", "/bucket/fixture-source")];
    all.extend_from_slice(extra);
    Write {
        label,
        method: "PUT",
        uri,
        extra: all,
        body: Vec::new(),
    }
}

/// How long the origin holds the terminator back after the result chunk in the split tests:
/// shorter than the proxy's upstream idle bound, longer than a GET through the proxy takes.
const SPLIT_MS: &str = "1000";
/// A path whose request spelling (the cache key a proxy on an earlier version uses) differs
/// from the canonical key: S3 reads a literal `+` as a space.
const SPELLED: &str = "/bucket/spelled+key";

/// What a streamed response body delivered: each data frame, then `Ok(None)` at its end or
/// the error that cut it.
type Frames = tokio::sync::mpsc::UnboundedReceiver<Result<Option<Bytes>, String>>;

/// Send one request and return its status once the head arrives, with the body's frames as a
/// reader on a task of its own receives them. A request carrying `x-fixture-presigned` has no
/// `Authorization` header.
async fn send_streaming(
    p: &Proxy,
    method: &str,
    path_and_query: &str,
    extra: &[(&str, &str)],
    body: Vec<u8>,
) -> (StatusCode, Frames) {
    let stream = TcpStream::connect(p.addr).await.expect("connect");
    let (mut sender, conn) = hyper::client::conn::http1::handshake(TokioIo::new(stream))
        .await
        .expect("handshake");
    tokio::spawn(async move {
        let _ = conn.await;
    });
    let presigned = extra.iter().any(|(name, _)| *name == "x-fixture-presigned");
    let mut req = Request::builder()
        .method(method)
        .uri(path_and_query)
        .header("host", p.origin_host.as_str())
        .header("x-amz-date", "20260101T000000Z")
        .header("content-length", body.len().to_string());
    if !presigned {
        req = req.header("authorization", AUTH);
    }
    for (name, value) in extra {
        req = req.header(*name, *value);
    }
    let req = req.body(Full::new(Bytes::from(body))).unwrap();
    let resp = tokio::time::timeout(TEST_BOUND, sender.send_request(req))
        .await
        .expect("the write's head within the test bound")
        .expect("the write's head");
    let status = resp.status();
    let (tx, rx) = tokio::sync::mpsc::unbounded_channel();
    let mut body = resp.into_body();
    tokio::spawn(async move {
        let _sender = sender;
        loop {
            match body.frame().await {
                None => {
                    let _ = tx.send(Ok(None));
                    return;
                }
                Some(Ok(frame)) => {
                    if let Ok(data) = frame.into_data() {
                        let _ = tx.send(Ok(Some(data)));
                    }
                }
                Some(Err(e)) => {
                    let _ = tx.send(Err(format!("body error: {e}")));
                    return;
                }
            }
        }
    });
    (status, rx)
}

/// The next report from `frames`, within the test bound.
async fn next_frame(frames: &mut Frames) -> Result<Option<Bytes>, String> {
    tokio::time::timeout(TEST_BOUND, frames.recv())
        .await
        .expect("the write's body reports within the test bound")
        .unwrap_or_else(|| Err("the body reader went away".to_string()))
}

/// Read `frames` to the end of the body, appending to `received`.
async fn drain(frames: &mut Frames, received: &mut Vec<u8>) -> Result<(), String> {
    loop {
        match next_frame(frames).await? {
            Some(data) => received.extend_from_slice(&data),
            None => return Ok(()),
        }
    }
}

/// The split-chunk window: S3 sends the result document in one write and the chunked
/// terminator in a later one. With a GET in the window that caches the replaced version, a
/// client that reads the result document as soon as it arrives and GETs the key at once,
/// before the end of the response, must not be served the replaced version. The keep-alive
/// whitespace still reaches the client while S3 works.
async fn assert_result_held(write: Write<'_>, closing: &str) {
    let p = proxy(PATIENT_IDLE, true, None).await;
    let window_ms = WINDOW.as_millis().to_string();
    let mut extra = write.extra.clone();
    extra.push(("x-fixture-whitespace-ms", window_ms.as_str()));
    extra.push(("x-fixture-split-ms", SPLIT_MS));
    let (status, mut frames) =
        send_streaming(&p, write.method, &write.uri, &extra, write.body.clone()).await;
    assert_eq!(status, StatusCode::OK, "{}: status", write.label);
    let cached = get_until_hit(&p, write.label).await;
    assert!(
        !p.origin.committed.load(Ordering::SeqCst),
        "{}: precondition: the window GET must be cached before the write is applied",
        write.label
    );
    assert_eq!(
        String::from_utf8_lossy(&cached),
        String::from_utf8_lossy(OLD_BODY),
        "{}: precondition: the window GET caches the replaced version",
        write.label
    );
    let mut received = Vec::new();
    loop {
        match next_frame(&mut frames).await {
            Ok(Some(data)) => {
                received.extend_from_slice(&data);
                if String::from_utf8_lossy(&received).contains(closing) {
                    break;
                }
            }
            Ok(None) => panic!(
                "{}: fixture: the body ended without its result document: {:?}",
                write.label,
                String::from_utf8_lossy(&received)
            ),
            Err(why) => panic!(
                "{}: fixture: the body failed before its result document: {why}",
                write.label
            ),
        }
    }
    let (after, reached) = get(&p).await;
    let end = drain(&mut frames, &mut received).await;
    let whitespace = received
        .iter()
        .take_while(|b| b.is_ascii_whitespace())
        .count();
    assert!(
        whitespace > 0,
        "{}: the keep-alive whitespace reaches the client ahead of the result",
        write.label
    );
    assert!(
        end.is_ok(),
        "{}: the write's body completes: {end:?}",
        write.label
    );
    assert_ne!(
        String::from_utf8_lossy(&after),
        String::from_utf8_lossy(OLD_BODY),
        "{}: a GET sent as soon as the client has the result document, before the end of the \
         response, must not be served the replaced version (served from the cache: {})",
        write.label,
        !reached
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_signed_copy_result_sent_before_its_end_is_held() {
    assert_result_held(
        copy_object("signed CopyObject", KEY.to_string(), &[]),
        "</CopyObjectResult>",
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_presigned_copy_result_sent_before_its_end_is_held() {
    assert_result_held(
        copy_object(
            "presigned CopyObject",
            presigned(KEY, "x-id=CopyObject"),
            &[("x-fixture-presigned", "1")],
        ),
        "</CopyObjectResult>",
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_unsigned_copy_result_sent_before_its_end_is_held() {
    assert_result_held(
        copy_object(
            "unsigned CopyObject",
            KEY.to_string(),
            &[("x-fixture-presigned", "1")],
        ),
        "</CopyObjectResult>",
    )
    .await;
}

/// UploadPartCopy changes no object; its result settle costs the key a miss, and the GET
/// right after the result document is that miss.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_upload_part_copy_result_sent_before_its_end_is_held() {
    assert_result_held(
        copy_object(
            "signed UploadPartCopy",
            format!("{KEY}?partNumber=1&uploadId={UPLOAD}"),
            &[],
        ),
        "</CopyObjectResult>",
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_signed_complete_result_sent_before_its_end_is_held() {
    assert_result_held(
        Write {
            label: "signed CompleteMultipartUpload",
            method: "POST",
            uri: format!("{KEY}?uploadId={UPLOAD}"),
            extra: Vec::new(),
            body: COMPLETE_BODY.as_bytes().to_vec(),
        },
        "</CompleteMultipartUploadResult>",
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_presigned_complete_result_sent_before_its_end_is_held() {
    assert_result_held(
        Write {
            label: "presigned CompleteMultipartUpload",
            method: "POST",
            uri: presigned(KEY, &format!("uploadId={UPLOAD}")),
            extra: vec![("x-fixture-presigned", "1")],
            body: COMPLETE_BODY.as_bytes().to_vec(),
        },
        "</CompleteMultipartUploadResult>",
    )
    .await;
}

/// The unsigned router's `write_cache_enabled: false` arm, `forward_unsigned_write_uncached`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_unsigned_copy_with_the_write_cache_off_is_not_followed_by_the_replaced_version() {
    assert_window_closed(
        copy_object(
            "unsigned CopyObject, write cache off",
            KEY.to_string(),
            &[("x-fixture-presigned", "1")],
        ),
        false,
        "</CopyObjectResult>",
    )
    .await;
}

/// The request-spelling key: while a proxy on an earlier version shares the cache, it caches
/// the object under the path as the client spelled it. One that caches the replaced version
/// there while S3 works (simulated by a store under that key after the head) must find it gone
/// once the client has the end of the response.
async fn assert_spelling_settled(write: Write<'_>) {
    let p = proxy(PATIENT_IDLE, true, None).await;
    let spelling = SPELLED.trim_start_matches('/').to_string();
    let canonical = CacheManager::generate_cache_key(SPELLED, Some(&p.origin_host));
    assert_ne!(
        canonical, spelling,
        "precondition: the request spelling differs from the canonical key"
    );
    let window_ms = WINDOW.as_millis().to_string();
    let mut extra = write.extra.clone();
    extra.push(("x-fixture-whitespace-ms", window_ms.as_str()));
    let (status, mut frames) =
        send_streaming(&p, write.method, &write.uri, &extra, write.body.clone()).await;
    assert_eq!(status, StatusCode::OK, "{}: status", write.label);
    p.cache
        .store_put_as_write_cached_range(
            &spelling,
            OLD_BODY,
            OLD_ETAG.to_string(),
            "Wed, 01 Jan 2026 00:00:00 GMT".to_string(),
            None,
            std::collections::HashMap::new(),
        )
        .await
        .expect("fixture: cache the replaced version under the request spelling");
    let meta = p.cache.get_new_metadata_file_path(&spelling);
    assert!(
        meta.is_file(),
        "{}: precondition: the replaced version is cached under {spelling} at {}",
        write.label,
        meta.display()
    );
    assert!(
        !p.origin.committed.load(Ordering::SeqCst),
        "{}: precondition: cached before the write is applied",
        write.label
    );
    let end = drain(&mut frames, &mut Vec::new()).await;
    assert!(
        end.is_ok(),
        "{}: the write's body completes: {end:?}",
        write.label
    );
    assert!(
        !meta.exists(),
        "{}: once the client has the end of the response, the replaced version cached under \
         the request spelling {spelling} while S3 worked must be gone ({})",
        write.label,
        meta.display()
    );
}

/// The signed router's re-settle of the request-spelling key on the result.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_signed_copy_settles_the_request_spelling_on_its_result() {
    assert_spelling_settled(copy_object(
        "signed CopyObject, request spelling",
        SPELLED.to_string(),
        &[],
    ))
    .await;
}

/// The unsigned router's re-settle of the request-spelling key on the result.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_unsigned_copy_settles_the_request_spelling_on_its_result() {
    assert_spelling_settled(copy_object(
        "unsigned CopyObject, request spelling",
        SPELLED.to_string(),
        &[("x-fixture-presigned", "1")],
    ))
    .await;
}

/// The spelling settle inside the presigned or anonymous Complete's result settle.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_presigned_complete_settles_the_request_spelling_on_its_result() {
    assert_spelling_settled(Write {
        label: "presigned CompleteMultipartUpload, request spelling",
        method: "POST",
        uri: presigned(SPELLED, &format!("uploadId={UPLOAD}")),
        extra: vec![("x-fixture-presigned", "1")],
        body: COMPLETE_BODY.as_bytes().to_vec(),
    })
    .await;
}

/// UploadPartCopy goes to the signed handler's copy arm: its result settle removes the fill
/// a GET cached while S3 worked, so the GET after the response reaches S3.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_upload_part_copy_is_not_followed_by_its_window_fill() {
    let p = proxy(PATIENT_IDLE, true, None).await;
    let write = copy_object(
        "signed UploadPartCopy",
        format!("{KEY}?partNumber=1&uploadId={UPLOAD}"),
        &[],
    );
    let got = write_with_a_window_fill(&p, &write).await;
    assert_eq!(got.status, Some(StatusCode::OK), "{}: status", write.label);
    assert!(
        got.body.is_ok(),
        "{}: the write's body completes: {:?}",
        write.label,
        got.body.err()
    );
    let (after, reached) = get(&p).await;
    assert!(
        reached,
        "{}: a GET after the client has the whole response must not be served the fill cached \
         while S3 worked (served from the cache: {}, body: {:?})",
        write.label,
        !reached,
        String::from_utf8_lossy(&after)
    );
}

/// The result's stamp runs out of the write's cache-delay budget: the key's slot lock is held
/// from after the window fill, as a stalled volume or a busy peer holds it. The end of the
/// response still reaches the client, the stamp goes to the background retry, and while it is
/// pending the GET after the response is not served the replaced version.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_copy_whose_result_stamp_runs_out_of_budget_is_not_followed_by_the_replaced_version() {
    let label = "signed CopyObject, result stamp past the budget";
    let p = proxy(PATIENT_IDLE, true, None).await;
    let cache_key = CacheManager::generate_cache_key(KEY, Some(&p.origin_host));
    let window_ms = WINDOW.as_millis().to_string();
    let extra = [
        ("x-amz-copy-source", "/bucket/fixture-source"),
        ("x-fixture-whitespace-ms", window_ms.as_str()),
    ];
    let (status, mut frames) = send_streaming(&p, "PUT", KEY, &extra, Vec::new()).await;
    assert_eq!(status, StatusCode::OK, "{label}: status");
    let cached = get_until_hit(&p, label).await;
    assert_eq!(
        String::from_utf8_lossy(&cached),
        String::from_utf8_lossy(OLD_BODY),
        "{label}: precondition: the window GET caches the replaced version"
    );
    let held = s3_proxy::metadata_lock_manager::try_acquire_slot_lock(p.dir.path(), &cache_key)
        .expect("fixture: hold the key's slot lock");
    assert!(
        !p.origin.committed.load(Ordering::SeqCst),
        "{label}: precondition: the slot lock is held before the write is applied"
    );
    let mut received = Vec::new();
    let end = drain(&mut frames, &mut received).await;
    let pending = p.cache.write_stamp_pending_for_tests(&cache_key);
    let (after, reached) = get(&p).await;
    drop(held);
    assert!(
        end.is_ok() && String::from_utf8_lossy(&received).contains("</CopyObjectResult>"),
        "{label}: the end of the response reaches the client while the stamp cannot land: \
         {end:?}"
    );
    assert_ne!(
        String::from_utf8_lossy(&after),
        String::from_utf8_lossy(OLD_BODY),
        "{label}: a GET after the client has the whole response must not be served the \
         replaced version (served from the cache: {})",
        !reached
    );
    assert!(
        pending,
        "{label}: precondition: the result's stamp ran out of the budget and is pending in the \
         background stamp retry"
    );
}

/// A completion whose CreateMultipartUpload recorded no representation headers (here, a
/// staged upload whose tracker records none) finalizes nothing; the result's stamp, which
/// runs before that skip, still removes the fill a GET cached while S3 worked. The staged
/// upload's removal shows the completion took this skip: the unparsed-body, aborted and
/// backlog-full skips leave it in place.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_complete_with_no_recorded_headers_is_not_followed_by_the_replaced_version() {
    let label = "signed CompleteMultipartUpload, no recorded representation headers";
    let p = proxy(PATIENT_IDLE, true, None).await;
    let staged = s3_proxy::signed_put_handler::mpu_upload_dir(p.dir.path(), UPLOAD);
    std::fs::create_dir_all(&staged).expect("fixture: the staged upload");
    std::fs::write(staged.join("upload.meta"), "{}")
        .expect("fixture: a tracker that records no representation headers");
    assert_window_closed_on(
        &p,
        Write {
            label,
            method: "POST",
            uri: format!("{KEY}?uploadId={UPLOAD}"),
            extra: Vec::new(),
            body: COMPLETE_BODY.as_bytes().to_vec(),
        },
        "</CompleteMultipartUploadResult>",
    )
    .await;
    let deadline = Instant::now() + Duration::from_secs(10);
    while staged.exists() && Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(
        !staged.exists(),
        "{label}: the completion must take the no-recorded-headers skip, which removes the \
         staged upload; the unparsed-body, aborted and backlog-full skips leave it ({})",
        staged.display()
    );
}
