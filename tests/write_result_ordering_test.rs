//! CompleteMultipartUpload, CopyObject and UploadPartCopy reach the client head-first: S3
//! sends `200 OK`, then whitespace while it works, then the result. S3 has not done the write
//! when the head arrives, so a GET in that window reads the replaced version from S3 and can
//! cache it. These tests issue such a GET, then let S3 finish, and check that a GET once the
//! client has seen the end of the response (complete or cut) is not served the replaced
//! version, on every arm that passes the response through. They also pin what the access log
//! records for a response aborted after its head.
//!
//! The origin is a raw socket that models S3's commit point: a GET answers the old version
//! until the slow write's result is sent (or, for `x-fixture-end: silence`, until the write has
//! been done and the connection then goes quiet), and the new version after.
use std::net::SocketAddr;
use std::path::Path;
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
/// How long an uploaded part may take to be recorded after the client's answer: the product's
/// own bounds added. The part's background commit first waits for the write-cache setup
/// (`WRITE_CACHE_SETUP_BOUND`, 5 s), then runs the part finalize under its 30 s timeout
/// (`finalize_and_record_cached_part`). A host whose disk is slow enough to exceed this has
/// made the product give up on the part, not the fixture's fixed wait run short.
const PART_RECORD_BOUND: Duration = Duration::from_secs(35);
/// The proxy's upstream idle bound: longer than the origin's gap between whitespace bytes.
const PATIENT_IDLE: Duration = Duration::from_secs(2);
/// The proxy's upstream idle bound for the abort tests.
const SHORT_IDLE: Duration = Duration::from_millis(500);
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
/// The completed upload's one part: the version the completion makes.
const PART_BODY: &[u8] = NEW_BODY;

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
/// (the default: the write is applied, then the result and the terminator are sent), or
/// `silence` (the write is applied and nothing more is sent, the connection held open).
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
    // A write waits at most `PUT_ROUTER_READ_BOUND` (250 ms) for its bucket's origin-marker
    // claim and for the first PUT capacity snapshot, and past either it is forwarded uncached,
    // which this fixture's staging precondition would read as a failure. Settle the claim and
    // take the first snapshot here, as `HttpProxy` startup takes the snapshot before it serves.
    let warm_up_bound = std::time::Duration::from_secs(30);
    assert_ne!(
        cache_manager
            .origin_verdict_within(&KEY[1..], &origin_host, warm_up_bound)
            .await,
        s3_proxy::origin_identity::OriginVerdict::Unresolved,
        "fixture: the bucket's origin-marker claim settles within {warm_up_bound:?}"
    );
    cache_manager.start_put_usage_refresher().await;
    let warm_up_deadline = std::time::Instant::now() + warm_up_bound;
    while cache_manager.put_capacity_usage().await.is_none() {
        assert!(
            std::time::Instant::now() < warm_up_deadline,
            "fixture: no PUT capacity snapshot within {warm_up_bound:?}"
        );
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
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
    let got = write_with_a_window_fill(&p, &write).await;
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
    let (after, reached) = get(&p).await;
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

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_signed_copy_is_not_followed_by_the_replaced_version() {
    assert_window_closed(
        copy_object("signed CopyObject", KEY.to_string(), &[]),
        true,
        "</CopyObjectResult>",
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_presigned_copy_is_not_followed_by_the_replaced_version() {
    assert_window_closed(
        copy_object(
            "presigned CopyObject",
            presigned(KEY, "x-id=CopyObject"),
            &[("x-fixture-presigned", "1")],
        ),
        true,
        "</CopyObjectResult>",
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_unsigned_copy_is_not_followed_by_the_replaced_version() {
    assert_window_closed(
        copy_object(
            "unsigned CopyObject",
            KEY.to_string(),
            &[("x-fixture-presigned", "1")],
        ),
        true,
        "</CopyObjectResult>",
    )
    .await;
}

/// The router's `write_cache_enabled: false` arm forwards the copy itself.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_copy_with_the_write_cache_off_is_not_followed_by_the_replaced_version() {
    assert_window_closed(
        copy_object("signed CopyObject, write cache off", KEY.to_string(), &[]),
        false,
        "</CopyObjectResult>",
    )
    .await;
}

/// The router's SSE-C arm forwards the copy itself.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_sse_c_copy_is_not_followed_by_the_replaced_version() {
    assert_window_closed(
        copy_object(
            "signed SSE-C CopyObject",
            KEY.to_string(),
            &[("x-amz-server-side-encryption-customer-algorithm", "AES256")],
        ),
        true,
        "</CopyObjectResult>",
    )
    .await;
}

/// A completion whose request body does not parse skips finalization; the result still
/// settles the key.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_complete_that_skips_finalization_is_not_followed_by_the_replaced_version() {
    assert_window_closed(
        Write {
            label: "signed CompleteMultipartUpload, request body unparsed",
            method: "POST",
            uri: format!("{KEY}?uploadId={UPLOAD}"),
            extra: Vec::new(),
            body: b"not a part list".to_vec(),
        },
        true,
        "</CompleteMultipartUploadResult>",
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_presigned_complete_is_not_followed_by_the_replaced_version() {
    assert_window_closed(
        Write {
            label: "presigned CompleteMultipartUpload",
            method: "POST",
            uri: presigned(KEY, &format!("uploadId={UPLOAD}")),
            extra: vec![("x-fixture-presigned", "1")],
            body: COMPLETE_BODY.as_bytes().to_vec(),
        },
        true,
        "</CompleteMultipartUploadResult>",
    )
    .await;
}

/// A completion that finalizes the cache entry, with a GET of the key while S3 works that
/// caches the replaced version: the GET right after the response is not that version.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_finalized_complete_is_not_followed_by_the_replaced_version() {
    finalized_complete(true).await;
}

/// The same with no GET while S3 works.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_finalized_complete_without_a_window_fill_is_not_followed_by_the_replaced_version() {
    finalized_complete(false).await;
}

async fn finalized_complete(window_fill: bool) {
    let p = proxy(PATIENT_IDLE, true, None).await;
    let created = exchange(&p, "POST", &format!("{KEY}?uploads"), &[], Vec::new(), None).await;
    assert_eq!(
        created.status,
        Some(StatusCode::OK),
        "fixture: CreateMultipartUpload"
    );
    let uploaded = exchange(
        &p,
        "PUT",
        &format!("{KEY}?partNumber=1&uploadId={UPLOAD}"),
        &[],
        PART_BODY.to_vec(),
        None,
    )
    .await;
    assert_eq!(uploaded.status, Some(StatusCode::OK), "fixture: UploadPart");
    let staging = s3_proxy::signed_put_handler::mpu_upload_dir(p.dir.path(), UPLOAD);
    let deadline = Instant::now() + PART_RECORD_BOUND;
    while !part_recorded(&staging) && Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(
        part_recorded(&staging),
        "precondition: the part is staged at {}",
        staging.display()
    );
    let tracker = std::fs::read_to_string(staging.join("upload.meta")).unwrap_or_default();
    assert!(
        tracker.contains("representation_headers"),
        "precondition: the create recorded the upload's representation headers: {tracker:?}"
    );
    let write = Write {
        label: "signed CompleteMultipartUpload",
        method: "POST",
        uri: format!("{KEY}?uploadId={UPLOAD}"),
        extra: Vec::new(),
        body: COMPLETE_BODY.as_bytes().to_vec(),
    };
    let got = if window_fill {
        write_with_a_window_fill(&p, &write).await
    } else {
        exchange(
            &p,
            write.method,
            &write.uri,
            &[("x-fixture-whitespace-ms", "1000")],
            write.body.clone(),
            None,
        )
        .await
    };

    assert_eq!(got.status, Some(StatusCode::OK), "the completion's status");
    assert!(
        got.body.is_ok(),
        "the completion's body: {:?}",
        got.body.err()
    );
    let (after, reached) = get(&p).await;
    assert_ne!(
        String::from_utf8_lossy(&after),
        String::from_utf8_lossy(OLD_BODY),
        "the GET right after the completion's response must not be the replaced version \
         (served from the cache: {})",
        !reached
    );
}

/// Whether `staging` holds part 1 and its record.
fn part_recorded(staging: &Path) -> bool {
    staging.join("part1.bin").is_file() && staging.join("part1.json").is_file()
}

/// O8: a response aborted after its `200` head is an unknown outcome. S3 may have applied
/// the write (this origin has), so once the client sees the abort the key is not served the
/// replaced version.
async fn abort_after_the_head(write: Write<'_>) {
    let p = proxy(SHORT_IDLE, true, None).await;
    let got = write_with_a_window_fill(&p, &write).await;
    assert_eq!(got.status, Some(StatusCode::OK), "{}: status", write.label);
    assert!(
        got.body
            .as_ref()
            .is_err_and(|why| why.starts_with("body error")),
        "{}: fixture: the body ends with an error, not complete: {:?}",
        write.label,
        got.body.as_ref().ok()
    );
    let (after, reached) = get(&p).await;
    assert_ne!(
        String::from_utf8_lossy(&after),
        String::from_utf8_lossy(OLD_BODY),
        "{}: a GET after the client saw the abort must not be served the replaced version \
         (served from the cache: {})",
        write.label,
        !reached
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_abort_after_the_head_of_a_copy_is_not_followed_by_the_replaced_version() {
    abort_after_the_head(copy_object(
        "signed CopyObject",
        KEY.to_string(),
        &[("x-fixture-end", "silence")],
    ))
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_abort_after_the_head_of_a_complete_is_not_followed_by_the_replaced_version() {
    abort_after_the_head(Write {
        label: "signed CompleteMultipartUpload",
        method: "POST",
        uri: format!("{KEY}?uploadId={UPLOAD}"),
        extra: vec![("x-fixture-end", "silence")],
        body: COMPLETE_BODY.as_bytes().to_vec(),
    })
    .await;
}

/// O6: the access log records a response aborted after its head as the head it sent: the
/// `200`, written when the head goes to the client. The abort itself is in the application
/// log.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_access_log_records_an_aborted_response_as_its_head() {
    let logs = TempDir::new().unwrap();
    let mut logger = LoggerManager::new(s3_proxy::logging::LoggingConfig {
        access_log_dir: logs.path().join("access"),
        app_log_dir: logs.path().join("app"),
        access_log_enabled: true,
        access_log_mode: s3_proxy::logging::AccessLogMode::All,
        hostname: "ordering-host".to_string(),
        log_level: "info".to_string(),
        access_log_flush_interval: Duration::from_secs(3600),
        access_log_buffer_size: 1000,
        access_log_retention_days: 30,
        app_log_retention_days: 30,
        log_cleanup_interval: Duration::from_secs(86400),
        access_log_file_rotation_interval: Duration::from_secs(300),
    });
    logger.initialize().expect("logger init");
    let logger = Arc::new(Mutex::new(logger));
    let p = proxy(SHORT_IDLE, true, Some(Arc::clone(&logger))).await;
    let got = exchange(
        &p,
        "PUT",
        KEY,
        &[
            ("x-amz-copy-source", "/bucket/fixture-source"),
            ("x-fixture-whitespace-ms", "300"),
            ("x-fixture-end", "silence"),
        ],
        Vec::new(),
        None,
    )
    .await;
    assert!(
        got.body
            .as_ref()
            .is_err_and(|why| why.starts_with("body error")),
        "fixture: the copy is aborted after its head"
    );
    let mut lines = Vec::new();
    for _ in 0..50 {
        logger.lock().await.force_flush().await.expect("flush");
        lines = access_log_lines(&logs.path().join("access"));
        if lines.iter().any(|l| l.contains("PUT")) {
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    let copy: Vec<&String> = lines.iter().filter(|l| l.contains("PUT")).collect();
    assert_eq!(copy.len(), 1, "one record for the copy: {lines:?}");
    assert!(
        copy[0].contains(" 200 ") && copy[0].contains("fixture-object"),
        "the record is the head's 200, for the copy's key: {}",
        copy[0]
    );
}

fn access_log_lines(dir: &Path) -> Vec<String> {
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
    walk(dir, &mut out);
    out
}
