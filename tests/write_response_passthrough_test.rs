//! CompleteMultipartUpload, CopyObject and UploadPartCopy: S3 can send `200 OK` long before
//! the write is done and then whitespace until the result document is ready. The proxy
//! passes that response to the client as it arrives, so a client with a read timeout
//! shorter than S3's work still receives the head at once and then the result.
//!
//! The origin is a raw socket so that the response's timing is exact. A request names its
//! answer in fixture headers, which the proxy forwards verbatim.
use std::net::SocketAddr;
use std::path::Path;
use std::sync::atomic::{AtomicUsize, Ordering};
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
use tokio::sync::{oneshot, Semaphore};

use s3_proxy::cache::{CacheEvictionAlgorithm, CacheManager};
use s3_proxy::config::{Config, UpstreamOverrideConfig, UpstreamScheme};
use s3_proxy::http_proxy::HttpProxy;
use s3_proxy::inflight_ledger::InflightLedger;
use s3_proxy::inflight_tracker::InFlightTracker;
use s3_proxy::range_handler::RangeHandler;
use s3_proxy::s3_client::S3Client;
use s3_proxy::S3ClientApi;

const AUTH: &str = "AWS4-HMAC-SHA256 Credential=AKIAIOSFODNN7EXAMPLE/20260101/us-east-1/s3/aws4_request, SignedHeaders=host;x-amz-date, Signature=0000"; // gitleaks:allow
const TEST_BOUND: Duration = Duration::from_secs(60);
/// The proxy's upstream idle bound for the slow-result tests: longer than the origin's
/// gap between whitespace bytes, so only a client-side read timeout can fail them.
const PATIENT_IDLE: Duration = Duration::from_secs(2);
/// The proxy's upstream idle bound for the abort and backpressure tests.
const SHORT_IDLE: Duration = Duration::from_millis(500);
/// The client's read timeout: longer than the origin's gap between whitespace bytes,
/// shorter than the whitespace in all.
const CLIENT_READ_TIMEOUT: Duration = Duration::from_millis(1500);
/// How long the origin sends whitespace before the result.
const WHITESPACE_FOR: Duration = Duration::from_secs(4);
const WHITESPACE_GAP: Duration = Duration::from_millis(250);
/// Larger than hyper's write queue plus both socket buffers of the client hop.
const BULK: usize = 16 * 1024 * 1024;
/// One byte past the proxy's 8 MiB buffered-response bound.
const OVERSIZE: usize = 8 * 1024 * 1024 + 1;
const KEY: &str = "/bucket/fixture-object";
const UPLOAD: &str = "UPLOAD1";
const PART_ETAG: &str = "\"0123456789abcdef0123456789abcdef\"";
const COMPLETED_ETAG: &str = "&quot;fedcba9876543210fedcba9876543210-1&quot;";
const COMPLETE_BODY: &str = "<CompleteMultipartUpload><Part><PartNumber>1</PartNumber><ETag>\"0123456789abcdef0123456789abcdef\"</ETag></Part></CompleteMultipartUpload>";

/// The body of the `n`th version the origin serves to a GET.
fn version(n: usize) -> Vec<u8> {
    format!("fixture object, origin version {n:03}").into_bytes()
}

/// The result document S3 sends for the request whose head is `head` (lower-cased).
fn result_document(head: &str) -> String {
    if head.starts_with("post ") {
        format!("<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n<CompleteMultipartUploadResult><Bucket>bucket</Bucket><Key>fixture</Key><ETag>{COMPLETED_ETAG}</ETag></CompleteMultipartUploadResult>")
    } else if head.contains("partnumber=") {
        "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n<CopyPartResult><ETag>&quot;1111111111111111aaaaaaaaaaaaaaaa&quot;</ETag><LastModified>2026-01-01T00:00:00.000Z</LastModified></CopyPartResult>".to_string()
    } else {
        "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n<CopyObjectResult><ETag>&quot;2222222222222222bbbbbbbbbbbbbbbb&quot;</ETag><LastModified>2026-01-01T00:00:00.000Z</LastModified></CopyObjectResult>".to_string()
    }
}

fn chunk(data: &[u8]) -> Vec<u8> {
    let mut out = format!("{:x}\r\n", data.len()).into_bytes();
    out.extend_from_slice(data);
    out.extend_from_slice(b"\r\n");
    out
}

/// An origin that reads each request's head and `Content-Length` body, one request per
/// connection. A GET gets [`version`] `n` for the `n`th GET; CreateMultipartUpload gets
/// [`UPLOAD`]; UploadPart gets [`PART_ETAG`]. A completion or copy gets a chunked `200`
/// head at once, then a one-byte whitespace chunk every [`WHITESPACE_GAP`] for
/// `x-fixture-whitespace-ms`, then what `x-fixture-end` names: `result` (the default), an
/// `error` document, `silence` (nothing more, the connection held open), `bulk` (one
/// [`BULK`]-byte whitespace chunk, then the result), or `oversize` (the result, then
/// [`OVERSIZE`] bytes of `x`).
async fn origin(reads: Arc<AtomicUsize>) -> SocketAddr {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        while let Ok((mut stream, _)) = listener.accept().await {
            let reads = Arc::clone(&reads);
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
                    let n = reads.fetch_add(1, Ordering::SeqCst) + 1;
                    let body = version(n);
                    let head = format!(
                        "HTTP/1.1 200 OK\r\nETag: \"{n:032x}\"\r\nLast-Modified: Wed, 01 Jan 2026 00:00:00 GMT\r\nContent-Type: application/octet-stream\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                        body.len()
                    );
                    let _ = stream.write_all(head.as_bytes()).await;
                    let _ = stream.write_all(&body).await;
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
                    match header("x-fixture-end").as_deref() {
                        Some("silence") => {
                            let _held = stream;
                            std::future::pending::<()>().await;
                        }
                        Some("error") => {
                            let error = b"<Error><Code>InternalError</Code><Message>We encountered an internal error. Please try again.</Message></Error>";
                            let _ = stream.write_all(&chunk(error)).await;
                            let _ = stream.write_all(b"0\r\n\r\n").await;
                        }
                        Some("oversize") => {
                            let _ = stream
                                .write_all(&chunk(result_document(&head).as_bytes()))
                                .await;
                            let _ = stream.write_all(&chunk(&vec![b'x'; OVERSIZE])).await;
                            let _ = stream.write_all(b"0\r\n\r\n").await;
                        }
                        Some("bulk") => {
                            let _ = stream.write_all(&chunk(&vec![b' '; BULK])).await;
                            let _ = stream
                                .write_all(&chunk(result_document(&head).as_bytes()))
                                .await;
                            let _ = stream.write_all(b"0\r\n\r\n").await;
                        }
                        _ => {
                            let _ = stream
                                .write_all(&chunk(result_document(&head).as_bytes()))
                                .await;
                            let _ = stream.write_all(b"0\r\n\r\n").await;
                        }
                    }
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
    origin_reads: Arc<AtomicUsize>,
}

/// The proxy, with the write cache on, reaching the origin over plain HTTP with `idle` as
/// its upstream idle bound.
async fn proxy(idle: Duration) -> Proxy {
    let _ = rustls::crypto::ring::default_provider().install_default();
    let origin_reads = Arc::new(AtomicUsize::new(0));
    let origin = origin(Arc::clone(&origin_reads)).await;
    let origin_host = format!("127.0.0.1:{}", origin.port());
    let dir = TempDir::new().unwrap();
    let mut config = Config::default();
    config.cache.cache_dir = dir.path().to_path_buf();
    config.cache.write_cache_enabled = true;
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
    Proxy {
        _shutdown: shutdown,
        addr,
        dir,
        origin_host,
        origin_reads,
    }
}

/// What a client with a read timeout saw: how long the head took, its status, and the
/// body, or why there was none.
struct Exchange {
    head_wait: Duration,
    status: Option<StatusCode>,
    body: Result<Bytes, String>,
}

/// Send one request through the proxy as a client whose every read, of the head and of
/// each body frame, gives up after `read_timeout`, as an SDK's socket read timeout does.
/// A request carrying `x-fixture-presigned` has no `Authorization` header.
async fn exchange(
    p: &Proxy,
    method: &str,
    path_and_query: &str,
    extra: &[(&str, &str)],
    body: Vec<u8>,
    read_timeout: Duration,
) -> Exchange {
    let fut = async {
        let started = Instant::now();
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
        let resp = match tokio::time::timeout(read_timeout, sender.send_request(req)).await {
            Err(_) => {
                return Exchange {
                    head_wait: started.elapsed(),
                    status: None,
                    body: Err(format!(
                        "no response head within the client's {read_timeout:?} read timeout"
                    )),
                }
            }
            Ok(Err(e)) => {
                return Exchange {
                    head_wait: started.elapsed(),
                    status: None,
                    body: Err(format!("request failed: {e}")),
                }
            }
            Ok(Ok(resp)) => resp,
        };
        let head_wait = started.elapsed();
        let status = Some(resp.status());
        let mut body = resp.into_body();
        let mut bytes = Vec::new();
        loop {
            match tokio::time::timeout(read_timeout, body.frame()).await {
                Err(_) => {
                    return Exchange {
                        head_wait,
                        status,
                        body: Err(format!(
                            "no body byte within the client's {read_timeout:?} read timeout"
                        )),
                    }
                }
                Ok(None) => break,
                Ok(Some(Err(e))) => {
                    return Exchange {
                        head_wait,
                        status,
                        body: Err(format!("body error: {e}")),
                    }
                }
                Ok(Some(Ok(frame))) => {
                    if let Ok(data) = frame.into_data() {
                        bytes.extend_from_slice(&data);
                    }
                }
            }
        }
        Exchange {
            head_wait,
            status,
            body: Ok(Bytes::from(bytes)),
        }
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
    let before = p.origin_reads.load(Ordering::SeqCst);
    let got = exchange(p, "GET", KEY, &[], Vec::new(), TEST_BOUND).await;
    assert_eq!(got.status, Some(StatusCode::OK), "a GET of the fixture");
    (
        got.body.expect("a GET body"),
        p.origin_reads.load(Ordering::SeqCst) != before,
    )
}

/// Fill the cache for `KEY` through GET misses until a GET is served from the cache.
async fn fill_cache(p: &Proxy) {
    for _ in 0..150 {
        let (_, reached) = get(p).await;
        if !reached && p.origin_reads.load(Ordering::SeqCst) > 0 {
            return;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    panic!("precondition: no GET was served from the cache");
}

/// The contents of the `.meta` named for `KEY`'s object under the cache directory, if any.
fn meta_written(dir: &Path) -> Option<String> {
    fn walk(dir: &Path) -> Option<String> {
        let entries = std::fs::read_dir(dir).ok()?;
        entries.flatten().find_map(|entry| {
            let path = entry.path();
            if path.is_dir() {
                walk(&path)
            } else if path.file_name().and_then(|n| n.to_str()) == Some("fixture-object.meta") {
                std::fs::read_to_string(&path).ok()
            } else {
                None
            }
        })
    }
    walk(&dir.join("metadata"))
}

/// CreateMultipartUpload and one UploadPart for [`UPLOAD`]; returns the upload's staging
/// directory once the create has made it.
async fn stage_upload(p: &Proxy) -> std::path::PathBuf {
    let created = exchange(
        p,
        "POST",
        &format!("{KEY}?uploads"),
        &[],
        Vec::new(),
        TEST_BOUND,
    )
    .await;
    assert_eq!(
        created.status,
        Some(StatusCode::OK),
        "fixture: CreateMultipartUpload"
    );
    let uploaded = exchange(
        p,
        "PUT",
        &format!("{KEY}?partNumber=1&uploadId={UPLOAD}"),
        &[],
        b"fixture part one".to_vec(),
        TEST_BOUND,
    )
    .await;
    assert_eq!(uploaded.status, Some(StatusCode::OK), "fixture: UploadPart");
    let staging = s3_proxy::signed_put_handler::mpu_upload_dir(p.dir.path(), UPLOAD);
    let deadline = Instant::now() + Duration::from_secs(5);
    while !staging.is_dir() && Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(
        staging.is_dir(),
        "precondition: the create staged the upload at {}",
        staging.display()
    );
    staging
}

/// Assert that `got` is the slow `200`, received as it arrived and ending with `closing`.
fn assert_passed_through(got: &Exchange, operation: &str, closing: &str) {
    let body = match &got.body {
        Ok(body) => String::from_utf8_lossy(body).into_owned(),
        Err(why) => panic!(
            "{operation}: the client must receive the slow 200 as it arrives; status {:?} after \
             {:?}, then: {why}",
            got.status, got.head_wait
        ),
    };
    assert_eq!(got.status, Some(StatusCode::OK), "{operation}: status");
    assert!(
        got.head_wait < CLIENT_READ_TIMEOUT,
        "{operation}: the head must reach the client at once, not after the result: {:?}",
        got.head_wait
    );
    assert!(
        body.starts_with(' ') && body.trim_end().ends_with(closing),
        "{operation}: the body must be S3's whitespace, then the result: {body:?}"
    );
}

/// The red side for CompleteMultipartUpload, signed and presigned: S3's whitespace runs
/// longer than the client's read timeout. Buffered, the client receives nothing until
/// the result and gives up; passed through, it receives the head at once and completes.
/// The `200` still invalidates the replaced object.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_slow_complete_reaches_the_client_as_it_arrives() {
    let p = proxy(PATIENT_IDLE).await;
    let whitespace_ms = WHITESPACE_FOR.as_millis().to_string();
    for (label, uri, extra) in [
        (
            "signed CompleteMultipartUpload",
            format!("{KEY}?uploadId={UPLOAD}"),
            vec![("x-fixture-whitespace-ms", whitespace_ms.as_str())],
        ),
        (
            "presigned CompleteMultipartUpload",
            presigned(KEY, &format!("uploadId={UPLOAD}")),
            vec![
                ("x-fixture-whitespace-ms", whitespace_ms.as_str()),
                ("x-fixture-presigned", "1"),
            ],
        ),
    ] {
        fill_cache(&p).await;
        let got = exchange(
            &p,
            "POST",
            &uri,
            &extra,
            COMPLETE_BODY.as_bytes().to_vec(),
            CLIENT_READ_TIMEOUT,
        )
        .await;
        assert_passed_through(&got, label, "</CompleteMultipartUploadResult>");
        let (_, reached) = get(&p).await;
        assert!(
            reached,
            "{label}: the replaced object must not be served from the cache"
        );
    }
}

/// The red side for CopyObject.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_slow_copy_reaches_the_client_as_it_arrives() {
    let p = proxy(PATIENT_IDLE).await;
    fill_cache(&p).await;
    let whitespace_ms = WHITESPACE_FOR.as_millis().to_string();
    let got = exchange(
        &p,
        "PUT",
        KEY,
        &[
            ("x-amz-copy-source", "/bucket/fixture-source"),
            ("x-fixture-whitespace-ms", whitespace_ms.as_str()),
        ],
        Vec::new(),
        CLIENT_READ_TIMEOUT,
    )
    .await;
    assert_passed_through(&got, "CopyObject", "</CopyObjectResult>");
    let (_, reached) = get(&p).await;
    assert!(
        reached,
        "CopyObject: the replaced object must not be served from the cache"
    );
}

/// The red side for UploadPartCopy.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_slow_part_copy_reaches_the_client_as_it_arrives() {
    let p = proxy(PATIENT_IDLE).await;
    let whitespace_ms = WHITESPACE_FOR.as_millis().to_string();
    let got = exchange(
        &p,
        "PUT",
        &format!("{KEY}?partNumber=1&uploadId={UPLOAD}"),
        &[
            ("x-amz-copy-source", "/bucket/fixture-source"),
            ("x-fixture-whitespace-ms", whitespace_ms.as_str()),
        ],
        Vec::new(),
        CLIENT_READ_TIMEOUT,
    )
    .await;
    assert_passed_through(&got, "UploadPartCopy", "</CopyPartResult>");
}

/// Create, one part, then a completion whose result follows a second of whitespace: the
/// handler parses the result from the copy the passed-through body keeps and finalizes the
/// cache entry under the ETag the result names.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_passed_through_complete_finalizes_the_cache_from_its_result() {
    let p = proxy(PATIENT_IDLE).await;
    let created = exchange(
        &p,
        "POST",
        &format!("{KEY}?uploads"),
        &[],
        Vec::new(),
        TEST_BOUND,
    )
    .await;
    assert_eq!(
        created.status,
        Some(StatusCode::OK),
        "fixture: CreateMultipartUpload"
    );
    let part = b"fixture part one, the whole completed object".to_vec();
    let uploaded = exchange(
        &p,
        "PUT",
        &format!("{KEY}?partNumber=1&uploadId={UPLOAD}"),
        &[],
        part.clone(),
        TEST_BOUND,
    )
    .await;
    assert_eq!(uploaded.status, Some(StatusCode::OK), "fixture: UploadPart");
    let got = exchange(
        &p,
        "POST",
        &format!("{KEY}?uploadId={UPLOAD}"),
        &[("x-fixture-whitespace-ms", "1000")],
        COMPLETE_BODY.as_bytes().to_vec(),
        TEST_BOUND,
    )
    .await;
    assert_passed_through(
        &got,
        "CompleteMultipartUpload",
        "</CompleteMultipartUploadResult>",
    );
    let deadline = Instant::now() + Duration::from_secs(10);
    let mut meta = meta_written(p.dir.path());
    while meta.is_none() && Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(50)).await;
        meta = meta_written(p.dir.path());
    }
    let meta = meta.expect("the completion's finalization must write the object's .meta");
    assert!(
        meta.contains("fedcba9876543210fedcba9876543210-1")
            && meta.contains(&part.len().to_string()),
        "the .meta must record the ETag the result names and the part's length: {meta}"
    );
}

/// Control for the parse: the same completion answered `200` with an `<Error>` document
/// after the whitespace finalizes nothing.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_passed_through_complete_whose_200_carries_an_error_is_not_cached() {
    let p = proxy(PATIENT_IDLE).await;
    let created = exchange(
        &p,
        "POST",
        &format!("{KEY}?uploads"),
        &[],
        Vec::new(),
        TEST_BOUND,
    )
    .await;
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
        b"fixture part one".to_vec(),
        TEST_BOUND,
    )
    .await;
    assert_eq!(uploaded.status, Some(StatusCode::OK), "fixture: UploadPart");
    let got = exchange(
        &p,
        "POST",
        &format!("{KEY}?uploadId={UPLOAD}"),
        &[
            ("x-fixture-whitespace-ms", "1000"),
            ("x-fixture-end", "error"),
        ],
        COMPLETE_BODY.as_bytes().to_vec(),
        TEST_BOUND,
    )
    .await;
    assert_passed_through(&got, "CompleteMultipartUpload", "</Error>");
    tokio::time::sleep(Duration::from_millis(1500)).await;
    assert!(
        meta_written(p.dir.path()).is_none(),
        "a 200 carrying an error document must not finalize the cache entry"
    );
    let (_, reached) = get(&p).await;
    assert!(reached, "the GET must reach the origin");
}

/// Consequence (a): once the `200` head has reached the client, an upstream stall cannot
/// become a `504`. The body ends with an error, so the client sees a failed transfer
/// rather than a complete response.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_upstream_stall_after_the_head_aborts_the_body() {
    let p = proxy(SHORT_IDLE).await;
    for (label, method, uri, extra) in [
        (
            "CompleteMultipartUpload",
            "POST",
            format!("{KEY}?uploadId={UPLOAD}"),
            vec![
                ("x-fixture-whitespace-ms", "300"),
                ("x-fixture-end", "silence"),
            ],
        ),
        (
            "CopyObject",
            "PUT",
            KEY.to_string(),
            vec![
                ("x-amz-copy-source", "/bucket/fixture-source"),
                ("x-fixture-whitespace-ms", "300"),
                ("x-fixture-end", "silence"),
            ],
        ),
    ] {
        let body = if method == "POST" {
            COMPLETE_BODY.as_bytes().to_vec()
        } else {
            Vec::new()
        };
        let got = exchange(&p, method, &uri, &extra, body, Duration::from_secs(10)).await;
        assert_eq!(
            got.status,
            Some(StatusCode::OK),
            "{label}: the head reaches the client before the stall ({:?})",
            got.body.as_ref().err()
        );
        assert!(
            got.body
                .as_ref()
                .is_err_and(|why| why.starts_with("body error")),
            "{label}: the body must end with an error, not complete: {:?}",
            got.body
                .as_ref()
                .map(|b| String::from_utf8_lossy(b).into_owned())
        );
    }
}

/// O14: a client that reads the head and then stops reading for several idle bounds is
/// not an origin stall. The proxy reads the upstream only when the client takes more, so
/// the idle timer is not running meanwhile, and the body completes once the client reads.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_client_that_stops_reading_is_not_an_origin_stall() {
    let p = proxy(SHORT_IDLE).await;
    let fut = async {
        let socket = tokio::net::TcpSocket::new_v4().unwrap();
        socket.set_recv_buffer_size(16 * 1024).unwrap();
        let mut stream = socket.connect(p.addr).await.expect("connect");
        let request = format!(
            "PUT {KEY} HTTP/1.1\r\nHost: {}\r\nAuthorization: {AUTH}\r\nx-amz-date: 20260101T000000Z\r\nx-amz-copy-source: /bucket/fixture-source\r\nx-fixture-end: bulk\r\nContent-Length: 0\r\n\r\n",
            p.origin_host
        );
        stream.write_all(request.as_bytes()).await.unwrap();
        let mut received = Vec::new();
        let mut buf = vec![0u8; 16 * 1024];
        while !received.windows(4).any(|w| w == b"\r\n\r\n") {
            let n = stream.read(&mut buf).await.unwrap();
            assert!(n > 0, "the proxy closed before the head");
            received.extend_from_slice(&buf[..n]);
        }
        assert!(
            received.starts_with(b"HTTP/1.1 200"),
            "the head: {:?}",
            String::from_utf8_lossy(&received[..received.len().min(200)])
        );
        tokio::time::sleep(SHORT_IDLE * 4).await;
        loop {
            let n = stream.read(&mut buf).await.unwrap_or(0);
            if n == 0 {
                break;
            }
            received.extend_from_slice(&buf[..n]);
            if received.ends_with(b"0\r\n\r\n") {
                break;
            }
        }
        let tail =
            String::from_utf8_lossy(&received[received.len().saturating_sub(300)..]).into_owned();
        assert!(
            received.len() > BULK
                && received.ends_with(b"0\r\n\r\n")
                && tail.contains("</CopyObjectResult>"),
            "the body must complete after the client resumes: {} bytes received, ending {tail:?}",
            received.len()
        );
    };
    tokio::time::timeout(TEST_BOUND, fut)
        .await
        .expect("the exchange must end within the test bound");
}

/// The red side for a presigned CopyObject, which carries its signature in the query
/// rather than an `Authorization` header.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_slow_presigned_copy_reaches_the_client_as_it_arrives() {
    let p = proxy(PATIENT_IDLE).await;
    fill_cache(&p).await;
    let whitespace_ms = WHITESPACE_FOR.as_millis().to_string();
    let got = exchange(
        &p,
        "PUT",
        &presigned(KEY, "x-id=CopyObject"),
        &[
            ("x-amz-copy-source", "/bucket/fixture-source"),
            ("x-fixture-whitespace-ms", whitespace_ms.as_str()),
            ("x-fixture-presigned", "1"),
        ],
        Vec::new(),
        CLIENT_READ_TIMEOUT,
    )
    .await;
    assert_passed_through(&got, "presigned CopyObject", "</CopyObjectResult>");
    let (_, reached) = get(&p).await;
    assert!(
        reached,
        "presigned CopyObject: the replaced object must not be served from the cache"
    );
}

/// The red side for an unsigned CopyObject: no `Authorization` header and no presigned
/// query.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_slow_unsigned_copy_reaches_the_client_as_it_arrives() {
    let p = proxy(PATIENT_IDLE).await;
    fill_cache(&p).await;
    let whitespace_ms = WHITESPACE_FOR.as_millis().to_string();
    let got = exchange(
        &p,
        "PUT",
        KEY,
        &[
            ("x-amz-copy-source", "/bucket/fixture-source"),
            ("x-fixture-whitespace-ms", whitespace_ms.as_str()),
            ("x-fixture-presigned", "1"),
        ],
        Vec::new(),
        CLIENT_READ_TIMEOUT,
    )
    .await;
    assert_passed_through(&got, "unsigned CopyObject", "</CopyObjectResult>");
    let (_, reached) = get(&p).await;
    assert!(
        reached,
        "unsigned CopyObject: the replaced object must not be served from the cache"
    );
}

/// O5's bound reaches the handler: a completion whose result runs past the 8 MiB parse
/// bound is passed to the client whole, and the cache declines it: no `.meta`, and the
/// staged parts are removed.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_passed_through_complete_over_the_parse_bound_is_declined() {
    let p = proxy(PATIENT_IDLE).await;
    let staging = stage_upload(&p).await;
    let got = exchange(
        &p,
        "POST",
        &format!("{KEY}?uploadId={UPLOAD}"),
        &[
            ("x-fixture-whitespace-ms", "300"),
            ("x-fixture-end", "oversize"),
        ],
        COMPLETE_BODY.as_bytes().to_vec(),
        TEST_BOUND,
    )
    .await;
    assert_passed_through(&got, "CompleteMultipartUpload over the parse bound", "x");
    let received = got.body.as_ref().map_or(0, Bytes::len);
    assert!(
        received > OVERSIZE,
        "the client must receive the whole body: {received} bytes"
    );
    let deadline = Instant::now() + Duration::from_secs(15);
    while staging.exists() && meta_written(p.dir.path()).is_none() && Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(
        meta_written(p.dir.path()).is_none(),
        "a completion over the parse bound must not finalize the cache entry"
    );
    assert!(
        !staging.exists(),
        "a completion declined over the parse bound must remove its staged parts: {}",
        staging.display()
    );
}

/// An abort after the head keeps the upload's staged parts: S3 may still complete the
/// upload, and a retried Complete finalizes from them.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_complete_aborted_after_its_head_keeps_the_staged_parts() {
    let p = proxy(SHORT_IDLE).await;
    let staging = stage_upload(&p).await;
    let got = exchange(
        &p,
        "POST",
        &format!("{KEY}?uploadId={UPLOAD}"),
        &[
            ("x-fixture-whitespace-ms", "300"),
            ("x-fixture-end", "silence"),
        ],
        COMPLETE_BODY.as_bytes().to_vec(),
        Duration::from_secs(10),
    )
    .await;
    assert_eq!(
        got.status,
        Some(StatusCode::OK),
        "fixture: the head reaches the client before the stall ({:?})",
        got.body.as_ref().err()
    );
    assert!(
        got.body
            .as_ref()
            .is_err_and(|why| why.starts_with("body error")),
        "fixture: the body ends with an error, not complete"
    );
    for sample in 1..=20 {
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert!(
            staging.is_dir(),
            "an aborted completion must keep its staged parts (sample {sample} of 20): {}",
            staging.display()
        );
    }
    assert!(
        meta_written(p.dir.path()).is_none(),
        "an aborted completion must not finalize the cache entry"
    );
}
