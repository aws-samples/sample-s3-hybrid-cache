//! CompleteMultipartUpload, CopyObject and UploadPartCopy `2xx` responses are passed to the
//! client as they arrive. HTTP/1.1 lets an origin frame such a response with chunking, with a
//! `Content-Length`, or with neither, when the body runs until the origin closes the
//! connection (RFC 9112 § 6.3): a Go `net/http` origin such as MinIO answers an HTTP/1.0
//! request that way once its handler has flushed. Whatever the framing, the client must
//! receive the whole body the origin sent, and the cache must judge the write by that body.
//!
//! The origin is a raw socket, so the framing is exact. A request names its answer in
//! fixture headers, which the proxy forwards verbatim.
use std::net::SocketAddr;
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
use s3_proxy::origin_identity::OriginVerdict;
use s3_proxy::range_handler::RangeHandler;
use s3_proxy::s3_client::S3Client;
use s3_proxy::signed_put_handler::mpu_upload_dir;
use s3_proxy::S3ClientApi;

const AUTH: &str = "AWS4-HMAC-SHA256 Credential=AKIAIOSFODNN7EXAMPLE/20260101/us-east-1/s3/aws4_request, SignedHeaders=host;x-amz-date, Signature=0000"; // gitleaks:allow
const TEST_BOUND: Duration = Duration::from_secs(30);
const KEY: &str = "/bucket/fixture-object";
const UPLOAD: &str = "UPLOAD1";
const PART_ETAG: &str = "\"0123456789abcdef0123456789abcdef\"";
const COMPLETED_ETAG: &str = "&quot;fedcba9876543210fedcba9876543210-1&quot;";
const COMPLETE_BODY: &str = "<CompleteMultipartUpload><Part><PartNumber>1</PartNumber><ETag>\"0123456789abcdef0123456789abcdef\"</ETag></Part></CompleteMultipartUpload>";
/// A `200`-wrapped error S3 did not apply the write under (`SlowDown`, not `InternalError`).
const ERROR_DOCUMENT: &str = "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n<Error><Code>SlowDown</Code><Message>Please reduce your request rate.</Message><RequestId>4442587FB7D0A2F9</RequestId></Error>";
/// Every framing the origin can give the `200`, by its `x-fixture-framing` name.
const FRAMINGS: [&str; 7] = [
    "chunked",
    "length",
    "length-list",
    "close-http11",
    "close-http10",
    "unparsable-length",
    "conflicting-lengths",
];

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

/// The body the origin sends: S3's leading whitespace, then `document`.
fn sent_body(document: &str) -> String {
    format!("  {document}")
}

/// The `200` head for `framing`, with `body_len` the length of the body that follows.
fn framed_head(framing: &str, body_len: usize) -> String {
    let fields = match framing {
        "chunked" => "Transfer-Encoding: chunked\r\n".to_string(),
        "length" => format!("Content-Length: {body_len}\r\n"),
        "length-list" => format!("Content-Length: {body_len}, {body_len}\r\n"),
        "close-http11" | "close-http10" => String::new(),
        "unparsable-length" => "Content-Length: many\r\n".to_string(),
        "conflicting-lengths" => format!("Content-Length: {body_len}\r\nContent-Length: 1\r\n"),
        other => panic!("unknown fixture framing {other}"),
    };
    let version = if framing == "close-http10" {
        "HTTP/1.0"
    } else {
        "HTTP/1.1"
    };
    format!(
        "{version} 200 OK\r\nContent-Type: application/xml\r\n{fields}Connection: close\r\n\r\n"
    )
}

/// An origin that reads each request's head and `Content-Length` body, one request per
/// connection. CreateMultipartUpload gets [`UPLOAD`] and UploadPart gets [`PART_ETAG`]. A
/// completion or copy gets the `200` head `x-fixture-framing` names, then, after a pause so
/// that the head arrives on its own, the body: whitespace and the result document, or the
/// [`ERROR_DOCUMENT`] when `x-fixture-end` is `error`. The origin then closes.
async fn origin() -> SocketAddr {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        while let Ok((mut stream, _)) = listener.accept().await {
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
                let mut request_body = vec![0u8; len];
                let _ = stream.read_exact(&mut request_body).await;
                let request_line = head.lines().next().unwrap_or("").to_string();
                if request_line.starts_with("post ") && request_line.contains("?uploads") {
                    let xml = format!("<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n<InitiateMultipartUploadResult><Bucket>bucket</Bucket><Key>fixture</Key><UploadId>{UPLOAD}</UploadId></InitiateMultipartUploadResult>");
                    let head = format!(
                        "HTTP/1.1 200 OK\r\nContent-Type: application/xml\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                        xml.len()
                    );
                    let _ = stream.write_all(head.as_bytes()).await;
                    let _ = stream.write_all(xml.as_bytes()).await;
                } else if let Some(framing) = header("x-fixture-framing") {
                    let document = if header("x-fixture-end").as_deref() == Some("error") {
                        ERROR_DOCUMENT.to_string()
                    } else {
                        result_document(&head)
                    };
                    let body = sent_body(&document);
                    let _ = stream
                        .write_all(framed_head(&framing, body.len()).as_bytes())
                        .await;
                    let _ = stream.flush().await;
                    tokio::time::sleep(Duration::from_millis(100)).await;
                    let wire = if framing == "chunked" {
                        format!("{:x}\r\n{body}\r\n0\r\n\r\n", body.len())
                    } else {
                        body
                    };
                    let _ = stream.write_all(wire.as_bytes()).await;
                    let _ = stream.shutdown().await;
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
}

/// The proxy, with the write cache on, reaching the origin over plain HTTP.
async fn proxy() -> Proxy {
    let _ = rustls::crypto::ring::default_provider().install_default();
    let origin = origin().await;
    let origin_host = format!("127.0.0.1:{}", origin.port());
    let dir = TempDir::new().unwrap();
    let mut config = Config::default();
    config.cache.cache_dir = dir.path().to_path_buf();
    config.cache.write_cache_enabled = true;
    config.cache.read_cache_enabled = true;
    config.cache.download_coordination.enabled = false;
    config.connection_pool.upstream_write_idle_timeout = Duration::from_secs(2);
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
    disk_cache_manager
        .write()
        .await
        .initialize()
        .await
        .expect("disk init");
    // A write waits at most `PUT_ROUTER_READ_BOUND` (250 ms) for its bucket's origin-marker
    // claim and for the first PUT capacity snapshot, and past either it is forwarded uncached,
    // which these tests would read as a failure. Claim the marker and take the first snapshot
    // here, within TEST_BOUND, as `HttpProxy` startup takes the snapshot before it serves.
    assert_eq!(
        cache_manager
            .origin_verdict_within(&KEY[1..], &origin_host, TEST_BOUND)
            .await,
        OriginVerdict::Matches,
        "fixture: the bucket's origin marker names this origin"
    );
    cache_manager.start_put_usage_refresher().await;
    let deadline = Instant::now() + TEST_BOUND;
    while cache_manager.put_capacity_usage().await.is_none() {
        assert!(
            Instant::now() < deadline,
            "fixture: no PUT capacity snapshot within {TEST_BOUND:?}"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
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
    }
}

/// Send one request through the proxy; the status and the whole body, or why the exchange
/// failed. A request carrying `x-fixture-presigned` has no `Authorization` header.
async fn exchange(
    p: &Proxy,
    method: &str,
    path_and_query: &str,
    extra: &[(&str, &str)],
    body: Vec<u8>,
) -> Result<(StatusCode, Bytes), String> {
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
        let resp = sender
            .send_request(req)
            .await
            .map_err(|e| format!("request failed: {e}"))?;
        let status = resp.status();
        let body = resp
            .into_body()
            .collect()
            .await
            .map_err(|e| format!("status {status}, then body error: {e}"))?
            .to_bytes();
        Ok((status, body))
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

/// A pass-through arm: its label, method, path and query, extra headers and request body.
type Arm<'a> = (&'a str, &'a str, &'a str, Vec<(&'a str, &'a str)>, &'a str);

/// The red side: for every pass-through arm, every framing and both documents, the client
/// receives exactly the body the origin sent. Every case that does not is listed.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn every_passed_through_arm_delivers_the_whole_body_under_every_framing() {
    let p = proxy().await;
    let complete = format!("{KEY}?uploadId={UPLOAD}");
    let presigned_complete = presigned(KEY, &format!("uploadId={UPLOAD}"));
    let part_copy = format!("{KEY}?partNumber=1&uploadId={UPLOAD}");
    let presigned_copy = presigned(KEY, "x-id=CopyObject");
    let copy_source = ("x-amz-copy-source", "/bucket/fixture-source");
    let arms: [Arm; 6] = [
        (
            "signed CompleteMultipartUpload",
            "POST",
            &complete,
            vec![],
            COMPLETE_BODY,
        ),
        (
            "presigned CompleteMultipartUpload",
            "POST",
            &presigned_complete,
            vec![("x-fixture-presigned", "1")],
            COMPLETE_BODY,
        ),
        ("signed CopyObject", "PUT", KEY, vec![copy_source], ""),
        (
            "presigned CopyObject",
            "PUT",
            &presigned_copy,
            vec![copy_source, ("x-fixture-presigned", "1")],
            "",
        ),
        (
            "unsigned CopyObject",
            "PUT",
            KEY,
            vec![copy_source, ("x-fixture-presigned", "1")],
            "",
        ),
        ("UploadPartCopy", "PUT", &part_copy, vec![copy_source], ""),
    ];
    let mut wrong = Vec::new();
    let mut cases = 0;
    for (arm, method, uri, extra, request_body) in &arms {
        for framing in FRAMINGS {
            for end in ["result", "error"] {
                cases += 1;
                let mut headers = extra.clone();
                headers.push(("x-fixture-framing", framing));
                headers.push(("x-fixture-end", end));
                let document = if end == "error" {
                    ERROR_DOCUMENT.to_string()
                } else {
                    result_document(&format!(
                        "{} {}",
                        method.to_ascii_lowercase(),
                        uri.to_ascii_lowercase()
                    ))
                };
                let expected = sent_body(&document);
                let got =
                    exchange(&p, method, uri, &headers, request_body.as_bytes().to_vec()).await;
                match got {
                    Ok((StatusCode::OK, body)) if body.as_ref() == expected.as_bytes() => {}
                    Ok((status, body)) => wrong.push(format!(
                        "{arm}, {framing}, {end}: status {status}, {} of {} body bytes: {:?}",
                        body.len(),
                        expected.len(),
                        String::from_utf8_lossy(&body)
                    )),
                    Err(why) => wrong.push(format!("{arm}, {framing}, {end}: {why}")),
                }
            }
        }
    }
    assert!(
        wrong.is_empty(),
        "{} of {cases} cases did not deliver the origin's whole body:\n{}",
        wrong.len(),
        wrong.join("\n")
    );
}

/// The handler judges an unframed completion by its whole body: the result, read until
/// the origin closed, finalizes the cache entry under the ETag it names.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_unframed_complete_finalizes_the_cache_from_its_result() {
    let p = proxy().await;
    let created = exchange(&p, "POST", &format!("{KEY}?uploads"), &[], Vec::new()).await;
    assert_eq!(
        created.map(|(status, _)| status),
        Ok(StatusCode::OK),
        "fixture: CreateMultipartUpload"
    );
    let part = b"fixture part one, the whole completed object".to_vec();
    let uploaded = exchange(
        &p,
        "PUT",
        &format!("{KEY}?partNumber=1&uploadId={UPLOAD}"),
        &[],
        part.clone(),
    )
    .await;
    assert_eq!(
        uploaded.map(|(status, _)| status),
        Ok(StatusCode::OK),
        "fixture: UploadPart"
    );
    let got = exchange(
        &p,
        "POST",
        &format!("{KEY}?uploadId={UPLOAD}"),
        &[("x-fixture-framing", "close-http11")],
        COMPLETE_BODY.as_bytes().to_vec(),
    )
    .await;
    let (status, body) = got.expect("the completion's response");
    assert_eq!(status, StatusCode::OK);
    assert!(
        String::from_utf8_lossy(&body).ends_with("</CompleteMultipartUploadResult>"),
        "the client must receive the result: {body:?}"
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

/// The handler judges an unframed completion by its whole body: a `200` carrying an
/// `<Error>`, read until the origin closed, reaches the client whole, finalizes nothing, and
/// removes the upload's staged parts.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_unframed_complete_carrying_an_error_declines_and_removes_its_staging() {
    let p = proxy().await;
    let created = exchange(&p, "POST", &format!("{KEY}?uploads"), &[], Vec::new()).await;
    assert_eq!(
        created.map(|(status, _)| status),
        Ok(StatusCode::OK),
        "fixture: CreateMultipartUpload"
    );
    let uploaded = exchange(
        &p,
        "PUT",
        &format!("{KEY}?partNumber=1&uploadId={UPLOAD}"),
        &[],
        b"fixture part one, never completed".to_vec(),
    )
    .await;
    assert_eq!(
        uploaded.map(|(status, _)| status),
        Ok(StatusCode::OK),
        "fixture: UploadPart"
    );
    let staging = mpu_upload_dir(p.dir.path(), UPLOAD);
    assert!(
        staging.exists(),
        "fixture: the upload's parts must be staged at {}",
        staging.display()
    );
    let got = exchange(
        &p,
        "POST",
        &format!("{KEY}?uploadId={UPLOAD}"),
        &[
            ("x-fixture-framing", "close-http11"),
            ("x-fixture-end", "error"),
        ],
        COMPLETE_BODY.as_bytes().to_vec(),
    )
    .await;
    let (status, body) = got.expect("the completion's response");
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        body.as_ref(),
        sent_body(ERROR_DOCUMENT).as_bytes(),
        "the client must receive the error the 200 carried"
    );
    let deadline = Instant::now() + Duration::from_secs(10);
    while staging.exists() && Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(
        !staging.exists(),
        "the declined completion must remove its staged parts within 10 s: {}",
        staging.display()
    );
    assert_eq!(
        meta_written(p.dir.path()),
        None,
        "a 200 carrying an error must not finalize the cache entry"
    );
}

/// The contents of the `.meta` named for `KEY`'s object under the cache directory, if any.
fn meta_written(dir: &std::path::Path) -> Option<String> {
    fn walk(dir: &std::path::Path) -> Option<String> {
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
