//! S3 answers a slow CompleteMultipartUpload, CopyObject or UploadPartCopy with its `200` head
//! and the XML declaration `<?xml version="1.0" encoding="UTF-8"?>\n` in one read, then a single
//! LF every 15 s while it works, then `\n` and the result document, then the chunked terminator.
//! A client whose read timeout is shorter than S3's work must receive the declaration and each
//! keep-alive LF as it arrives, and then the whole result.
//!
//! The origin is a raw socket that sends exactly that byte order, with the 15 s gap shortened to
//! [`KEEP_ALIVE_GAP`].
use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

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
const TEST_BOUND: Duration = Duration::from_secs(30);
/// S3's 15 s keep-alive gap, shortened: shorter than the proxy's upstream idle bound, long
/// enough that a byte the proxy passes at once reaches the client before the next is sent.
const KEEP_ALIVE_GAP: Duration = Duration::from_millis(400);
/// The keep-alive LFs the origin sends between the declaration and the result.
const KEEP_ALIVES: usize = 3;
const DECLARATION: &str = "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n";
const KEY: &str = "/bucket/fixture-object";
const UPLOAD: &str = "UPLOAD1";
const COMPLETE_BODY: &str = "<CompleteMultipartUpload><Part><PartNumber>1</PartNumber><ETag>\"0123456789abcdef0123456789abcdef\"</ETag></Part></CompleteMultipartUpload>";

/// The result document S3 sends after the keep-alive LFs, for the request whose head is
/// `head` (lower-cased): `\n` and the root element.
fn result_document(head: &str) -> String {
    if head.starts_with("post ") {
        "\n<CompleteMultipartUploadResult><Bucket>bucket</Bucket><Key>fixture-object</Key><ETag>&quot;fedcba9876543210fedcba9876543210-1&quot;</ETag></CompleteMultipartUploadResult>".to_string()
    } else if head.contains("partnumber=") {
        "\n<CopyPartResult><LastModified>2026-01-01T00:00:00.000Z</LastModified><ETag>&quot;00000000000000000000000000000002&quot;</ETag></CopyPartResult>".to_string()
    } else {
        "\n<CopyObjectResult><LastModified>2026-01-01T00:00:00.000Z</LastModified><ETag>&quot;00000000000000000000000000000002&quot;</ETag></CopyObjectResult>".to_string()
    }
}

fn chunk(data: &[u8]) -> Vec<u8> {
    let mut out = format!("{:x}\r\n", data.len()).into_bytes();
    out.extend_from_slice(data);
    out.extend_from_slice(b"\r\n");
    out
}

/// An origin that reads each request's head and `Content-Length` body, one request per
/// connection, and answers a completion or copy in S3's order: the chunked `200` head and the
/// declaration chunk in one write, then a one-LF chunk every [`KEEP_ALIVE_GAP`], then the result
/// chunk and the terminator. `result_sent` is set before the result is written.
async fn origin(result_sent: Arc<AtomicBool>) -> SocketAddr {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        while let Ok((mut stream, _)) = listener.accept().await {
            let result_sent = Arc::clone(&result_sent);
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
                let len = head
                    .lines()
                    .find_map(|l| l.strip_prefix("content-length:"))
                    .and_then(|v| v.trim().parse::<usize>().ok())
                    .unwrap_or(0);
                let mut body = vec![0u8; len];
                let _ = stream.read_exact(&mut body).await;
                let mut first = b"HTTP/1.1 200 OK\r\nContent-Type: application/xml\r\nTransfer-Encoding: chunked\r\nServer: AmazonS3\r\n\r\n".to_vec();
                first.extend_from_slice(&chunk(DECLARATION.as_bytes()));
                if stream.write_all(&first).await.is_err() {
                    return;
                }
                for _ in 0..KEEP_ALIVES {
                    tokio::time::sleep(KEEP_ALIVE_GAP).await;
                    if stream.write_all(&chunk(b"\n")).await.is_err() {
                        return;
                    }
                }
                tokio::time::sleep(KEEP_ALIVE_GAP).await;
                result_sent.store(true, Ordering::SeqCst);
                let mut last = chunk(result_document(&head).as_bytes());
                last.extend_from_slice(b"0\r\n\r\n");
                let _ = stream.write_all(&last).await;
                let _ = stream.shutdown().await;
            });
        }
    });
    addr
}

struct Proxy {
    _shutdown: oneshot::Sender<()>,
    addr: SocketAddr,
    _dir: TempDir,
    origin_host: String,
    result_sent: Arc<AtomicBool>,
}

/// The proxy, with the write cache on, reaching the origin over plain HTTP.
async fn proxy() -> Proxy {
    let _ = rustls::crypto::ring::default_provider().install_default();
    let result_sent = Arc::new(AtomicBool::new(false));
    let origin = origin(Arc::clone(&result_sent)).await;
    let origin_host = format!("127.0.0.1:{}", origin.port());
    let dir = TempDir::new().unwrap();
    let mut config = Config::default();
    config.cache.cache_dir = dir.path().to_path_buf();
    config.cache.write_cache_enabled = true;
    config.cache.read_cache_enabled = true;
    config.cache.download_coordination.enabled = false;
    config.connection_pool.upstream_write_idle_timeout = Duration::from_secs(5);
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
    // A signed write waits at most `PUT_ROUTER_READ_BOUND` (250 ms) for its bucket's origin-marker
    // claim, the bucket rules and the first PUT capacity snapshot, and past any of them it is
    // forwarded uncached, which skips the write-cache arm whose pass-through these tests read.
    // Settle all three before serving, as `HttpProxy` startup takes the snapshot before it serves.
    {
        let warm_up_bound = std::time::Duration::from_secs(30);
        for key in ["bucket/fixture-object"] {
            assert_eq!(
                cache_manager
                    .origin_verdict_within(key, &origin_host, warm_up_bound)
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
        _dir: dir,
        origin_host,
        result_sent,
    }
}

/// Send one signed write through the proxy and read its body frame by frame. The client must
/// have the declaration and every keep-alive LF before the origin sends the result, and then
/// the whole body S3 sent.
async fn assert_prolog_passes(label: &str, method: &str, path_and_query: &str, copy: bool) {
    let p = proxy().await;
    let stream = TcpStream::connect(p.addr).await.expect("connect");
    let (mut sender, conn) = hyper::client::conn::http1::handshake(TokioIo::new(stream))
        .await
        .expect("handshake");
    tokio::spawn(async move {
        let _ = conn.await;
    });
    let body = if copy { "" } else { COMPLETE_BODY };
    let mut req = Request::builder()
        .method(method)
        .uri(path_and_query)
        .header("host", p.origin_host.as_str())
        .header("x-amz-date", "20260101T000000Z")
        .header("authorization", AUTH)
        .header("content-length", body.len().to_string());
    if copy {
        req = req.header("x-amz-copy-source", "/bucket/fixture-source");
    }
    let req = req.body(Full::new(Bytes::from(body))).unwrap();
    let resp = tokio::time::timeout(TEST_BOUND, sender.send_request(req))
        .await
        .expect("the head within the test bound")
        .expect("the head");
    assert_eq!(resp.status(), StatusCode::OK, "{label}: status");
    let mut body = resp.into_body();
    let mut received = Vec::new();
    let mut before_result = Vec::new();
    loop {
        let frame = tokio::time::timeout(TEST_BOUND, body.frame())
            .await
            .unwrap_or_else(|_| panic!("{label}: a frame within the test bound"));
        match frame {
            None => break,
            Some(Ok(frame)) => {
                if let Ok(data) = frame.into_data() {
                    received.extend_from_slice(&data);
                    if !p.result_sent.load(Ordering::SeqCst) {
                        before_result.extend_from_slice(&data);
                    }
                }
            }
            Some(Err(e)) => panic!("{label}: the body completes: {e}"),
        }
    }
    let prolog = format!("{DECLARATION}{}", "\n".repeat(KEEP_ALIVES));
    assert_eq!(
        String::from_utf8_lossy(&before_result),
        prolog,
        "{label}: the declaration and each keep-alive LF reach the client before the origin \
         sends the result"
    );
    let head = format!(
        "{} {}",
        method.to_ascii_lowercase(),
        path_and_query.to_ascii_lowercase()
    );
    assert_eq!(
        String::from_utf8_lossy(&received),
        format!("{prolog}{}", result_document(&head)),
        "{label}: the client receives the whole body S3 sent"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_signed_copy_passes_the_declaration_and_keep_alives_as_they_arrive() {
    assert_prolog_passes("signed CopyObject", "PUT", KEY, true).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_signed_upload_part_copy_passes_the_declaration_and_keep_alives_as_they_arrive() {
    assert_prolog_passes(
        "signed UploadPartCopy",
        "PUT",
        &format!("{KEY}?partNumber=1&uploadId={UPLOAD}"),
        true,
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_signed_complete_passes_the_declaration_and_keep_alives_as_they_arrive() {
    assert_prolog_passes(
        "signed CompleteMultipartUpload",
        "POST",
        &format!("{KEY}?uploadId={UPLOAD}"),
        false,
    )
    .await;
}
