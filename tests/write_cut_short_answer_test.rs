//! A signed PUT whose answer the origin cuts short reaches the client as `502`, and the
//! key's cached copy is dropped before the proxy answers, since S3 may have applied the
//! write. Two shapes: a `200` whose body ends before its `Content-Length`, and a
//! `100 Continue` followed by a close with no final response. Each runs through
//! `HttpProxy::handle_request` with the write cache on (`SignedPutHandler`'s cached arm)
//! and off (the uncached signed arm).
use std::net::SocketAddr;
use std::sync::atomic::{AtomicUsize, Ordering};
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
const IDLE: Duration = Duration::from_millis(500);
const TEST_BOUND: Duration = Duration::from_secs(30);
const KEY: &str = "/bucket/fixture-object";
/// The body of the `n`th version the origin serves; every version has one length.
fn version(n: usize) -> Vec<u8> {
    format!("fixture object, origin version {n:03}").into_bytes()
}

/// An origin that reads each request's head and `Content-Length` body. A request
/// carrying `x-fixture-short-length` is answered `200` with `Content-Length: 10` and 3
/// body bytes, then a close; one carrying `x-fixture-continue-close` is answered
/// `100 Continue`, then a close. The `n`th GET is answered with [`version`] `n`.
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
                let len = head
                    .lines()
                    .find_map(|l| l.strip_prefix("content-length:"))
                    .and_then(|v| v.trim().parse::<usize>().ok())
                    .unwrap_or(0);
                let mut body = vec![0u8; len];
                let _ = stream.read_exact(&mut body).await;
                let method = head.split(' ').next().unwrap_or("").to_string();
                if head.contains("x-fixture-short-length:") {
                    let _ = stream
                        .write_all(b"HTTP/1.1 200 OK\r\nETag: \"0123456789abcdef0123456789abcdef\"\r\nContent-Length: 10\r\nConnection: close\r\n\r\nabc")
                        .await;
                } else if head.contains("x-fixture-continue-close:") {
                    let _ = stream.write_all(b"HTTP/1.1 100 Continue\r\n\r\n").await;
                } else if method == "get" {
                    let n = reads.fetch_add(1, Ordering::SeqCst) + 1;
                    let body = version(n);
                    let head = format!(
                        "HTTP/1.1 200 OK\r\nETag: \"{n:032x}\"\r\nLast-Modified: Wed, 01 Jan 2026 00:00:00 GMT\r\nContent-Type: application/octet-stream\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                        body.len()
                    );
                    let _ = stream.write_all(head.as_bytes()).await;
                    let _ = stream.write_all(&body).await;
                } else {
                    let _ = stream
                        .write_all(b"HTTP/1.1 200 OK\r\nETag: \"0123456789abcdef0123456789abcdef\"\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
                        .await;
                }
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
    origin_reads: Arc<AtomicUsize>,
}

/// The proxy with the write cache on or off. On, a signed PUT of a small body takes
/// `SignedPutHandler`'s cached arm; off, it takes the uncached signed arm.
async fn proxy_with(write_cache: bool) -> Proxy {
    let _ = rustls::crypto::ring::default_provider().install_default();
    let origin_reads = Arc::new(AtomicUsize::new(0));
    let origin = origin(Arc::clone(&origin_reads)).await;
    let origin_host = format!("127.0.0.1:{}", origin.port());
    let dir = TempDir::new().unwrap();
    let mut config = Config::default();
    config.cache.cache_dir = dir.path().to_path_buf();
    config.cache.write_cache_enabled = write_cache;
    config.cache.read_cache_enabled = true;
    config.cache.download_coordination.enabled = false;
    config.connection_pool.upstream_write_idle_timeout = IDLE;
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
    // forwarded uncached, which skips the write-cache arm the write-cache-on tests exist to reach.
    // Settle all three before serving, as `HttpProxy` startup takes the snapshot before it serves.
    if write_cache {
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
        origin_reads,
    }
}

/// Send one signed request through the proxy; return its status, its body (empty when
/// the body ends in an error) and its ETag.
async fn send(
    p: &Proxy,
    method: &str,
    path: &str,
    extra: &[(&str, &str)],
    body: Vec<u8>,
) -> (StatusCode, Bytes, String) {
    let fut = async {
        let stream = TcpStream::connect(p.addr).await.expect("connect");
        let (mut sender, conn) = hyper::client::conn::http1::handshake(TokioIo::new(stream))
            .await
            .expect("handshake");
        tokio::spawn(async move {
            let _ = conn.await;
        });
        let mut req = Request::builder()
            .method(method)
            .uri(path)
            .header("host", p.origin_host.as_str())
            .header("x-amz-date", "20260101T000000Z")
            .header("authorization", AUTH)
            .header("content-length", body.len().to_string());
        for (name, value) in extra {
            req = req.header(*name, *value);
        }
        let req = req.body(Full::new(Bytes::from(body))).unwrap();
        let resp = sender.send_request(req).await.expect("proxy request");
        let status = resp.status();
        let etag = resp
            .headers()
            .get("etag")
            .and_then(|v| v.to_str().ok())
            .unwrap_or("")
            .to_string();
        let bytes = resp
            .into_body()
            .collect()
            .await
            .map(|c| c.to_bytes())
            .unwrap_or_default();
        (status, bytes, etag)
    };
    tokio::time::timeout(TEST_BOUND, fut)
        .await
        .expect("the proxy must answer within the test bound")
}

/// Fill the cache for `KEY` through GET misses until a GET is served from the cache
/// without reaching the origin. Returns the proxy and the number of origin reads.
async fn cached_proxy_with(write_cache: bool) -> (Proxy, usize) {
    let p = proxy_with(write_cache).await;
    for _ in 0..150 {
        let before = p.origin_reads.load(Ordering::SeqCst);
        let (status, body, etag) = send(&p, "GET", KEY, &[], Vec::new()).await;
        assert_eq!(status, StatusCode::OK, "precondition: a GET of the fixture");
        if before > 0 && p.origin_reads.load(Ordering::SeqCst) == before {
            let Some(n) = (1..=before).find(|n| body.to_vec() == version(*n)) else {
                panic!(
                    "precondition: the cache served bytes of no version the origin sent: {:?}",
                    String::from_utf8_lossy(&body)
                );
            };
            assert_eq!(
                etag,
                format!("\"{n:032x}\""),
                "the cached bytes of version {n} must carry that version's ETag"
            );
            return (p, before);
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    panic!("precondition: no GET was served from the cache");
}

/// PUT `KEY` with `fixture` set, then GET it. The PUT must be answered `502` and the GET
/// must reach the origin; both facts are checked together so a failure prints both.
async fn assert_502_and_cached_copy_dropped(write_cache: bool, fixture: &str, shape: &str) {
    let (p, cached) = cached_proxy_with(write_cache).await;
    let (put_status, _, _) = send(&p, "PUT", KEY, &[(fixture, "1")], b"v2".to_vec()).await;
    let (get_status, body, _) = send(&p, "GET", KEY, &[], Vec::new()).await;
    let reads = p.origin_reads.load(Ordering::SeqCst);
    let reached_origin = reads == cached + 1 && body.to_vec() == version(cached + 1);
    assert!(
        put_status == StatusCode::BAD_GATEWAY && reached_origin,
        "a PUT answered by {shape} (write cache {}): the client got {put_status}, want 502; \
         the next GET reached the origin: {reached_origin} (origin reads {reads}, cached \
         after {cached}, status {get_status}, body {:?})",
        if write_cache { "on" } else { "off" },
        String::from_utf8_lossy(&body)
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_put_answered_short_of_its_content_length_gets_502_and_drops_the_cached_copy() {
    assert_502_and_cached_copy_dropped(
        true,
        "x-fixture-short-length",
        "a 200 with 3 of its 10 body bytes",
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_uncached_put_answered_short_of_its_content_length_gets_502_and_drops_the_cached_copy() {
    assert_502_and_cached_copy_dropped(
        false,
        "x-fixture-short-length",
        "a 200 with 3 of its 10 body bytes",
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_put_answered_100_continue_then_closed_gets_502_and_drops_the_cached_copy() {
    assert_502_and_cached_copy_dropped(
        true,
        "x-fixture-continue-close",
        "100 Continue, then a close",
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_uncached_put_answered_100_continue_then_closed_gets_502_and_drops_the_cached_copy() {
    assert_502_and_cached_copy_dropped(
        false,
        "x-fixture-continue-close",
        "100 Continue, then a close",
    )
    .await;
}
