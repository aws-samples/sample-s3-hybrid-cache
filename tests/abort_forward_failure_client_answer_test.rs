//! An AbortMultipartUpload whose forward to S3 fails: what the client sees, and what the
//! proxy leaves on disk.
//!
//! A real `HttpProxy` takes a signed Abort for a staged upload while the origin cuts its
//! answer, closes without one, or refuses the connection before the proxy sends anything.
//! Each case asserts the status the client receives beside the removal of the upload's staging
//! directory. The staging must go in every case: S3 may have aborted the upload, and a
//! directory left behind is cache the proxy never reclaims.
//!
//! The `502` assertion pins the mapping in `HttpProxy::handle_put_request`, which this unit did
//! not change; the staging assertion is the one with a red side (the `?` restored after
//! `forward_signed_request_streaming_verbatim` in `handle_abort_multipart_upload`).
use std::net::SocketAddr;
use std::sync::{Arc, Mutex};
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
use s3_proxy::inflight_tracker::InFlightTracker;
use s3_proxy::range_handler::RangeHandler;
use s3_proxy::s3_client::S3Client;
use s3_proxy::S3ClientApi;

const AUTH: &str = "AWS4-HMAC-SHA256 Credential=AKIAIOSFODNN7EXAMPLE/20260101/us-east-1/s3/aws4_request, SignedHeaders=host;x-amz-date, Signature=0000"; // gitleaks:allow
const STEP: Duration = Duration::from_secs(20);
const UPLOAD_ID: &str = "upload-1";
const PATH: &str = "/bucket/abort-key";

/// What the origin does with the DELETE (the Abort). Everything else it answers whole.
#[derive(Clone)]
enum OnDelete {
    /// Write these bytes, then close.
    Reply(Vec<u8>),
    /// Close with nothing written.
    Close,
}

/// The origin: answers CreateMultipartUpload and UploadPart whole, and the DELETE as told.
struct Origin {
    on_delete: Arc<Mutex<OnDelete>>,
    stop: Option<oneshot::Sender<()>>,
    task: tokio::task::JoinHandle<()>,
}

impl Origin {
    async fn start() -> (Origin, SocketAddr) {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind origin");
        let addr = listener.local_addr().unwrap();
        let on_delete = Arc::new(Mutex::new(OnDelete::Close));
        let (stop, mut stopped) = oneshot::channel::<()>();
        let seen = Arc::clone(&on_delete);
        let task = tokio::spawn(async move {
            loop {
                tokio::select! {
                    accept = listener.accept() => {
                        let Ok((sock, _)) = accept else { break };
                        let seen = Arc::clone(&seen);
                        tokio::spawn(serve_one(sock, seen));
                    }
                    _ = &mut stopped => break,
                }
            }
        });
        (
            Origin {
                on_delete,
                stop: Some(stop),
                task,
            },
            addr,
        )
    }

    fn on_delete(&self, what: OnDelete) {
        *self.on_delete.lock().unwrap() = what;
    }

    /// Stop listening and release the port, so the next connection to it is refused.
    async fn refuse_from_now_on(&mut self) {
        if let Some(stop) = self.stop.take() {
            let _ = stop.send(());
        }
        let _ = (&mut self.task).await;
    }
}

/// One request, one answer, then close: the proxy never reuses the connection.
async fn serve_one(mut sock: TcpStream, on_delete: Arc<Mutex<OnDelete>>) {
    let mut buf = Vec::new();
    let mut chunk = [0u8; 8192];
    let head_end = loop {
        if let Some(i) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
            break i + 4;
        }
        match sock.read(&mut chunk).await {
            Ok(0) | Err(_) => return,
            Ok(n) => buf.extend_from_slice(&chunk[..n]),
        }
    };
    let head = String::from_utf8_lossy(&buf[..head_end]).to_string();
    let request_line = head.lines().next().unwrap_or("").to_string();
    let content_length = head
        .lines()
        .find_map(|l| {
            let (k, v) = l.split_once(':')?;
            k.eq_ignore_ascii_case("content-length")
                .then(|| v.trim().parse::<usize>().ok())
                .flatten()
        })
        .unwrap_or(0);
    while buf.len() < head_end + content_length {
        match sock.read(&mut chunk).await {
            Ok(0) | Err(_) => return,
            Ok(n) => buf.extend_from_slice(&chunk[..n]),
        }
    }
    let mut parts = request_line.split_whitespace();
    let method = parts.next().unwrap_or("");
    let target = parts.next().unwrap_or("");
    let query = target.split_once('?').map(|(_, q)| q).unwrap_or("");
    let has = |name: &str| query.split('&').any(|p| p.split('=').next() == Some(name));
    let reply: Vec<u8> = if method == "POST" && has("uploads") {
        let xml = format!(
            "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n<InitiateMultipartUploadResult><Bucket>bucket</Bucket><Key>abort-key</Key><UploadId>{UPLOAD_ID}</UploadId></InitiateMultipartUploadResult>"
        );
        format!(
            "HTTP/1.1 200 OK\r\nContent-Type: application/xml\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{xml}",
            xml.len()
        )
        .into_bytes()
    } else if method == "PUT" && has("uploadId") {
        b"HTTP/1.1 200 OK\r\nETag: \"part-etag-1\"\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
            .to_vec()
    } else if method == "DELETE" {
        match on_delete.lock().unwrap().clone() {
            OnDelete::Reply(bytes) => bytes,
            OnDelete::Close => Vec::new(),
        }
    } else {
        b"HTTP/1.1 501 Not Implemented\r\nContent-Length: 0\r\nConnection: close\r\n\r\n".to_vec()
    };
    let _ = sock.write_all(&reply).await;
    let _ = sock.shutdown().await;
}

struct Proxy {
    dir: TempDir,
    addr: SocketAddr,
    host: String,
    _shutdown: oneshot::Sender<()>,
}

/// A proxy that reaches `origin` over plaintext through `upstream_overrides`.
async fn proxy_for(origin: SocketAddr) -> Proxy {
    let _ = rustls::crypto::ring::default_provider().install_default();
    let host = format!("127.0.0.1:{}", origin.port());
    let dir = TempDir::new().unwrap();
    let mut config = Config::default();
    config.cache.cache_dir = dir.path().to_path_buf();
    config.cache.write_cache_enabled = true;
    config.cache.read_cache_enabled = true;
    config.cache.download_coordination.enabled = false;
    config.cache.bucket_settings_staleness_threshold = Duration::ZERO;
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
    // A write waits at most `PUT_ROUTER_READ_BOUND` (250 ms) for its bucket's origin-marker
    // claim and for the first PUT capacity snapshot, and past either it is forwarded uncached,
    // which this fixture's staging precondition would read as a failure. Settle the claim and
    // take the first snapshot here, as `HttpProxy` startup takes the snapshot before it serves.
    let warm_up_bound = std::time::Duration::from_secs(30);
    assert_ne!(
        cache_manager
            .origin_verdict_within(&PATH[1..], &host, warm_up_bound)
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
    disk.write().await.initialize().await.expect("disk init");
    let range_handler = Arc::new(RangeHandler::new(
        Arc::clone(&cache_manager),
        Arc::clone(&disk),
    ));
    let inflight_tracker = Arc::new(InFlightTracker::new());
    let request_semaphore = Arc::new(Semaphore::new(config.server.max_concurrent_requests));
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind proxy");
    let addr = listener.local_addr().unwrap();
    let (shutdown, mut rx) = oneshot::channel::<()>();
    let metrics = Arc::new(tokio::sync::RwLock::new(
        s3_proxy::metrics::MetricsManager::new(),
    ));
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
    Proxy {
        dir,
        addr,
        host,
        _shutdown: shutdown,
    }
}

impl Proxy {
    /// A signed request through the proxy: the status and body the client receives.
    async fn send(&self, method: &str, path_and_query: &str, body: Bytes) -> (StatusCode, Bytes) {
        let fut = async {
            let stream = TcpStream::connect(self.addr).await.expect("connect");
            let (mut sender, conn) = hyper::client::conn::http1::handshake(TokioIo::new(stream))
                .await
                .expect("handshake");
            tokio::spawn(async move {
                let _ = conn.await;
            });
            let req = Request::builder()
                .method(method)
                .uri(path_and_query)
                .header("host", self.host.as_str())
                .header("authorization", AUTH)
                .header("content-length", body.len().to_string())
                .body(Full::new(body))
                .unwrap();
            let resp = sender.send_request(req).await.expect("proxy request");
            let status = resp.status();
            let body = resp.into_body().collect().await.expect("body").to_bytes();
            (status, body)
        };
        tokio::time::timeout(STEP, fut)
            .await
            .unwrap_or_else(|_| panic!("{method} {path_and_query} timed out"))
    }
}

/// An Abort whose forward fails answers the client `502` and still removes the staging.
#[tokio::test]
async fn an_abort_whose_forward_fails_answers_502_and_removes_the_staging() {
    let cut_error = b"HTTP/1.1 404 Not Found\r\nContent-Type: application/xml\r\nContent-Length: 120\r\nConnection: close\r\n\r\n<Error><Code>NoSuchUpload".to_vec();
    // (name, what the origin does with the DELETE, refuse before sending, wanted status)
    let cases: Vec<(&str, OnDelete, bool, u16)> = vec![
        (
            "error answer cut short at a clean close",
            OnDelete::Reply(cut_error),
            false,
            502,
        ),
        (
            "100 Continue then a close",
            OnDelete::Reply(b"HTTP/1.1 100 Continue\r\n\r\n".to_vec()),
            false,
            502,
        ),
        ("a close with no answer", OnDelete::Close, false, 502),
        (
            "the origin refuses the connection, so the forward fails before sending",
            OnDelete::Close,
            true,
            502,
        ),
        (
            "control: a whole 204",
            OnDelete::Reply(b"HTTP/1.1 204 No Content\r\nConnection: close\r\n\r\n".to_vec()),
            false,
            204,
        ),
    ];
    let mut mismatches = Vec::new();
    for (name, on_delete, refuse, want_status) in cases {
        let (mut origin, addr) = Origin::start().await;
        let proxy = proxy_for(addr).await;
        let (status, body) = proxy
            .send("POST", &format!("{PATH}?uploads"), Bytes::new())
            .await;
        assert_eq!(
            status,
            StatusCode::OK,
            "fixture: CreateMultipartUpload ({name}): {body:?}"
        );
        let (status, _) = proxy
            .send(
                "PUT",
                &format!("{PATH}?partNumber=1&uploadId={UPLOAD_ID}"),
                Bytes::from(vec![7u8; 256]),
            )
            .await;
        assert_eq!(status, StatusCode::OK, "fixture: UploadPart ({name})");
        let dir = s3_proxy::signed_put_handler::mpu_upload_dir(proxy.dir.path(), UPLOAD_ID);
        let until = tokio::time::Instant::now() + STEP;
        while !dir.join("part1.bin").exists() {
            assert!(
                tokio::time::Instant::now() < until,
                "fixture: part 1 staged under {dir:?} ({name})"
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        origin.on_delete(on_delete);
        if refuse {
            origin.refuse_from_now_on().await;
        }
        let (status, _) = proxy
            .send(
                "DELETE",
                &format!("{PATH}?uploadId={UPLOAD_ID}"),
                Bytes::new(),
            )
            .await;
        let until = tokio::time::Instant::now() + Duration::from_secs(5);
        while dir.exists() && tokio::time::Instant::now() < until {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        if status.as_u16() != want_status || dir.exists() {
            mismatches.push(format!(
                "{name}: (client status {}, directory left {}), wanted ({want_status}, false)",
                status.as_u16(),
                dir.exists()
            ));
        }
    }
    assert!(mismatches.is_empty(), "{mismatches:#?}");
}
