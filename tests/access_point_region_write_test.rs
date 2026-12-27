//! A write through a same-named access point in another Region invalidates the key the two
//! share, through the signed and the unsigned PUT router arm.
//!
//! Both Regions' hosts key under `<name>-<account id>-s3alias`, and a proxy of a release that
//! does not read the region marker serves either Region's readers from that key. So a PUT
//! through the Region the namespace is not bound to (`OriginVerdict::RegionMismatch`) is
//! forwarded uncached and still removes the shared key once S3 acknowledges it. This file puts a
//! real `HttpProxy` in front of a loopback origin that both access point hostnames resolve to
//! (`endpoint_overrides`, plaintext through `upstream_overrides`), because the PUT arms forward
//! over the upstream transport, not through a stub client.
#![cfg(unix)]
use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use bytes::Bytes;
use http_body_util::{BodyExt, Full};
use hyper::body::Incoming;
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper::{Method, Request, Response, StatusCode};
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

const WEST: &str = "foo-123456789012.s3-accesspoint.us-west-2.amazonaws.com";
const EU: &str = "foo-123456789012.s3-accesspoint.eu-west-1.amazonaws.com";
const OBJECT_PATH: &str = "/object.bin";
const AUTH: &str = "AWS4-HMAC-SHA256 Credential=AKIA-REGION-TEST/20260101/us-west-2/s3/aws4_request, SignedHeaders=host;x-amz-date, Signature=sig";
/// Bound on one request or one wait for a fill to land.
const STEP: Duration = Duration::from_secs(20);

/// The origin: one object per access point host, which a PUT through that host replaces.
#[derive(Clone, Default)]
struct MockOrigin {
    objects: Arc<Mutex<HashMap<String, Bytes>>>,
    /// `(method, host)` of every request that reached the origin.
    seen: Arc<Mutex<Vec<(String, String)>>>,
}

impl MockOrigin {
    fn count(&self, method: &str, host: &str) -> usize {
        self.seen
            .lock()
            .unwrap()
            .iter()
            .filter(|(m, h)| m == method && h == host)
            .count()
    }

    async fn handle(self, req: Request<Incoming>) -> Result<Response<Full<Bytes>>, hyper::Error> {
        let host = req
            .headers()
            .get("host")
            .and_then(|v| v.to_str().ok())
            .map(|h| h.split(':').next().unwrap_or(h).to_string())
            .unwrap_or_default();
        let method = req.method().clone();
        let path = req.uri().path().to_string();
        self.seen
            .lock()
            .unwrap()
            .push((method.to_string(), host.clone()));
        let body = req.into_body().collect().await?.to_bytes();
        let not_found = || {
            Response::builder()
                .status(StatusCode::NOT_FOUND)
                .header("content-length", "0")
                .body(Full::new(Bytes::new()))
                .unwrap()
        };
        if path != OBJECT_PATH {
            return Ok(not_found());
        }
        let etag = |data: &Bytes| format!("\"{}-{}\"", host, data.len());
        if method == Method::PUT {
            let tag = etag(&body);
            self.objects.lock().unwrap().insert(host.clone(), body);
            return Ok(Response::builder()
                .status(StatusCode::OK)
                .header("etag", tag)
                .header("content-length", "0")
                .body(Full::new(Bytes::new()))
                .unwrap());
        }
        let Some(data) = self.objects.lock().unwrap().get(&host).cloned() else {
            return Ok(not_found());
        };
        let builder = Response::builder()
            .status(StatusCode::OK)
            .header("content-length", data.len().to_string())
            .header("etag", etag(&data))
            .header("last-modified", "Wed, 01 Jan 2025 00:00:00 GMT")
            .header("content-type", "application/octet-stream");
        let data = if method == Method::HEAD {
            Bytes::new()
        } else {
            data
        };
        Ok(builder.body(Full::new(data)).unwrap())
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

struct Harness {
    _dir: TempDir,
    mock: MockOrigin,
    proxy: SocketAddr,
    port: u16,
    cache_manager: Arc<CacheManager>,
    _mock_shutdown: oneshot::Sender<()>,
    _proxy_shutdown: oneshot::Sender<()>,
}

/// A proxy that reaches [`WEST`] and [`EU`] at the loopback origin.
async fn harness() -> Harness {
    let _ = rustls::crypto::ring::default_provider().install_default();
    let mock = MockOrigin::default();
    for host in [WEST, EU] {
        mock.objects.lock().unwrap().insert(
            host.to_string(),
            Bytes::from(format!("version one through {host}")),
        );
    }
    let (mock_addr, mock_shutdown) = mock.clone().spawn().await;
    let port = mock_addr.port();
    let dir = TempDir::new().unwrap();
    let mut config = Config::default();
    config.cache.cache_dir = dir.path().to_path_buf();
    config.cache.write_cache_enabled = true;
    config.cache.read_cache_enabled = true;
    config.cache.download_coordination.enabled = false;
    config.cache.get_ttl = Duration::from_secs(3600);
    config.cache.head_ttl = Duration::from_secs(3600);
    config.cache.bucket_settings_staleness_threshold = Duration::ZERO;
    for host in [WEST, EU] {
        config
            .connection_pool
            .endpoint_overrides
            .insert(host.to_string(), vec!["127.0.0.1".to_string()]);
        config.connection_pool.upstream_overrides.insert(
            format!("{host}:{port}"),
            UpstreamOverrideConfig {
                scheme: UpstreamScheme::Http,
                validate_tls: true,
            },
        );
    }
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
    Harness {
        _dir: dir,
        mock,
        proxy,
        port,
        cache_manager,
        _mock_shutdown: mock_shutdown,
        _proxy_shutdown: proxy_shutdown,
    }
}

impl Harness {
    /// Send `method` for the object through `host`, signed or not, with `body`.
    async fn send(
        &self,
        method: &str,
        host: &str,
        signed: bool,
        body: &str,
    ) -> (StatusCode, Bytes) {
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
                .uri(OBJECT_PATH)
                .header("host", format!("{host}:{}", self.port))
                .header("content-length", body.len().to_string());
            if signed {
                builder = builder.header("authorization", AUTH);
            }
            let resp = sender
                .send_request(
                    builder
                        .body(Full::new(Bytes::from(body.to_string())))
                        .unwrap(),
                )
                .await
                .expect("proxy request");
            let status = resp.status();
            let body = resp.into_body().collect().await.expect("body").to_bytes();
            (status, body)
        };
        tokio::time::timeout(STEP, fut)
            .await
            .unwrap_or_else(|_| panic!("{method} through {host} timed out"))
    }

    /// GET through [`WEST`] until a repeat is answered without reaching the origin, so the
    /// shared key holds a servable copy.
    async fn cache_through_west(&self) -> Bytes {
        let (status, first) = self.send("GET", WEST, true, "").await;
        assert_eq!(
            status,
            StatusCode::OK,
            "fixture: the first GET through `{WEST}`"
        );
        let until = tokio::time::Instant::now() + STEP;
        loop {
            let before = self.mock.count("GET", WEST);
            let (status, body) = self.send("GET", WEST, true, "").await;
            assert_eq!(status, StatusCode::OK);
            assert_eq!(body, first);
            if self.mock.count("GET", WEST) == before {
                return first;
            }
            assert!(
                tokio::time::Instant::now() < until,
                "fixture: a GET through `{WEST}` never became a cache hit within {STEP:?}"
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }
}

/// After the namespace is bound to `us-west-2` and a GET through it is served from the cache, a
/// PUT through the `eu-west-1` host is forwarded to S3 and removes the shared key, so the next
/// GET through `us-west-2` reaches S3.
///
/// Red side: with `RegionMismatch` dropped from the arm under test in `handle_put_request` (the
/// signed arm) or the unsigned PUT handler, the write goes through the `permits_cache() ==
/// false` arm, which does not invalidate, and the `us-west-2` GET is answered from the cache.
/// Vacuity traps: for a fixture that never reaches the arm, the test asserts that the two hosts
/// share one cache key, that a GET through `us-west-2` was a cache hit before the PUT, and that
/// the PUT reached S3 through the `eu-west-1` host. For an adjacent value, it asserts the GETs
/// S3 was sent through `us-west-2` and the bytes the client receives, not a counter.
async fn a_put_through_another_regions_access_point_invalidates_the_shared_key(signed: bool) {
    let arm = if signed { "signed" } else { "unsigned" };
    let h = harness().await;
    let key = CacheManager::generate_cache_key(OBJECT_PATH, Some(WEST));
    assert_eq!(
        CacheManager::generate_cache_key(OBJECT_PATH, Some(EU)),
        key,
        "fixture: the two Regions' hosts share one cache key"
    );
    let cached = h.cache_through_west().await;
    assert!(
        h.cache_manager
            .get_metadata_from_disk(&key)
            .await
            .ok()
            .flatten()
            .is_some(),
        "fixture: the shared key `{key}` holds an entry before the PUT"
    );
    let (put_status, _b) = h.send("PUT", EU, signed, "version two through eu").await;
    let eu_puts = h.mock.count("PUT", EU);
    let west_gets_before = h.mock.count("GET", WEST);
    let (status, body) = h.send("GET", WEST, true, "").await;
    let west_gets_after = h.mock.count("GET", WEST);
    let line = format!(
        "{arm} PUT through `{EU}`: {put_status}, S3 PUTs through it {eu_puts}; then GET through \
         `{WEST}`: {status} body {:?}; S3 GETs through `{WEST}` before {west_gets_before}, after \
         {west_gets_after}",
        String::from_utf8_lossy(&body)
    );
    eprintln!("CASE {line}");
    assert!(
        put_status == StatusCode::OK && eu_puts == 1,
        "fixture: the {arm} PUT must reach S3 through `{EU}`: {line}"
    );
    assert!(
        status == StatusCode::OK && body == cached && west_gets_after == west_gets_before + 1,
        "the {arm} PUT through `{EU}` must invalidate the key it shares with `{WEST}`, so the next \
         GET through `{WEST}` reaches S3: {line}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_signed_put_through_another_regions_access_point_invalidates_the_shared_key() {
    a_put_through_another_regions_access_point_invalidates_the_shared_key(true).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_unsigned_put_through_another_regions_access_point_invalidates_the_shared_key() {
    a_put_through_another_regions_access_point_invalidates_the_shared_key(false).await;
}
