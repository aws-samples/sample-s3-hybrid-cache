//! A cached bucket is bound to the origin that cached it.
//!
//! Spec: the public security review readiness feature Requirement 2.
//!
//! # The defect
//!
//! `CacheManager::generate_cache_key` takes the bucket from the host for virtual-hosted
//! addressing and from the path for path-style, and a host matching no AWS S3 hostname
//! family contributes **nothing**. So `GET /mybucket/data.bin` to one S3-compatible origin
//! and the identical request to a second origin both key to `mybucket/data.bin` and shared
//! one cache entry: the second origin's request **was answered with the first origin's
//! bytes**.
//!
//! # What these tests assert, and what they deliberately do not
//!
//! The predicate is **the serve decision** — whether a request for a bucket held by a
//! different origin is forwarded rather than answered from cache. Not whether a marker file
//! was written, and not whether its contents are right: a test asserting the marker exists
//! passes against an implementation that writes it and then ignores it.
//!
//! So the two origins return **different bytes**, registered against different
//! `authorization` values, which is the mechanism `StubS3Client` offers for per-request
//! routing. The mismatched origin receiving its OWN bytes is the assertion; receiving the
//! recorded origin's bytes is the defect, observable byte-for-byte rather than inferred from
//! a header or a counter.
//!
//! Each test additionally asserts that the **recorded origin's cached bytes are still on
//! disk afterwards and still serve**, so "bypass" is distinguishable from "invalidate". That
//! distinction is the whole of acceptance criterion 4: reusing the
//! `read_cache_enabled: false` gate's eager invalidation here would let a second origin's
//! traffic evict the first origin's cache, which is strictly worse than the bug being fixed.
//!
//! # Both vacuity directions are guarded inside the test bodies
//!
//! A fixture built from AWS-shaped hosts never reaches the mismatch branch at all —
//! `origin_identity("bucket.s3.us-west-2.amazonaws.com")` and
//! `origin_identity("s3.us-west-2.amazonaws.com")` are both `amazonaws.com`, so such a test
//! asserts "no bypass" and passes whether or not the guard exists. The mismatch tests
//! therefore assert their two identities are **unequal**, and the collapsing test asserts
//! its two are **equal**, so a later matcher change that collapses or splits them fails
//! *there* rather than silently making the other test vacuous.
//!
//! Every test also asserts the two requests produce the **same cache key**. Without that,
//! two hosts that happened to key differently would not collide in the first place and the
//! guard would be untested — the collision is the precondition, not a detail.

#[path = "common/common.rs"]
mod common;

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use http_body_util::{BodyExt, Full};
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper::{HeaderMap, Request, StatusCode};
use hyper_util::rt::TokioIo;
use tempfile::TempDir;
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::oneshot;
use tokio::sync::Semaphore;

use s3_proxy::cache::{CacheEvictionAlgorithm, CacheManager};
use s3_proxy::config::Config;
use s3_proxy::http_proxy::HttpProxy;
use s3_proxy::inflight_tracker::InFlightTracker;
use s3_proxy::origin_identity::{
    origin_identity, origin_marker_mismatch_bypasses_total,
    origin_marker_unparseable_bypasses_total, uncacheable_aws_host_bypasses_total,
};
use s3_proxy::range_handler::RangeHandler;
use s3_proxy::S3ClientApi;

use common::{StubResponse, StubS3Client};

/// One bucket name, in use at two unrelated origins. This is the collision.
const BUCKET: &str = "mybucket";
const OBJECT_KEY: &str = "data.bin";

/// Two non-AWS origins. Both reduce to themselves, never to `example.com` — a suffix is not
/// a namespace boundary outside AWS, so collapsing these could only create false matches.
const ORIGIN_A: &str = "minio-a.example.com";
const ORIGIN_B: &str = "minio-b.example.com";

/// Distinct bodies, so "served the other origin's bytes" is a byte-level observation.
const BODY_A: &[u8] = b"AAAA-origin-a-content-AAAA";
const BODY_B: &[u8] = b"BBBB-origin-b-content-BBBB";

/// `StubS3Client` routes on `If-None-Match`, then `Range`, then `authorization`, then a
/// default. It has no host-based routing, so the two origins are disambiguated by sending
/// different `authorization` values and registering a body against each.
const AUTH_A: &str = "AWS4-HMAC-SHA256 Credential=AKIA-ORIGIN-A/20260101/us-west-2/s3/aws4_request, SignedHeaders=host;x-amz-date, Signature=sig";
const AUTH_B: &str = "AWS4-HMAC-SHA256 Credential=AKIA-ORIGIN-B/20260101/us-west-2/s3/aws4_request, SignedHeaders=host;x-amz-date, Signature=sig";

/// Serialises every test in this file, because the two bypass counters are **process-global**
/// atomics and libtest runs a binary's tests as parallel threads in one process.
///
/// Measured: without this, `an_entry_cached_before_markers_existed...`'s "no mismatch bypass was
/// counted" assertion read 2 against an expected 0 — two sibling tests' increments, observed
/// mid-run.
///
/// A `>` assertion is not a safe substitute for either direction. "This did not increment"
/// cannot be asserted against a shared singleton at all, and "this did increment" can pass on
/// somebody else's increment — which would be a false green on the very assertion that proves a
/// bypass is observable rather than silent. Serialising makes both directions exact.
static COUNTER_LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

fn object_path() -> String {
    format!("/{}/{}", BUCKET, OBJECT_KEY)
}

fn expected_cache_key() -> String {
    format!("{}/{}", BUCKET, OBJECT_KEY)
}

fn test_config(cache_dir: std::path::PathBuf) -> Arc<Config> {
    let mut config = Config::default();
    config.cache.cache_dir = cache_dir;
    // Every miss must be an independently observable S3 fetch and nothing may be promoted in
    // the background, or "was this served from cache" is not decidable from the response.
    config.cache.download_coordination.enabled = false;
    config.cache.bucket_settings_staleness_threshold = Duration::ZERO;
    config.cache.max_cache_size = 64 * 1024 * 1024;
    config.cache.read_cache_enabled = true;
    config.cache.write_cache_enabled = true;
    Arc::new(config)
}

async fn make_cache_infra(config: &Arc<Config>) -> (Arc<CacheManager>, Arc<RangeHandler>) {
    let cache_manager = Arc::new(CacheManager::new_with_shared_storage(
        config.cache.cache_dir.clone(),
        config.cache.max_cache_size,
        CacheEvictionAlgorithm::TinyLFU,
        1024,
        false, // compression disabled — stored bytes stay 1:1 with the body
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
        Duration::from_secs(10),
        Duration::from_secs(5),
    ));

    let disk_cache_manager = Arc::new(tokio::sync::RwLock::new(
        cache_manager.create_configured_disk_cache_manager(),
    ));
    cache_manager.initialize().await.expect("cache init");
    disk_cache_manager
        .write()
        .await
        .initialize()
        .await
        .expect("disk cache init");

    let range_handler = Arc::new(RangeHandler::new(
        Arc::clone(&cache_manager),
        Arc::clone(&disk_cache_manager),
    ));
    (cache_manager, range_handler)
}

struct ProxyServer {
    addr: SocketAddr,
    _shutdown_tx: oneshot::Sender<()>,
}

/// Serve the real `HttpProxy::handle_request` on a loopback port, so requests go through the
/// genuine dispatch — including `validate_host_header`, which is where the port-stripped host
/// the origin identity is derived from comes from.
async fn spawn_proxy_server(
    config: Arc<Config>,
    cache_manager: Arc<CacheManager>,
    range_handler: Arc<RangeHandler>,
    s3_client: Arc<dyn S3ClientApi + Send + Sync>,
) -> ProxyServer {
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind ephemeral port");
    let addr = listener.local_addr().unwrap();
    let (shutdown_tx, mut shutdown_rx) = oneshot::channel::<()>();
    let request_semaphore = Arc::new(Semaphore::new(config.server.max_concurrent_requests));
    let inflight_tracker = Arc::new(InFlightTracker::new());

    tokio::spawn(async move {
        loop {
            tokio::select! {
                accept = listener.accept() => {
                    let (stream, peer) = match accept {
                        Ok(v) => v,
                        Err(_) => break,
                    };
                    let io = TokioIo::new(stream);
                    let config = Arc::clone(&config);
                    let cache_manager = Arc::clone(&cache_manager);
                    let range_handler = Arc::clone(&range_handler);
                    let s3_client = Arc::clone(&s3_client);
                    let inflight_tracker = Arc::clone(&inflight_tracker);
                    let request_semaphore = Arc::clone(&request_semaphore);

                    tokio::spawn(async move {
                        let service = service_fn(move |req: Request<hyper::body::Incoming>| {
                            let config = Arc::clone(&config);
                            let cache_manager = Arc::clone(&cache_manager);
                            let range_handler = Arc::clone(&range_handler);
                            let s3_client = Arc::clone(&s3_client);
                            let inflight_tracker = Arc::clone(&inflight_tracker);
                            let request_semaphore = Arc::clone(&request_semaphore);
                            let inflight_ledger = s3_client.get_inflight_ledger();
                            async move {
                                HttpProxy::handle_request(
                                    req,
                                    peer,
                                    config,
                                    cache_manager,
                                    s3_client,
                                    range_handler,
                                    request_semaphore,
                                    None,
                                    None,
                                    inflight_tracker,
                                    None,
                                    None,
                                    None,
                                    inflight_ledger,
                                )
                                .await
                            }
                        });
                        if let Err(e) = http1::Builder::new().serve_connection(io, service).await {
                            eprintln!("proxy connection error: {}", e);
                        }
                    });
                }
                _ = &mut shutdown_rx => break,
            }
        }
    });

    ProxyServer {
        addr,
        _shutdown_tx: shutdown_tx,
    }
}

/// One request through the proxy with an explicit `Host`.
///
/// A raw `conn::http1` handshake rather than the pooled client, because the `Host` header is
/// the input under test: the pooled client derives it from the request URI's authority, so it
/// cannot be set to an arbitrary origin. This sends a relative URI and the `Host` verbatim,
/// which is exactly the shape a client points at an on-host proxy produces.
async fn proxy_request(
    addr: SocketAddr,
    method: &str,
    host: &str,
    path: &str,
    auth: &str,
) -> (StatusCode, HeaderMap, Bytes) {
    let stream = TcpStream::connect(addr).await.expect("connect to proxy");
    let io = TokioIo::new(stream);
    let (mut sender, conn) = hyper::client::conn::http1::handshake(io)
        .await
        .expect("http1 handshake");
    tokio::spawn(async move {
        let _ = conn.await;
    });

    let req = Request::builder()
        .method(method)
        .uri(path)
        .header("host", host)
        .header("authorization", auth)
        .body(Full::new(Bytes::new()))
        .expect("build request");

    let resp = sender
        .send_request(req)
        .await
        .expect("proxy request failed");
    let status = resp.status();
    let headers = resp.headers().clone();
    let body = resp
        .into_body()
        .collect()
        .await
        .expect("collect")
        .to_bytes();
    (status, headers, body)
}

async fn proxy_get(
    addr: SocketAddr,
    host: &str,
    path: &str,
    auth: &str,
) -> (StatusCode, HeaderMap, Bytes) {
    proxy_request(addr, "GET", host, path, auth).await
}

/// A request with **no `authorization` header**, so `is_aws_sigv4_signed` is false and it takes
/// the generic forward arm.
///
/// That arm forwards through `s3_client.forward_request` — the stub — and invalidates on
/// success, which makes it the only write path whose invalidation is reachable in this fixture.
/// The signed arms call `forward_signed_request`/`forward_signed_request_streaming`, which
/// return 502 here, so their success branches are never entered. Measured, not assumed: see the
/// docstring of `a_mismatched_delete_does_not_invalidate_but_a_matching_one_does`.
async fn unsigned_request(
    addr: SocketAddr,
    method: &str,
    host: &str,
    path: &str,
) -> (StatusCode, HeaderMap, Bytes) {
    let stream = TcpStream::connect(addr).await.expect("connect to proxy");
    let io = TokioIo::new(stream);
    let (mut sender, conn) = hyper::client::conn::http1::handshake(io)
        .await
        .expect("http1 handshake");
    tokio::spawn(async move {
        let _ = conn.await;
    });
    let req = Request::builder()
        .method(method)
        .uri(path)
        .header("host", host)
        .body(Full::new(Bytes::new()))
        .expect("build request");
    let resp = sender
        .send_request(req)
        .await
        .expect("proxy request failed");
    let status = resp.status();
    let headers = resp.headers().clone();
    let body = resp
        .into_body()
        .collect()
        .await
        .expect("collect")
        .to_bytes();
    (status, headers, body)
}

fn x_cache(headers: &HeaderMap) -> Option<&str> {
    headers.get("x-cache").and_then(|v| v.to_str().ok())
}

fn ok_body(body: &[u8]) -> StubResponse {
    StubResponse::with_status(StatusCode::OK)
        .with_header("content-length", body.len().to_string())
        .with_header("etag", "\"origin-marker-etag\"")
        .with_header("last-modified", "Wed, 01 Jan 2025 00:00:00 GMT")
        .with_header("content-type", "application/octet-stream")
        .with_body(Bytes::copy_from_slice(body))
}

/// Every file beneath `metadata/` and `ranges/` whose path names this bucket, as a sorted
/// `(path, len)` set.
///
/// A SET rather than a count or an mtime: the forward path writes range data under a name
/// derived from the extent, so a re-cache can produce a *different* file and leave the
/// original's mtime untouched. Comparing the whole set catches that, where comparing one
/// file's mtime would not.
fn cache_files(cache_dir: &std::path::Path) -> Vec<(String, u64)> {
    fn walk(dir: &std::path::Path, out: &mut Vec<std::path::PathBuf>) {
        if let Ok(entries) = std::fs::read_dir(dir) {
            for entry in entries.flatten() {
                let p = entry.path();
                if p.is_dir() {
                    walk(&p, out);
                } else {
                    out.push(p);
                }
            }
        }
    }
    let mut all = Vec::new();
    walk(&cache_dir.join("metadata"), &mut all);
    walk(&cache_dir.join("ranges"), &mut all);
    let mut out: Vec<(String, u64)> = all
        .into_iter()
        .filter(|p| p.to_string_lossy().contains(BUCKET))
        // The marker itself is not cached data, and it is created by the very act under
        // test, so it must not count as "an entry was written".
        .filter(|p| p.file_name().map(|n| n != "_origin.json").unwrap_or(true))
        // A key's write-order marker (`{object}.wtok`) is stamped by every acknowledged write
        // or delete and is not cached data either.
        .filter(|p| p.extension().map(|e| e != "wtok").unwrap_or(true))
        .map(|p| {
            let len = std::fs::metadata(&p).map(|m| m.len()).unwrap_or(0);
            (p.to_string_lossy().to_string(), len)
        })
        .collect();
    out.sort();
    out
}

fn marker_file(cache_dir: &std::path::Path) -> std::path::PathBuf {
    cache_dir.join("metadata").join(BUCKET).join("_origin.json")
}

const S3_HOST: &str = "s3.us-west-2.amazonaws.com";

/// A bucket the S3 host has claimed, with `object_path()` cached as `BODY_A` and confirmed a
/// hit, behind a proxy whose stub answers `AUTH_A` with `BODY_A` and `AUTH_B` with `BODY_B`.
struct S3ClaimedBucket {
    tmp: TempDir,
    server: ProxyServer,
}

async fn s3_claimed_bucket() -> S3ClaimedBucket {
    let tmp = TempDir::new().unwrap();
    let config = test_config(tmp.path().to_path_buf());
    let (cache_manager, range_handler) = make_cache_infra(&config).await;
    let stub = Arc::new(
        StubS3Client::new()
            .with_response_for_authorization(AUTH_A, ok_body(BODY_A))
            .with_response_for_authorization(AUTH_B, ok_body(BODY_B)),
    );
    let server = spawn_proxy_server(
        Arc::clone(&config),
        Arc::clone(&cache_manager),
        range_handler,
        Arc::clone(&stub) as Arc<dyn S3ClientApi + Send + Sync>,
    )
    .await;

    let (status, _h, body) = proxy_get(server.addr, S3_HOST, &object_path(), AUTH_A).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body.as_ref(), BODY_A);
    let marker = std::fs::read_to_string(marker_file(tmp.path()))
        .expect("fixture precondition: the S3 host's request must claim the marker");
    assert!(
        marker.contains("\"origin\":\"amazonaws.com\""),
        "fixture precondition: the marker must hold the partition identity, or the attack \
         request reaches the mismatch branch rather than the one under test: {}",
        marker
    );
    common::wait_for_fill(&cache_manager, &expected_cache_key()).await;
    let (_s, headers, _b) = proxy_get(server.addr, S3_HOST, &object_path(), AUTH_A).await;
    assert_eq!(
        x_cache(&headers),
        Some("HIT"),
        "fixture precondition: the S3 entry must be a cache hit"
    );
    S3ClaimedBucket { tmp, server }
}

/// An absolute-form (forward-proxy) request with an explicit `Host` header.
///
/// A raw `conn::http1` handshake sends the request-target exactly as given, so the URI
/// authority and the `Host` header are independent inputs, which is the split under test.
async fn forward_proxy_get(
    addr: SocketAddr,
    absolute_uri: &str,
    host: &str,
    auth: &str,
) -> (StatusCode, HeaderMap, Bytes) {
    let stream = TcpStream::connect(addr).await.expect("connect to proxy");
    let io = TokioIo::new(stream);
    let (mut sender, conn) = hyper::client::conn::http1::handshake(io)
        .await
        .expect("http1 handshake");
    tokio::spawn(async move {
        let _ = conn.await;
    });
    let req = Request::builder()
        .method("GET")
        .uri(absolute_uri)
        .header("host", host)
        .header("authorization", auth)
        .body(Full::new(Bytes::new()))
        .expect("build request");
    let resp = sender
        .send_request(req)
        .await
        .expect("proxy request failed");
    let status = resp.status();
    let headers = resp.headers().clone();
    let body = resp
        .into_body()
        .collect()
        .await
        .expect("collect")
        .to_bytes();
    (status, headers, body)
}

/// A non-S3 AWS host cannot WRITE a bucket an S3 host claimed.
///
/// The poisoning shape: anyone can create an `execute-api` endpoint serving any bytes at any
/// path. With the partition identity it got `Matches`, so its response to a cold key was
/// cached under the victim's key and the victim was then served it. Asserted at the byte
/// level from the victim's side, plus the cache file set, plus the bypass counter.
#[tokio::test]
async fn a_non_s3_aws_host_does_not_write_an_s3_claimed_bucket() {
    let _serialised = COUNTER_LOCK.lock().await;
    const ATTACKER_HOST: &str = "abc.execute-api.us-east-1.amazonaws.com";
    let cold_path = format!("/{}/cold.bin", BUCKET);

    // Vacuity guard: both hosts key to the same entry, or there is nothing to poison.
    assert_eq!(
        CacheManager::generate_cache_key(&cold_path, Some(S3_HOST)),
        CacheManager::generate_cache_key(&cold_path, Some(ATTACKER_HOST)),
    );

    let s = s3_claimed_bucket().await;
    let files_before = cache_files(s.tmp.path());
    let bypass_before = uncacheable_aws_host_bypasses_total();

    let (status, _h, body) = proxy_get(s.server.addr, ATTACKER_HOST, &cold_path, AUTH_B).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body.as_ref(), BODY_B);
    let files_after_attack = cache_files(s.tmp.path());
    let bypass_after = uncacheable_aws_host_bypasses_total();

    // The victim's own request for the cold key must reach its upstream, not the attacker's
    // cached bytes.
    let (status, headers, body) = proxy_get(s.server.addr, S3_HOST, &cold_path, AUTH_A).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        body.as_ref(),
        BODY_A,
        "the S3 host was served bytes a non-S3 AWS host's response cached under its key \
         (x-cache {:?})",
        x_cache(&headers)
    );
    assert_eq!(
        files_after_attack, files_before,
        "a non-S3 AWS host's responses must write no cache entry under the S3 bucket's keys"
    );
    assert!(
        bypass_after > bypass_before,
        "the attack request must be counted as an uncacheable-host bypass"
    );
}

/// A non-S3 AWS host cannot READ a bucket an S3 host claimed: it is forwarded to its own
/// upstream rather than served the S3 entry, and the entry still serves afterwards.
#[tokio::test]
async fn a_non_s3_aws_host_is_not_served_an_s3_claimed_entry() {
    let _serialised = COUNTER_LOCK.lock().await;
    const ATTACKER_HOST: &str = "abc.execute-api.us-east-1.amazonaws.com";
    assert_eq!(
        CacheManager::generate_cache_key(&object_path(), Some(S3_HOST)),
        CacheManager::generate_cache_key(&object_path(), Some(ATTACKER_HOST)),
    );

    let s = s3_claimed_bucket().await;
    let bypass_before = uncacheable_aws_host_bypasses_total();

    let (status, headers, body) =
        proxy_get(s.server.addr, ATTACKER_HOST, &object_path(), AUTH_B).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        body.as_ref(),
        BODY_B,
        "a non-S3 AWS host must be answered by its own upstream, not served the S3 entry"
    );
    assert_ne!(x_cache(&headers), Some("HIT"));
    assert!(
        uncacheable_aws_host_bypasses_total() > bypass_before,
        "the attack request must be counted as an uncacheable-host bypass"
    );

    let (_s, headers, body) = proxy_get(s.server.addr, S3_HOST, &object_path(), AUTH_A).await;
    assert_eq!(body.as_ref(), BODY_A);
    assert_eq!(x_cache(&headers), Some("HIT"));
}

/// A forward-proxy request whose `Host` header names a different bucket's host than its
/// request target cannot WRITE the target's bucket.
///
/// The cache key and origin identity come from the request-target authority, but the `Host`
/// header is forwarded verbatim and S3 routes on it. So
/// `GET http://s3.us-west-2.amazonaws.com/mybucket/cold.bin` with
/// `Host: attacker.s3.us-west-2.amazonaws.com` would be keyed `mybucket/cold.bin` while S3
/// answered with the attacker bucket's object of that name. The proxy must refuse it, and the
/// victim's own request for the key must then reach its upstream.
#[tokio::test]
async fn a_forward_proxy_host_header_naming_another_host_cannot_write_the_target_bucket() {
    let _serialised = COUNTER_LOCK.lock().await;
    const ATTACKER_HOST: &str = "attacker.s3.us-west-2.amazonaws.com";
    let cold_path = format!("/{}/cold.bin", BUCKET);
    let target = format!("http://{}{}", S3_HOST, cold_path);

    let s = s3_claimed_bucket().await;

    // Positive control: a correctly-formed forward-proxy GET (Host equal to the target's
    // authority) reaches the cache and is served the claimed entry.
    let (status, headers, body) = forward_proxy_get(
        s.server.addr,
        &format!("http://{}{}", S3_HOST, object_path()),
        S3_HOST,
        AUTH_A,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body.as_ref(), BODY_A);
    assert_eq!(
        x_cache(&headers),
        Some("HIT"),
        "fixture precondition: a matching forward-proxy GET must share the direct-mode entry"
    );
    let files_before = cache_files(s.tmp.path());

    let (attack_status, _h, _b) =
        forward_proxy_get(s.server.addr, &target, ATTACKER_HOST, AUTH_B).await;
    let files_after_attack = cache_files(s.tmp.path());

    let (status, headers, body) = forward_proxy_get(s.server.addr, &target, S3_HOST, AUTH_A).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        body.as_ref(),
        BODY_A,
        "the victim was served bytes cached from a request whose Host named another bucket \
         (x-cache {:?})",
        x_cache(&headers)
    );
    assert_eq!(
        files_after_attack, files_before,
        "a Host/target mismatch must write no cache entry under the target's keys"
    );
    assert_eq!(
        attack_status,
        StatusCode::BAD_REQUEST,
        "a Host header naming another host than the request target must be refused"
    );
}

/// A direct-mode request with two `Host` headers cannot WRITE the first host's bucket.
///
/// The proxy classifies and keys on the first `Host` value, while the header map it forwards
/// keeps the last, so S3 would route on a host the proxy never classified.
#[tokio::test]
async fn a_second_host_header_cannot_write_the_first_hosts_bucket() {
    let _serialised = COUNTER_LOCK.lock().await;
    const ATTACKER_HOST: &str = "attacker.s3.us-west-2.amazonaws.com";
    let cold_path = format!("/{}/cold.bin", BUCKET);

    let s = s3_claimed_bucket().await;
    let files_before = cache_files(s.tmp.path());

    let stream = TcpStream::connect(s.server.addr)
        .await
        .expect("connect to proxy");
    let (mut sender, conn) = hyper::client::conn::http1::handshake(TokioIo::new(stream))
        .await
        .expect("http1 handshake");
    tokio::spawn(async move {
        let _ = conn.await;
    });
    let req = Request::builder()
        .method("GET")
        .uri(cold_path.as_str())
        .header("host", S3_HOST)
        .header("host", ATTACKER_HOST)
        .header("authorization", AUTH_B)
        .body(Full::new(Bytes::new()))
        .expect("build request");
    assert_eq!(
        req.headers().get_all("host").iter().count(),
        2,
        "fixture precondition: the request must carry two Host headers"
    );
    let resp = sender
        .send_request(req)
        .await
        .expect("proxy request failed");
    let attack_status = resp.status();
    let _ = resp.into_body().collect().await;
    let files_after_attack = cache_files(s.tmp.path());

    let (status, headers, body) = proxy_get(s.server.addr, S3_HOST, &cold_path, AUTH_A).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        body.as_ref(),
        BODY_A,
        "the first host was served bytes cached from a request routed on a second Host \
         (x-cache {:?})",
        x_cache(&headers)
    );
    assert_eq!(files_after_attack, files_before);
    assert_eq!(attack_status, StatusCode::BAD_REQUEST);
}

/// A forward-proxy request whose `Host` header conflicts with its request target is not
/// served the target's cached entry either; it is refused before any cache lookup.
///
/// This pins the refusal contract (400, entry untouched). It is not a second red side for
/// the poisoning defect: without the conflict check this request would be served the
/// target's entry as a cache hit, which any client that can reach the proxy may already
/// read at TTL > 0, and nothing would be written under the wrong key. The poisoning red side
/// is `a_forward_proxy_host_header_naming_another_host_cannot_write_the_target_bucket`.
#[tokio::test]
async fn a_forward_proxy_host_header_naming_another_host_is_not_served_the_target_entry() {
    let _serialised = COUNTER_LOCK.lock().await;
    const ATTACKER_HOST: &str = "attacker.s3.us-west-2.amazonaws.com";
    let target = format!("http://{}{}", S3_HOST, object_path());

    let s = s3_claimed_bucket().await;

    let (status, headers, body) =
        forward_proxy_get(s.server.addr, &target, ATTACKER_HOST, AUTH_B).await;
    assert_ne!(
        body.as_ref(),
        BODY_A,
        "a Host/target mismatch was served the target's cached entry (status {}, x-cache {:?})",
        status,
        x_cache(&headers)
    );
    assert_eq!(status, StatusCode::BAD_REQUEST);

    // The entry is untouched and still serves a correctly-formed request.
    let (_s, headers, body) = forward_proxy_get(s.server.addr, &target, S3_HOST, AUTH_A).await;
    assert_eq!(body.as_ref(), BODY_A);
    assert_eq!(x_cache(&headers), Some("HIT"));
}

/// The two origins collide on one cache key, and the SECOND is forwarded rather than
/// answered with the FIRST's bytes.
///
/// This is the defect Requirement 2 exists for, asserted at the byte level.
#[tokio::test]
async fn a_second_origin_is_forwarded_and_never_served_the_first_origins_bytes() {
    // Held for the whole body — see COUNTER_LOCK.
    let _serialised = COUNTER_LOCK.lock().await;
    // ── Vacuity guards, both directions ──────────────────────────────────────
    assert_ne!(
        origin_identity(ORIGIN_A),
        origin_identity(ORIGIN_B),
        "these two hosts must have DIFFERENT origin identities, or this test never reaches \
         the mismatch branch and passes whether or not the guard exists"
    );
    assert_eq!(
        CacheManager::generate_cache_key(&object_path(), Some(ORIGIN_A)),
        CacheManager::generate_cache_key(&object_path(), Some(ORIGIN_B)),
        "the two origins must produce the SAME cache key, or there is no collision to guard \
         and the test asserts nothing"
    );
    assert_eq!(
        CacheManager::generate_cache_key(&object_path(), Some(ORIGIN_A)),
        expected_cache_key()
    );

    let tmp = TempDir::new().unwrap();
    let config = test_config(tmp.path().to_path_buf());
    let (cache_manager, range_handler) = make_cache_infra(&config).await;
    let stub = Arc::new(
        StubS3Client::new()
            .with_response_for_authorization(AUTH_A, ok_body(BODY_A))
            .with_response_for_authorization(AUTH_B, ok_body(BODY_B)),
    );
    let server = spawn_proxy_server(
        Arc::clone(&config),
        Arc::clone(&cache_manager),
        range_handler,
        Arc::clone(&stub) as Arc<dyn S3ClientApi + Send + Sync>,
    )
    .await;

    let mismatch_before = origin_marker_mismatch_bypasses_total();

    // ── Origin A: cold miss, then a warm hit proving the entry is real ────────
    let (status, _h, body) = proxy_get(server.addr, ORIGIN_A, &object_path(), AUTH_A).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body.as_ref(), BODY_A, "origin A must receive its own bytes");
    assert!(
        marker_file(tmp.path()).exists(),
        "the first request for an unclaimed bucket must claim the marker"
    );

    common::wait_for_fill(&cache_manager, &expected_cache_key()).await;
    let (status, headers, body) = proxy_get(server.addr, ORIGIN_A, &object_path(), AUTH_A).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body.as_ref(), BODY_A);
    assert_eq!(
        x_cache(&headers),
        Some("HIT"),
        "fixture precondition: origin A's second read must be a cache HIT, or there is no \
         cached entry for origin B to be wrongly served and the assertion below is vacuous"
    );

    let files_after_a = cache_files(tmp.path());
    assert!(
        !files_after_a.is_empty(),
        "fixture precondition: origin A's read must have written cache files"
    );

    // ── Origin B: same bucket, same key, different origin ─────────────────────
    let (status, headers, body) = proxy_get(server.addr, ORIGIN_B, &object_path(), AUTH_B).await;
    assert_eq!(status, StatusCode::OK);

    // THE ASSERTION. Pre-fix this returns BODY_A from the cache.
    assert_eq!(
        body.as_ref(),
        BODY_B,
        "origin B must be answered by origin B. Receiving origin A's bytes ({:?}) is the \
         cross-origin collision this requirement closes: a non-AWS host contributes nothing \
         to the cache key, so both origins key to `{}`",
        String::from_utf8_lossy(BODY_A),
        expected_cache_key()
    );
    assert_ne!(
        x_cache(&headers),
        Some("HIT"),
        "origin B's request must not be reported as a cache hit"
    );

    // The bypass is observable rather than presenting as an unexplained hit-rate drop.
    assert!(
        origin_marker_mismatch_bypasses_total() > mismatch_before,
        "a mismatch bypass must increment cache.origin_marker_mismatch_bypasses_total"
    );

    // ── Bypass, not invalidate: origin A's entry is untouched and still serves ─
    assert_eq!(
        cache_files(tmp.path()),
        files_after_a,
        "origin B's request must write NO cache entry and must not remove origin A's. An \
         eager invalidation here would let a second origin's traffic EVICT the first \
         origin's cache, which is worse than the bug being fixed (acceptance criterion 4)"
    );

    let (status, headers, body) = proxy_get(server.addr, ORIGIN_A, &object_path(), AUTH_A).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        body.as_ref(),
        BODY_A,
        "origin A must still be served its own cached bytes after origin B's bypass"
    );
    assert_eq!(
        x_cache(&headers),
        Some("HIT"),
        "origin A's entry must still be a cache hit — the bypass forwarded, it did not \
         invalidate"
    );
}

/// A mismatched DELETE leaves the recorded origin's entry intact — and a matching one removes
/// it, which is what proves this fixture can tell the two apart.
///
/// This is acceptance criterion 4, and the half most easily got wrong by reusing the
/// `read_cache_enabled: false` gate wholesale: that gate forwards **and eagerly invalidates**,
/// and every successful DELETE ordinarily invalidates too. Doing either on a mismatch lets one
/// origin's traffic evict another origin's cache — strictly worse than the bug being fixed.
///
/// # The matching-origin arm is not decoration, it is what makes the other arm mean anything
///
/// An earlier version of this test asserted only that a mismatched DELETE changed nothing, and
/// it **passed against a build with the invalidation suppression deliberately removed** —
/// measured, not hypothesised. The cause was that it used a *signed* DELETE, and
/// `forward_signed_request` does not complete against the stub upstream: it returns 502, so
/// `response.status().is_success()` is false and the invalidation never runs either way. Two
/// entirely different states produced the same "nothing was deleted" reading.
///
/// So this test drives the **unsigned** DELETE arm, whose forward goes through
/// `s3_client.forward_request` and therefore through the stub, and it asserts BOTH directions:
/// the mismatched DELETE must change nothing, and the matching DELETE must remove the files.
/// The second is the control, and without it the first cannot be distinguished from an
/// invalidation that was never reachable.
///
/// # What this does NOT cover
///
/// The **signed** PUT and DELETE guards are not exercised end-to-end here, because neither
/// signed forward completes against a stub upstream (both 502 before reaching a success
/// branch). Their guards are the same shape as the one asserted here and sit on the same
/// predicate, but that is an argument, not a measurement. Direction of risk: a signed-write
/// path that invalidated on a mismatch would delete another origin's entry and nothing here
/// would fail.
#[tokio::test]
async fn a_mismatched_delete_does_not_invalidate_but_a_matching_one_does() {
    // Held for the whole body — see COUNTER_LOCK.
    let _serialised = COUNTER_LOCK.lock().await;
    assert_ne!(
        origin_identity(ORIGIN_A),
        origin_identity(ORIGIN_B),
        "vacuity guard: the two origins must have different identities, or this test never \
         reaches the mismatch branch"
    );

    let tmp = TempDir::new().unwrap();
    let config = test_config(tmp.path().to_path_buf());
    let (cache_manager, range_handler) = make_cache_infra(&config).await;
    let stub = Arc::new(
        StubS3Client::new()
            .with_response_for_authorization(AUTH_A, ok_body(BODY_A))
            .with_default(ok_body(BODY_A)),
    );
    let server = spawn_proxy_server(
        Arc::clone(&config),
        Arc::clone(&cache_manager),
        range_handler,
        Arc::clone(&stub) as Arc<dyn S3ClientApi + Send + Sync>,
    )
    .await;

    // Origin A caches the object.
    let (_s, _h, body) = proxy_get(server.addr, ORIGIN_A, &object_path(), AUTH_A).await;
    assert_eq!(body.as_ref(), BODY_A);
    common::wait_for_fill(&cache_manager, &expected_cache_key()).await;
    let (_s, headers, _b) = proxy_get(server.addr, ORIGIN_A, &object_path(), AUTH_A).await;
    assert_eq!(
        x_cache(&headers),
        Some("HIT"),
        "fixture precondition: origin A must hold a real cached entry, or there is nothing \
         for a mismatched write to wrongly invalidate"
    );
    let files_after_a = cache_files(tmp.path());
    assert!(
        !files_after_a.is_empty(),
        "fixture precondition: cached files must exist"
    );

    // ── A mismatched DELETE: must change nothing ─────────────────────────────
    let (status, _h, _b) = unsigned_request(server.addr, "DELETE", ORIGIN_B, &object_path()).await;
    assert!(
        status.is_success(),
        "fixture precondition: the DELETE must reach S3 SUCCESSFULLY, or the invalidation it \
         would have performed is unreachable and this assertion cannot fail. Got {}",
        status
    );
    assert_eq!(
        cache_files(tmp.path()),
        files_after_a,
        "a mismatched DELETE must not invalidate the recorded origin's entry — those bytes \
         remain valid for the origin that cached them (acceptance criterion 4)"
    );
    let (_s, headers, body) = proxy_get(server.addr, ORIGIN_A, &object_path(), AUTH_A).await;
    assert_eq!(body.as_ref(), BODY_A);
    assert_eq!(
        x_cache(&headers),
        Some("HIT"),
        "origin A's entry must still serve after a mismatched DELETE"
    );

    // ── THE CONTROL: a MATCHING DELETE must remove it ────────────────────────
    // Same path, same fixture, same request shape — only the origin differs. This is what
    // establishes that the assertion above could have failed.
    let (status, _h, _b) = unsigned_request(server.addr, "DELETE", ORIGIN_A, &object_path()).await;
    assert!(status.is_success(), "the matching DELETE must reach S3");
    assert!(
        cache_files(tmp.path()).is_empty(),
        "the recorded origin's own DELETE must invalidate normally. If this fails, the \
         mismatch assertion above proves nothing: an invalidation that never runs looks \
         identical to one correctly suppressed. Files still present: {:?}",
        cache_files(tmp.path())
    );
}

/// A DELETE through a virtual-hosted host with an uppercase letter removes the entry the
/// lowercase host cached, because S3 deletes the same object through either host (measured,
/// us-west-2). Reads through the mixed-case host stay uncached. The fixture's mixed-case host
/// is one `origin_identity` refuses, so the DELETE reaches the arm that skipped invalidation.
#[tokio::test]
async fn a_delete_through_a_mixed_case_host_invalidates_the_lowercase_hosts_entry() {
    // Held for the whole body — see COUNTER_LOCK.
    let _serialised = COUNTER_LOCK.lock().await;
    let lower = format!("{}.s3.us-west-2.amazonaws.com", BUCKET);
    let mixed = "Mybucket.s3.us-west-2.amazonaws.com";
    assert_eq!(mixed.to_ascii_lowercase(), lower, "fixture: one bucket");
    assert_eq!(
        origin_identity(mixed),
        None,
        "fixture: the mixed-case host is refused for reads and fills"
    );
    let path = format!("/{}", OBJECT_KEY);
    let tmp = TempDir::new().unwrap();
    let config = test_config(tmp.path().to_path_buf());
    let (cache_manager, range_handler) = make_cache_infra(&config).await;
    let stub = Arc::new(StubS3Client::new().with_default(ok_body(BODY_A)));
    let server = spawn_proxy_server(
        Arc::clone(&config),
        Arc::clone(&cache_manager),
        range_handler,
        Arc::clone(&stub) as Arc<dyn S3ClientApi + Send + Sync>,
    )
    .await;
    let (_s, _h, body) = proxy_get(server.addr, &lower, &path, AUTH_A).await;
    assert_eq!(body.as_ref(), BODY_A);
    common::wait_for_fill(&cache_manager, &expected_cache_key()).await;
    let (_s, headers, _b) = proxy_get(server.addr, &lower, &path, AUTH_A).await;
    assert_eq!(
        x_cache(&headers),
        Some("HIT"),
        "fixture: the lowercase host holds a cached entry"
    );
    let (_s, headers, body) = proxy_get(server.addr, mixed, &path, AUTH_A).await;
    assert_eq!(body.as_ref(), BODY_A);
    assert_ne!(
        x_cache(&headers),
        Some("HIT"),
        "a read through the mixed-case host must stay uncached"
    );
    assert!(
        !cache_files(tmp.path()).is_empty(),
        "fixture: cached files exist"
    );
    let (status, _h, _b) = unsigned_request(server.addr, "DELETE", mixed, &path).await;
    assert!(
        status.is_success(),
        "fixture: the DELETE must reach S3 successfully, got {}",
        status
    );
    assert!(
        cache_files(tmp.path()).is_empty(),
        "a DELETE through {} left the entry {} cached: {:?}",
        mixed,
        lower,
        cache_files(tmp.path())
    );
}
/// One bucket reached path-style and virtual-hosted through AWS hosts does **not** bypass.
///
/// The two-sided control, and the assertion that fails if the matcher misses the path-style
/// families: `cache::extract_virtual_hosted_bucket` returns `None` for
/// `s3.<region>.amazonaws.com` by design, so a matcher assembled from the existing bucket
/// extractors would classify the most common AWS access form as a non-AWS origin, record it
/// verbatim, and then bypass — breaking the collapsing that roughly a thousand lines of
/// `tests/cache_key_virtual_hosted_test.rs` exist to pin.
#[tokio::test]
async fn one_aws_bucket_reached_two_ways_does_not_bypass() {
    // Held for the whole body — see COUNTER_LOCK.
    let _serialised = COUNTER_LOCK.lock().await;
    let path_style_host = "s3.us-east-1.amazonaws.com";
    let virtual_hosted_host = format!("{}.s3.us-east-1.amazonaws.com", BUCKET);

    // ── Vacuity guard, the mirror direction ──────────────────────────────────
    assert_eq!(
        origin_identity(path_style_host),
        origin_identity(&virtual_hosted_host),
        "these two hosts must have the SAME origin identity, or this test asserts nothing \
         about the guard — it would be observing two genuinely different origins"
    );
    assert_eq!(
        CacheManager::generate_cache_key(&object_path(), Some(path_style_host)),
        CacheManager::generate_cache_key(&format!("/{}", OBJECT_KEY), Some(&virtual_hosted_host)),
        "fixture precondition: the two addressing styles must key to the same entry"
    );

    let tmp = TempDir::new().unwrap();
    let config = test_config(tmp.path().to_path_buf());
    let (cache_manager, range_handler) = make_cache_infra(&config).await;
    let stub = Arc::new(StubS3Client::new().with_default(ok_body(BODY_A)));
    let server = spawn_proxy_server(
        Arc::clone(&config),
        Arc::clone(&cache_manager),
        range_handler,
        Arc::clone(&stub) as Arc<dyn S3ClientApi + Send + Sync>,
    )
    .await;

    let mismatch_before = origin_marker_mismatch_bypasses_total();

    // Path-style caches it.
    let (status, _h, body) = proxy_get(server.addr, path_style_host, &object_path(), AUTH_A).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body.as_ref(), BODY_A);

    // Virtual-hosted must be a HIT on the same entry.
    common::wait_for_fill(&cache_manager, &expected_cache_key()).await;
    let (status, headers, body) = proxy_get(
        server.addr,
        &virtual_hosted_host,
        &format!("/{}", OBJECT_KEY),
        AUTH_A,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body.as_ref(), BODY_A);
    assert_eq!(
        x_cache(&headers),
        Some("HIT"),
        "a bucket reached path-style and then virtual-hosted through AWS hosts must be ONE \
         origin and hit the shared entry. A miss here means the matcher failed to collapse a \
         family — most likely the path-style forms, which the existing bucket extractors \
         deliberately return None for"
    );
    assert_eq!(
        origin_marker_mismatch_bypasses_total(),
        mismatch_before,
        "no bypass may be counted for two hostname forms of one AWS bucket"
    );
}

/// A bucket cached before markers existed keeps serving, and is claimed on first touch.
///
/// **This is the upgrade-safety property, and it is the one a careless fix breaks.** An
/// existing deployment has no markers at all. Treating an absent marker as a mismatch would
/// make the release bypass the cache for every bucket on the volume — a fleet-wide caching
/// outage presenting as a mysterious collapse in hit rate, from a change whose changelog says
/// it needs no manual step.
#[tokio::test]
async fn an_entry_cached_before_markers_existed_still_serves_and_the_bucket_is_claimed() {
    // Held for the whole body — see COUNTER_LOCK.
    let _serialised = COUNTER_LOCK.lock().await;
    let tmp = TempDir::new().unwrap();
    let config = test_config(tmp.path().to_path_buf());
    let (cache_manager, range_handler) = make_cache_infra(&config).await;
    let stub = Arc::new(StubS3Client::new().with_default(ok_body(BODY_A)));
    let server = spawn_proxy_server(
        Arc::clone(&config),
        Arc::clone(&cache_manager),
        range_handler,
        Arc::clone(&stub) as Arc<dyn S3ClientApi + Send + Sync>,
    )
    .await;

    let mismatch_before = origin_marker_mismatch_bypasses_total();
    let unparseable_before = origin_marker_unparseable_bypasses_total();

    // Cache the object, then delete the marker and clear the process memo by building a
    // second CacheManager over the same directory — which is exactly the pre-upgrade state:
    // cached entries present, no marker anywhere.
    let (_s, _h, body) = proxy_get(server.addr, ORIGIN_A, &object_path(), AUTH_A).await;
    assert_eq!(body.as_ref(), BODY_A);
    common::wait_for_fill(&cache_manager, &expected_cache_key()).await;
    let files_before = cache_files(tmp.path());
    assert!(
        !files_before.is_empty(),
        "fixture precondition: an entry must exist to be served after the upgrade"
    );

    std::fs::remove_file(marker_file(tmp.path())).expect("remove the marker");
    assert!(
        !marker_file(tmp.path()).exists(),
        "fixture precondition: the pre-upgrade state is NO marker. Without this the test \
         exercises the match path, not the migration path"
    );

    // A fresh process over the same volume: no memo, no marker.
    let (fresh_manager, fresh_range_handler) = make_cache_infra(&config).await;
    let fresh_server = spawn_proxy_server(
        Arc::clone(&config),
        Arc::clone(&fresh_manager),
        fresh_range_handler,
        Arc::clone(&stub) as Arc<dyn S3ClientApi + Send + Sync>,
    )
    .await;

    let (status, headers, body) =
        proxy_get(fresh_server.addr, ORIGIN_A, &object_path(), AUTH_A).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body.as_ref(), BODY_A);
    assert_eq!(
        x_cache(&headers),
        Some("HIT"),
        "an entry cached before any marker existed MUST still be served. An absent marker is \
         a no-op; treating it as a mismatch would bypass the cache for every bucket on an \
         upgraded deployment"
    );
    assert_eq!(
        origin_marker_mismatch_bypasses_total(),
        mismatch_before,
        "an absent marker must count no mismatch bypass"
    );
    assert_eq!(
        origin_marker_unparseable_bypasses_total(),
        unparseable_before,
        "an absent marker must not be counted as unparseable either"
    );
    assert_eq!(
        cache_files(tmp.path()),
        files_before,
        "the claim must not disturb the cached entry"
    );

    // And the bucket is now claimed, so the guard engages from here on.
    assert!(
        marker_file(tmp.path()).exists(),
        "first touch must claim the marker, or the bucket stays unguarded forever"
    );
    let recorded: serde_json::Value =
        serde_json::from_slice(&std::fs::read(marker_file(tmp.path())).unwrap()).unwrap();
    assert_eq!(
        recorded["origin"].as_str(),
        origin_identity(ORIGIN_A).as_deref()
    );
    assert_eq!(recorded["schema"], 1);
}

/// A present-but-unparseable marker bypasses, and is counted apart from a mismatch.
///
/// Neither reading is safe: treating it as absent reintroduces the collision, treating it as
/// a mismatch disables caching for the bucket. Bypassing is the conservative direction and
/// the separate counter is what stops it being silent.
#[tokio::test]
async fn an_unparseable_marker_bypasses_and_is_counted_apart() {
    // Held for the whole body — see COUNTER_LOCK.
    let _serialised = COUNTER_LOCK.lock().await;
    let tmp = TempDir::new().unwrap();
    let config = test_config(tmp.path().to_path_buf());
    let (cache_manager, range_handler) = make_cache_infra(&config).await;
    let stub = Arc::new(StubS3Client::new().with_default(ok_body(BODY_A)));
    let server = spawn_proxy_server(
        Arc::clone(&config),
        Arc::clone(&cache_manager),
        range_handler,
        Arc::clone(&stub) as Arc<dyn S3ClientApi + Send + Sync>,
    )
    .await;

    // Cache the object first, so a bypass is distinguishable from having nothing to serve.
    let (_s, _h, _b) = proxy_get(server.addr, ORIGIN_A, &object_path(), AUTH_A).await;
    common::wait_for_fill(&cache_manager, &expected_cache_key()).await;
    let (_s, headers, _b) = proxy_get(server.addr, ORIGIN_A, &object_path(), AUTH_A).await;
    assert_eq!(
        x_cache(&headers),
        Some("HIT"),
        "fixture precondition: a real cached entry must exist"
    );
    let files_before = cache_files(tmp.path());

    // Corrupt the marker, and use a fresh process so the memo is not already populated.
    std::fs::write(marker_file(tmp.path()), b"this is not a marker").unwrap();
    let (fresh_manager, fresh_range_handler) = make_cache_infra(&config).await;
    let fresh_server = spawn_proxy_server(
        Arc::clone(&config),
        Arc::clone(&fresh_manager),
        fresh_range_handler,
        Arc::clone(&stub) as Arc<dyn S3ClientApi + Send + Sync>,
    )
    .await;

    let mismatch_before = origin_marker_mismatch_bypasses_total();
    let unparseable_before = origin_marker_unparseable_bypasses_total();

    let (status, headers, body) =
        proxy_get(fresh_server.addr, ORIGIN_A, &object_path(), AUTH_A).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        body.as_ref(),
        BODY_A,
        "the object must still be served — from S3"
    );
    assert_ne!(
        x_cache(&headers),
        Some("HIT"),
        "an unparseable marker must bypass the cache rather than be ignored: treating it as \
         absent would reintroduce the cross-origin collision"
    );
    assert!(
        origin_marker_unparseable_bypasses_total() > unparseable_before,
        "an unparseable marker must move its OWN counter — the cause and the operator's fix \
         differ from an ordinary origin mismatch"
    );
    assert_eq!(
        origin_marker_mismatch_bypasses_total(),
        mismatch_before,
        "and it must NOT be counted as an ordinary mismatch"
    );
    assert_eq!(
        cache_files(tmp.path()),
        files_before,
        "bypassing must not invalidate — the entry may still be the recorded origin's"
    );
    assert_eq!(
        std::fs::read(marker_file(tmp.path())).unwrap(),
        b"this is not a marker",
        "a damaged marker must not be silently healed by a claim: whichever origin arrived \
         first would rebind a bucket whose real owner is unknown"
    );
}

/// An operation the proxy never caches consults **no** origin marker and leaves **none** behind.
///
/// The marker read is a shared-storage round trip on the first touch of a bucket in a process, and
/// a claim leaves a file in the bucket's directory permanently — that directory is then never
/// removed when it empties, because no cleanup site protects it and none of them will delete a
/// non-empty one. Neither cost is worth paying for a request whose response is forwarded uncached,
/// so every `should_bypass_cache` condition and the `versionId` read are decided **above** the
/// cache key, the rule resolution and the origin guard.
///
/// # Why the absence of the FILE is the assertion, and the response is not
///
/// A bypassed operation is forwarded either way, so its status and body are identical whether or
/// not the marker was consulted — they cannot discriminate. The observable that can is the
/// **filesystem**: a claim creates `metadata/{bucket}/_origin.json`, so its absence after the
/// request is direct evidence that `read_or_claim` was never reached.
///
/// The control is what makes that non-vacuous. A cacheable `GET` for the **same bucket** runs at
/// the end and must create the marker, which establishes that this fixture's bucket is claimable
/// at all — without it, "no marker" is indistinguishable from a bucket the proxy could never have
/// claimed for an unrelated reason.
///
/// Each operation is driven against its **own bucket**, because a marker is per-bucket and one
/// claim would mask every subsequent case.
#[tokio::test]
async fn an_operation_the_proxy_never_caches_reads_no_marker_and_claims_none() {
    // Held for the whole body — see COUNTER_LOCK.
    let _serialised = COUNTER_LOCK.lock().await;

    let tmp = TempDir::new().unwrap();
    let config = test_config(tmp.path().to_path_buf());
    let (cache_manager, range_handler) = make_cache_infra(&config).await;
    let stub = Arc::new(StubS3Client::new().with_default(ok_body(BODY_A)));
    let server = spawn_proxy_server(
        Arc::clone(&config),
        Arc::clone(&cache_manager),
        range_handler,
        Arc::clone(&stub) as Arc<dyn S3ClientApi + Send + Sync>,
    )
    .await;

    // Object-scoped paths, so the cache key HAS a bucket segment and `parse_cache_key` accepts
    // it. That is the precondition: a single-segment key is rejected before the marker is
    // consulted anyway, so a bucket-scoped LIST would pass this test without the reorder and
    // prove nothing. Every one of these is `/{bucket}/{key}?...`.
    let object_scoped = [
        ("acl-bucket", "?acl"),
        ("attributes-bucket", "?attributes"),
        ("legalhold-bucket", "?legal-hold"),
        ("retention-bucket", "?retention"),
        ("tagging-bucket", "?tagging"),
        ("torrent-bucket", "?torrent"),
        ("versionid-bucket", "?versionId=abc123"),
    ];

    for (bucket, query) in object_scoped {
        let key = format!("/{}/{}", bucket, OBJECT_KEY);
        // Fixture precondition: this really is a multi-segment key, so the bucket is claimable.
        let ck = CacheManager::generate_cache_key(&key, Some(ORIGIN_A));
        assert!(
            s3_proxy::disk_cache::parse_cache_key(&ck).is_ok(),
            "fixture precondition: `{}` must yield a cache key with a bucket segment, or the \
             marker is skipped for an unrelated reason and this case proves nothing",
            key
        );

        let (status, _h, _b) =
            proxy_get(server.addr, ORIGIN_A, &format!("{}{}", key, query), AUTH_A).await;
        assert!(
            status.is_success(),
            "fixture precondition: `{}{}` must reach S3, got {}",
            key,
            query,
            status
        );

        let marker = tmp
            .path()
            .join("metadata")
            .join(bucket)
            .join("_origin.json");
        assert!(
            !marker.exists(),
            "`{}` is never cached, so it must not have claimed an origin marker at {:?}. A claim \
             here is a shared-storage write and a permanent file for a request the proxy forwards \
             uncached — and because no cleanup site protects a bucket directory under metadata/, \
             the directory it creates is never removed either.",
            query,
            marker
        );
        assert!(
            !tmp.path().join("metadata").join(bucket).exists(),
            "`{}` must not even create the bucket directory",
            query
        );
    }

    // ── THE CONTROL: a cacheable GET for one of those same buckets MUST claim ────
    // Without this, "no marker" is indistinguishable from a bucket that could never have been
    // claimed, and every assertion above would pass against a build that skips the marker
    // entirely.
    let cacheable = format!("/{}/{}", "tagging-bucket", OBJECT_KEY);
    let (status, _h, _b) = proxy_get(server.addr, ORIGIN_A, &cacheable, AUTH_A).await;
    assert!(status.is_success());
    let marker = tmp
        .path()
        .join("metadata")
        .join("tagging-bucket")
        .join("_origin.json");
    assert!(
        marker.exists(),
        "a CACHEABLE GET for the same bucket must claim the marker. If this fails, the assertions \
         above prove nothing — a bucket that is never claimable would satisfy all of them."
    );
}

/// A bypassed operation carrying an **expired presigned URL** is still rejected by the proxy, not
/// forwarded to S3.
///
/// This pins the one ordering constraint inside the hoisted preamble. The never-cached bypasses
/// were moved above the cache key and the origin marker; the presigned-URL check was moved **with
/// them, and stays ahead of them**. Hoisting the forwards alone would have sent an expired
/// presigned request upstream instead of refusing it here — the client still fails, since S3
/// rejects the stale signature too, but the proxy stops short-circuiting and burns an upstream
/// round trip on a request it is capable of refusing itself.
///
/// The discriminator is **`StubS3Client::captured()`**, not the status code. A forwarded request
/// would come back with the stub's own status, which in a real deployment would be S3's 403 — the
/// same code the proxy returns. So the status alone cannot distinguish "refused here" from
/// "refused upstream"; only the absence of an upstream call can. The status and the proxy's own
/// body text are asserted too, as corroboration rather than as the test.
#[tokio::test]
async fn a_bypassed_operation_with_an_expired_presigned_url_is_still_rejected_here() {
    // Held for the whole body — see COUNTER_LOCK.
    let _serialised = COUNTER_LOCK.lock().await;

    let tmp = TempDir::new().unwrap();
    let config = test_config(tmp.path().to_path_buf());
    let (cache_manager, range_handler) = make_cache_infra(&config).await;
    let stub = Arc::new(StubS3Client::new().with_default(ok_body(BODY_A)));
    let server = spawn_proxy_server(
        Arc::clone(&config),
        Arc::clone(&cache_manager),
        range_handler,
        Arc::clone(&stub) as Arc<dyn S3ClientApi + Send + Sync>,
    )
    .await;

    // `?tagging` is a `should_bypass_cache` condition on an object-scoped path, so it is one of
    // the requests the hoist moved above the marker. The presigned parameters are long expired:
    // signed in 2020 with a one-second window.
    let target = format!("/{}/{}", "presigned-bucket", OBJECT_KEY);
    let expired = format!(
        "{}?tagging&X-Amz-Algorithm=AWS4-HMAC-SHA256&X-Amz-Date=20200101T000000Z&X-Amz-Expires=1",
        target
    );

    let before = stub.captured().len();
    let (status, _h, body) = proxy_get(server.addr, ORIGIN_A, &expired, AUTH_A).await;
    let upstream_calls = stub
        .captured()
        .iter()
        .filter(|r| r.uri.contains("presigned-bucket"))
        .count();

    // THE ASSERTION: nothing reached the upstream.
    assert_eq!(
        upstream_calls,
        0,
        "an expired presigned URL must be refused by the proxy, not forwarded. A forward here \
         means the bypass decision overtook the presigned check — which is exactly what hoisting \
         the never-cached forwards WITHOUT hoisting the presigned check with them would do. \
         (stub captured {} request(s) in total, {} before this one)",
        stub.captured().len(),
        before
    );
    assert_eq!(
        status,
        StatusCode::FORBIDDEN,
        "the proxy's own rejection is a 403"
    );
    assert!(
        String::from_utf8_lossy(&body).contains("Presigned URL has expired"),
        "and it carries the proxy's own body rather than an upstream response, got {:?}",
        String::from_utf8_lossy(&body)
    );

    // And it claimed no marker either — a request refused before the cache key exists cannot.
    assert!(
        !tmp.path()
            .join("metadata")
            .join("presigned-bucket")
            .exists(),
        "a request refused at the presigned check must not have created a bucket directory"
    );
}

/// A cache key with no bucket segment reports `Matches`, and **nothing can be cached under such
/// a key**, which is what makes that safe rather than a hole.
///
/// `CacheManager::origin_verdict` derives the bucket from the cache key's first segment, and
/// `disk_cache::parse_cache_key` rejects a single-segment key. Returning `Matches` there looks
/// like an unguarded path — a MinIO virtual-hosted request (`Host: mybucket.minio-a.example.com`,
/// `GET /key`) produces exactly such a key, and two origins would produce the same one.
///
/// The reason it is not a hole is asserted here rather than argued: `get_sharded_path` calls
/// `parse_cache_key` and propagates its error, so no `.meta` and no `.bin` can be written under a
/// bucketless key at all. There is no entry for a second origin to be served. Both halves are
/// asserted, because the verdict alone would be the adjacent predicate — it would pass equally
/// against a build where such keys *could* be stored.
#[tokio::test]
async fn a_bucketless_cache_key_matches_because_nothing_can_be_cached_under_it() {
    // Held for the whole body — see COUNTER_LOCK.
    let _serialised = COUNTER_LOCK.lock().await;

    // The shape a non-AWS virtual-hosted request produces: the host contributes nothing and the
    // path is a single segment.
    let bucketless = CacheManager::generate_cache_key("/key", Some("mybucket.minio-a.example.com"));
    assert_eq!(
        bucketless, "key",
        "fixture precondition: this host/path pair must produce a single-segment cache key"
    );

    // Half one: nothing can be stored under it. This is the load-bearing half.
    let tmp = TempDir::new().unwrap();
    for suffix in [".meta", "_0-1023.bin"] {
        assert!(
            s3_proxy::disk_cache::get_sharded_path(
                &tmp.path().join("metadata"),
                &bucketless,
                suffix
            )
            .is_err(),
            "a bucketless cache key must have NO storable path for `{}` — that is the entire \
             reason the origin guard can report Matches for it. If this starts succeeding, the \
             guard has an unprotected path and `origin_verdict` needs a real answer here",
            suffix
        );
    }

    // Half two: the verdict is Matches, for both of two different origins.
    let config = test_config(tmp.path().to_path_buf());
    let (cache_manager, _rh) = make_cache_infra(&config).await;
    for origin_host in [ORIGIN_A, ORIGIN_B] {
        assert!(
            cache_manager
                .origin_verdict(&bucketless, origin_host)
                .await
                .permits_cache(),
            "a bucketless cache key must not bypass — there is no bucket to bind and no entry \
             to protect, so bypassing would only disable caching for a key that caches nothing"
        );
    }
    assert!(
        !tmp.path().join("metadata").join("key").exists(),
        "and no marker directory may be created for a non-bucket"
    );
}

/// Concurrent claims on a fresh bucket converge on one value.
///
/// `link` is atomic and fails `EEXIST`, so exactly one claim publishes and every other reads
/// the winner. There is no lock. Driven through the real request path so the convergence
/// asserted is the one production performs.
#[tokio::test]
async fn concurrent_claims_converge_on_one_origin() {
    // Held for the whole body — see COUNTER_LOCK.
    let _serialised = COUNTER_LOCK.lock().await;
    let tmp = TempDir::new().unwrap();
    let config = test_config(tmp.path().to_path_buf());
    let stub = Arc::new(StubS3Client::new().with_default(ok_body(BODY_A)));

    // Two independent proxies over ONE cache volume, which is the shared-storage
    // deployment. A single process would serialise on its own memo and never race the file.
    let (manager_a, rh_a) = make_cache_infra(&config).await;
    let (manager_b, rh_b) = make_cache_infra(&config).await;
    let server_a = spawn_proxy_server(
        Arc::clone(&config),
        manager_a,
        rh_a,
        Arc::clone(&stub) as Arc<dyn S3ClientApi + Send + Sync>,
    )
    .await;
    let server_b = spawn_proxy_server(
        Arc::clone(&config),
        manager_b,
        rh_b,
        Arc::clone(&stub) as Arc<dyn S3ClientApi + Send + Sync>,
    )
    .await;

    assert!(
        !marker_file(tmp.path()).exists(),
        "fixture precondition: the bucket must be unclaimed, or there is no race"
    );

    // Two origins claiming the same fresh bucket at once. Whichever wins, both must agree,
    // and the file must be a single valid marker rather than a blend of two writes.
    let path = object_path();
    let (a, b) = tokio::join!(
        proxy_get(server_a.addr, ORIGIN_A, &path, AUTH_A),
        proxy_get(server_b.addr, ORIGIN_B, &path, AUTH_A),
    );
    assert_eq!(a.0, StatusCode::OK);
    assert_eq!(b.0, StatusCode::OK);

    let bytes = std::fs::read(marker_file(tmp.path())).expect("a marker must exist");
    let recorded: serde_json::Value =
        serde_json::from_slice(&bytes).expect("the marker must be valid JSON, never a blend");
    assert_eq!(recorded["schema"], 1);
    let origin = recorded["origin"]
        .as_str()
        .expect("origin must be a string");
    assert!(
        Some(origin) == origin_identity(ORIGIN_A).as_deref()
            || Some(origin) == origin_identity(ORIGIN_B).as_deref(),
        "the marker must record exactly one of the two racing origins, got {:?}",
        origin
    );

    // No temp file survives either outcome — a leak would accumulate one per instance per
    // bucket, and nothing sweeps this directory.
    let stray: Vec<String> = std::fs::read_dir(tmp.path().join("metadata").join(BUCKET))
        .unwrap()
        .flatten()
        .map(|e| e.file_name().to_string_lossy().to_string())
        .filter(|n| n.contains(".tmp."))
        .collect();
    assert!(
        stray.is_empty(),
        "the claim must unlink its temp file on both outcomes, found {:?}",
        stray
    );

    // Both proxies now agree, and the loser's origin bypasses on its next request.
    let both_agree = {
        let (_s, _h, _b) = proxy_get(server_a.addr, ORIGIN_A, &object_path(), AUTH_A).await;
        let (_s, _h, _b) = proxy_get(server_b.addr, ORIGIN_B, &object_path(), AUTH_A).await;
        std::fs::read(marker_file(tmp.path())).unwrap()
    };
    assert_eq!(
        both_agree, bytes,
        "a later request from either origin must not rewrite the recorded value"
    );
}

/// The origin that claims a bucket **is** served entries a different origin cached before any
/// marker existed.
///
/// **This test pins an ACCEPTED RESIDUAL, not a bug.** Do not "fix" it without a decision:
/// no marker design can retroactively attribute entries that predate the claim, because a
/// regular-bucket cache key is `{bucket}/{path}` with no origin in it, so the bytes origin A
/// wrote sit under exactly the keys origin B looks up. The guarantee starts at the claim.
/// Recorded against the public security review readiness feature task 2.15, whose own
/// wording ("A's entries are then not served") is true of requests from **A** only.
///
/// # This is the two-origin half of the upgrade fixture
///
/// `an_entry_cached_before_markers_existed_still_serves_and_the_bucket_is_claimed` builds the
/// same pre-upgrade state — entry cached, marker deleted, fresh `CacheManager` so the process
/// memo is empty — and then requests again **from the same origin**. It establishes upgrade
/// safety and says nothing about whose entry it was. This test changes exactly one thing: the
/// post-upgrade request comes from `ORIGIN_B`.
///
/// # Why the per-origin stub is load-bearing
///
/// The upgrade fixture uses `with_default(ok_body(BODY_A))` — one body for every request. Copy
/// that, and a cache HIT serving A's bytes and a MISS forwarded to B's own origin return
/// **byte-identical** responses, so the assertion cannot tell the two states apart. The bodies
/// are registered per `authorization` instead, and the assertion is on **which body came
/// back**, never on the status code.
///
/// # ORDERING IS THE EXPERIMENT
///
/// The marker must be gone and the memo cleared **before** B's request. Skip the fresh
/// `CacheManager` and the memo answers from A's claim, which exercises the **mismatch** path —
/// already covered by `a_second_origin_is_forwarded_and_never_served_the_first_origins_bytes`
/// — rather than the **migration** path under test here.
///
/// # The observability consequence
///
/// Neither bypass counter moves, because an absent marker is a no-op rather than a mismatch.
/// So this cross-serve is invisible to the metric an operator would watch for it.
#[tokio::test]
async fn the_claiming_origin_is_served_pre_existing_entries_it_did_not_write() {
    // Held for the whole body — see COUNTER_LOCK.
    let _serialised = COUNTER_LOCK.lock().await;

    // ── Vacuity guards, both directions ──────────────────────────────────────
    assert_ne!(
        origin_identity(ORIGIN_A),
        origin_identity(ORIGIN_B),
        "these two hosts must have DIFFERENT origin identities, or the second request is not \
         from a different origin at all and this test measures nothing"
    );
    assert_eq!(
        CacheManager::generate_cache_key(&object_path(), Some(ORIGIN_A)),
        CacheManager::generate_cache_key(&object_path(), Some(ORIGIN_B)),
        "the two origins must produce the SAME cache key, or the pre-existing entry is not \
         under the key the claiming origin looks up and there is no residual to measure"
    );

    let tmp = TempDir::new().unwrap();
    let config = test_config(tmp.path().to_path_buf());
    let (cache_manager, range_handler) = make_cache_infra(&config).await;
    // Per-origin bodies: without this, a HIT on A's entry and a MISS forwarded to B's own
    // origin are indistinguishable.
    let stub = Arc::new(
        StubS3Client::new()
            .with_response_for_authorization(AUTH_A, ok_body(BODY_A))
            .with_response_for_authorization(AUTH_B, ok_body(BODY_B)),
    );
    let server = spawn_proxy_server(
        Arc::clone(&config),
        Arc::clone(&cache_manager),
        range_handler,
        Arc::clone(&stub) as Arc<dyn S3ClientApi + Send + Sync>,
    )
    .await;

    let mismatch_before = origin_marker_mismatch_bypasses_total();
    let unparseable_before = origin_marker_unparseable_bypasses_total();

    // ── Origin A caches the object, pre-upgrade ──────────────────────────────
    let (status, _h, body) = proxy_get(server.addr, ORIGIN_A, &object_path(), AUTH_A).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body.as_ref(), BODY_A, "origin A must receive its own bytes");
    common::wait_for_fill(&cache_manager, &expected_cache_key()).await;
    let files_after_a = cache_files(tmp.path());
    assert!(
        !files_after_a.is_empty(),
        "fixture precondition: origin A's read must have written cache files, or there is no \
         pre-existing entry for origin B to be served"
    );

    // ── Erase every trace of the claim: the genuine pre-upgrade state ────────
    std::fs::remove_file(marker_file(tmp.path())).expect("remove the marker");
    assert!(
        !marker_file(tmp.path()).exists(),
        "fixture precondition: the pre-upgrade state is NO marker. With one present this \
         exercises the mismatch path, which is covered elsewhere"
    );
    // A fresh process over the same volume clears the in-process memo, so nothing remembers
    // A's claim.
    let (fresh_manager, fresh_range_handler) = make_cache_infra(&config).await;
    let fresh_server = spawn_proxy_server(
        Arc::clone(&config),
        Arc::clone(&fresh_manager),
        fresh_range_handler,
        Arc::clone(&stub) as Arc<dyn S3ClientApi + Send + Sync>,
    )
    .await;

    // ── Origin B is the FIRST request after the upgrade ──────────────────────
    let (status, headers, body) =
        proxy_get(fresh_server.addr, ORIGIN_B, &object_path(), AUTH_B).await;
    assert_eq!(status, StatusCode::OK);

    // THE MEASUREMENT. Both outcomes are meaningful: B receiving BODY_A is the residual the
    // documentation describes; B receiving BODY_B would mean the residual does not exist and
    // `docs/CACHING.md` is over-cautious.
    assert_eq!(
        body.as_ref(),
        BODY_A,
        "MEASURED WORLD CHANGED. This test asserts that origin B, claiming a bucket whose \
         entries origin A cached before any marker existed, IS served A's bytes — an accepted \
         residual, because a cache key is `{}` with no origin in it. Receiving B's own bytes \
         ({:?}) instead would mean the residual does not exist, in which case `docs/CACHING.md` \
         and task 2.15 both overstate the risk and this test should be inverted rather than \
         the code changed. Got {:?}",
        expected_cache_key(),
        String::from_utf8_lossy(BODY_B),
        String::from_utf8_lossy(body.as_ref()),
    );
    // An independent mechanism from the body: `x-cache` is the proxy's own serve decision.
    assert_eq!(
        x_cache(&headers),
        Some("HIT"),
        "origin B's request must be reported as a cache HIT — the serve decision, read \
         independently of the bytes"
    );

    // ── The cross-serve is invisible to both bypass counters ─────────────────
    assert_eq!(
        origin_marker_mismatch_bypasses_total(),
        mismatch_before,
        "an absent marker is a no-op, so no mismatch bypass is counted. This is the \
         observability consequence: the cross-serve does not appear in the metric an operator \
         would watch"
    );
    assert_eq!(
        origin_marker_unparseable_bypasses_total(),
        unparseable_before,
        "nor is an absent marker counted as unparseable"
    );

    // ── And B now owns the binding ───────────────────────────────────────────
    assert!(
        marker_file(tmp.path()).exists(),
        "the first request after the upgrade must claim the bucket"
    );
    let recorded: serde_json::Value =
        serde_json::from_slice(&std::fs::read(marker_file(tmp.path())).unwrap()).unwrap();
    assert_eq!(
        recorded["origin"].as_str(),
        origin_identity(ORIGIN_B).as_deref(),
        "the claiming origin is B, not the origin that actually wrote the entries — the second \
         half of the finding: B is served A's bytes AND B owns the binding from here on"
    );
    assert_eq!(recorded["schema"], 1);

    // A HIT writes nothing, so A's entry is undisturbed.
    assert_eq!(
        cache_files(tmp.path()),
        files_after_a,
        "being served from the pre-existing entry must not rewrite it"
    );
}
/// An S3 Object Lambda Access Point alias, a bucket-style name AWS reserves (`--ol-s3`).
const OL_ALIAS: &str = "my-olap-1a4n8yjrb3kda96f67zwrwiiuse1a--ol-s3";
/// A fresh proxy whose stub answers every `AUTH_A` request with `BODY_A`, so every request
/// that reaches the origin is one captured entry.
struct CountingProxy {
    tmp: TempDir,
    server: ProxyServer,
    stub: Arc<StubS3Client>,
    cache_manager: Arc<CacheManager>,
}
async fn counting_proxy() -> CountingProxy {
    let tmp = TempDir::new().unwrap();
    let config = test_config(tmp.path().to_path_buf());
    let (cache_manager, range_handler) = make_cache_infra(&config).await;
    let stub =
        Arc::new(StubS3Client::new().with_response_for_authorization(AUTH_A, ok_body(BODY_A)));
    let server = spawn_proxy_server(
        Arc::clone(&config),
        Arc::clone(&cache_manager),
        range_handler,
        Arc::clone(&stub) as Arc<dyn S3ClientApi + Send + Sync>,
    )
    .await;
    CountingProxy {
        tmp,
        server,
        stub,
        cache_manager,
    }
}
/// Whether a fill of `cache_key` is listed in its `.meta` within `bound`, as
/// `common::wait_for_fill` decides it, without failing when it is not.
async fn fill_listed_within(
    cache_manager: &CacheManager,
    cache_key: &str,
    bound: Duration,
) -> bool {
    let deadline = tokio::time::Instant::now() + bound;
    loop {
        let _ = common::consolidate(cache_manager, cache_key).await;
        if cache_manager.get_new_metadata_file_path(cache_key).exists()
            && cache_manager
                .get_metadata_from_disk(cache_key)
                .await
                .ok()
                .flatten()
                .is_some_and(|m| !m.ranges.is_empty())
        {
            return true;
        }
        if tokio::time::Instant::now() >= deadline {
            return false;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}
/// Whether a HEAD's answer for `cache_key` is recorded in its `.meta` within `bound`, so a
/// repeat HEAD sent after it could be answered from the cache, without failing when it is not.
async fn head_listed_within(
    cache_manager: &CacheManager,
    cache_key: &str,
    bound: Duration,
) -> bool {
    let deadline = tokio::time::Instant::now() + bound;
    loop {
        let _ = common::consolidate(cache_manager, cache_key).await;
        if cache_manager
            .get_metadata_from_disk(cache_key)
            .await
            .ok()
            .flatten()
            .is_some_and(|m| m.head_expires_at.is_some())
        {
            return true;
        }
        if tokio::time::Instant::now() >= deadline {
            return false;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}
/// Every file under `metadata/` and `ranges/` whose path names `bucket`, the marker included.
fn files_naming(cache_dir: &std::path::Path, bucket: &str) -> Vec<String> {
    fn walk(dir: &std::path::Path, out: &mut Vec<String>) {
        if let Ok(entries) = std::fs::read_dir(dir) {
            for entry in entries.flatten() {
                let p = entry.path();
                if p.is_dir() {
                    walk(&p, out);
                } else {
                    out.push(p.to_string_lossy().to_string());
                }
            }
        }
    }
    let mut all = Vec::new();
    walk(&cache_dir.join("metadata"), &mut all);
    walk(&cache_dir.join("ranges"), &mut all);
    all.retain(|p| p.contains(bucket));
    all.sort();
    all
}
/// A GET and HEAD whose bucket is an S3 Object Lambda Access Point alias reach the origin every
/// time and store nothing, virtual-hosted and path-style alike, as the Object Lambda hostname
/// does. The function behind the alias can answer each caller differently, so one request's
/// answer must not be served to another.
///
/// Both vacuity traps are closed in the body. The fixture reaches the guard: each case asserts
/// the cache key's bucket is the alias, and that the virtual-hosted host is read as
/// virtual-hosted and the path-style host as path-style, so the classifier sees the alias as
/// the bucket. An adjacent value cannot pass for the predicate: the origin count, the absence
/// of every file naming the alias and the response's `x-cache` are asserted, not the bypass
/// counter alone, which can move while an entry is still stored.
#[tokio::test]
async fn an_object_lambda_alias_is_forwarded_uncached_in_every_form() {
    let _serialised = COUNTER_LOCK.lock().await;
    let vhost = format!("{}.s3.us-west-2.amazonaws.com", OL_ALIAS);
    let vhost_dualstack = format!("{}.s3.dualstack.us-west-2.amazonaws.com", OL_ALIAS);
    let path_style = format!("/{}/{}", OL_ALIAS, OBJECT_KEY);
    // `%2D` is `-`: S3 decodes the path before reading the bucket.
    let path_style_encoded = format!(
        "/{}/{}",
        OL_ALIAS.replace("--ol-s3", "--ol%2Ds3"),
        OBJECT_KEY
    );
    let key = format!("{}/{}", OL_ALIAS, OBJECT_KEY);
    let cases: Vec<(String, String)> = vec![
        (vhost.clone(), format!("/{}", OBJECT_KEY)),
        (vhost_dualstack.clone(), format!("/{}", OBJECT_KEY)),
        (S3_HOST.to_string(), path_style.clone()),
        (
            "s3-fips.us-west-2.amazonaws.com".to_string(),
            path_style.clone(),
        ),
        (S3_HOST.to_string(), path_style_encoded),
    ];
    let mut failures: Vec<String> = Vec::new();
    for (host, path) in cases {
        assert_eq!(
            CacheManager::generate_cache_key(&path, Some(&host)),
            key,
            "fixture: `{}{}` must key under the alias bucket",
            host,
            path
        );
        if host.starts_with(OL_ALIAS) {
            assert_eq!(
                s3_proxy::cache::extract_virtual_hosted_bucket(&host),
                Some(OL_ALIAS),
                "fixture: `{}` must be read as virtual-hosted",
                host
            );
        } else {
            assert_eq!(
                s3_proxy::cache::host_cache_namespace(&host),
                None,
                "fixture: `{}` must be read as path-style",
                host
            );
        }
        let p = counting_proxy().await;
        let bypass_before = uncacheable_aws_host_bypasses_total();
        let (status, _h, body) = proxy_get(p.server.addr, &host, &path, AUTH_A).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body.as_ref(), BODY_A);
        let filled = fill_listed_within(&p.cache_manager, &key, Duration::from_secs(3)).await;
        let (status, headers, body) = proxy_get(p.server.addr, &host, &path, AUTH_A).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body.as_ref(), BODY_A);
        let (head_status, head_headers, _b) =
            proxy_request(p.server.addr, "HEAD", &host, &path, AUTH_A).await;
        assert_eq!(head_status, StatusCode::OK);
        let origin_requests = p.stub.captured().len();
        let bypasses = uncacheable_aws_host_bypasses_total() - bypass_before;
        let stored = files_naming(p.tmp.path(), OL_ALIAS);
        let line = format!(
            "`{}{}`: fill listed {}, origin requests {} of 3, GET x-cache {:?}, HEAD x-cache \
             {:?}, uncacheable-host bypasses {}, files naming the alias {}",
            host,
            path,
            filled,
            origin_requests,
            x_cache(&headers),
            x_cache(&head_headers),
            bypasses,
            stored.len()
        );
        eprintln!("CASE {}", line);
        if filled
            || origin_requests != 3
            || !stored.is_empty()
            || x_cache(&headers) == Some("HIT")
            || x_cache(&head_headers) == Some("HIT")
            || bypasses < 3
        {
            failures.push(line);
        }
    }
    assert!(
        failures.is_empty(),
        "an Object Lambda alias must reach the origin on every request, store nothing and \
         count each request as an uncacheable-host bypass: {:#?}",
        failures
    );
}
/// An S3 Tables bucket (`--table-s3`), the Iceberg warehouse bucket label.
const TABLE_BUCKET: &str = "63a8e430-6e0b-46f5-k833abtwr6s8tmtsycedn8s4yc3xhuse1b--table-s3";
/// A GET and HEAD whose bucket is an S3 Tables bucket reach the origin every time and store
/// nothing, in the five forms of the Object Lambda alias test and with a trailing-dot host.
///
/// Each case sends two GETs and two HEADs. On a build that caches the bucket the second GET and
/// the second HEAD are answered from the cache, so the origin's GET and HEAD counts each fail.
///
/// Vacuity traps: each case asserts the key's bucket is the Tables bucket and the host is read
/// as virtual-hosted or path-style as intended, so the classifier sees `--table-s3`; the origin
/// count, its HEAD share, the files naming the bucket and both `x-cache` values are asserted,
/// with the bypass counter only alongside them. The trailing-dot case is bypassed by the host test whatever the
/// bucket, so it guards the spelling, not the suffix.
#[tokio::test]
async fn an_s3_tables_bucket_is_forwarded_uncached_in_every_form() {
    let _serialised = COUNTER_LOCK.lock().await;
    let vhost = format!("{}.s3.us-west-2.amazonaws.com", TABLE_BUCKET);
    let vhost_dualstack = format!("{}.s3.dualstack.us-west-2.amazonaws.com", TABLE_BUCKET);
    let vhost_dot = format!("{}.s3.us-west-2.amazonaws.com.", TABLE_BUCKET);
    let path_style = format!("/{}/{}", TABLE_BUCKET, OBJECT_KEY);
    let path_style_encoded = format!(
        "/{}/{}",
        TABLE_BUCKET.replace("--table-s3", "--table%2Ds3"),
        OBJECT_KEY
    );
    let key = format!("{}/{}", TABLE_BUCKET, OBJECT_KEY);
    let cases: Vec<(String, String)> = vec![
        (vhost.clone(), format!("/{}", OBJECT_KEY)),
        (vhost_dualstack.clone(), format!("/{}", OBJECT_KEY)),
        (vhost_dot.clone(), format!("/{}", OBJECT_KEY)),
        (S3_HOST.to_string(), path_style.clone()),
        (
            "s3-fips.us-west-2.amazonaws.com".to_string(),
            path_style.clone(),
        ),
        (S3_HOST.to_string(), path_style_encoded),
    ];
    let mut failures: Vec<String> = Vec::new();
    for (host, path) in cases {
        assert_eq!(
            CacheManager::generate_cache_key(&path, Some(&host)),
            key,
            "fixture: `{}{}` must key under the Tables bucket",
            host,
            path
        );
        if host.ends_with('.') {
            // The key assertion above is the fixture check for the trailing-dot spelling.
        } else if host.starts_with(TABLE_BUCKET) {
            assert_eq!(
                s3_proxy::cache::extract_virtual_hosted_bucket(&host),
                Some(TABLE_BUCKET),
                "fixture: `{}` must be read as virtual-hosted",
                host
            );
        } else {
            assert_eq!(
                s3_proxy::cache::host_cache_namespace(&host),
                None,
                "fixture: `{}` must be read as path-style",
                host
            );
        }
        let p = counting_proxy().await;
        let bypass_before = uncacheable_aws_host_bypasses_total();
        let (status, _h, body) = proxy_get(p.server.addr, &host, &path, AUTH_A).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body.as_ref(), BODY_A);
        let filled = fill_listed_within(&p.cache_manager, &key, Duration::from_secs(3)).await;
        let (status, headers, body) = proxy_get(p.server.addr, &host, &path, AUTH_A).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body.as_ref(), BODY_A);
        let (head_status, head_headers, _b) =
            proxy_request(p.server.addr, "HEAD", &host, &path, AUTH_A).await;
        assert_eq!(head_status, StatusCode::OK);
        let (head_status, _h, _b) =
            proxy_request(p.server.addr, "HEAD", &host, &path, AUTH_A).await;
        assert_eq!(head_status, StatusCode::OK);
        let captured = p.stub.captured();
        let origin_requests = captured.len();
        let head_origin_requests = captured
            .iter()
            .filter(|r| r.method == hyper::Method::HEAD)
            .count();
        let bypasses = uncacheable_aws_host_bypasses_total() - bypass_before;
        let stored = files_naming(p.tmp.path(), TABLE_BUCKET);
        let line = format!(
            "`{}{}`: fill listed {}, origin requests {} of 4, HEAD origin requests {} of 2, GET \
             x-cache {:?}, HEAD x-cache {:?}, uncacheable-host bypasses {}, files naming the \
             bucket {}",
            host,
            path,
            filled,
            origin_requests,
            head_origin_requests,
            x_cache(&headers),
            x_cache(&head_headers),
            bypasses,
            stored.len()
        );
        eprintln!("CASE {}", line);
        if filled
            || origin_requests != 4
            || head_origin_requests != 2
            || !stored.is_empty()
            || x_cache(&headers) == Some("HIT")
            || x_cache(&head_headers) == Some("HIT")
            || bypasses < 4
        {
            failures.push(line);
        }
    }
    assert!(
        failures.is_empty(),
        "an S3 Tables bucket must reach the origin on every request, store nothing and count \
         each request as an uncacheable-host bypass: {:#?}",
        failures
    );
}
/// Controls for the alias test: an ordinary bucket still caches in both forms, and the Object
/// Lambda hostname still forwards uncached.
#[tokio::test]
async fn an_ordinary_bucket_caches_and_the_object_lambda_hostname_does_not() {
    let _serialised = COUNTER_LOCK.lock().await;
    let vhost = format!("{}.s3.us-west-2.amazonaws.com", BUCKET);
    for (host, path) in [
        (vhost.clone(), format!("/{}", OBJECT_KEY)),
        (S3_HOST.to_string(), object_path()),
    ] {
        assert_eq!(
            CacheManager::generate_cache_key(&path, Some(&host)),
            expected_cache_key()
        );
        let p = counting_proxy().await;
        let (status, _h, body) = proxy_get(p.server.addr, &host, &path, AUTH_A).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body.as_ref(), BODY_A);
        common::wait_for_fill(&p.cache_manager, &expected_cache_key()).await;
        let (_s, headers, body) = proxy_get(p.server.addr, &host, &path, AUTH_A).await;
        assert_eq!(body.as_ref(), BODY_A);
        assert_eq!(x_cache(&headers), Some("HIT"), "`{}{}`", host, path);
        assert_eq!(p.stub.captured().len(), 1, "`{}{}`", host, path);
    }
    const OL_HOST: &str = "my-olap-123456789012.s3-object-lambda.us-west-2.amazonaws.com";
    let p = counting_proxy().await;
    let bypass_before = uncacheable_aws_host_bypasses_total();
    for _ in 0..2 {
        let (status, headers, body) =
            proxy_get(p.server.addr, OL_HOST, &object_path(), AUTH_A).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body.as_ref(), BODY_A);
        assert_ne!(x_cache(&headers), Some("HIT"));
    }
    assert_eq!(p.stub.captured().len(), 2);
    assert!(uncacheable_aws_host_bypasses_total() - bypass_before >= 2);
    assert!(files_naming(p.tmp.path(), BUCKET).is_empty());
}
/// A `Host` ending in a dot, under an AWS partition, reaches the origin every time and stores
/// nothing, whatever it names: an Object Lambda alias, the Object Lambda hostname, or an ordinary
/// bucket virtual-hosted or path-style. How S3 reads such a host is not measured, so the proxy
/// does not cache it. Controls: the same ordinary bucket without the dot still caches in both
/// forms.
///
/// Vacuity traps: each case asserts the key it gets, and the Object Lambda hostname's key is the
/// path's own `olprobe/data.bin`, whose bucket is not a reserved name, so that case passes only
/// through the host test. The origin count, the files naming `olprobe` and both `x-cache` values
/// are asserted, with the bypass counter only alongside them.
#[tokio::test]
async fn a_trailing_dot_aws_host_is_forwarded_uncached() {
    let _serialised = COUNTER_LOCK.lock().await;
    const PROBE: &str = "olprobe";
    let vhost_path = format!("/{}/{}", PROBE, OBJECT_KEY);
    let bucket_key = format!("{}/{}/{}", BUCKET, PROBE, OBJECT_KEY);
    let mut failures: Vec<String> = Vec::new();
    let cases: Vec<(String, String, String)> = vec![
        (
            format!("{}.s3.us-west-2.amazonaws.com.", OL_ALIAS),
            vhost_path.clone(),
            format!("{}/{}/{}", OL_ALIAS, PROBE, OBJECT_KEY),
        ),
        (
            format!("{}.s3.dualstack.us-west-2.amazonaws.com.", OL_ALIAS),
            vhost_path.clone(),
            format!("{}/{}/{}", OL_ALIAS, PROBE, OBJECT_KEY),
        ),
        (
            "my-olap-123456789012.s3-object-lambda.us-west-2.amazonaws.com.".to_string(),
            vhost_path.clone(),
            format!("{}/{}", PROBE, OBJECT_KEY),
        ),
        (
            format!("{}.s3.us-west-2.amazonaws.com.", BUCKET),
            vhost_path.clone(),
            bucket_key.clone(),
        ),
        (
            format!("{}.", S3_HOST),
            format!("/{}/{}/{}", BUCKET, PROBE, OBJECT_KEY),
            bucket_key.clone(),
        ),
    ];
    for (host, path, want_key) in cases {
        // A wrong key is a failure, not a panic, so a red run still shows what was cached.
        let key = CacheManager::generate_cache_key(&path, Some(&host));
        let p = counting_proxy().await;
        let bypass_before = uncacheable_aws_host_bypasses_total();
        let (status, _h, body) = proxy_get(p.server.addr, &host, &path, AUTH_A).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body.as_ref(), BODY_A);
        let filled = fill_listed_within(&p.cache_manager, &key, Duration::from_secs(3)).await;
        let (status, headers, body) = proxy_get(p.server.addr, &host, &path, AUTH_A).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body.as_ref(), BODY_A);
        let (head_status, head_headers, _b) =
            proxy_request(p.server.addr, "HEAD", &host, &path, AUTH_A).await;
        assert_eq!(head_status, StatusCode::OK);
        let origin_requests = p.stub.captured().len();
        let bypasses = uncacheable_aws_host_bypasses_total() - bypass_before;
        let stored = files_naming(p.tmp.path(), PROBE);
        let line = format!(
            "`{}{}`: key `{}` (want `{}`), fill listed {}, origin requests {} of 3, GET x-cache \
             {:?}, HEAD x-cache {:?}, uncacheable-host bypasses {}, files naming the probe {}",
            host,
            path,
            key,
            want_key,
            filled,
            origin_requests,
            x_cache(&headers),
            x_cache(&head_headers),
            bypasses,
            stored.len()
        );
        eprintln!("CASE {}", line);
        if key != want_key
            || filled
            || origin_requests != 3
            || !stored.is_empty()
            || x_cache(&headers) == Some("HIT")
            || x_cache(&head_headers) == Some("HIT")
            || bypasses < 3
        {
            failures.push(line);
        }
    }
    // Controls: the same bucket without the dot caches, virtual-hosted and path-style.
    for (host, path) in [
        (
            format!("{}.s3.us-west-2.amazonaws.com", BUCKET),
            vhost_path.clone(),
        ),
        (
            S3_HOST.to_string(),
            format!("/{}/{}/{}", BUCKET, PROBE, OBJECT_KEY),
        ),
    ] {
        assert_eq!(
            CacheManager::generate_cache_key(&path, Some(&host)),
            bucket_key,
            "control fixture: `{}{}`",
            host,
            path
        );
        let p = counting_proxy().await;
        let (status, _h, body) = proxy_get(p.server.addr, &host, &path, AUTH_A).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body.as_ref(), BODY_A);
        common::wait_for_fill(&p.cache_manager, &bucket_key).await;
        let (_s, headers, body) = proxy_get(p.server.addr, &host, &path, AUTH_A).await;
        assert_eq!(body.as_ref(), BODY_A);
        assert_eq!(x_cache(&headers), Some("HIT"), "control `{}{}`", host, path);
        assert_eq!(p.stub.captured().len(), 1, "control `{}{}`", host, path);
    }
    assert!(
        failures.is_empty(),
        "a trailing-dot AWS host must reach the origin on every request and store nothing: \
         {:#?}",
        failures
    );
}
/// A HEAD through an Object Lambda alias reaches the origin every time, virtual-hosted and
/// path-style alike. Two HEADs with no GET, the second sent once the first could have stored its
/// answer, so a HEAD served from a cached HEAD shows as `x-cache: HIT` and one origin request.
#[tokio::test]
async fn an_object_lambda_alias_head_is_never_served_from_cache() {
    let _serialised = COUNTER_LOCK.lock().await;
    let key = format!("{}/{}", OL_ALIAS, OBJECT_KEY);
    let mut failures: Vec<String> = Vec::new();
    for (host, path) in [
        (
            format!("{}.s3.us-west-2.amazonaws.com", OL_ALIAS),
            format!("/{}", OBJECT_KEY),
        ),
        (S3_HOST.to_string(), format!("/{}/{}", OL_ALIAS, OBJECT_KEY)),
    ] {
        assert_eq!(
            CacheManager::generate_cache_key(&path, Some(&host)),
            key,
            "fixture: `{}{}` must key under the alias bucket",
            host,
            path
        );
        let p = counting_proxy().await;
        let (status, _h, _b) = proxy_request(p.server.addr, "HEAD", &host, &path, AUTH_A).await;
        assert_eq!(status, StatusCode::OK);
        let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
        while files_naming(p.tmp.path(), OL_ALIAS).is_empty()
            && tokio::time::Instant::now() < deadline
        {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        let (status, headers, _b) =
            proxy_request(p.server.addr, "HEAD", &host, &path, AUTH_A).await;
        assert_eq!(status, StatusCode::OK);
        let origin_requests = p.stub.captured().len();
        let stored = files_naming(p.tmp.path(), OL_ALIAS);
        let line = format!(
            "`{}{}` HEAD twice: origin requests {} of 2, second HEAD x-cache {:?}, files naming \
             the alias {}",
            host,
            path,
            origin_requests,
            x_cache(&headers),
            stored.len()
        );
        eprintln!("CASE {}", line);
        if origin_requests != 2 || x_cache(&headers) == Some("HIT") || !stored.is_empty() {
            failures.push(line);
        }
    }
    assert!(
        failures.is_empty(),
        "a HEAD through an Object Lambda alias must reach the origin every time and store \
         nothing: {:#?}",
        failures
    );
}

/// [`proxy_request`] with extra request headers.
async fn proxy_request_with_headers(
    addr: SocketAddr,
    host: &str,
    path: &str,
    auth: &str,
    extra: &[(&str, &str)],
) -> (StatusCode, HeaderMap, Bytes) {
    let stream = TcpStream::connect(addr).await.expect("connect to proxy");
    let io = TokioIo::new(stream);
    let (mut sender, conn) = hyper::client::conn::http1::handshake(io)
        .await
        .expect("http1 handshake");
    tokio::spawn(async move {
        let _ = conn.await;
    });
    let mut builder = Request::builder()
        .method("GET")
        .uri(path)
        .header("host", host)
        .header("authorization", auth);
    for (name, value) in extra {
        builder = builder.header(*name, *value);
    }
    let resp = sender
        .send_request(
            builder
                .body(Full::new(Bytes::new()))
                .expect("build request"),
        )
        .await
        .expect("proxy request failed");
    let status = resp.status();
    let headers = resp.headers().clone();
    let body = resp
        .into_body()
        .collect()
        .await
        .expect("collect")
        .to_bytes();
    (status, headers, body)
}

/// The object's cached `.meta` and `.bin` files, from [`cache_files`].
fn object_files(cache_dir: &std::path::Path) -> Vec<(String, u64)> {
    cache_files(cache_dir)
        .into_iter()
        .filter(|(path, _)| path.ends_with(".meta") || path.ends_with(".bin"))
        .collect()
}

/// A `no-cache` or `no-store` GET of a key whose rules turn read caching off removes the cached
/// copy when it comes from the bucket's recorded origin, as the main read-cache gate does, and
/// removes nothing when it comes from another origin: the main gate's origin guard runs before
/// its removal, so one origin's traffic never evicts another's cache. Each case runs on its own
/// proxy: origin A caches the object and is served it as a HIT, a rule turns read caching off
/// for it, then the case's read is sent. Red where the `no-cache` arm removed the copy before
/// its origin guard, and, for origin A's two removals, where no bypass-header read removed it.
#[tokio::test]
async fn a_rule_off_bypass_header_read_removes_the_copy_only_from_the_recorded_origin() {
    // Held for the whole body: the origin B reads must not perturb another test's counters.
    let _serialised = COUNTER_LOCK.lock().await;
    let cases: [(&str, &str, &str, &str, &[u8]); 4] = [
        ("origin B no-cache", ORIGIN_B, AUTH_B, "no-cache", BODY_B),
        ("origin B no-store", ORIGIN_B, AUTH_B, "no-store", BODY_B),
        ("origin A no-cache", ORIGIN_A, AUTH_A, "no-cache", BODY_A),
        ("origin A no-store", ORIGIN_A, AUTH_A, "no-store", BODY_A),
    ];
    let mut results = Vec::new();
    for (what, host, auth, directive, own_body) in cases {
        let tmp = TempDir::new().unwrap();
        let config = test_config(tmp.path().to_path_buf());
        let (cache_manager, range_handler) = make_cache_infra(&config).await;
        let stub = Arc::new(
            StubS3Client::new()
                .with_response_for_authorization(AUTH_A, ok_body(BODY_A))
                .with_response_for_authorization(AUTH_B, ok_body(BODY_B)),
        );
        let server = spawn_proxy_server(
            Arc::clone(&config),
            Arc::clone(&cache_manager),
            range_handler,
            Arc::clone(&stub) as Arc<dyn S3ClientApi + Send + Sync>,
        )
        .await;
        let (status, _h, body) = proxy_get(server.addr, ORIGIN_A, &object_path(), AUTH_A).await;
        assert_eq!(
            (status, body.as_ref()),
            (StatusCode::OK, BODY_A),
            "fixture: origin A's first read ({})",
            what
        );
        common::wait_for_fill(&cache_manager, &expected_cache_key()).await;
        let (_s, headers, _b) = proxy_get(server.addr, ORIGIN_A, &object_path(), AUTH_A).await;
        let cached = object_files(tmp.path());
        assert_eq!(
            (x_cache(&headers), cached.is_empty()),
            (Some("HIT"), false),
            "fixture: origin A's entry is on the volume and a cache hit ({})",
            what
        );
        std::fs::write(
            tmp.path().join("cache_rules.json"),
            r#"{ "rules": [ { "pattern": "**/data.bin", "read_cache_enabled": false } ] }"#,
        )
        .expect("write cache_rules.json");
        let deadline = std::time::Instant::now() + Duration::from_secs(5);
        while cache_manager
            .resolve_settings(&expected_cache_key())
            .await
            .read_cache_enabled
        {
            assert!(
                std::time::Instant::now() < deadline,
                "apparatus: the rule turning read caching off never applied within 5 s"
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        let (status, _h, body) = proxy_request_with_headers(
            server.addr,
            host,
            &object_path(),
            auth,
            &[("cache-control", directive)],
        )
        .await;
        assert_eq!(
            (status, body.as_ref()),
            (StatusCode::OK, own_body),
            "fixture: the {} read was forwarded to its own origin",
            what
        );
        let left = object_files(tmp.path());
        results.push((what, left == cached, left.is_empty()));
    }
    assert_eq!(
        results,
        vec![
            ("origin B no-cache", true, false),
            ("origin B no-store", true, false),
            ("origin A no-cache", false, true),
            ("origin A no-store", false, true),
        ],
        "(case, origin A's cached files unchanged, no cached file left) after the rule-off read"
    );
}

/// A reserved resource named in an access point or Multi-Region Access Point hostname reaches
/// the origin on every GET, HEAD and range GET and stores nothing, as in the virtual-hosted and
/// path-style forms. The cache namespace of these hosts ends in `-s3alias` or `.mrap`, so a test
/// of the namespace alone never sees the reserved suffix. The same holds for the path-style form
/// through the access point base domain, and for the S3 Object Lambda endpoint.
///
/// Each case sends a GET, a second GET once the first could have been stored, a HEAD and a range
/// GET. On a build that caches the host, the second GET, the HEAD and the range GET are answered
/// from the cache, so the origin count and `x-cache` fail.
///
/// Vacuity traps: each Multi-Region Access Point case asserts that the host's cache namespace
/// exists and does not end in the reserved suffix, so the fixture reaches the gap, and each
/// regional access point case that the host names no namespace, because a label ending in a
/// reserved suffix is not `<name>-<account id>`; the origin count, the range
/// body and the files naming the resource are asserted, with `x-cache` beside them, never a
/// counter alone.
///
/// The HEAD leg sends a second HEAD once the first could have stored its answer
/// (`head_listed_within`), so a HEAD served from a cached HEAD shows as a HIT, a recorded HEAD
/// and one HEAD fewer at the origin.
#[tokio::test]
async fn a_reserved_resource_in_an_access_point_host_is_forwarded_uncached() {
    let _serialised = COUNTER_LOCK.lock().await;
    const RANGE: &str = "bytes=0-3";
    const OUTPOSTS_ALIAS: &str = "my-ap-o01ac5d28a6a232904e8xz5w8ijx1qzlbp3i3kuse10--op-s3";
    const DIRECTORY_BUCKET: &str = "bkt--usw2-az1--x-s3";
    let reserved = [
        (OL_ALIAS, "--ol-s3"),
        (DIRECTORY_BUCKET, "--x-s3"),
        (OUTPOSTS_ALIAS, "--op-s3"),
        (TABLE_BUCKET, "--table-s3"),
    ];
    let object = format!("/{}", OBJECT_KEY);
    // (host, path, the name the stored files would carry, the reserved suffix the host hides)
    let mut cases: Vec<(String, String, String, Option<&str>)> = Vec::new();
    for (label, suffix) in reserved {
        for host in [
            format!("{}.s3-accesspoint.us-west-2.amazonaws.com", label),
            format!("{}.s3-accesspoint.dualstack.us-west-2.amazonaws.com", label),
            format!("{}.mrap.accesspoint.s3-global.amazonaws.com", label),
        ] {
            cases.push((host, object.clone(), label.to_string(), Some(suffix)));
        }
    }
    cases.push((
        "s3-accesspoint.us-west-2.amazonaws.com".to_string(),
        format!("/{}/{}", OL_ALIAS, OBJECT_KEY),
        OL_ALIAS.to_string(),
        None,
    ));
    cases.push((
        "my-olap-123456789012.s3-object-lambda.us-west-2.amazonaws.com".to_string(),
        object_path(),
        BUCKET.to_string(),
        None,
    ));
    cases.push((
        "s3-object-lambda.us-west-2.amazonaws.com".to_string(),
        object_path(),
        BUCKET.to_string(),
        None,
    ));
    let mut failures: Vec<String> = Vec::new();
    for (host, path, name, hidden_suffix) in cases {
        let key = CacheManager::generate_cache_key(&path, Some(&host));
        let refused_label = hidden_suffix.is_some() && host.contains(".s3-accesspoint.");
        assert!(
            refused_label || (key.starts_with(&name) && key.ends_with(OBJECT_KEY)),
            "fixture: `{}{}` keys as `{}`, not under `{}`",
            host,
            path,
            key,
            name
        );
        if refused_label {
            assert_eq!(
                s3_proxy::cache::host_cache_namespace(&host),
                None,
                "fixture: `{}` names no access point",
                host
            );
        } else if let Some(suffix) = hidden_suffix {
            let namespace = s3_proxy::cache::host_cache_namespace(&host)
                .expect("fixture: an access point host names a cache namespace");
            assert!(
                namespace.starts_with(&name) && !namespace.ends_with(suffix),
                "fixture: `{}`'s namespace `{}` must hide the suffix `{}`",
                host,
                namespace,
                suffix
            );
        }
        let tmp = TempDir::new().unwrap();
        let config = test_config(tmp.path().to_path_buf());
        let (cache_manager, range_handler) = make_cache_infra(&config).await;
        let stub = Arc::new(
            StubS3Client::new()
                .with_response_for_range(
                    RANGE,
                    StubResponse::with_status(StatusCode::PARTIAL_CONTENT)
                        .with_header("content-length", "4")
                        .with_header("content-range", format!("bytes 0-3/{}", BODY_A.len()))
                        .with_header("etag", "\"origin-marker-etag\"")
                        .with_header("last-modified", "Wed, 01 Jan 2025 00:00:00 GMT")
                        .with_header("content-type", "application/octet-stream")
                        .with_body(Bytes::copy_from_slice(&BODY_A[..4])),
                )
                .with_response_for_authorization(AUTH_A, ok_body(BODY_A)),
        );
        let server = spawn_proxy_server(
            Arc::clone(&config),
            Arc::clone(&cache_manager),
            range_handler,
            Arc::clone(&stub) as Arc<dyn S3ClientApi + Send + Sync>,
        )
        .await;
        let (status, _h, body) = proxy_get(server.addr, &host, &path, AUTH_A).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body.as_ref(), BODY_A);
        let filled = fill_listed_within(&cache_manager, &key, Duration::from_secs(3)).await;
        let (status, headers, body) = proxy_get(server.addr, &host, &path, AUTH_A).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body.as_ref(), BODY_A);
        let (head_status, head_headers, _b) =
            proxy_request(server.addr, "HEAD", &host, &path, AUTH_A).await;
        assert_eq!(head_status, StatusCode::OK);
        let head_stored = head_listed_within(&cache_manager, &key, Duration::from_secs(1)).await;
        let (head2_status, head2_headers, _b) =
            proxy_request(server.addr, "HEAD", &host, &path, AUTH_A).await;
        assert_eq!(head2_status, StatusCode::OK);
        let (range_status, range_headers, range_body) =
            proxy_request_with_headers(server.addr, &host, &path, AUTH_A, &[("range", RANGE)])
                .await;
        let origin_requests = stub.captured().len();
        let head_origin_requests = stub
            .captured()
            .iter()
            .filter(|r| r.method == hyper::Method::HEAD)
            .count();
        let stored = files_naming(tmp.path(), &name);
        let line = format!(
            "`{}{}`: fill listed {}, origin requests {} of 5 (HEAD {} of 2), GET x-cache {:?}, \
             HEAD x-cache {:?}, HEAD stored {}, second HEAD x-cache {:?}, range status {} body \
             {:?} x-cache {:?}, files naming `{}` {}",
            host,
            path,
            filled,
            origin_requests,
            head_origin_requests,
            x_cache(&headers),
            x_cache(&head_headers),
            head_stored,
            x_cache(&head2_headers),
            range_status,
            range_body,
            x_cache(&range_headers),
            name,
            stored.len()
        );
        eprintln!("CASE {}", line);
        if filled
            || origin_requests != 5
            || head_origin_requests != 2
            || head_stored
            || x_cache(&head2_headers) == Some("HIT")
            || !stored.is_empty()
            || range_status != StatusCode::PARTIAL_CONTENT
            || range_body.as_ref() != &BODY_A[..4]
            || x_cache(&headers) == Some("HIT")
            || x_cache(&head_headers) == Some("HIT")
            || x_cache(&range_headers) == Some("HIT")
        {
            failures.push(line);
        }
    }
    assert!(
        failures.is_empty(),
        "a reserved resource in any access point, Multi-Region Access Point or Object Lambda \
         host form must reach the origin on every GET, HEAD (a repeat HEAD included) and range \
         GET and store nothing: \
         {:#?}",
        failures
    );
}

/// A general purpose bucket whose name holds `.s3-accesspoint.` or ends in `.s3` or
/// `.s3.dualstack`, read through a virtual-hosted hostname, is a different resource at Amazon
/// S3 from the access point or bucket that hostname's labels also spell, under the same origin
/// identity. Neither is served the other's cached copy: once one is filled, and its HEAD
/// answer stored, the other's GET, range GET and HEAD return that host's own bytes and ETag,
/// in both orders, and its GET reaches S3 through its own host.
///
/// Red side (3.1.0's `src/cache.rs` extractors): the second host's GET, range GET and HEAD
/// are answered with the first host's bytes and ETag, and S3 is asked nothing through it.
/// Vacuity traps: for a fixture that never reaches the guard, both hosts are asserted
/// cacheable under one identity, so the origin marker cannot keep them apart, and the first
/// host's fill is asserted listed. For an adjacent value, the test asserts the bytes and ETag
/// each client receives and the requests S3 was sent through each host, not `x-cache` or a
/// counter.
#[tokio::test]
async fn a_bucket_named_like_an_access_point_is_never_served_its_copy() {
    let _serialised = COUNTER_LOCK.lock().await;
    const RANGE: &str = "bytes=0-3";
    const AP: &str = "foo-123456789012.s3-accesspoint.us-west-2.amazonaws.com";
    const LOGS: &str = "logs.s3.us-west-2.amazonaws.com";
    let pairs = [
        (
            "foo-123456789012.s3-accesspoint.s3.us-west-2.amazonaws.com",
            AP,
        ),
        (
            "foo-123456789012.s3-accesspoint.s3.dualstack.us-west-2.amazonaws.com",
            AP,
        ),
        (
            "foo-123456789012.s3-accesspoint.us-west-2.s3.amazonaws.com",
            AP,
        ),
        (
            "foo-123456789012.s3-accesspoint.x.s3.us-west-2.amazonaws.com",
            AP,
        ),
        ("logs.s3.s3.amazonaws.com", LOGS),
        ("logs.s3.dualstack.s3.amazonaws.com", LOGS),
    ];
    let object = format!("/{}", OBJECT_KEY);
    let mut failures: Vec<String> = Vec::new();
    for (one, other) in pairs {
        for (first, second) in [(one, other), (other, one)] {
            for host in [first, second] {
                assert_eq!(
                    origin_identity(host).as_deref(),
                    Some("amazonaws.com"),
                    "fixture: `{}` must be a cacheable S3 host under the partition identity",
                    host
                );
            }
            let tmp = TempDir::new().unwrap();
            let config = test_config(tmp.path().to_path_buf());
            let (cache_manager, range_handler) = make_cache_infra(&config).await;
            let (first_host, second_host) = (first.to_string(), second.to_string());
            let stub = Arc::new(StubS3Client::new().with_responder(move |ctx| {
                let (body, etag): (&[u8], &str) = if ctx.host == first_host {
                    (BODY_A, "\"etag-first-host\"")
                } else if ctx.host == second_host {
                    (BODY_B, "\"etag-second-host\"")
                } else {
                    return None;
                };
                let range = ctx
                    .headers
                    .get("range")
                    .or_else(|| ctx.headers.get("Range"));
                let response = match range.map(String::as_str) {
                    None => StubResponse::with_status(StatusCode::OK)
                        .with_header("content-length", body.len().to_string())
                        .with_body(Bytes::copy_from_slice(body)),
                    Some(RANGE) => StubResponse::with_status(StatusCode::PARTIAL_CONTENT)
                        .with_header("content-length", "4")
                        .with_header("content-range", format!("bytes 0-3/{}", body.len()))
                        .with_body(Bytes::copy_from_slice(&body[..4])),
                    Some(_) => return None,
                };
                Some(
                    response
                        .with_header("etag", etag)
                        .with_header("last-modified", "Wed, 01 Jan 2025 00:00:00 GMT")
                        .with_header("content-type", "application/octet-stream"),
                )
            }));
            let server = spawn_proxy_server(
                Arc::clone(&config),
                Arc::clone(&cache_manager),
                range_handler,
                Arc::clone(&stub) as Arc<dyn S3ClientApi + Send + Sync>,
            )
            .await;
            let first_key = CacheManager::generate_cache_key(&object, Some(first));
            let (status, _h, body) = proxy_get(server.addr, first, &object, AUTH_A).await;
            assert_eq!(status, StatusCode::OK, "fill GET through `{}`", first);
            assert_eq!(body.as_ref(), BODY_A, "fill GET through `{}`", first);
            assert!(
                fill_listed_within(&cache_manager, &first_key, Duration::from_secs(3)).await,
                "fixture: the GET through `{}` must fill `{}`",
                first,
                first_key
            );
            let (status, _h, _b) = proxy_request(server.addr, "HEAD", first, &object, AUTH_A).await;
            assert_eq!(status, StatusCode::OK, "HEAD through `{}`", first);
            let head_stored =
                head_listed_within(&cache_manager, &first_key, Duration::from_secs(2)).await;
            let (get_status, get_headers, get_body) =
                proxy_get(server.addr, second, &object, AUTH_A).await;
            let (range_status, range_headers, range_body) = proxy_request_with_headers(
                server.addr,
                second,
                &object,
                AUTH_A,
                &[("range", RANGE)],
            )
            .await;
            let (head_status, head_headers, _b) =
                proxy_request(server.addr, "HEAD", second, &object, AUTH_A).await;
            let etag = |h: &HeaderMap| {
                h.get("etag")
                    .and_then(|v| v.to_str().ok())
                    .unwrap_or("")
                    .to_string()
            };
            let asked = |host: &str| {
                stub.captured()
                    .iter()
                    .filter(|r| r.host == host)
                    .map(|r| {
                        format!(
                            "{}{}",
                            r.method,
                            if r.headers.contains_key("range") || r.headers.contains_key("Range") {
                                "+range"
                            } else {
                                ""
                            }
                        )
                    })
                    .collect::<Vec<_>>()
            };
            let second_asked = asked(second);
            let line = format!(
                "`{}` filled (HEAD stored {}), then `{}`: GET {} body {:?} etag {} x-cache {:?}; \
                 range {} body {:?} etag {} x-cache {:?}; HEAD {} etag {} x-cache {:?}; S3 asked \
                 through the first host {:?}, through the second {:?}",
                first,
                head_stored,
                second,
                get_status,
                String::from_utf8_lossy(&get_body),
                etag(&get_headers),
                x_cache(&get_headers),
                range_status,
                String::from_utf8_lossy(&range_body),
                etag(&range_headers),
                x_cache(&range_headers),
                head_status,
                etag(&head_headers),
                x_cache(&head_headers),
                asked(first),
                second_asked
            );
            eprintln!("CASE {}", line);
            if get_status != StatusCode::OK
                || get_body.as_ref() != BODY_B
                || etag(&get_headers) != "\"etag-second-host\""
                || range_status != StatusCode::PARTIAL_CONTENT
                || range_body.as_ref() != &BODY_B[..4]
                || etag(&range_headers) != "\"etag-second-host\""
                || head_status != StatusCode::OK
                || etag(&head_headers) != "\"etag-second-host\""
                || !second_asked.iter().any(|r| r == "GET")
            {
                failures.push(line);
            }
        }
    }
    assert!(
        failures.is_empty(),
        "a bucket whose virtual-hosted hostname also spells an access point or another bucket \
         must be served its own object, never the other resource's cached copy: {:#?}",
        failures
    );
}
/// A fresh proxy whose stub answers `AUTH_A` and every unsigned request with `BODY_A`.
async fn s3_compatible_proxy() -> CountingProxy {
    let tmp = TempDir::new().unwrap();
    let config = test_config(tmp.path().to_path_buf());
    let (cache_manager, range_handler) = make_cache_infra(&config).await;
    let stub = Arc::new(
        StubS3Client::new()
            .with_response_for_authorization(AUTH_A, ok_body(BODY_A))
            .with_default(ok_body(BODY_A)),
    );
    let server = spawn_proxy_server(
        Arc::clone(&config),
        Arc::clone(&cache_manager),
        range_handler,
        Arc::clone(&stub) as Arc<dyn S3ClientApi + Send + Sync>,
    )
    .await;
    CountingProxy {
        tmp,
        server,
        stub,
        cache_manager,
    }
}

/// On an S3-compatible origin, `<host>.` and `<host>` are one origin and one cache key. A DELETE
/// through either spelling removes the copy cached through the other, the write-side origin
/// verdict that every write arm (PUT, CopyObject, CompleteMultipartUpload, DeleteObjects and
/// DELETE) settles its keys under matches for either spelling, a first request
/// through the dotted host records the origin without the dot, and a marker an earlier release
/// recorded with the dot still matches. Before the fix the dotted host had its own identity, so
/// its write met an origin mismatch and invalidated nothing, leaving the replaced object served
/// until `get_ttl`, and its first request bound the bucket to the dotted spelling.
///
/// Vacuity traps: each write case first asserts the read host holds a cached entry served as a
/// HIT and the write reached the origin successfully, so there is an entry to settle and an
/// invalidation to run; what the volume holds and what the next GET receives are asserted, never
/// a counter. The claim cases assert the marker's recorded origin and the second GET's `x-cache`
/// and origin count.
#[tokio::test]
async fn a_trailing_dot_s3_compatible_host_is_one_origin_and_one_key() {
    let _serialised = COUNTER_LOCK.lock().await;
    let dotted = format!("{}.", ORIGIN_A);
    assert_eq!(
        CacheManager::generate_cache_key(&object_path(), Some(&dotted)),
        CacheManager::generate_cache_key(&object_path(), Some(ORIGIN_A)),
        "fixture: both spellings key the same entry"
    );
    let mut failures: Vec<String> = Vec::new();
    // An unsigned PUT is forwarded over the network in this fixture, not to the stub, so the
    // DELETE is the write sent end to end; the verdict block below covers the other arms.
    for (read_host, write_host, method) in [
        (ORIGIN_A, dotted.as_str(), "DELETE"),
        (dotted.as_str(), ORIGIN_A, "DELETE"),
    ] {
        let p = s3_compatible_proxy().await;
        let (_s, _h, body) = proxy_get(p.server.addr, read_host, &object_path(), AUTH_A).await;
        assert_eq!(body.as_ref(), BODY_A);
        common::wait_for_fill(&p.cache_manager, &expected_cache_key()).await;
        let (_s, headers, _b) = proxy_get(p.server.addr, read_host, &object_path(), AUTH_A).await;
        assert_eq!(
            x_cache(&headers),
            Some("HIT"),
            "fixture: `{}` holds a cached entry",
            read_host
        );
        assert!(
            !cache_files(p.tmp.path()).is_empty(),
            "fixture: cached files exist"
        );
        let (status, _h, _b) =
            unsigned_request(p.server.addr, method, write_host, &object_path()).await;
        assert!(
            status.is_success(),
            "fixture: the {} through `{}` must reach the origin successfully, got {}",
            method,
            write_host,
            status
        );
        let left = cache_files(p.tmp.path());
        let (_s, headers, body) = proxy_get(p.server.addr, read_host, &object_path(), AUTH_A).await;
        let served_superseded = x_cache(&headers) == Some("HIT") && body.as_ref() == BODY_A;
        let line = format!(
            "{} through `{}` after a fill through `{}`: files left {:?}, next GET x-cache {:?} \
             body {} bytes",
            method,
            write_host,
            read_host,
            left,
            x_cache(&headers),
            body.len()
        );
        eprintln!("CASE {}", line);
        if served_superseded || !left.is_empty() {
            failures.push(line);
        }
    }
    // The verdict a write through either spelling settles its keys under, once the other has
    // cached the bucket: a mismatch skips the invalidation on every write arm.
    for (read_host, write_host) in [(ORIGIN_A, dotted.as_str()), (dotted.as_str(), ORIGIN_A)] {
        let p = s3_compatible_proxy().await;
        let (_s, _h, body) = proxy_get(p.server.addr, read_host, &object_path(), AUTH_A).await;
        assert_eq!(body.as_ref(), BODY_A);
        common::wait_for_fill(&p.cache_manager, &expected_cache_key()).await;
        let verdict = p
            .cache_manager
            .origin_verdict(&expected_cache_key(), write_host)
            .await;
        let line = format!(
            "write verdict through `{}` after a fill through `{}`: {:?}",
            write_host, read_host, verdict
        );
        eprintln!("CASE {}", line);
        if verdict != s3_proxy::origin_identity::OriginVerdict::Matches {
            failures.push(line);
        }
    }
    // A first request through the dotted host records the origin without the dot, and the host
    // without the dot is then served the entry it filled.
    {
        let p = s3_compatible_proxy().await;
        let (_s, _h, body) = proxy_get(p.server.addr, &dotted, &object_path(), AUTH_A).await;
        assert_eq!(body.as_ref(), BODY_A);
        let filled = fill_listed_within(
            &p.cache_manager,
            &expected_cache_key(),
            Duration::from_secs(3),
        )
        .await;
        let marker = std::fs::read_to_string(marker_file(p.tmp.path())).unwrap_or_default();
        let (_s, headers, body) = proxy_get(p.server.addr, ORIGIN_A, &object_path(), AUTH_A).await;
        assert_eq!(body.as_ref(), BODY_A);
        let origin_requests = p.stub.captured().len();
        let line = format!(
            "first GET through `{}`, then `{}`: fill listed {}, marker {:?}, second GET x-cache \
             {:?}, origin requests {} of 1",
            dotted,
            ORIGIN_A,
            filled,
            marker,
            x_cache(&headers),
            origin_requests
        );
        eprintln!("CASE {}", line);
        if !marker.contains(&format!("\"origin\":\"{}\"", ORIGIN_A))
            || x_cache(&headers) != Some("HIT")
            || origin_requests != 1
        {
            failures.push(line);
        }
    }
    // A marker recorded through the dotted host by an earlier release matches the host without
    // the dot, so an upgrade does not leave the bucket uncached.
    {
        let p = s3_compatible_proxy().await;
        let marker = marker_file(p.tmp.path());
        std::fs::create_dir_all(marker.parent().unwrap()).unwrap();
        std::fs::write(
            &marker,
            format!("{{\"schema\":1,\"origin\":\"{}\"}}", dotted),
        )
        .unwrap();
        let (_s, _h, body) = proxy_get(p.server.addr, ORIGIN_A, &object_path(), AUTH_A).await;
        assert_eq!(body.as_ref(), BODY_A);
        let filled = fill_listed_within(
            &p.cache_manager,
            &expected_cache_key(),
            Duration::from_secs(3),
        )
        .await;
        let (_s, headers, body) = proxy_get(p.server.addr, ORIGIN_A, &object_path(), AUTH_A).await;
        assert_eq!(body.as_ref(), BODY_A);
        let origin_requests = p.stub.captured().len();
        let line = format!(
            "two GETs through `{}` under a marker recording `{}`: fill listed {}, second GET \
             x-cache {:?}, origin requests {} of 1",
            ORIGIN_A,
            dotted,
            filled,
            x_cache(&headers),
            origin_requests
        );
        eprintln!("CASE {}", line);
        if !filled || x_cache(&headers) != Some("HIT") || origin_requests != 1 {
            failures.push(line);
        }
    }
    assert!(
        failures.is_empty(),
        "`{}` and `{}` must be one origin and one cache key: {:#?}",
        ORIGIN_A,
        dotted,
        failures
    );
}

/// Same-named access points in two Regions of one account are two resources, and both hosts key
/// under `<name>-<account id>-s3alias` with one origin identity. Neither is served the other's
/// cached copy: once one is filled, and its HEAD answer stored, the other's GET, range GET and
/// HEAD return that host's own bytes and ETag, in both orders, and reach S3 through its own host.
/// The dualstack and plain hosts of one Region still share one entry. A host that names the
/// namespace without being that access point's host (a path-style bucket, an alias bucket
/// host, or an access point label that is not `<name>-<account id>`, such as `<x>-s3alias`) is
/// never served the cached copy either.
///
/// Red side (the `src/` before this fix): every "own" case's second host is answered with the first
/// host's bytes and ETag, and S3 is asked nothing through it.
/// Vacuity traps: for a fixture that never reaches the guard, each pair is asserted to share one
/// cache key (except the `-s3alias` label, whose key differs once the label is refused) and the
/// first host to be cacheable under the partition identity, so the origin marker cannot keep
/// them apart, and the first host's fill is asserted listed. For an adjacent value, the test
/// asserts the bytes and ETag each client receives and the requests S3 was sent through each
/// host, not `x-cache` or a counter.
#[tokio::test]
async fn an_access_point_is_never_served_another_regions_or_hosts_copy() {
    let _serialised = COUNTER_LOCK.lock().await;
    const RANGE: &str = "bytes=0-3";
    const WEST: &str = "foo-123456789012.s3-accesspoint.us-west-2.amazonaws.com";
    const WEST_DS: &str = "foo-123456789012.s3-accesspoint.dualstack.us-west-2.amazonaws.com";
    const EU: &str = "foo-123456789012.s3-accesspoint.eu-west-1.amazonaws.com";
    const EU_DS: &str = "foo-123456789012.s3-accesspoint.dualstack.eu-west-1.amazonaws.com";
    let object = format!("/{}", OBJECT_KEY);
    let ns_object = format!("/foo-123456789012-s3alias/{}", OBJECT_KEY);
    // (first host, its path, second host, its path, S3 resolves both to one resource,
    // both directions, the pair shares one cache key)
    let cases: Vec<(&str, String, &str, String, bool, bool, bool)> = vec![
        (WEST, object.clone(), EU, object.clone(), false, true, true),
        (
            WEST_DS,
            object.clone(),
            EU_DS,
            object.clone(),
            false,
            true,
            true,
        ),
        (
            WEST,
            object.clone(),
            EU_DS,
            object.clone(),
            false,
            true,
            true,
        ),
        (
            WEST,
            object.clone(),
            WEST_DS,
            object.clone(),
            true,
            true,
            true,
        ),
        (
            WEST,
            object.clone(),
            "s3.us-west-2.amazonaws.com",
            ns_object.clone(),
            false,
            false,
            true,
        ),
        (
            WEST,
            object.clone(),
            "s3-accesspoint.eu-west-1.amazonaws.com",
            ns_object.clone(),
            false,
            false,
            true,
        ),
        (
            WEST,
            object.clone(),
            "foo-123456789012-s3alias.s3.us-west-2.amazonaws.com",
            object.clone(),
            false,
            false,
            true,
        ),
        (
            "x-s3alias.s3.us-west-2.amazonaws.com",
            object.clone(),
            "x-s3alias.s3-accesspoint.us-west-2.amazonaws.com",
            object.clone(),
            false,
            false,
            false,
        ),
    ];
    let mut failures: Vec<String> = Vec::new();
    for (one, one_path, other, other_path, same_resource, both_orders, same_key) in cases {
        let mut orders = vec![(one, one_path.clone(), other, other_path.clone())];
        if both_orders {
            orders.push((other, other_path.clone(), one, one_path.clone()));
        }
        for (first, first_path, second, second_path) in orders {
            assert_eq!(
                origin_identity(first).as_deref(),
                Some("amazonaws.com"),
                "fixture: `{}` must be a cacheable S3 host under the partition identity",
                first
            );
            let first_key = CacheManager::generate_cache_key(&first_path, Some(first));
            if same_key {
                assert_eq!(
                    CacheManager::generate_cache_key(&second_path, Some(second)),
                    first_key,
                    "fixture: `{}{}` and `{}{}` must share one cache key",
                    first,
                    first_path,
                    second,
                    second_path
                );
            }
            let tmp = TempDir::new().unwrap();
            let config = test_config(tmp.path().to_path_buf());
            let (cache_manager, range_handler) = make_cache_infra(&config).await;
            let (first_host, second_host) = (first.to_string(), second.to_string());
            let stub = Arc::new(StubS3Client::new().with_responder(move |ctx| {
                let (body, etag): (&[u8], &str) = if ctx.host == first_host {
                    (BODY_A, "\"etag-first-host\"")
                } else if ctx.host == second_host {
                    (BODY_B, "\"etag-second-host\"")
                } else {
                    return None;
                };
                let range = ctx
                    .headers
                    .get("range")
                    .or_else(|| ctx.headers.get("Range"));
                let response = match range.map(String::as_str) {
                    None => StubResponse::with_status(StatusCode::OK)
                        .with_header("content-length", body.len().to_string())
                        .with_body(Bytes::copy_from_slice(body)),
                    Some(RANGE) => StubResponse::with_status(StatusCode::PARTIAL_CONTENT)
                        .with_header("content-length", "4")
                        .with_header("content-range", format!("bytes 0-3/{}", body.len()))
                        .with_body(Bytes::copy_from_slice(&body[..4])),
                    Some(_) => return None,
                };
                Some(
                    response
                        .with_header("etag", etag)
                        .with_header("last-modified", "Wed, 01 Jan 2025 00:00:00 GMT")
                        .with_header("content-type", "application/octet-stream"),
                )
            }));
            let server = spawn_proxy_server(
                Arc::clone(&config),
                Arc::clone(&cache_manager),
                range_handler,
                Arc::clone(&stub) as Arc<dyn S3ClientApi + Send + Sync>,
            )
            .await;
            let (status, _h, body) = proxy_get(server.addr, first, &first_path, AUTH_A).await;
            assert_eq!(status, StatusCode::OK, "fill GET through `{}`", first);
            assert_eq!(body.as_ref(), BODY_A, "fill GET through `{}`", first);
            assert!(
                fill_listed_within(&cache_manager, &first_key, Duration::from_secs(3)).await,
                "fixture: the GET through `{}` must fill `{}`",
                first,
                first_key
            );
            let (status, _h, _b) =
                proxy_request(server.addr, "HEAD", first, &first_path, AUTH_A).await;
            assert_eq!(status, StatusCode::OK, "HEAD through `{}`", first);
            let head_stored =
                head_listed_within(&cache_manager, &first_key, Duration::from_secs(2)).await;
            let (get_status, get_headers, get_body) =
                proxy_get(server.addr, second, &second_path, AUTH_A).await;
            let (range_status, range_headers, range_body) = proxy_request_with_headers(
                server.addr,
                second,
                &second_path,
                AUTH_A,
                &[("range", RANGE)],
            )
            .await;
            let (head_status, head_headers, _b) =
                proxy_request(server.addr, "HEAD", second, &second_path, AUTH_A).await;
            let etag = |h: &HeaderMap| {
                h.get("etag")
                    .and_then(|v| v.to_str().ok())
                    .unwrap_or("")
                    .to_string()
            };
            let asked = |host: &str| {
                stub.captured()
                    .iter()
                    .filter(|r| r.host == host)
                    .map(|r| {
                        format!(
                            "{}{}",
                            r.method,
                            if r.headers.contains_key("range") || r.headers.contains_key("Range") {
                                "+range"
                            } else {
                                ""
                            }
                        )
                    })
                    .collect::<Vec<_>>()
            };
            let second_asked = asked(second);
            let line = format!(
                "`{}{}` filled (HEAD stored {}), then `{}{}` (one resource: {}): GET {} body {:?} \
                 etag {} x-cache {:?}; range {} body {:?} etag {} x-cache {:?}; HEAD {} etag {} \
                 x-cache {:?}; S3 asked through the first host {:?}, through the second {:?}",
                first,
                first_path,
                head_stored,
                second,
                second_path,
                same_resource,
                get_status,
                String::from_utf8_lossy(&get_body),
                etag(&get_headers),
                x_cache(&get_headers),
                range_status,
                String::from_utf8_lossy(&range_body),
                etag(&range_headers),
                x_cache(&range_headers),
                head_status,
                etag(&head_headers),
                x_cache(&head_headers),
                asked(first),
                second_asked
            );
            eprintln!("CASE {}", line);
            let (want_body, want_etag): (&[u8], &str) = if same_resource {
                (BODY_A, "\"etag-first-host\"")
            } else {
                (BODY_B, "\"etag-second-host\"")
            };
            let reached_s3 = second_asked.iter().any(|r| r == "GET");
            if get_status != StatusCode::OK
                || get_body.as_ref() != want_body
                || etag(&get_headers) != want_etag
                || range_status != StatusCode::PARTIAL_CONTENT
                || range_body.as_ref() != &want_body[..4]
                || etag(&range_headers) != want_etag
                || head_status != StatusCode::OK
                || etag(&head_headers) != want_etag
                || reached_s3 == same_resource
            {
                failures.push(line);
            }
        }
    }
    assert!(
        failures.is_empty(),
        "an access point must be served its own object, never the copy cached through another \
         Region's access point of the same name or through a host that does not name it, and \
         its dualstack and plain hosts must share one entry: {:#?}",
        failures
    );
}

/// A write through a same-named access point in another Region still invalidates the key the
/// two share, so a proxy that does not read the region marker never keeps serving the replaced
/// copy from it. Here, after a fill through the `us-west-2` host, a DELETE through the
/// `eu-west-1` host that S3 acknowledges leaves the `us-west-2` host's next GET a miss that S3
/// answers.
///
/// Red side: with `OriginVerdict::invalidates_writes` false for `RegionMismatch` the second GET
/// is served from the cache and S3 is asked one GET through the first host.
/// Vacuity traps: the fill is asserted listed before the DELETE, so the DELETE has an entry to
/// remove; and the test reads the GETs S3 was sent through the first host, not a counter.
#[tokio::test]
async fn a_delete_through_another_regions_access_point_invalidates_the_shared_key() {
    let _serialised = COUNTER_LOCK.lock().await;
    const WEST: &str = "foo-123456789012.s3-accesspoint.us-west-2.amazonaws.com";
    const EU: &str = "foo-123456789012.s3-accesspoint.eu-west-1.amazonaws.com";
    let object = format!("/{}", OBJECT_KEY);
    let tmp = TempDir::new().unwrap();
    let config = test_config(tmp.path().to_path_buf());
    let (cache_manager, range_handler) = make_cache_infra(&config).await;
    let stub = Arc::new(StubS3Client::new().with_responder(|ctx| {
        if ctx.method == "DELETE" {
            return Some(StubResponse::with_status(StatusCode::NO_CONTENT));
        }
        Some(
            StubResponse::with_status(StatusCode::OK)
                .with_header("content-length", BODY_A.len().to_string())
                .with_header("etag", "\"etag-a\"")
                .with_header("last-modified", "Wed, 01 Jan 2025 00:00:00 GMT")
                .with_body(Bytes::copy_from_slice(BODY_A)),
        )
    }));
    let server = spawn_proxy_server(
        Arc::clone(&config),
        Arc::clone(&cache_manager),
        range_handler,
        Arc::clone(&stub) as Arc<dyn S3ClientApi + Send + Sync>,
    )
    .await;
    let key = CacheManager::generate_cache_key(&object, Some(WEST));
    assert_eq!(
        CacheManager::generate_cache_key(&object, Some(EU)),
        key,
        "fixture: the two Regions' hosts share one cache key"
    );
    let (status, _h, _b) = proxy_get(server.addr, WEST, &object, AUTH_A).await;
    assert_eq!(status, StatusCode::OK, "fill GET");
    assert!(
        fill_listed_within(&cache_manager, &key, Duration::from_secs(3)).await,
        "fixture: the GET through `{}` must fill `{}`",
        WEST,
        key
    );
    let (status, _h, _b) = unsigned_request(server.addr, "DELETE", EU, &object).await;
    assert!(
        status.is_success(),
        "fixture: the DELETE through `{}` must reach S3 successfully, got {}",
        EU,
        status
    );
    let (status, _h, body) = proxy_get(server.addr, WEST, &object, AUTH_A).await;
    assert_eq!(status, StatusCode::OK, "second GET");
    assert_eq!(body.as_ref(), BODY_A, "second GET body");
    let west_gets = stub
        .captured()
        .iter()
        .filter(|r| r.host == WEST && r.method == "GET")
        .count();
    assert_eq!(
        west_gets, 2,
        "the DELETE through `{}` must invalidate the key it shares with `{}`, so the second GET \
         reaches S3",
        EU, WEST
    );
}

/// A region claim that cannot be written fails closed. Proxy A's first request through the
/// `us-west-2` host cannot stage `_region.json` (a directory sits at its temp name), so A
/// forwards it uncached and binds the namespace to no Region. Proxy B, sharing the volume, then
/// claims `eu-west-1`. B's GET through the `eu-west-1` host gets that host's own bytes, and A's
/// next GET through the `us-west-2` host reaches S3 again.
///
/// Red side (the `src/` before the fix, where a failed region claim bound the namespace to
/// A's Region in A's memory only): A fills the shared key from `us-west-2`, B serves that copy to
/// the `eu-west-1` client, and A answers its second GET from the cache.
/// Vacuity traps: for a fixture that never reaches the failure path, the test asserts that the
/// two hosts share one cache key, that no `_region.json` exists after A's GET, and that B's claim
/// then records `eu-west-1`. For an adjacent value, it asserts the bytes and ETag each client
/// receives and the GETs S3 was sent through each host, not `x-cache` or a counter.
#[tokio::test]
async fn a_region_claim_that_cannot_be_written_forwards_uncached_and_binds_nothing() {
    let _serialised = COUNTER_LOCK.lock().await;
    const WEST: &str = "foo-123456789012.s3-accesspoint.us-west-2.amazonaws.com";
    const EU: &str = "foo-123456789012.s3-accesspoint.eu-west-1.amazonaws.com";
    const NAMESPACE: &str = "foo-123456789012-s3alias";
    let object = format!("/{}", OBJECT_KEY);
    let key = CacheManager::generate_cache_key(&object, Some(WEST));
    assert_eq!(
        CacheManager::generate_cache_key(&object, Some(EU)),
        key,
        "fixture: the two Regions' hosts share one cache key"
    );
    let tmp = TempDir::new().unwrap();
    let config = test_config(tmp.path().to_path_buf());
    let (cache_a, range_a) = make_cache_infra(&config).await;
    let (cache_b, range_b) = make_cache_infra(&config).await;
    let stub = Arc::new(StubS3Client::new().with_responder(|ctx| {
        let (body, etag): (&[u8], &str) = if ctx.host == WEST {
            (BODY_A, "\"etag-us-west-2\"")
        } else if ctx.host == EU {
            (BODY_B, "\"etag-eu-west-1\"")
        } else {
            return None;
        };
        Some(
            StubResponse::with_status(StatusCode::OK)
                .with_header("content-length", body.len().to_string())
                .with_header("etag", etag)
                .with_header("last-modified", "Wed, 01 Jan 2025 00:00:00 GMT")
                .with_header("content-type", "application/octet-stream")
                .with_body(Bytes::copy_from_slice(body)),
        )
    }));
    let server_a = spawn_proxy_server(
        Arc::clone(&config),
        Arc::clone(&cache_a),
        range_a,
        Arc::clone(&stub) as Arc<dyn S3ClientApi + Send + Sync>,
    )
    .await;
    let server_b = spawn_proxy_server(
        Arc::clone(&config),
        Arc::clone(&cache_b),
        range_b,
        Arc::clone(&stub) as Arc<dyn S3ClientApi + Send + Sync>,
    )
    .await;
    // The claim stages `_region.json.tmp.<hostname>.<pid>`; a directory there fails the stage.
    let namespace_dir = tmp.path().join("metadata").join(NAMESPACE);
    let blocker = namespace_dir.join(format!(
        "_region.json.tmp.{}.{}",
        gethostname::gethostname().to_string_lossy(),
        std::process::id()
    ));
    std::fs::create_dir_all(&blocker).unwrap();
    let (status, _h, body) = proxy_get(server_a.addr, WEST, &object, AUTH_A).await;
    assert_eq!(status, StatusCode::OK, "A's first GET through `{}`", WEST);
    assert_eq!(body.as_ref(), BODY_A, "A's first GET through `{}`", WEST);
    assert!(
        !namespace_dir.join("_region.json").exists(),
        "fixture: A's region claim must fail, leaving no `_region.json`"
    );
    let a_filled = fill_listed_within(&cache_a, &key, Duration::from_secs(3)).await;
    std::fs::remove_dir(&blocker).unwrap();
    let (eu_status, eu_headers, eu_body) = proxy_get(server_b.addr, EU, &object, AUTH_A).await;
    let recorded = std::fs::read_to_string(namespace_dir.join("_region.json")).unwrap_or_default();
    assert!(
        recorded.contains("eu-west-1"),
        "fixture: B's claim must record `eu-west-1`, recorded {:?}",
        recorded
    );
    let (west_status, west_headers, west_body) =
        proxy_get(server_a.addr, WEST, &object, AUTH_A).await;
    let etag = |h: &HeaderMap| {
        h.get("etag")
            .and_then(|v| v.to_str().ok())
            .unwrap_or("")
            .to_string()
    };
    let gets = |host: &str| {
        stub.captured()
            .iter()
            .filter(|r| r.host == host && r.method == "GET")
            .count()
    };
    let line = format!(
        "A's first GET through `{}` filled the shared key: {}; B through `{}`: {} body {:?} etag \
         {} x-cache {:?}; A again through `{}`: {} body {:?} etag {} x-cache {:?}; S3 GETs \
         through `{}` {}, through `{}` {}",
        WEST,
        a_filled,
        EU,
        eu_status,
        String::from_utf8_lossy(&eu_body),
        etag(&eu_headers),
        x_cache(&eu_headers),
        WEST,
        west_status,
        String::from_utf8_lossy(&west_body),
        etag(&west_headers),
        x_cache(&west_headers),
        WEST,
        gets(WEST),
        EU,
        gets(EU)
    );
    eprintln!("CASE {}", line);
    assert!(
        eu_status == StatusCode::OK
            && eu_body.as_ref() == BODY_B
            && etag(&eu_headers) == "\"etag-eu-west-1\""
            && west_status == StatusCode::OK
            && west_body.as_ref() == BODY_A
            && etag(&west_headers) == "\"etag-us-west-2\""
            && gets(EU) == 1
            && gets(WEST) == 2,
        "a region claim that cannot be written must bind the namespace to no Region, so each \
         Region's client gets its own access point's object from S3: {}",
        line
    );
}
