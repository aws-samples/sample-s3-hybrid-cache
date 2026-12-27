//! S3 Client Module
//!
//! Provides HTTPS client functionality for communicating with S3 endpoints
//! using connection pooling, load balancing, and intelligent error handling.

use crate::cache_types::CacheMetadata;
use crate::config::ConnectionPoolConfig;
use crate::connection_pool::{ConnectionPoolManager, IpHealthTracker};
use crate::https_connector::{retire_if_over_max_lifetime, CustomHttpsConnector};
use crate::tls_trust_store;
use crate::upstream_overrides::UpstreamOverrides;
use crate::{ProxyError, Result, UpstreamSendFailureKind};
use async_trait::async_trait;
use bytes::Bytes;
use http_body_util::{BodyExt, Full};
use hyper::body::Incoming;
use hyper::{Method, Request, StatusCode, Uri};
use hyper_util::client::legacy::connect::{capture_connection, CaptureConnection};
use hyper_util::client::legacy::Client;
use hyper_util::rt::TokioExecutor;
use std::collections::HashMap;
use std::net::IpAddr;
use std::sync::Arc;
use std::time::{Duration, Instant, SystemTime};
use tracing::{debug, info, warn};

/// S3 client with Hyper connection pooling support
pub struct S3Client {
    client: Client<CustomHttpsConnector, Full<Bytes>>,
    /// Client that keeps no idle connections, used for the single retry after a
    /// pooled connection was lost mid-request. A retry on `client` would be handed
    /// the next idle connection, which can be just as stale (checkout is newest
    /// first), so the retry dials a new one instead.
    fresh_client: Client<CustomHttpsConnector, Full<Bytes>>,
    pool_manager: Arc<tokio::sync::RwLock<ConnectionPoolManager>>,
    request_timeout: Duration,
    /// How long a buffered response body may send nothing between frames
    /// (`connection_pool.upstream_idle_timeout`). See `collect_body_within_idle`.
    upstream_idle_timeout: Duration,
    keepalive_enabled: bool,
    ip_distribution_enabled: bool,
    metrics_manager:
        Arc<tokio::sync::RwLock<Option<Arc<tokio::sync::RwLock<crate::metrics::MetricsManager>>>>>,
    health_tracker: Arc<IpHealthTracker>,

    /// Per-destination upstream transport overrides, parsed once at construction
    /// and shared (via `Arc`) with the `CustomHttpsConnector`. Held here so the
    /// IP-distribution rewrite can be skipped for matched targets (task 4.2).
    upstream_overrides: Arc<UpstreamOverrides>,
    /// In-flight buffered-byte ledger. A buffered fetch (`allow_streaming == false`) whose
    /// caller holds a reservation covering the range it requests sets `body_reserved_by_caller`,
    /// and the client reserves only what the body holds past that range, until the bytes are
    /// dropped (`collect_buffered_body`). Every production buffered fetch but the hedge arm
    /// (`hedged_fetch`) does: its caller
    /// reserves before the request is sent and holds the reservation until the bytes have
    /// been sent to the client. Any other buffered fetch reserves its declared
    /// `Content-Length`, or each byte as it arrives when none is declared, while the body is
    /// collected, on the pinned and unpinned paths alike, and releases it when the collection
    /// returns (Requirement: IMA 4.5). Defaults to a
    /// disabled ledger when constructed via `S3Client::new` without an explicit ledger (see
    /// `with_inflight_ledger`), matching pre-feature behaviour.
    inflight_ledger: Arc<crate::inflight_ledger::InflightLedger>,
    /// Connector clone used only by `probe_unhealthy_ips` to dial an excluded IP
    /// directly. The connector handed to hyper is moved into the `Client`, and
    /// probing needs the same root store, override matcher, and pool manager to
    /// reproduce the live egress transport, so a clone is retained here.
    probe_connector: CustomHttpsConnector,
    /// Timeout applied to a single recovery probe (connect + TLS handshake).
    probe_timeout: Duration,
    /// Maximum age a pooled upstream connection may reach before it is retired
    /// (`connection_pool.max_lifetime`). Enforced at checkout, never mid-request
    /// — see `https_connector::retire_if_over_max_lifetime`.
    max_lifetime: Duration,
    /// Bounds on the signed-write path's waits on the upstream:
    /// `connection_timeout`, `upstream_write_idle_timeout` and the socket settings.
    upstream_timeouts: crate::signed_request_proxy::UpstreamTimeouts,
}

tokio::task_local! {
    /// Set by [`S3Client::forward_request`] when an attempt got as far as sending the
    /// request, inside a [`forward_noting_sent`] scope.
    static REQUEST_SENT: std::cell::Cell<bool>;
}

/// Whether `error` was raised after the request head went out (a timeout, a reset or
/// close while waiting, a failed body read). One raised before anything was sent (a
/// connect or resolve failure) did not reach S3.
pub(crate) fn request_may_have_reached_s3(error: &ProxyError) -> bool {
    matches!(
        error,
        ProxyError::TimeoutError(_)
            | ProxyError::HttpError(_)
            | ProxyError::UpstreamSendFailed {
                kind: crate::error::UpstreamSendFailureKind::ConnectionLost
                    | crate::error::UpstreamSendFailureKind::Other,
                ..
            }
    )
}

/// Forward `context` through `client` and report whether any attempt, retries included,
/// got as far as sending the request. The final result alone cannot say: a timed-out
/// attempt followed by a retry that could not connect returns the connect error.
pub(crate) async fn forward_noting_sent(
    client: &(dyn S3ClientApi + Send + Sync),
    context: S3RequestContext,
) -> (Result<S3Response>, bool) {
    REQUEST_SENT
        .scope(std::cell::Cell::new(false), async {
            let result = client.forward_request(context).await;
            let sent = REQUEST_SENT.with(|sent| sent.get());
            (result, sent)
        })
        .await
}

/// S3 request context for forwarding
#[derive(Debug, Clone)]
pub struct S3RequestContext {
    pub method: Method,
    pub uri: Uri,
    pub headers: HashMap<String, String>,
    pub body: Option<Bytes>,
    pub host: String,
    pub request_size: Option<u64>,
    pub operation_type: Option<String>,
    pub allow_streaming: bool, // If false, always buffer response
    /// `Some(n)`: the caller holds `n` bytes of in-flight ledger reservation for this fetch,
    /// taken before the request is sent, so `S3Client` reserves only what the buffered
    /// response body holds past `n` or the length of the range this request's `Range` header
    /// asks for, whichever is smaller, such as a `200` with the whole object
    /// (`S3Client::collect_buffered_body`). `None`: the caller holds none. Read only when
    /// `allow_streaming` is false.
    pub body_reserved_by_caller: Option<u64>,
}
/// S3 response body - either buffered or streaming
pub enum S3ResponseBody {
    /// Fully buffered response (for small responses, errors, metadata)
    Buffered(Bytes),
    /// Streaming response (for large responses to minimize latency and memory)
    Streaming(Incoming),
}

impl S3ResponseBody {
    /// Convert to buffered bytes, collecting a streaming body if necessary. The upstream may
    /// send nothing for at most `idle_timeout` between frames
    /// (`connection_pool.upstream_idle_timeout`, from [`S3ClientApi::upstream_idle_timeout`]);
    /// past that the collection fails with `TimeoutError`. See `collect_body_within_idle`.
    pub async fn into_bytes(self, idle_timeout: Duration) -> Result<Bytes> {
        match self {
            S3ResponseBody::Buffered(bytes) => Ok(bytes),
            S3ResponseBody::Streaming(body) => collect_body_within_idle(body, idle_timeout).await,
        }
    }

    /// [`Self::into_bytes`], but `Ok(None)` once the body holds more than `limit` bytes: a
    /// streamed body is read no further than the frame that passes the limit, so a caller that
    /// accounts for `limit` bytes never holds the rest.
    pub async fn into_bytes_at_most(
        self,
        idle_timeout: Duration,
        limit: u64,
    ) -> Result<Option<Bytes>> {
        match self {
            S3ResponseBody::Buffered(bytes) => Ok((bytes.len() as u64 <= limit).then_some(bytes)),
            S3ResponseBody::Streaming(body) => {
                let mut over_limit = false;
                let collected = collect_body_admitting(body, idle_timeout, |n| {
                    if n > limit {
                        over_limit = true;
                        return Err(ProxyError::HttpError(format!(
                            "response body passed {} bytes",
                            limit
                        )));
                    }
                    Ok(())
                })
                .await;
                match collected {
                    Ok(bytes) => Ok(Some(bytes)),
                    Err(_) if over_limit => Ok(None),
                    Err(e) => Err(e),
                }
            }
        }
    }

    /// Get bytes if already buffered, otherwise return None
    pub fn as_bytes(&self) -> Option<&Bytes> {
        match self {
            S3ResponseBody::Buffered(bytes) => Some(bytes),
            S3ResponseBody::Streaming(_) => None,
        }
    }
}

/// Collect `body` into one buffer. Fails with `TimeoutError` when the upstream sends no frame
/// for `idle_timeout` (`connection_pool.upstream_idle_timeout`), and with `HttpError` when the
/// body read fails.
///
/// The 30 s request timeout ends when the response head arrives, so without this an origin
/// that sends its head and then stops would hold the request, its concurrency permit, its
/// download-coordination slot and its connection until the client disconnected. The bound is
/// between frames, as `TeeStream`'s watchdog is on the streamed paths, so the same upstream
/// silence fails a buffered fetch and a streamed one alike, and a slow body that keeps moving
/// is never cut. `forward_request`'s ladder retries the `TimeoutError` like any other timeout.
pub(crate) async fn collect_body_within_idle<B>(body: B, idle_timeout: Duration) -> Result<Bytes>
where
    B: hyper::body::Body<Data = Bytes> + Unpin,
    B::Error: std::fmt::Display,
{
    collect_body_admitting(body, idle_timeout, |_| Ok(())).await
}
/// [`collect_body_within_idle`], calling `admit` with the number of bytes collected so far
/// after each data frame. An `Err` from `admit` ends the collection with that error.
async fn collect_body_admitting<B>(
    mut body: B,
    idle_timeout: Duration,
    mut admit: impl FnMut(u64) -> Result<()>,
) -> Result<Bytes>
where
    B: hyper::body::Body<Data = Bytes> + Unpin,
    B::Error: std::fmt::Display,
{
    let mut chunks: Vec<Bytes> = Vec::new();
    let mut collected: u64 = 0;
    loop {
        let frame = match tokio::time::timeout(idle_timeout, body.frame()).await {
            Err(_) => {
                return Err(ProxyError::TimeoutError(format!(
                    "Upstream sent no response body bytes for {:?} (connection_pool.upstream_idle_timeout)",
                    idle_timeout
                )))
            }
            Ok(None) => break,
            Ok(Some(Err(e))) => {
                return Err(ProxyError::HttpError(format!(
                    "Failed to read response body: {}",
                    e
                )))
            }
            Ok(Some(Ok(frame))) => frame,
        };
        if let Ok(data) = frame.into_data() {
            if !data.is_empty() {
                collected = collected.saturating_add(data.len() as u64);
                chunks.push(data);
                admit(collected)?;
            }
        }
    }
    Ok(match chunks.len() {
        0 => Bytes::new(),
        1 => chunks.pop().unwrap_or_default(),
        _ => {
            let mut joined = bytes::BytesMut::with_capacity(chunks.iter().map(Bytes::len).sum());
            for chunk in &chunks {
                joined.extend_from_slice(chunk);
            }
            joined.freeze()
        }
    })
}

/// The length of the range a `Range` header asks for, `bytes=A-B` or `bytes=-N`; 0 for any
/// other form, or none. A caller-reserved fetch is covered for at most this
/// (`S3Client::collect_buffered_body`).
fn requested_range_len(headers: &HashMap<String, String>) -> u64 {
    let Some(spec) = headers
        .iter()
        .find(|(name, _)| name.eq_ignore_ascii_case("range"))
        .and_then(|(_, value)| value.trim().strip_prefix("bytes="))
    else {
        return 0;
    };
    let Some((first, last)) = spec.split_once('-') else {
        return 0;
    };
    let (first, last) = (first.trim(), last.trim());
    if first.is_empty() {
        return last.parse().unwrap_or(0);
    }
    match (first.parse::<u64>(), last.parse::<u64>()) {
        (Ok(start), Ok(end)) if end >= start => (end - start).saturating_add(1),
        _ => 0,
    }
}
/// Collected bytes and the in-flight reservation of what they hold past the caller's range
/// (`S3Client::collect_buffered_body`). The reservation ends when the last `Bytes` sharing
/// them is dropped.
struct ReservedBytes {
    bytes: Bytes,
    _excess: crate::inflight_ledger::Reservation,
}
impl AsRef<[u8]> for ReservedBytes {
    fn as_ref(&self) -> &[u8] {
        &self.bytes
    }
}
/// S3 response from forwarded request
pub struct S3Response {
    pub status: StatusCode,
    pub headers: HashMap<String, String>,
    pub body: Option<S3ResponseBody>,
    pub request_duration: Duration,
}

/// Request retry configuration
#[derive(Debug, Clone)]
struct RetryConfig {
    pub max_retries: usize,
    pub initial_delay: Duration,
    pub max_delay: Duration,
    pub backoff_multiplier: f64,
}

impl Default for RetryConfig {
    fn default() -> Self {
        Self {
            max_retries: 3, // As per requirement 17.6 - limit retries to 3 attempts for GET requests
            initial_delay: Duration::from_millis(100), // As per requirement 17.1 - start at 100ms
            max_delay: Duration::from_secs(30), // As per requirement 17.1 - max 30 seconds
            backoff_multiplier: 2.0, // Exponential backoff
        }
    }
}

/// Trait abstraction over [`S3Client`] for dependency injection in tests.
///
/// This trait captures the subset of [`S3Client`] behaviour exercised by the HTTP
/// proxy (`forward_request`, metadata extraction, connection pool access, DNS
/// refresh, and metrics wiring). Production code constructs the concrete
/// [`S3Client`] and stores it as `Arc<dyn S3ClientApi + Send + Sync>`; tests can
/// implement a stub that records calls and returns canned responses without
/// opening real TLS connections to S3.
///
/// The trait is dyn-compatible via [`async_trait`] so it can live behind an
/// `Arc<dyn S3ClientApi>` trait object.
#[async_trait]
pub trait S3ClientApi: Send + Sync {
    /// Forward a request to S3 with connection pooling and retries.
    async fn forward_request(&self, context: S3RequestContext) -> Result<S3Response>;

    /// Forward a request to S3, optionally pinning the connection to a specific IP.
    ///
    /// When `pinned_ip` is `Some(ip)`, the URI authority is rewritten to dial that
    /// IP directly (skipping round-robin IP selection), while the `Host` header is
    /// preserved as the original hostname for SigV4 compatibility. When `None`,
    /// behaves identically to [`forward_request`](Self::forward_request).
    ///
    /// The default implementation ignores `pinned_ip` and delegates to
    /// `forward_request`, so existing test stubs compile unchanged.
    ///
    /// **Override behaviour on the concrete `S3Client`:** when the destination
    /// matches an `upstream_overrides` entry, `pinned_ip` is ignored entirely and
    /// the existing override path is taken (Req 4.3).
    async fn forward_request_pinned(
        &self,
        context: S3RequestContext,
        pinned_ip: Option<IpAddr>,
    ) -> Result<S3Response> {
        let _ = pinned_ip;
        self.forward_request(context).await
    }

    /// Extract a compact [`CacheMetadata`] record from an S3 response's headers.
    fn extract_metadata_from_response(&self, headers: &HashMap<String, String>) -> CacheMetadata;

    /// Extract a full [`crate::cache_types::ObjectMetadata`] record from an S3
    /// response's headers, preserving all cacheable response headers.
    fn extract_object_metadata_from_response(
        &self,
        headers: &HashMap<String, String>,
    ) -> crate::cache_types::ObjectMetadata;

    /// Access the shared connection pool manager. Used by signed PUT /
    /// multipart handlers that need to resolve a distributed IP for a host.
    fn get_connection_pool(
        &self,
    ) -> Arc<tokio::sync::RwLock<crate::connection_pool::ConnectionPoolManager>>;

    /// The parsed `connection_pool.upstream_overrides` matcher shared with the
    /// connector. The signed-write path resolves the upstream transport against
    /// this so PUT / multipart egress honours the same override as GET egress.
    /// Defaults to an empty matcher (no overrides → verified-TLS-on-443), which
    /// is the correct behaviour for test stubs that don't configure overrides.
    fn get_upstream_overrides(&self) -> Arc<UpstreamOverrides> {
        Arc::new(UpstreamOverrides::from_config(
            &std::collections::HashMap::new(),
        ))
    }

    /// The in-flight buffered-byte ledger consulted before buffering a
    /// response body when `allow_streaming == false` (Requirement IMA 4.5).
    /// Defaults to a disabled ledger, which is the correct behaviour for test
    /// stubs that don't configure a ceiling.
    fn get_inflight_ledger(&self) -> Arc<crate::inflight_ledger::InflightLedger> {
        Arc::new(crate::inflight_ledger::InflightLedger::disabled())
    }
    /// The bounds a signed-write attempt places on its waits on the upstream.
    /// Defaults to the configuration defaults, which is what test stubs want.
    fn upstream_timeouts(&self) -> crate::signed_request_proxy::UpstreamTimeouts {
        crate::signed_request_proxy::UpstreamTimeouts::default()
    }
    /// The per-address health tracker the GET path records into, so the signed-write
    /// path records its connect outcomes in the same place. `None`, the default,
    /// records nothing, which is what test stubs want.
    fn ip_health_tracker(&self) -> Option<Arc<crate::connection_pool::IpHealthTracker>> {
        None
    }
    /// How long a buffered response body may send nothing between frames
    /// (`connection_pool.upstream_idle_timeout`), for callers that collect a streaming body
    /// with [`S3ResponseBody::into_bytes`]. Defaults to the configuration default.
    fn upstream_idle_timeout(&self) -> Duration {
        crate::config::default_upstream_idle_timeout()
    }
    /// `connection_pool.ip_distribution_enabled`. With it off no distributor is refreshed
    /// and no excluded address is probed, so the signed-write path seeds none. Defaults to
    /// `true`, the configuration default.
    fn ip_distribution_enabled(&self) -> bool {
        true
    }

    /// Install the metrics manager reference used for connection keepalive and
    /// error-closure tracking.
    async fn set_metrics_manager(
        &self,
        metrics_manager: Arc<tokio::sync::RwLock<crate::metrics::MetricsManager>>,
    );

    /// Register an endpoint with the connection pool for DNS-based IP
    /// distribution and perform an immediate resolve.
    async fn register_endpoint(&self, endpoint: &str);

    /// Refresh DNS for all registered endpoints, preserving per-IP health
    /// exclusions so a refresh cannot short-circuit a recovery cooldown.
    async fn refresh_dns(&self) -> Result<()>;

    /// Probe excluded IPs whose cooldown has elapsed and re-admit those that
    /// respond, returning how many were re-admitted.
    ///
    /// Defaults to a no-op returning 0, which is correct for test stubs that have
    /// no connection pool or health tracker of their own.
    async fn probe_unhealthy_ips(&self) -> usize {
        0
    }
}

#[async_trait]
impl S3ClientApi for S3Client {
    async fn forward_request(&self, context: S3RequestContext) -> Result<S3Response> {
        S3Client::forward_request(self, context).await
    }

    async fn forward_request_pinned(
        &self,
        context: S3RequestContext,
        pinned_ip: Option<IpAddr>,
    ) -> Result<S3Response> {
        S3Client::forward_request_pinned(self, context, pinned_ip).await
    }

    fn extract_metadata_from_response(&self, headers: &HashMap<String, String>) -> CacheMetadata {
        S3Client::extract_metadata_from_response(self, headers)
    }

    fn extract_object_metadata_from_response(
        &self,
        headers: &HashMap<String, String>,
    ) -> crate::cache_types::ObjectMetadata {
        S3Client::extract_object_metadata_from_response(self, headers)
    }

    fn get_connection_pool(
        &self,
    ) -> Arc<tokio::sync::RwLock<crate::connection_pool::ConnectionPoolManager>> {
        S3Client::get_connection_pool(self)
    }

    fn get_upstream_overrides(&self) -> Arc<UpstreamOverrides> {
        Arc::clone(&self.upstream_overrides)
    }

    fn get_inflight_ledger(&self) -> Arc<crate::inflight_ledger::InflightLedger> {
        Arc::clone(&self.inflight_ledger)
    }
    fn upstream_timeouts(&self) -> crate::signed_request_proxy::UpstreamTimeouts {
        self.upstream_timeouts.clone()
    }
    fn ip_health_tracker(&self) -> Option<Arc<crate::connection_pool::IpHealthTracker>> {
        Some(Arc::clone(&self.health_tracker))
    }
    fn upstream_idle_timeout(&self) -> Duration {
        self.upstream_idle_timeout
    }
    fn ip_distribution_enabled(&self) -> bool {
        self.ip_distribution_enabled
    }

    async fn set_metrics_manager(
        &self,
        metrics_manager: Arc<tokio::sync::RwLock<crate::metrics::MetricsManager>>,
    ) {
        S3Client::set_metrics_manager(self, metrics_manager).await
    }

    async fn register_endpoint(&self, endpoint: &str) {
        S3Client::register_endpoint(self, endpoint).await
    }

    async fn refresh_dns(&self) -> Result<()> {
        S3Client::refresh_dns(self).await
    }

    async fn probe_unhealthy_ips(&self) -> usize {
        S3Client::probe_unhealthy_ips(self).await
    }
}

/// Register `endpoint` with the pool: decide under a read guard, resolve with no guard
/// held, and take the write guard only to store the result.
async fn register_endpoint_in(
    pool_manager: &tokio::sync::RwLock<ConnectionPoolManager>,
    endpoint: &str,
) {
    let lookup = {
        let pool_manager = pool_manager.read().await;
        match pool_manager.begin_registration(endpoint) {
            Some(lookup) => lookup,
            None => return,
        }
    };
    let result = lookup.resolve(endpoint).await;
    pool_manager
        .write()
        .await
        .finish_registration(endpoint, result);
}

impl S3Client {
    /// Create a new S3 client with Hyper connection pooling
    pub fn new(
        config: &ConnectionPoolConfig,
        metrics_manager: Option<Arc<tokio::sync::RwLock<crate::metrics::MetricsManager>>>,
    ) -> Result<Self> {
        Self::new_with_dial_policy(config, metrics_manager, None)
    }

    /// Like [`new`](Self::new), with the HTTP-path destination policy the pool
    /// filters every DNS answer through, so a connection only dials addresses the
    /// policy accepts. `None` leaves resolution unfiltered.
    pub(crate) fn new_with_dial_policy(
        config: &ConnectionPoolConfig,
        metrics_manager: Option<Arc<tokio::sync::RwLock<crate::metrics::MetricsManager>>>,
        dial_policy: Option<Arc<crate::destination_policy::DestinationPolicy>>,
    ) -> Result<Self> {
        let pool_manager = Arc::new(tokio::sync::RwLock::new(
            ConnectionPoolManager::new_with_config(config.clone())?.with_dial_policy(dial_policy),
        ));

        let health_tracker = Arc::new(IpHealthTracker::new_with_cooldown(
            config.ip_failure_threshold,
            config.health_probe_initial_cooldown,
            config.health_probe_max_cooldown,
        ));

        // Create TLS connector for HTTPS connections to S3 with system root certificates
        // Load system root certificates
        let root_store = tls_trust_store::root_cert_store()
            .map_err(|e| ProxyError::TlsError(format!("Failed to load native certs: {}", e)))?;

        if config.endpoint_overrides_tls12_only && !config.endpoint_overrides.is_empty() {
            info!(
                "Endpoint overrides configured with endpoint_overrides_tls12_only — hosts matched \
                 by endpoint_overrides are limited to TLS 1.2"
            );
        }

        // Create shared metrics manager reference that can be set later
        let metrics_ref = Arc::new(tokio::sync::RwLock::new(metrics_manager.clone()));

        // Parse the per-destination upstream transport overrides once, here, and
        // share the matcher (via `Arc`) with the connector (transport selection)
        // and this `S3Client` (IP-distribution rewrite skip, task 4.2).
        let upstream_overrides =
            Arc::new(UpstreamOverrides::from_config(&config.upstream_overrides));

        // Create custom HTTPS connector with pool manager, health tracker, and config.
        // Per-host TLS version selection (TLS 1.2 and 1.3 for every host, 1.2 only for
        // override-matched hosts under endpoint_overrides_tls12_only)
        // is handled at connection time via build_tls_config_for_host.
        let mut https_connector = CustomHttpsConnector::new(
            Arc::clone(&pool_manager),
            root_store,
            config.clone(),
            Arc::clone(&health_tracker),
            Arc::clone(&upstream_overrides),
        );

        // Set the shared metrics manager reference on connector
        https_connector.set_metrics_manager_ref(Arc::clone(&metrics_ref));

        // Retain a probe-only clone before the connector is moved into the hyper
        // Client below. Probing reuses the connector's root store, override
        // matcher and pool manager so a probe dials exactly like live egress.
        let probe_connector = https_connector.clone();

        // Same connector for the lost-connection retry, but no pool: every request
        // on it dials a new connection.
        let fresh_client = Client::builder(TokioExecutor::new())
            .pool_idle_timeout(Duration::from_secs(0))
            .pool_max_idle_per_host(0)
            .build(https_connector.clone());

        // Build Hyper client with connection pooling
        let pool_max_idle = if config.ip_distribution_enabled {
            config.max_idle_per_ip
        } else {
            config.max_idle_per_host
        };

        let client = if config.keepalive_enabled {
            debug!(
                "Creating S3 client with connection keepalive enabled (idle_timeout: {}s, pool_max_idle_per_host: {}, ip_distribution: {})",
                config.idle_timeout.as_secs(),
                pool_max_idle,
                config.ip_distribution_enabled
            );

            Client::builder(TokioExecutor::new())
                .pool_idle_timeout(config.idle_timeout)
                .pool_max_idle_per_host(pool_max_idle)
                .build(https_connector)
        } else {
            debug!("Creating S3 client with connection keepalive disabled");

            Client::builder(TokioExecutor::new())
                .pool_idle_timeout(Duration::from_secs(0))
                .pool_max_idle_per_host(0)
                .build(https_connector)
        };

        Ok(Self {
            client,
            fresh_client,
            pool_manager,
            request_timeout: Duration::from_secs(30),
            upstream_idle_timeout: config.upstream_idle_timeout,
            keepalive_enabled: config.keepalive_enabled,
            ip_distribution_enabled: config.ip_distribution_enabled,
            metrics_manager: metrics_ref,
            health_tracker,

            upstream_overrides,
            inflight_ledger: Arc::new(crate::inflight_ledger::InflightLedger::disabled()),
            probe_connector,
            probe_timeout: config.connection_timeout,
            max_lifetime: config.max_lifetime,
            upstream_timeouts: crate::signed_request_proxy::UpstreamTimeouts {
                connect: config.connection_timeout,
                idle: config.upstream_write_idle_timeout,
                socket: Arc::new(config.clone()),
            },
        })
    }

    /// Attach an in-flight buffered-byte ledger, replacing the disabled
    /// default `S3Client::new` constructs. Builder-style so callers can chain
    /// it before wrapping the client in `Arc<dyn S3ClientApi>`.
    /// Requirement: IMA 4.5
    pub fn with_inflight_ledger(
        mut self,
        ledger: Arc<crate::inflight_ledger::InflightLedger>,
    ) -> Self {
        self.inflight_ledger = ledger;
        self
    }

    /// Replace the 30 s bound on one upstream request. For tests that stall the
    /// upstream and would otherwise wait the full 30 s.
    #[doc(hidden)]
    pub fn with_request_timeout(mut self, request_timeout: Duration) -> Self {
        self.request_timeout = request_timeout;
        self
    }
    /// Retire the connection this request used if it has reached
    /// `connection_pool.max_lifetime`, and count the retirement.
    ///
    /// The connection is taken out of the pool, so it is not handed to another
    /// request; the request that has just run on it, and any response body still
    /// streaming from it, are unaffected. Skipped when keepalive is disabled,
    /// where the pool holds nothing to retire.
    async fn enforce_max_lifetime(&self, capture: &CaptureConnection) {
        if !self.keepalive_enabled {
            return;
        }

        if retire_if_over_max_lifetime(capture, self.max_lifetime, Instant::now()) {
            let mm = self.metrics_manager.read().await;
            if let Some(ref metrics) = *mm {
                metrics.read().await.record_max_lifetime_closure().await;
            }
        }
    }

    /// Set metrics manager for tracking connection metrics
    pub async fn set_metrics_manager(
        &self,
        metrics_manager: Arc<tokio::sync::RwLock<crate::metrics::MetricsManager>>,
    ) {
        let mut mm = self.metrics_manager.write().await;
        *mm = Some(metrics_manager);
    }
    /// Get reference to connection pool manager for health/metrics monitoring
    pub fn get_connection_pool(
        &self,
    ) -> Arc<tokio::sync::RwLock<crate::connection_pool::ConnectionPoolManager>> {
        Arc::clone(&self.pool_manager)
    }

    /// Forward request to S3 endpoint with connection pooling and retries
    pub async fn forward_request(&self, context: S3RequestContext) -> Result<S3Response> {
        let retry_config = RetryConfig::default();
        let mut last_error = None;

        // Adjust retry count based on method (Requirement 17.6)
        let max_retries = match context.method {
            Method::GET | Method::HEAD => retry_config.max_retries,
            Method::PUT => 1, // Only 1 retry for PUT to prevent duplicate uploads
            _ => retry_config.max_retries,
        };

        for attempt in 0..=max_retries {
            let start_time = Instant::now();

            match self.try_forward_request(&context).await {
                Ok(mut response) => {
                    let duration = start_time.elapsed();
                    response.request_duration = duration;

                    self.note_request_to_endpoint(&context.host).await;

                    return Ok(response);
                }
                Err(e) => {
                    let _duration = start_time.elapsed();

                    // A GET or HEAD whose established connection was lost after the
                    // request went out (most often a pooled connection S3 closed while
                    // idle) is retried once, at once, on a new connection. Safe
                    // because both are idempotent and carry no body (RFC 9110 9.2.2).
                    // This is the terminal attempt: the ladder below never sees it.
                    if Self::is_retryable_lost_connection(&e, &context) {
                        let retry_start = Instant::now();
                        let retried = self
                            .try_forward_request_on(&context, &self.fresh_client, Attempt::Retry)
                            .await;
                        let retry_ms = retry_start.elapsed().as_millis() as u64;
                        match &retried {
                            Ok(_) => {
                                info!(
                                    method = %context.method,
                                    host = %context.host,
                                    outcome = "recovered",
                                    retry_ms,
                                    "Retried a request on a fresh connection after its connection was lost: {}",
                                    e
                                );
                                self.note_request_to_endpoint(&context.host).await;
                            }
                            Err(retry_error) => warn!(
                                method = %context.method,
                                host = %context.host,
                                outcome = "failed",
                                retry_ms,
                                "Retried a request on a fresh connection after its connection was lost, and the retry failed: {} (first attempt: {})",
                                retry_error,
                                e
                            ),
                        }
                        return retried.map(|mut response| {
                            response.request_duration = start_time.elapsed();
                            response
                        });
                    }

                    if request_may_have_reached_s3(&e) {
                        let _ = REQUEST_SENT.try_with(|sent| sent.set(true));
                    }
                    last_error = Some(e.clone());

                    // Check if this is a connection error and track it
                    let is_conn_error = self.is_connection_error(&e);
                    if is_conn_error {
                        // Log connection error at warn level with details (Requirement 5.4)
                        warn!(
                            "Connection error detected on attempt {}: {} (endpoint: {})",
                            attempt + 1,
                            e,
                            context.host
                        );

                        // Track connection error closure in metrics (Requirement 5.5)
                        let mm = self.metrics_manager.read().await;
                        if let Some(ref metrics) = *mm {
                            metrics.read().await.record_error_closure().await;
                        }
                    }

                    // Check if we should retry based on error type
                    if attempt < max_retries && self.should_retry_error(&e) {
                        let delay = self.calculate_retry_delay(&retry_config, attempt);

                        if is_conn_error {
                            // Connection errors don't count against retry limit (Requirement 5.5)
                            debug!("Retrying after connection error (not counted against retry limit) in {:?}", delay);
                        } else {
                            info!(
                                "Request attempt {} failed, retrying in {:?}: {}",
                                attempt + 1,
                                delay,
                                e
                            );
                        }

                        tokio::time::sleep(delay).await;
                        continue;
                    } else {
                        break;
                    }
                }
            }
        }

        Err(last_error
            .unwrap_or_else(|| ProxyError::S3Error("All retry attempts failed".to_string())))
    }

    /// Forward a request to S3, optionally pinning the connection to a specific IP.
    ///
    /// When `pinned_ip` is `Some(ip)`:
    /// - If the destination matches an `upstream_overrides` entry, `pinned_ip` is
    ///   ignored entirely and the override path is taken (Req 4.3).
    /// - Otherwise, rewrite the URI authority to dial that IP directly (skipping
    ///   round-robin selection) while preserving the `Host` header as the original
    ///   hostname for SigV4 compatibility. Health tracking keys on the pinned IP.
    ///
    /// When `pinned_ip` is `None`, delegates to the existing `forward_request` path.
    pub async fn forward_request_pinned(
        &self,
        context: S3RequestContext,
        pinned_ip: Option<IpAddr>,
    ) -> Result<S3Response> {
        // If no pin requested, take the normal path (includes IP distribution).
        let pinned_ip = match pinned_ip {
            Some(ip) => ip,
            None => return self.forward_request(context).await,
        };

        // Overrides win over the pin (Req 4.3). When the destination matches a
        // configured upstream_overrides entry, ignore pinned_ip entirely and
        // delegate to the existing path. The override target may already be an IP
        // literal; a second rewrite would be both wrong and confusing.
        let upstream_override_matched = context
            .uri
            .host()
            .map(|target_host| {
                let target_port = context.uri.port_u16().unwrap_or(80);
                self.upstream_overrides
                    .resolve(target_host, target_port)
                    .is_some()
            })
            .unwrap_or(false);

        if upstream_override_matched {
            debug!(
                host = %context.host,
                uri = %context.uri,
                pinned_ip = %pinned_ip,
                "Upstream override matched; ignoring pinned IP and using override path"
            );
            return self.forward_request(context).await;
        }

        // Pin to the specified IP: rewrite URI authority, keep Host header for SigV4.
        let start_time = Instant::now();

        let effective_uri = match rewrite_uri_authority(&context.uri, &pinned_ip) {
            Ok(new_uri) => new_uri,
            Err(e) => {
                warn!(
                    error = %e,
                    host = %context.host,
                    pinned_ip = %pinned_ip,
                    "URI authority rewrite for pinned IP failed, forwarding with original hostname"
                );
                context.uri.clone()
            }
        };

        // A bodiless GET or HEAD whose established connection was lost after the request
        // went out is retried once, at once, on a pool-less connection to the SAME pinned IP,
        // the same rule `forward_request` applies. The hedge arms call this path, and a lost
        // pooled connection there otherwise fails the arm and, at the default failure
        // threshold, three of them exclude a healthy IP.
        let (response, lifetime_capture) = match self
            .send_pinned(
                &context,
                pinned_ip,
                &effective_uri,
                &self.client,
                Attempt::First,
            )
            .await
        {
            Ok(sent) => sent,
            Err(e) if Self::is_retryable_lost_connection(&e, &context) => {
                let retry_start = Instant::now();
                let retried = self
                    .send_pinned(
                        &context,
                        pinned_ip,
                        &effective_uri,
                        &self.fresh_client,
                        Attempt::Retry,
                    )
                    .await;
                let retry_ms = retry_start.elapsed().as_millis() as u64;
                match &retried {
                    Ok(_) => info!(
                        method = %context.method,
                        host = %context.host,
                        pinned_ip = %pinned_ip,
                        outcome = "recovered",
                        retry_ms,
                        "Retried a request on a fresh connection after its connection was lost: {}",
                        e
                    ),
                    Err(retry_error) => warn!(
                        method = %context.method,
                        host = %context.host,
                        pinned_ip = %pinned_ip,
                        outcome = "failed",
                        retry_ms,
                        "Retried a request on a fresh connection after its connection was lost, and the retry failed: {} (first attempt: {})",
                        retry_error,
                        e
                    ),
                }
                retried?
            }
            Err(e) => return Err(e),
        };

        self.enforce_max_lifetime(&lifetime_capture).await;

        // Record success for the pinned IP
        self.health_tracker.record_success(&pinned_ip);

        // Read response
        let (parts, body) = response.into_parts();
        self.finish_pinned_response(&context, pinned_ip, parts, body, start_time)
            .await
    }

    /// Build and send one pinned attempt on `client`: the pooled client for the first
    /// attempt, the pool-less one for the lost-connection retry. A send failure counts
    /// against `pinned_ip` unless `counts_against_ip` exempts it.
    async fn send_pinned(
        &self,
        context: &S3RequestContext,
        pinned_ip: IpAddr,
        effective_uri: &Uri,
        client: &Client<CustomHttpsConnector, Full<Bytes>>,
        attempt: Attempt,
    ) -> Result<(
        hyper::Response<hyper::body::Incoming>,
        hyper_util::client::legacy::connect::CaptureConnection,
    )> {
        // Build HTTP request
        let mut request_builder = Request::builder()
            .method(&context.method)
            .uri(effective_uri);

        // Add headers, ensuring Host header is set to the original hostname for SigV4
        let has_body = context.body.is_some();
        let mut host_header_set = false;
        for (key, value) in &context.headers {
            if has_body && key.to_lowercase() == "content-length" {
                continue;
            }
            if key.to_lowercase() == "host" {
                host_header_set = true;
            }
            request_builder = request_builder.header(key, value);
        }

        // When the URI authority is rewritten to an IP, always ensure the Host header
        // carries the original hostname so the SigV4 signature remains valid.
        if !host_header_set {
            request_builder = request_builder.header("host", &context.host);
        }

        let body = match &context.body {
            Some(bytes) => Full::new(bytes.clone()),
            None => Full::new(Bytes::new()),
        };

        let mut request = request_builder
            .body(body)
            .map_err(|e| ProxyError::HttpError(format!("Failed to build request: {}", e)))?;

        // Capture which connection this request is checked out onto, so the
        // max_lifetime cap can read that connection's age. hyper fills this in
        // after checkout and before the request is written, for a reused
        // connection as well as a fresh one.
        let lifetime_capture = capture_connection(&mut request);

        debug!(
            method = %context.method,
            uri = %context.uri,
            pinned_ip = %pinned_ip,
            effective_uri = %effective_uri,
            "Sending pinned request"
        );

        // Send request through Hyper client
        #[cfg(test)]
        note_send();
        let response = tokio::time::timeout(self.request_timeout, client.request(request))
            .await
            .map_err(|_| ProxyError::TimeoutError("Request timeout".to_string()))?
            .map_err(|e| {
                let failure = send_failure(&e);
                // Record failure for health tracking on the pinned IP, except for a lost
                // connection on a first attempt that the caller retries (see
                // `counts_against_ip`).
                if Self::counts_against_ip(&failure, context, attempt)
                    && self.health_tracker.record_failure(&pinned_ip)
                {
                    warn!(
                        ip = %pinned_ip,
                        host = %context.host,
                        "IP failure threshold reached, excluding from distributor"
                    );
                    let pool_manager = self.pool_manager.clone();
                    let host = context.host.clone();
                    let ip = pinned_ip;
                    tokio::spawn(async move {
                        let mut pm = pool_manager.write().await;
                        if let Some(dist) = pm.get_distributor_mut(&host) {
                            dist.remove_ip(ip, "consecutive failures");
                        }
                    });
                }
                if let Some(tls_err) = Self::recover_upstream_tls_validation_error(&e) {
                    return tls_err;
                }
                failure
            })?;

        Ok((response, lifetime_capture))
    }

    /// Read a pinned response's head and body into an [`S3Response`].
    async fn finish_pinned_response(
        &self,
        context: &S3RequestContext,
        pinned_ip: IpAddr,
        parts: hyper::http::response::Parts,
        body: hyper::body::Incoming,
        start_time: Instant,
    ) -> Result<S3Response> {
        let mut headers = HashMap::new();
        for (key, value) in parts.headers.iter() {
            if let Ok(value_str) = value.to_str() {
                headers.insert(key.to_string(), value_str.to_string());
            }
        }

        let content_length = headers
            .get("content-length")
            .and_then(|v| v.parse::<u64>().ok());

        let should_stream = context.allow_streaming;

        let response_body = if should_stream {
            Some(S3ResponseBody::Streaming(body))
        } else {
            // Buffering_Site (allow_streaming == false): see `collect_buffered_body`.
            // Requirements: IMA 1.2, 1.3, 2.1, 2.5, 4.5
            let body_bytes = self
                .collect_buffered_body(context, content_length, body)
                .await?;
            if body_bytes.is_empty() {
                None
            } else {
                Some(S3ResponseBody::Buffered(body_bytes))
            }
        };

        let response = S3Response {
            status: parts.status,
            headers,
            body: response_body,
            request_duration: start_time.elapsed(),
        };

        debug!(
            status = %response.status,
            uri = %context.uri,
            pinned_ip = %pinned_ip,
            content_length = ?content_length,
            streaming = should_stream,
            "Received pinned response"
        );

        Ok(response)
    }

    /// The reservation of `content_length` bytes (0 when none) a buffered body
    /// (`allow_streaming == false`) whose caller holds none takes while it is collected,
    /// released when the collection returns. A refusal is `InflightCeilingExceeded`; it is
    /// taken after the response head has arrived.
    fn reserve_buffered_collection(
        &self,
        content_length: Option<u64>,
    ) -> Result<crate::inflight_ledger::Reservation> {
        let reserve_bytes = content_length.unwrap_or(0);
        match self.inflight_ledger.try_reserve(reserve_bytes) {
            Some(reservation) => Ok(reservation),
            None => Err(ProxyError::InflightCeilingExceeded {
                ceiling_bytes: self.inflight_ledger.ceiling_bytes(),
                requested_bytes: reserve_bytes,
            }),
        }
    }
    /// Collect a buffered body (`allow_streaming == false`) under the in-flight ledger.
    ///
    /// A fetch whose caller holds no reservation reserves its declared `Content-Length` while
    /// the body is collected (`reserve_buffered_collection`), or, with none declared, each byte
    /// as it arrives (`collect_reserving_past`), and releases it when the collection returns.
    /// One whose caller does
    /// (`body_reserved_by_caller`) is covered for the length of the range it requests or the
    /// caller's reservation, whichever is smaller, and only that: an answer holding more, such
    /// as a `200` with the whole object, reserves the excess
    /// here. The declared excess is reserved before the body is read, and a body with no
    /// `Content-Length` reserves each byte past the range as it arrives. The excess reservation
    /// rides on the returned bytes, so it is held until they have been sent. A refusal is
    /// `InflightCeilingExceeded`, which the client receives as `503 SlowDown`.
    async fn collect_buffered_body(
        &self,
        context: &S3RequestContext,
        content_length: Option<u64>,
        body: Incoming,
    ) -> Result<Bytes> {
        let ledger = &self.inflight_ledger;
        let Some(caller_reserved) = context.body_reserved_by_caller else {
            if content_length.is_none() && !ledger.is_disabled() {
                let (bytes, _collection) = self.collect_reserving_past(body, 0, None).await?;
                return Ok(bytes);
            }
            let _reservation = self.reserve_buffered_collection(content_length)?;
            return collect_body_within_idle(body, self.upstream_idle_timeout).await;
        };
        if ledger.is_disabled() {
            return collect_body_within_idle(body, self.upstream_idle_timeout).await;
        }
        let covered = requested_range_len(&context.headers).min(caller_reserved);
        let excess = match content_length.map_or(0, |len| len.saturating_sub(covered)) {
            0 => None,
            declared => Some(self.reserve_buffered_collection(Some(declared))?),
        };
        let (bytes, excess) = self.collect_reserving_past(body, covered, excess).await?;
        Ok(match excess {
            Some(excess) if excess.held_bytes() > 0 => Bytes::from_owner(ReservedBytes {
                bytes,
                _excess: excess,
            }),
            _ => bytes,
        })
    }
    /// Collect `body`, reserving each byte past its first `covered` as it arrives, on top of
    /// `excess`, a reservation already taken for bytes past `covered`. Returns the bytes and
    /// the reservation of what they hold past `covered`. A refusal is `InflightCeilingExceeded`,
    /// counted as an aborted accumulation, and releases what was reserved.
    async fn collect_reserving_past(
        &self,
        body: Incoming,
        covered: u64,
        mut excess: Option<crate::inflight_ledger::Reservation>,
    ) -> Result<(Bytes, Option<crate::inflight_ledger::Reservation>)> {
        let ledger = &self.inflight_ledger;
        let bytes = collect_body_admitting(body, self.upstream_idle_timeout, |collected| {
            let needed = collected.saturating_sub(covered);
            let held = excess.as_ref().map_or(0, |r| r.held_bytes());
            if needed <= held {
                return Ok(());
            }
            let admitted = match excess.as_mut() {
                Some(reservation) => reservation.try_grow(needed - held),
                None => {
                    excess = ledger.try_reserve(needed);
                    excess.is_some()
                }
            };
            if admitted {
                Ok(())
            } else {
                ledger.record_aborted_accumulation();
                Err(ProxyError::InflightCeilingExceeded {
                    ceiling_bytes: ledger.ceiling_bytes(),
                    requested_bytes: needed,
                })
            }
        })
        .await?;
        Ok((bytes, excess))
    }

    /// Try to forward a single request to S3 using Hyper client
    async fn try_forward_request(&self, context: &S3RequestContext) -> Result<S3Response> {
        self.try_forward_request_on(context, &self.client, Attempt::First)
            .await
    }

    /// `try_forward_request` on a chosen hyper client: the pooled one for a first
    /// attempt, the pool-less one for the lost-connection retry.
    async fn try_forward_request_on(
        &self,
        context: &S3RequestContext,
        client: &Client<CustomHttpsConnector, Full<Bytes>>,
        attempt: Attempt,
    ) -> Result<S3Response> {
        let start_time = Instant::now();

        // Track that we're making a request to this endpoint
        // Connection reuse detection: If Hyper reuses a connection from the pool,
        // our CustomHttpsConnector::call() won't be invoked, so we can infer reuse
        // by tracking total requests vs connections created
        let _endpoint = context.host.clone();

        // Upstream transport override bypass: when the Upstream_Target host:port
        // matches a configured override, skip IP-distribution authority rewriting and
        // forward with the original authority. The connector keys on the URI authority
        // host, so rewriting it to a resolved IP literal would both replace the signed
        // Host with an IP AND make the override no longer match — silently dropping back
        // to the default TLS/443 path. Forwarding the original authority keeps connect
        // authority == signed Host and keeps the override matching in the connector,
        // which resolves the hostname via external DNS or dials the IP literal directly
        // (Requirements 5.1, 5.2, 5.3, 6). The port defaults to 80 (HTTP-origin) to
        // mirror the connector exactly — never 443. A missing host can never match an
        // override, so fall through to existing behaviour.
        let upstream_override_matched = context
            .uri
            .host()
            .map(|target_host| {
                let target_port = context.uri.port_u16().unwrap_or(80);
                self.upstream_overrides
                    .resolve(target_host, target_port)
                    .is_some()
            })
            .unwrap_or(false);

        // IP distribution: rewrite URI authority from hostname to IP address so hyper
        // creates separate connection pools per IP (Requirement 1.1, 1.2)
        let (effective_uri, selected_ip) = if upstream_override_matched {
            debug!(
                host = %context.host,
                uri = %context.uri,
                "Upstream override matched; skipping IP-distribution rewrite and forwarding with original authority"
            );
            (context.uri.clone(), None)
        } else if self.ip_distribution_enabled {
            let distributed_ip = {
                let pool_manager = self.pool_manager.read().await;
                pool_manager.get_distributed_ip(&context.host)
            };
            match distributed_ip {
                Some(ip) => {
                    debug!(
                        ip = %ip,
                        host = %context.host,
                        "Selected distributed IP for request"
                    );
                    match rewrite_uri_authority(&context.uri, &ip) {
                        Ok(new_uri) => (new_uri, Some(ip)),
                        Err(e) => {
                            warn!(
                                error = %e,
                                host = %context.host,
                                "URI authority rewrite failed, forwarding with original hostname"
                            );
                            (context.uri.clone(), Some(ip))
                        }
                    }
                }
                None => {
                    // No IPs available yet — register the endpoint so the DNS refresh
                    // background task picks it up, then forward with original hostname (Requirement 7.1)
                    let pool_manager = Arc::clone(&self.pool_manager);
                    let host = context.host.clone();
                    tokio::spawn(async move {
                        register_endpoint_in(&pool_manager, &host).await;
                    });
                    (context.uri.clone(), None)
                }
            }
        } else {
            (context.uri.clone(), None)
        };

        // Build HTTP request
        let mut request_builder = Request::builder()
            .method(&context.method)
            .uri(&effective_uri);

        // Add headers (including any conditional headers)
        // Skip Content-Length header for requests with bodies - Hyper will set it automatically
        let has_body = context.body.is_some();
        let mut host_header_set = false;
        for (key, value) in &context.headers {
            if has_body && key.to_lowercase() == "content-length" {
                debug!("Skipping Content-Length header for request with body (will be auto-calculated): {}", value);
                continue;
            }
            if key.to_lowercase() == "host" {
                host_header_set = true;
            }
            request_builder = request_builder.header(key, value);
        }

        // When IP distribution rewrites the URI authority to an IP address, ensure the
        // Host header is set to the original hostname for AWS SigV4 compatibility (Requirement 2.2)
        if self.ip_distribution_enabled && !host_header_set {
            request_builder = request_builder.header("host", &context.host);
        }

        // Create request body
        let body = match &context.body {
            Some(bytes) => Full::new(bytes.clone()),
            None => Full::new(Bytes::new()),
        };

        let mut request = request_builder
            .body(body)
            .map_err(|e| ProxyError::HttpError(format!("Failed to build request: {}", e)))?;

        // Capture which connection this request is checked out onto, so the
        // max_lifetime cap can read that connection's age. hyper fills this in
        // after checkout and before the request is written, for a reused
        // connection as well as a fresh one.
        let lifetime_capture = capture_connection(&mut request);

        if self.keepalive_enabled {
            debug!(
                "Sending {} request to {} with connection keepalive enabled (endpoint: {})",
                context.method, context.uri, context.host
            );
        } else {
            debug!(
                "Sending {} request to {} (keepalive disabled)",
                context.method, context.uri
            );
        }

        // Send request through Hyper client (handles connection pooling automatically)
        #[cfg(test)]
        note_send();
        let response = tokio::time::timeout(self.request_timeout, client.request(request))
            .await
            .map_err(|_| ProxyError::TimeoutError("Request timeout".to_string()))?
            .map_err(|e| {
                let failure = send_failure(&e);
                // Record failure for IP health tracking, except for a lost connection
                // on a first attempt that `forward_request` is about to retry on a new
                // one (see `counts_against_ip`).
                let counts = Self::counts_against_ip(&failure, context, attempt);
                if let Some(ip) = selected_ip.filter(|_| counts) {
                    if self.health_tracker.record_failure(&ip) {
                        warn!(ip = %ip, host = %context.host, "IP failure threshold reached, excluding from distributor");
                        // Acquire write lock to remove IP — this is rare (only on threshold)
                        let pool_manager = self.pool_manager.clone();
                        let host = context.host.clone();
                        tokio::spawn(async move {
                            let mut pm = pool_manager.write().await;
                            if let Some(dist) = pm.get_distributor_mut(&host) {
                                dist.remove_ip(ip, "consecutive failures");
                            }
                        });
                    }
                }
                // A TlsValidated upstream override whose certificate failed
                // verification surfaces from the connector as a typed
                // `ProxyError::UpstreamTlsValidationFailed`. hyper wraps the
                // connector (Service) error inside its own error, so recover the
                // typed variant by walking the source chain. Preserving it here is
                // load-bearing: the proxy maps it to a non-retryable 400 upstream
                // (Requirements 4.1-4.4). Without this it would be flattened into a
                // generic `HttpError` and surface as a retryable 502.
                if let Some(tls_err) = Self::recover_upstream_tls_validation_error(&e) {
                    return tls_err;
                }
                failure
            })?;

        self.enforce_max_lifetime(&lifetime_capture).await;

        // Record success for IP health tracking
        if let Some(ip) = selected_ip {
            self.health_tracker.record_success(&ip);
        }

        // Read response
        let (parts, body) = response.into_parts();

        // Convert headers to HashMap
        let mut headers = HashMap::new();
        for (key, value) in parts.headers.iter() {
            if let Ok(value_str) = value.to_str() {
                headers.insert(key.to_string(), value_str.to_string());
            }
        }

        // Stream or buffer the response body.
        // When allow_streaming is true, stream the body directly to avoid buffering delay.
        // When false (e.g., error responses that need body inspection), buffer it.
        // Responses with no Content-Length and allow_streaming=true are also streamed
        // (chunked transfer encoding from S3).
        let content_length = headers
            .get("content-length")
            .and_then(|v| v.parse::<u64>().ok());

        let should_stream = context.allow_streaming;

        let response_body = if should_stream {
            debug!(
                "Streaming response body (Content-Length: {:?} bytes)",
                content_length
            );
            Some(S3ResponseBody::Streaming(body))
        } else {
            // Buffer small responses
            debug!(
                "Buffering response body (Content-Length: {:?} bytes)",
                content_length
            );
            // Buffering_Site, as on the pinned path: see `collect_buffered_body`.
            let body_bytes = self
                .collect_buffered_body(context, content_length, body)
                .await?;
            if body_bytes.is_empty() {
                None
            } else {
                Some(S3ResponseBody::Buffered(body_bytes))
            }
        };

        let response = S3Response {
            status: parts.status,
            headers,
            body: response_body,
            request_duration: start_time.elapsed(),
        };

        debug!(
            "Received {} response from {} (Content-Length: {:?} bytes, streaming: {}, keepalive: {})", 
            response.status, context.uri, content_length, should_stream, self.keepalive_enabled
        );

        Ok(response)
    }

    /// Recover a typed `ProxyError::UpstreamTlsValidationFailed` from a hyper
    /// client error.
    ///
    /// The custom connector (`CustomHttpsConnector`) reports a failed TlsValidated
    /// certificate verification as `ProxyError::UpstreamTlsValidationFailed`, but
    /// hyper boxes the connector (Service) error inside its own error chain. Walk
    /// the `std::error::Error::source()` chain and downcast at each level so the
    /// typed variant is preserved (and can be mapped to a non-retryable 400 by the
    /// proxy — Requirements 4.1-4.4) instead of being flattened into a string.
    fn recover_upstream_tls_validation_error(
        err: &(dyn std::error::Error + 'static),
    ) -> Option<ProxyError> {
        let mut current: Option<&(dyn std::error::Error + 'static)> = Some(err);
        while let Some(e) = current {
            if let Some(ProxyError::UpstreamTlsValidationFailed {
                endpoint,
                source_err,
            }) = e.downcast_ref::<ProxyError>()
            {
                return Some(ProxyError::UpstreamTlsValidationFailed {
                    endpoint: endpoint.clone(),
                    source_err: source_err.clone(),
                });
            }
            current = e.source();
        }
        None
    }

    /// Whether a send failure should count against the IP it was sent to.
    ///
    /// A failed connect never counts here: the connector has already recorded it
    /// against the address it dialled, TCP and TLS failures alike, and a second record
    /// would let one request's retries exclude a two- or three-address distributor.
    /// Otherwise everything counts except a lost connection on a first attempt that
    /// `forward_request` is about to retry on a new connection: S3 closes idle
    /// connections on every address alike, so that one says nothing about this
    /// address, and three would take a healthy IP out of rotation at the default
    /// failure threshold. The retry itself is never retried, so its loss counts. The
    /// cost: an address that accepts connections and then resets every request is not
    /// excluded by these first losses, and each request sent to it costs one extra
    /// connection (the retry picks an address again).
    fn counts_against_ip(error: &ProxyError, context: &S3RequestContext, attempt: Attempt) -> bool {
        if Self::is_connect_failure(error) {
            return false;
        }
        attempt == Attempt::Retry || !Self::is_retryable_lost_connection(error, context)
    }
    /// Whether `error` is a failed connect, which the connector records itself.
    fn is_connect_failure(error: &ProxyError) -> bool {
        matches!(
            error,
            ProxyError::UpstreamSendFailed {
                kind: UpstreamSendFailureKind::Connect,
                ..
            }
        )
    }

    /// Track a request for the connection reuse calculation
    /// (connection reuse = total requests - connections created).
    async fn note_request_to_endpoint(&self, host: &str) {
        if self.keepalive_enabled {
            let mm = self.metrics_manager.read().await;
            if let Some(ref metrics) = *mm {
                metrics.read().await.record_request_to_endpoint(host).await;
            }
        }
    }

    /// Whether `error` is a lost established connection on a request that can be
    /// replayed: a GET or HEAD with no body.
    fn is_retryable_lost_connection(error: &ProxyError, context: &S3RequestContext) -> bool {
        matches!(
            error,
            ProxyError::UpstreamSendFailed {
                kind: UpstreamSendFailureKind::ConnectionLost,
                ..
            }
        ) && matches!(context.method, Method::GET | Method::HEAD)
            && context.body.as_ref().is_none_or(|body| body.is_empty())
    }

    /// Check if error should trigger a retry
    fn should_retry_error(&self, error: &ProxyError) -> bool {
        match error {
            ProxyError::ConnectionError(_) => true,
            ProxyError::TimeoutError(_) => true,
            ProxyError::UpstreamSendFailed {
                kind: UpstreamSendFailureKind::Connect,
                ..
            } => true,
            ProxyError::HttpError(msg) | ProxyError::UpstreamSendFailed { message: msg, .. } => {
                // Retry on specific HTTP errors that indicate temporary issues
                msg.contains("connection") || msg.contains("timeout") || msg.contains("reset")
            }
            // S3's own responses, 5xx and 429 included, arrive as `Ok` and go to the client
            // unretried; the SDKs back off and retry them.
            _ => false,
        }
    }

    /// Check if error is a connection error (for metrics tracking)
    fn is_connection_error(&self, error: &ProxyError) -> bool {
        match error {
            ProxyError::ConnectionError(_) => true,
            ProxyError::HttpError(msg) | ProxyError::UpstreamSendFailed { message: msg, .. } => {
                // Connection-related HTTP errors
                msg.contains("connection")
                    || msg.contains("reset")
                    || msg.contains("broken pipe")
                    || msg.contains("connection closed")
            }
            _ => false,
        }
    }

    /// Calculate retry delay with exponential backoff (Requirement 17.1)
    fn calculate_retry_delay(&self, config: &RetryConfig, attempt: usize) -> Duration {
        let delay_ms = config.initial_delay.as_millis() as f64
            * config.backoff_multiplier.powi(attempt as i32);

        let delay = Duration::from_millis(delay_ms as u64);

        // Cap at maximum delay
        if delay > config.max_delay {
            config.max_delay
        } else {
            delay
        }
    }

    /// Register an endpoint for DNS-based IP distribution and perform an immediate resolve.
    pub async fn register_endpoint(&self, endpoint: &str) {
        register_endpoint_in(&self.pool_manager, endpoint).await;
    }

    /// Refresh DNS for all registered endpoints, preserving health exclusions.
    ///
    /// The health tracker is passed through so IPs still under a health exclusion
    /// are held out of the rebuilt distributor. This previously reset the whole
    /// tracker on each refresh, wiping every failure count and cooldown (default
    /// every 10s), so an unreachable IP was re-admitted every cycle and the
    /// exponential backoff never accumulated. Recovery is now the recovery probe's
    /// job — see [`probe_unhealthy_ips`](Self::probe_unhealthy_ips).
    pub async fn refresh_dns(&self) -> Result<()> {
        // Resolve with no guard held; take the write guard per endpoint only to store
        // the result, so a slow or failing lookup never blocks readers of the pool.
        let (lookup, due) = {
            let pool_manager = self.pool_manager.read().await;
            (
                pool_manager.lookup(),
                pool_manager.endpoints_due_for_refresh(),
            )
        };
        for endpoint in due {
            match lookup.resolve(&endpoint).await {
                Ok(ips) => {
                    self.pool_manager.write().await.apply_resolution(
                        &endpoint,
                        ips,
                        Some(&self.health_tracker),
                    );
                }
                Err(e) => warn!("Failed to refresh DNS for endpoint {}: {}", endpoint, e),
            }
        }
        Ok(())
    }

    /// Probe every excluded IP whose cooldown has elapsed and re-admit the ones
    /// that respond.
    ///
    /// For each candidate: resolve its owning endpoint, connect and complete a TLS
    /// handshake, then on success clear the unhealthy state and add the IP straight
    /// back into that endpoint's distributor. On failure the cooldown doubles (to a
    /// `health_probe_max_cooldown` ceiling), so a persistently dead IP is retried
    /// ever less often instead of every refresh interval.
    ///
    /// A candidate whose endpoint can no longer be resolved has left DNS entirely;
    /// its tracked state is dropped rather than probed.
    ///
    /// Returns the number of IPs re-admitted, for logging by the caller.
    pub async fn probe_unhealthy_ips(&self) -> usize {
        let candidates = self.health_tracker.get_probe_candidates();
        if candidates.is_empty() {
            return 0;
        }

        // Resolve endpoints under a read lock, then release it for the probes —
        // a probe performs network I/O and must not hold the pool manager lock.
        let resolved: Vec<(IpAddr, Option<String>)> = {
            let pm = self.pool_manager.read().await;
            candidates
                .into_iter()
                .map(|ip| (ip, pm.get_endpoint_for_ip(&ip)))
                .collect()
        };

        let mut readmitted = 0usize;
        for (ip, endpoint) in resolved {
            let Some(endpoint) = endpoint else {
                debug!(ip = %ip, "Recovery probe skipped: IP no longer present in DNS, dropping health state");
                self.health_tracker.forget(&ip);
                continue;
            };

            match self
                .probe_connector
                .probe_ip(ip, &endpoint, self.probe_timeout)
                .await
            {
                Ok(()) => {
                    self.health_tracker.record_probe_success(&ip);
                    let mut pm = self.pool_manager.write().await;
                    if let Some(dist) = pm.get_distributor_mut(&endpoint) {
                        if dist.add_ip(ip, "recovery probe succeeded") {
                            readmitted += 1;
                            info!(ip = %ip, endpoint = %endpoint, "Recovery probe succeeded, IP re-admitted to distributor");
                        }
                    }
                }
                Err(e) => {
                    self.health_tracker.record_probe_failure(&ip);
                    warn!(ip = %ip, endpoint = %endpoint, error = %e, "Recovery probe failed, cooldown extended");
                }
            }
        }

        readmitted
    }

    /// Extract metadata from S3 response headers
    /// Parse Content-Range header to extract total object size
    /// Format: "bytes <start>-<end>/<total_size>" or "bytes <start>-<end>/*"
    /// Returns Some(total_size) if parseable, None if not present or unparseable
    fn parse_content_range_total_size(content_range: &str) -> Option<u64> {
        // Expected format: "bytes 200-1023/146515" or "bytes 200-1023/*"
        if !content_range.starts_with("bytes ") {
            return None;
        }

        // Find the '/' that separates range from total size
        if let Some(slash_pos) = content_range.rfind('/') {
            let total_size_str = &content_range[slash_pos + 1..];

            // Check if it's "*" (unknown size)
            if total_size_str == "*" {
                return None;
            }

            // Try to parse as number
            total_size_str.parse().ok()
        } else {
            None
        }
    }

    pub fn extract_metadata_from_response(
        &self,
        headers: &HashMap<String, String>,
    ) -> CacheMetadata {
        let etag = headers
            .get("etag")
            .or_else(|| headers.get("ETag"))
            .cloned()
            .unwrap_or_default();

        let last_modified = headers
            .get("last-modified")
            .or_else(|| headers.get("Last-Modified"))
            .cloned()
            .unwrap_or_default();

        // First try to get content-length from Content-Length header (for non-range responses)
        let mut content_length = headers
            .get("content-length")
            .or_else(|| headers.get("Content-Length"))
            .and_then(|s| s.parse().ok())
            .unwrap_or(0);

        // For range responses, try to extract total object size from Content-Range header
        // This provides the full object size even for partial content responses
        if let Some(content_range) = headers
            .get("content-range")
            .or_else(|| headers.get("Content-Range"))
        {
            if let Some(total_size) = Self::parse_content_range_total_size(content_range) {
                debug!("Extracted total object size from Content-Range: {} bytes (was: {} bytes from Content-Length)", 
                       total_size, content_length);
                content_length = total_size;
            }
        }

        let cache_control = headers
            .get("cache-control")
            .or_else(|| headers.get("Cache-Control"))
            .cloned();

        CacheMetadata {
            etag,
            last_modified,
            content_length,
            part_number: None, // Will be set separately for multipart requests
            cache_control,
            access_count: 0,
            last_accessed: SystemTime::now(),
        }
    }

    /// Extract complete ObjectMetadata from S3 response headers including all headers
    pub fn extract_object_metadata_from_response(
        &self,
        headers: &HashMap<String, String>,
    ) -> crate::cache_types::ObjectMetadata {
        let etag = headers
            .get("etag")
            .or_else(|| headers.get("ETag"))
            .cloned()
            .unwrap_or_default();

        // S3 PUT/CompleteMultipartUpload responses don't include a Last-Modified
        // header, so this is empty for a write-through entry and the field is
        // learned actively rather than passively. A GET that hits a write-cache
        // entry is a cache HIT that never reaches S3, and the proxy holds no AWS
        // credentials to originate a fetch of its own
        // (`docs/MULTIPART_UPLOAD.md`), so nothing observes the header unless a
        // request goes and asks for it. `check_object_expiration` therefore
        // treats an entry with no effective `Last-Modified` as requiring
        // revalidation: the first GET issues its own conditional and backfills
        // the header from the `304` response
        // (`CacheManager::backfill_write_cache_last_modified`). HEAD is never
        // served from cache while the field is unknown — see
        // `docs/CACHE_READ_PATHS.md` § "Header Behavior for Write-Cached
        // Objects". Spec: write-cache-last-modified.
        let last_modified = headers
            .get("last-modified")
            .or_else(|| headers.get("Last-Modified"))
            .cloned()
            .unwrap_or_default();

        // First try to get content-length from Content-Length header (for non-range responses)
        let mut content_length = headers
            .get("content-length")
            .or_else(|| headers.get("Content-Length"))
            .and_then(|s| s.parse().ok())
            .unwrap_or(0);

        // For range responses, try to extract total object size from Content-Range header
        // This provides the full object size even for partial content responses
        if let Some(content_range) = headers
            .get("content-range")
            .or_else(|| headers.get("Content-Range"))
        {
            if let Some(total_size) = Self::parse_content_range_total_size(content_range) {
                debug!("Extracted total object size from Content-Range: {} bytes (was: {} bytes from Content-Length)", 
                       total_size, content_length);
                content_length = total_size;
            }
        }

        let content_type = headers
            .get("content-type")
            .or_else(|| headers.get("Content-Type"))
            .cloned();

        // Store all response headers for complete response reconstruction
        // Filter out headers that should not be cached or are request-specific
        let mut response_headers = HashMap::new();
        for (key, value) in headers {
            let key_lower = key.to_lowercase();
            // Skip headers that are connection-specific or should not be cached
            if !matches!(
                key_lower.as_str(),
                "connection"
                    | "transfer-encoding"
                    | "date"
                    | "server"
                    | "x-amz-request-id"
                    | "x-amz-id-2"
            ) {
                // Store the original x-amz- header as-is
                // AWS SDK expects x-amz- headers and will parse them itself
                response_headers.insert(key.clone(), value.clone());
            }
        }

        crate::cache_types::ObjectMetadata::new_with_headers(
            etag,
            last_modified,
            content_length,
            content_type,
            response_headers,
        )
    }
}

/// URL parameter parsing utilities for S3 requests
pub(crate) struct S3UrlParams {
    pub part_number: Option<u32>,
    pub upload_id: Option<String>,
    pub uploads: bool,
}

impl S3UrlParams {
    /// Parse S3-specific parameters from query string
    pub(crate) fn parse_from_query(query: &str) -> Self {
        let mut part_number = None;
        let mut upload_id = None;
        let mut uploads = false;

        if query.is_empty() {
            return Self {
                part_number,
                upload_id,
                uploads,
            };
        }

        // Parse query parameters
        for param in query.split('&') {
            if let Some((key, value)) = param.split_once('=') {
                match key {
                    "partNumber" => {
                        if let Ok(part_num) = value.parse::<u32>() {
                            part_number = Some(part_num);
                        }
                    }
                    "uploadId" => {
                        upload_id =
                            Some(urlencoding::decode(value).unwrap_or_default().to_string());
                    }
                    "uploads" => {
                        uploads = true; // uploads parameter doesn't have a value
                    }
                    _ => {} // Ignore other parameters (including versionId)
                }
            } else if param == "uploads" {
                uploads = true; // Handle uploads parameter without value
            }
        }

        Self {
            part_number,
            upload_id,
            uploads,
        }
    }

    /// Check if this is a multipart upload operation
    pub fn is_multipart_upload(&self) -> bool {
        self.upload_id.is_some() || self.uploads || self.part_number.is_some()
    }
}

/// The proxy's internal sentinel headers. Each marks a precondition, or a synthesized
/// `Range`, that the proxy added, so the fetch paths can tell the proxy's own `412` from
/// the client's. They are not S3 headers: `handle_get_head_request` removes any a client
/// sends, and both request-context builders below remove them, so none reaches S3.
pub(crate) const PROXY_INTERNAL_HEADERS: [&str; 3] = [
    "x-proxy-injected-if-match",
    "x-proxy-injected-if-unmodified-since",
    "x-proxy-synthesized-full-object-range",
];

/// What [`header_map_to_string_map`] does with a header value that is not visible text.
///
/// The forwarding sites differed before this helper existed and each keeps its own
/// treatment: some left such a value out, others mapped it to an empty string.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum NonTextHeaderValue {
    /// Leave the value out. A name whose every value is non-text is absent from the map.
    Drop,
    /// A name whose every value is non-text maps to `""`.
    Empty,
}

/// Convert a request's [`hyper::HeaderMap`] to the lowercase-name map the forwarding paths
/// take, keeping every value of a header the client sent on more than one line.
///
/// The values of a repeated name are joined with `,` and no space, in arrival order. SigV4
/// canonicalises a multi-value header to exactly that join (each value trimmed, values
/// separated by commas), so S3 computes the same canonical header from the one joined line
/// as the client did from its separate lines. Collecting the `(name, value)` pairs straight
/// into a map kept only the last line, which changed a signed header's value and drew
/// `403 SignatureDoesNotMatch` for a valid request.
pub(crate) fn header_map_to_string_map(
    headers: &hyper::HeaderMap,
    non_text: NonTextHeaderValue,
) -> HashMap<String, String> {
    let mut out = HashMap::with_capacity(headers.keys_len());
    for name in headers.keys() {
        let mut joined: Option<String> = None;
        for value in headers.get_all(name) {
            let Ok(text) = value.to_str() else {
                continue;
            };
            match joined.as_mut() {
                Some(j) => {
                    j.push(',');
                    j.push_str(text);
                }
                None => joined = Some(text.to_string()),
            }
        }
        match (joined, non_text) {
            (Some(j), _) => {
                out.insert(name.as_str().to_string(), j);
            }
            (None, NonTextHeaderValue::Empty) => {
                out.insert(name.as_str().to_string(), String::new());
            }
            (None, NonTextHeaderValue::Drop) => {}
        }
    }
    out
}

/// Remove [`PROXY_INTERNAL_HEADERS`] from an outbound header map, case-insensitively.
fn strip_proxy_internal_headers(headers: &mut HashMap<String, String>) {
    headers.retain(|name, _| {
        !PROXY_INTERNAL_HEADERS
            .iter()
            .any(|internal| name.eq_ignore_ascii_case(internal))
    });
}

/// Helper function to build S3 request context from HTTP request
pub fn build_s3_request_context(
    method: Method,
    uri: Uri,
    headers: HashMap<String, String>,
    body: Option<Bytes>,
    host: String,
) -> S3RequestContext {
    let mut headers = headers;
    strip_proxy_internal_headers(&mut headers);
    crate::signed_request_proxy::add_via_for_egress(&mut headers, &uri);
    let request_size = body.as_ref().map(|b| b.len() as u64);

    // Build absolute URI for S3 request if the URI is relative
    let absolute_uri = if uri.scheme().is_none() {
        // URI is relative, construct absolute URI with https:// scheme. The authority
        // carries any explicit upstream port from the signed Host header so the egress
        // dials it and the upstream-override lookup keys on host:port (Req 3.4, 3.5).
        let path_and_query = uri
            .path_and_query()
            .map(|pq| pq.as_str())
            .unwrap_or(uri.path());
        format!(
            "https://{}{}",
            build_egress_authority(&host, headers.get("host").map(|s| s.as_str())),
            path_and_query
        )
        .parse()
        .unwrap_or(uri) // Fallback to original URI if parsing fails
    } else {
        // URI is already absolute
        uri
    };

    S3RequestContext {
        method,
        uri: absolute_uri,
        headers,
        body,
        host,
        request_size,
        operation_type: None,
        allow_streaming: true, // Stream by default — buffering delays time-to-first-byte
        body_reserved_by_caller: None,
    }
}

/// Helper function to build S3 request context with operation type
pub(crate) fn build_s3_request_context_with_operation(
    method: Method,
    uri: Uri,
    headers: HashMap<String, String>,
    body: Option<Bytes>,
    host: String,
    operation_type: Option<String>,
) -> S3RequestContext {
    let mut headers = headers;
    strip_proxy_internal_headers(&mut headers);
    crate::signed_request_proxy::add_via_for_egress(&mut headers, &uri);
    let request_size = body.as_ref().map(|b| b.len() as u64);

    // Build absolute URI for S3 request if the URI is relative
    let absolute_uri = if uri.scheme().is_none() {
        // URI is relative, construct absolute URI with https:// scheme. The authority
        // carries any explicit upstream port from the signed Host header so the egress
        // dials it and the upstream-override lookup keys on host:port (Req 3.4, 3.5).
        let path_and_query = uri
            .path_and_query()
            .map(|pq| pq.as_str())
            .unwrap_or(uri.path());
        format!(
            "https://{}{}",
            build_egress_authority(&host, headers.get("host").map(|s| s.as_str())),
            path_and_query
        )
        .parse()
        .unwrap_or(uri) // Fallback to original URI if parsing fails
    } else {
        // URI is already absolute
        uri
    };

    S3RequestContext {
        method,
        uri: absolute_uri,
        headers,
        body,
        host,
        request_size,
        operation_type,
        allow_streaming: true, // Enable streaming for bypass operations
        body_reserved_by_caller: None,
    }
}

/// Rewrite a URI's authority (host) from a hostname to an IP address while preserving
/// scheme, path, and query. Used by IP distribution to make hyper create per-IP pools.
///
/// The host the request targeted is carried into the rewritten authority's userinfo
/// (`{host}@{ip}[:port]`), so the TLS layer uses the name this request asked for.
/// Without it the connector sees only an address and has to recover a name by
/// searching the registered endpoints, which answers with the lexicographically
/// smallest endpoint holding that address. Every virtual-hosted bucket hostname in a
/// region resolves to one shared address set, so that answer is routinely a different
/// request's name, and a name the upstream certificate does not cover fails
/// verification.
///
/// Three properties make the carrier safe, each pinned by a test below:
///
/// 1. `Uri::host()` and `Uri::port_u16()` ignore userinfo (`http::uri::Authority`
///    splits the host off after the last `@`), so the connector still dials the
///    address IP distribution chose.
/// 2. Nothing of the userinfo reaches the wire. hyper sends an origin-form request
///    target on HTTP/1, and the `Host` header is set here from the signed request.
/// 3. hyper's connection-pool key is the whole authority, so the pool holds one entry
///    per host-and-address pair rather than one per address.
///
/// An IP-literal host is not carried: it names no certificate to verify, and an IPv6
/// literal's brackets are not valid in userinfo. A host that will not parse inside an
/// authority leaves the rewrite returning `Err`, and both callers then forward on the
/// original hostname.
fn rewrite_uri_authority(original: &Uri, ip: &IpAddr) -> std::result::Result<Uri, String> {
    let scheme = original.scheme_str().unwrap_or("https");
    let port_suffix = match original.port_u16() {
        Some(443) if scheme == "https" => String::new(),
        Some(80) if scheme == "http" => String::new(),
        Some(port) => format!(":{}", port),
        None => String::new(),
    };
    let ip_authority = match ip {
        IpAddr::V6(v6) => format!("[{}]{}", v6, port_suffix),
        IpAddr::V4(v4) => format!("{}{}", v4, port_suffix),
    };
    let path_and_query = original
        .path_and_query()
        .map(|pq| pq.as_str())
        .unwrap_or("/");
    // Carry the request's own host to the connector (see the doc comment). A host
    // that is already an IP literal is left out: `[` is not valid in userinfo, and an
    // address names no certificate for the connector to prefer it over.
    let userinfo = match original.host() {
        Some(host) if !host.starts_with('[') && host.parse::<IpAddr>().is_err() => {
            format!("{}@", host)
        }
        _ => String::new(),
    };
    let new_uri_str = format!(
        "{}://{}{}{}",
        scheme, userinfo, ip_authority, path_and_query
    );
    new_uri_str
        .parse::<Uri>()
        .map_err(|e| format!("Failed to parse rewritten URI '{}': {}", new_uri_str, e))
}

/// Format a hostname for use in a URI authority, bracketing IPv6 literals.
fn format_authority_host(host: &str, port: Option<u16>) -> String {
    let bracketed = if host.contains(':') {
        format!("[{}]", host)
    } else {
        host.to_string()
    };
    match port {
        Some(p) => format!("{}:{}", bracketed, p),
        None => bracketed,
    }
}

/// Extract an explicit port from a `Host` header value, if one is present.
///
/// Handles the RFC 3986 authority forms `host:port`, `ipv4:port`, and the bracketed
/// `[ipv6]:port`. Returns `None` for a bare host (no port), an empty/invalid port, or
/// an unbracketed IPv6 literal (ambiguous, not legal in a `Host` header).
pub(crate) fn host_header_port(value: &str) -> Option<u16> {
    let value = value.trim();
    if value.is_empty() {
        return None;
    }
    // Bracketed IPv6: `[..]` optionally followed by `:port`.
    if let Some(rest) = value.strip_prefix('[') {
        let end = rest.find(']')?;
        let after = &rest[end + 1..];
        return after.strip_prefix(':').and_then(|p| p.parse::<u16>().ok());
    }
    // Unbracketed: at most one colon may separate host and port. More than one colon
    // implies an unbracketed IPv6 literal, which has no extractable port here.
    match value.rsplit_once(':') {
        Some((host, port)) if !host.contains(':') => port.parse::<u16>().ok(),
        _ => None,
    }
}

/// Build the absolute-egress URI authority (`host[:port]`) for a request that arrived
/// in relative form.
///
/// The caching egress is HTTP-origin: a forward-proxy client targets
/// `http://host[:port]` and signs `Host: host[:port]`, so any explicit upstream port
/// lives in the signed `Host` header (the Signed_Authority, forwarded verbatim). To
/// dial that port and let the upstream-override lookup key on `host:port`
/// (Requirements 3.4, 3.5, 5.1), carry the `Host` header's port into the constructed
/// authority. The host component is always the port-stripped `host` (IPv6-bracketed by
/// `format_authority_host`), so `context.host` semantics and the cache key are
/// unchanged. When the `Host` header carries no port (the standard S3 case, and
/// forward-proxy without an explicit port), the result is byte-for-byte today's
/// authority — the `https` scheme is cosmetic and is never used to default the port to
/// 443.
pub(crate) fn build_egress_authority(host: &str, host_header: Option<&str>) -> String {
    format_authority_host(host, host_header.and_then(host_header_port))
}

/// Which attempt `try_forward_request_on` is making, which decides whether a lost
/// connection counts against its IP.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Attempt {
    /// The pooled attempt, which `forward_request` retries once if its connection is lost.
    First,
    /// The one retry on a new connection, which nothing retries again.
    Retry,
}

/// The typed error for a request hyper-util could not send, built the same way at every
/// send site.
///
/// Typed, so the lost-connection retry never parses text. `message` is the text
/// `HttpError` carried for these failures, so `should_retry_error` decides as before;
/// `detail` is the full source chain, which hyper-util's own Display drops (it prints
/// only the kind, e.g. "client error (SendRequest)").
pub(crate) fn send_failure(err: &hyper_util::client::legacy::Error) -> ProxyError {
    ProxyError::UpstreamSendFailed {
        message: format!("Failed to send request: {}", err),
        detail: error_chain(err),
        kind: classify_send_failure(err),
    }
}

/// Every level of an error's source chain, joined with ": ", adjacent repeats dropped.
///
/// hyper-util's client error prints only its kind ("client error (SendRequest)"); the
/// cause that says what happened to the connection is further down the chain.
pub(crate) fn error_chain(err: &(dyn std::error::Error + 'static)) -> String {
    let mut parts: Vec<String> = Vec::new();
    let mut current: Option<&(dyn std::error::Error + 'static)> = Some(err);
    while let Some(e) = current {
        let text = e.to_string();
        if parts.last() != Some(&text) {
            parts.push(text);
        }
        current = e.source();
    }
    parts.join(": ")
}

/// Classify a hyper-util client error as a lost connection, a connect failure, or other.
///
/// Lost: the chain holds a `hyper::Error` that is an incomplete message ("connection
/// closed before message completed"), or an io error of kind ConnectionReset,
/// ConnectionAborted, BrokenPipe or UnexpectedEof, and the error did not come from
/// connecting. `hyper::Error::is_closed` is not counted (its documented meaning is a
/// closed sender channel, not a dead socket), nor is `is_canceled` (hyper-util already
/// retries a canceled request on a reused connection itself).
pub(crate) fn classify_send_failure(
    err: &hyper_util::client::legacy::Error,
) -> UpstreamSendFailureKind {
    if err.is_connect() {
        return UpstreamSendFailureKind::Connect;
    }
    let mut current: Option<&(dyn std::error::Error + 'static)> = Some(err);
    while let Some(e) = current {
        if let Some(hyper_err) = e.downcast_ref::<hyper::Error>() {
            if hyper_err.is_incomplete_message() {
                return UpstreamSendFailureKind::ConnectionLost;
            }
        }
        if let Some(io_err) = e.downcast_ref::<std::io::Error>() {
            if is_lost_connection_io_kind(io_err.kind()) {
                return UpstreamSendFailureKind::ConnectionLost;
            }
        }
        current = e.source();
    }
    UpstreamSendFailureKind::Other
}

/// The io error kinds that mean an established connection went away under a request.
fn is_lost_connection_io_kind(kind: std::io::ErrorKind) -> bool {
    matches!(
        kind,
        std::io::ErrorKind::ConnectionReset
            | std::io::ErrorKind::ConnectionAborted
            | std::io::ErrorKind::BrokenPipe
            | std::io::ErrorKind::UnexpectedEof
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::ConnectionPoolConfig;

    #[test]
    fn header_map_to_string_map_joins_repeated_values_in_arrival_order() {
        let mut h = hyper::HeaderMap::new();
        h.append("x-amz-object-attributes", "ETag".parse().unwrap());
        h.append("x-amz-date", "20261017T000000Z".parse().unwrap());
        h.append("x-amz-object-attributes", "ObjectSize".parse().unwrap());
        h.append("x-amz-object-attributes", "Checksum".parse().unwrap());
        h.append(
            "x-non-text",
            hyper::header::HeaderValue::from_bytes(b"\xff").unwrap(),
        );
        h.append("x-mixed", "kept".parse().unwrap());
        h.append(
            "x-mixed",
            hyper::header::HeaderValue::from_bytes(b"\xfe").unwrap(),
        );
        for mode in [NonTextHeaderValue::Drop, NonTextHeaderValue::Empty] {
            let m = header_map_to_string_map(&h, mode);
            // Comma, no space: the SigV4 canonical join of a multi-value header.
            assert_eq!(
                m.get("x-amz-object-attributes").map(String::as_str),
                Some("ETag,ObjectSize,Checksum"),
                "{mode:?}"
            );
            // A header sent once is unchanged.
            assert_eq!(
                m.get("x-amz-date").map(String::as_str),
                Some("20261017T000000Z")
            );
            // A non-text value among text values is left out of the join.
            assert_eq!(m.get("x-mixed").map(String::as_str), Some("kept"));
        }
        // A name whose only value is non-text: absent under Drop, "" under Empty.
        assert!(!header_map_to_string_map(&h, NonTextHeaderValue::Drop).contains_key("x-non-text"));
        assert_eq!(
            header_map_to_string_map(&h, NonTextHeaderValue::Empty)
                .get("x-non-text")
                .map(String::as_str),
            Some("")
        );
        // Names arrive lowercase from hyper and stay lowercase.
        assert!(header_map_to_string_map(&h, NonTextHeaderValue::Drop)
            .keys()
            .all(|k| k.chars().all(|c| !c.is_ascii_uppercase())));
    }

    fn create_test_config() -> ConnectionPoolConfig {
        ConnectionPoolConfig {
            max_connections_per_ip: 10,
            dns_refresh_interval: Duration::from_secs(60),
            connection_timeout: Duration::from_secs(10),
            idle_timeout: Duration::from_secs(60),
            keepalive_enabled: true,
            max_idle_per_host: 1,
            max_lifetime: Duration::from_secs(300),
            pool_check_interval: Duration::from_secs(10),
            dns_servers: Vec::new(),
            endpoint_overrides: std::collections::HashMap::new(),
            ip_distribution_enabled: false,
            max_idle_per_ip: 10,
            ..Default::default()
        }
    }

    #[test]
    fn test_s3_client_initialization() {
        // Install default crypto provider for Rustls
        let _ = rustls::crypto::ring::default_provider().install_default();

        // Test that S3 client can be created with system root certificates
        let config = create_test_config();
        let result = S3Client::new(&config, None);

        // Skip TLS validation in test environments where certificates may not be available
        if result.is_err() {
            eprintln!("Skipping TLS test - certificates not available in test environment");
            return;
        }

        let client = result.unwrap();
        assert_eq!(client.request_timeout, Duration::from_secs(30));
        assert!(client.keepalive_enabled);
    }

    #[test]
    fn test_s3_client_has_tls_connector() {
        // Install default crypto provider for Rustls
        let _ = rustls::crypto::ring::default_provider().install_default();

        // Test that TLS connector is properly initialized
        let config = create_test_config();
        let result = S3Client::new(&config, None);

        // Skip TLS validation in test environments where certificates may not be available
        if result.is_err() {
            eprintln!("Skipping TLS test - certificates not available in test environment");
            return;
        }

        let client = result.unwrap();

        // The TLS connector should be initialized (we can't directly test it without making a connection,
        // but we can verify the client was created successfully which means TLS setup worked)
        assert_eq!(client.request_timeout, Duration::from_secs(30));
    }

    #[test]
    fn test_metadata_extraction() {
        // Install default crypto provider for Rustls
        let _ = rustls::crypto::ring::default_provider().install_default();

        let config = create_test_config();
        let result = S3Client::new(&config, None);

        // Skip TLS validation in test environments where certificates may not be available
        if result.is_err() {
            eprintln!("Skipping TLS test - certificates not available in test environment");
            return;
        }

        let client = result.unwrap();
        let mut headers = HashMap::new();
        headers.insert("etag".to_string(), "\"abc123\"".to_string());
        headers.insert(
            "last-modified".to_string(),
            "Wed, 21 Oct 2015 07:28:00 GMT".to_string(),
        );
        headers.insert("content-length".to_string(), "1024".to_string());
        headers.insert("cache-control".to_string(), "max-age=3600".to_string());

        let metadata = client.extract_metadata_from_response(&headers);

        assert_eq!(metadata.etag, "\"abc123\"");
        assert_eq!(metadata.last_modified, "Wed, 21 Oct 2015 07:28:00 GMT");
        assert_eq!(metadata.content_length, 1024);
        assert_eq!(metadata.cache_control, Some("max-age=3600".to_string()));
        assert_eq!(metadata.part_number, None);
    }

    #[test]
    fn test_build_s3_request_context() {
        let method = Method::GET;
        let uri: Uri = "https://s3.amazonaws.com/bucket/key".parse().unwrap();
        let mut headers = HashMap::new();
        headers.insert("host".to_string(), "s3.amazonaws.com".to_string());
        let body = Some(Bytes::from("test data"));
        let host = "s3.amazonaws.com".to_string();

        let context = build_s3_request_context(
            method.clone(),
            uri.clone(),
            headers.clone(),
            body.clone(),
            host.clone(),
        );

        assert_eq!(context.method, method);
        assert_eq!(context.uri, uri);
        // The input headers are kept and this process's `Via` is the one addition.
        let mut expected = headers.clone();
        expected.insert(
            "Via".to_string(),
            crate::signed_request_proxy::append_via(None),
        );
        assert_eq!(context.headers, expected);
        assert_eq!(context.body, body);
        assert_eq!(context.host, host);
        assert_eq!(context.request_size, Some(9)); // "test data" is 9 bytes
    }

    #[test]
    fn test_host_header_port_parsing() {
        // Validates: Requirements 3.4, 3.5
        assert_eq!(host_header_port("store:9000"), Some(9000));
        assert_eq!(host_header_port("127.0.0.1:9000"), Some(9000));
        assert_eq!(host_header_port("[::1]:9000"), Some(9000));
        assert_eq!(host_header_port(" store:9000 "), Some(9000)); // trimmed
                                                                  // No explicit port -> None (egress keeps today's port-defaulting behaviour).
        assert_eq!(host_header_port("store"), None);
        assert_eq!(host_header_port("s3.amazonaws.com"), None);
        assert_eq!(host_header_port("[::1]"), None);
        assert_eq!(host_header_port(""), None);
        // Unbracketed IPv6 is ambiguous and yields no port.
        assert_eq!(host_header_port("::1"), None);
        // Invalid port digits.
        assert_eq!(host_header_port("store:notaport"), None);
    }

    #[test]
    fn test_build_egress_authority_preserves_explicit_port() {
        // Validates: Requirements 3.4, 3.5 - the signed Host header's explicit port is
        // carried into the constructed authority so the egress dials it.
        assert_eq!(
            build_egress_authority("store", Some("store:9000")),
            "store:9000"
        );
        assert_eq!(
            build_egress_authority("127.0.0.1", Some("127.0.0.1:9000")),
            "127.0.0.1:9000"
        );
    }

    #[test]
    fn test_build_egress_authority_no_port_unchanged() {
        // Validates: Requirement 3.5 - without an explicit port the authority is
        // byte-for-byte today's value (the https scheme never defaults the port to 443).
        assert_eq!(
            build_egress_authority("s3.amazonaws.com", Some("s3.amazonaws.com")),
            "s3.amazonaws.com"
        );
        assert_eq!(
            build_egress_authority("s3.amazonaws.com", None),
            "s3.amazonaws.com"
        );
    }

    #[test]
    fn test_build_s3_request_context_relative_preserves_port() {
        // Validates: Requirements 3.4, 3.5 - a forward-proxy request to an explicit
        // upstream port produces an absolute egress URI carrying that port, so the
        // connector's uri.port_u16() returns it. context.host stays port-stripped.
        let mut headers = HashMap::new();
        headers.insert("host".to_string(), "store:9000".to_string());
        let uri: Uri = "/bucket/key".parse().unwrap();

        let context = build_s3_request_context(
            Method::GET,
            uri,
            headers,
            None,
            "store".to_string(), // port-stripped host (cache key / context.host)
        );

        assert_eq!(context.uri.host(), Some("store"));
        assert_eq!(context.uri.port_u16(), Some(9000));
        assert_eq!(context.uri.scheme_str(), Some("https"));
        assert_eq!(context.uri.path(), "/bucket/key");
        assert_eq!(context.host, "store"); // unchanged: port-stripped
    }

    #[test]
    fn test_build_s3_request_context_relative_no_port_unchanged() {
        // Validates: Requirement 3.5 - without an explicit port the constructed URI is
        // identical to today's (no port, https scheme), so non-overridden egress is
        // byte-for-byte unchanged.
        let mut headers = HashMap::new();
        headers.insert("host".to_string(), "s3.amazonaws.com".to_string());
        let uri: Uri = "/bucket/key?x=1".parse().unwrap();

        let context = build_s3_request_context(
            Method::GET,
            uri,
            headers,
            None,
            "s3.amazonaws.com".to_string(),
        );

        assert_eq!(
            context.uri.to_string(),
            "https://s3.amazonaws.com/bucket/key?x=1"
        );
        assert_eq!(context.uri.port_u16(), None);
    }

    // ---- Task 4.3* — Signature integrity (Property 3) ----

    /// Build a raw `upstream_overrides` config map from `(key, scheme, validate_tls)`
    /// triples, mirroring what `S3Client::new` parses from `ConnectionPoolConfig`.
    fn override_map(
        entries: &[(&str, crate::config::UpstreamScheme, bool)],
    ) -> std::collections::HashMap<String, crate::config::UpstreamOverrideConfig> {
        entries
            .iter()
            .map(|(key, scheme, validate_tls)| {
                (
                    (*key).to_string(),
                    crate::config::UpstreamOverrideConfig {
                        scheme: scheme.clone(),
                        validate_tls: *validate_tls,
                    },
                )
            })
            .collect()
    }

    #[test]
    fn test_override_resolution_drives_ip_distribution_bypass() {
        // Validates: Requirements 5.1, 5.2, 5.3
        //
        // `try_forward_request` keys the IP-distribution-rewrite skip on
        // `self.upstream_overrides.resolve(host, port).is_some()`. This test pins that
        // decision: a matched target resolves to `Some(mode)` (so the rewrite is
        // skipped and the signed authority survives), while an off-override authority
        // resolves to `None` (so the rewrite still happens, unchanged behaviour).
        use crate::config::UpstreamScheme;
        use crate::upstream_overrides::{TransportMode, UpstreamOverrides};

        let raw = override_map(&[
            // Hostname entry the fleet verification depends on: real S3 over
            // plaintext HTTP on port 80.
            ("s3.us-east-1.amazonaws.com:80", UpstreamScheme::Http, true),
            // IP-literal entry (local plaintext store).
            ("127.0.0.1:9000", UpstreamScheme::Http, true),
        ]);
        let overrides = UpstreamOverrides::from_config(&raw);

        // Matched hostname authority resolves to Some(Plaintext): because the lookup
        // matches, `try_forward_request` skips the IP-distribution rewrite, so the
        // authority is NOT rewritten to an S3 IP and the override keeps matching — the
        // exact path the fleet test relies on.
        assert_eq!(
            overrides.resolve("s3.us-east-1.amazonaws.com", 80),
            Some(TransportMode::Plaintext),
            "hostname override must match the un-rewritten authority (fleet T22 path)"
        );
        // Matched IP-literal authority also resolves, triggering the bypass.
        assert_eq!(
            overrides.resolve("127.0.0.1", 9000),
            Some(TransportMode::Plaintext),
            "IP-literal override must match so the rewrite is skipped"
        );

        // Off-override authorities resolve to None, so the IP-distribution rewrite
        // still happens for non-matched targets (purely additive).
        assert_eq!(
            overrides.resolve("s3.us-east-1.amazonaws.com", 443),
            None,
            "same host on the non-overridden port must NOT match (port is part of key)"
        );
        assert_eq!(
            overrides.resolve("s3.eu-west-1.amazonaws.com", 80),
            None,
            "a different region host must NOT match"
        );
        assert_eq!(
            overrides.resolve("127.0.0.1", 8080),
            None,
            "same IP on a different port must NOT match"
        );
    }

    #[test]
    fn test_matched_override_preserves_signed_host_verbatim() {
        // Validates: Requirements 5.1, 5.3
        //
        // For a matched override the rewrite is skipped and the signed authority is
        // forwarded verbatim. Confirm the constructed egress authority equals the
        // client-signed `Host` (including port) and that the preserved authority STILL
        // resolves to the override — i.e. no rewrite/normalization breaks the match.
        use crate::config::UpstreamScheme;
        use crate::upstream_overrides::UpstreamOverrides;

        let raw = override_map(&[("store:9000", UpstreamScheme::Https, false)]);
        let overrides = UpstreamOverrides::from_config(&raw);

        let signed_host = "store:9000";
        // The signed Host's explicit port is carried into the egress authority verbatim.
        let egress = build_egress_authority("store", Some(signed_host));
        assert_eq!(
            egress, "store:9000",
            "signed Host port must be preserved verbatim (no strip/re-case/rewrite)"
        );

        // The preserved (un-rewritten) authority still matches the override, so the
        // transport selection and the signed Host stay in agreement.
        let port = host_header_port(signed_host).unwrap_or(80);
        assert_eq!(port, 9000);
        assert!(
            overrides.resolve("store", port).is_some(),
            "the verbatim-preserved authority must keep matching the override"
        );
    }

    #[test]
    fn test_upstream_tls_validation_failure_is_not_retryable() {
        // Validates: Requirements 4.1, 4.3 (Property 5)
        //
        // A `TlsValidated` certificate failure is a configuration error that cannot
        // succeed on retry. `should_retry_error` must classify it as non-retryable, so
        // the proxy never retries (and the 400 mapping never downgrades).
        let _ = rustls::crypto::ring::default_provider().install_default();

        let config = create_test_config();
        let result = S3Client::new(&config, None);
        // Follow the existing guard pattern: skip if certs are unavailable in the test
        // environment (S3Client::new loads the system trust store).
        if result.is_err() {
            eprintln!("Skipping TLS test - certificates not available in test environment");
            return;
        }
        let client = result.unwrap();

        let err = ProxyError::UpstreamTlsValidationFailed {
            endpoint: "store:9000".to_string(),
            source_err: "bad cert".to_string(),
        };
        assert!(
            !client.should_retry_error(&err),
            "UpstreamTlsValidationFailed must be non-retryable (no retry storm, no downgrade)"
        );

        // Control: a genuine connection error IS retryable, proving the predicate is
        // not trivially returning false for every input.
        assert!(
            client.should_retry_error(&ProxyError::ConnectionError("conn reset".to_string())),
            "connection errors remain retryable (sanity control)"
        );
    }

    #[test]
    fn test_retry_config_defaults() {
        let config = RetryConfig::default();
        assert_eq!(config.max_retries, 3);
        assert_eq!(config.initial_delay, Duration::from_millis(100));
        assert_eq!(config.max_delay, Duration::from_secs(30));
        assert_eq!(config.backoff_multiplier, 2.0);
    }

    #[test]
    fn test_parse_content_range_total_size() {
        // Test valid Content-Range headers
        assert_eq!(
            S3Client::parse_content_range_total_size("bytes 200-1023/146515"),
            Some(146515)
        );
        assert_eq!(
            S3Client::parse_content_range_total_size("bytes 0-1023/5242880"),
            Some(5242880)
        );
        assert_eq!(
            S3Client::parse_content_range_total_size("bytes 1000-1999/2000"),
            Some(2000)
        );

        // Test Content-Range with unknown total size
        assert_eq!(
            S3Client::parse_content_range_total_size("bytes 200-1023/*"),
            None
        );

        // Test invalid formats
        assert_eq!(S3Client::parse_content_range_total_size("invalid"), None);
        assert_eq!(
            S3Client::parse_content_range_total_size("bytes 200-1023"),
            None
        );
        assert_eq!(
            S3Client::parse_content_range_total_size("bytes 200-1023/invalid"),
            None
        );
        assert_eq!(S3Client::parse_content_range_total_size(""), None);
    }

    #[test]
    fn test_metadata_extraction_with_content_range() {
        // Install default crypto provider for Rustls
        let _ = rustls::crypto::ring::default_provider().install_default();

        let config = create_test_config();
        let result = S3Client::new(&config, None);

        // Skip TLS validation in test environments where certificates may not be available
        if result.is_err() {
            eprintln!("Skipping TLS test - certificates not available in test environment");
            return;
        }

        let client = result.unwrap();

        // Test range response with Content-Range header
        let mut headers = HashMap::new();
        headers.insert("etag".to_string(), "\"abc123\"".to_string());
        headers.insert(
            "last-modified".to_string(),
            "Wed, 21 Oct 2015 07:28:00 GMT".to_string(),
        );
        headers.insert("content-length".to_string(), "1024".to_string()); // Size of this range
        headers.insert(
            "content-range".to_string(),
            "bytes 0-1023/5242880".to_string(),
        ); // Total object size

        let metadata = client.extract_metadata_from_response(&headers);

        assert_eq!(metadata.etag, "\"abc123\"");
        assert_eq!(metadata.last_modified, "Wed, 21 Oct 2015 07:28:00 GMT");
        assert_eq!(metadata.content_length, 5242880); // Should use total size from Content-Range, not Content-Length

        // Test range response with unknown total size
        let mut headers2 = HashMap::new();
        headers2.insert("etag".to_string(), "\"def456\"".to_string());
        headers2.insert("content-length".to_string(), "2048".to_string());
        headers2.insert("content-range".to_string(), "bytes 1000-3047/*".to_string()); // Unknown total size

        let metadata2 = client.extract_metadata_from_response(&headers2);

        assert_eq!(metadata2.etag, "\"def456\"");
        assert_eq!(metadata2.content_length, 2048); // Should fall back to Content-Length
    }

    // --- URI rewriting tests (Task 6.3) ---

    #[test]
    fn test_rewrite_uri_authority_ipv4() {
        // Validates: Requirement 1.1 - URI authority rewritten from hostname to IP
        let uri: Uri = "https://s3.eu-west-1.amazonaws.com/bucket/key"
            .parse()
            .unwrap();
        let ip: IpAddr = "52.92.17.224".parse().unwrap();

        let result = rewrite_uri_authority(&uri, &ip).unwrap();

        assert_eq!(result.scheme_str(), Some("https"));
        assert_eq!(result.host(), Some("52.92.17.224"));
        assert_eq!(result.path(), "/bucket/key");
    }

    #[test]
    fn test_rewrite_uri_authority_ipv6() {
        // Validates: Requirement 1.1 - IPv6 addresses wrapped in brackets
        let uri: Uri = "https://s3.eu-west-1.amazonaws.com/bucket/key"
            .parse()
            .unwrap();
        let ip: IpAddr = "2600:1f18:243e:b800::1".parse().unwrap();

        let result = rewrite_uri_authority(&uri, &ip).unwrap();

        assert_eq!(result.scheme_str(), Some("https"));
        assert_eq!(result.host(), Some("[2600:1f18:243e:b800::1]"));
        assert_eq!(result.path(), "/bucket/key");
    }

    #[test]
    fn test_rewrite_uri_authority_preserves_path_and_query() {
        // Validates: Requirement 2.3 - all other request components preserved
        let uri: Uri = "https://s3.amazonaws.com/bucket/key?partNumber=1&uploadId=abc"
            .parse()
            .unwrap();
        let ip: IpAddr = "52.92.17.224".parse().unwrap();

        let result = rewrite_uri_authority(&uri, &ip).unwrap();

        assert_eq!(result.path(), "/bucket/key");
        assert_eq!(result.query(), Some("partNumber=1&uploadId=abc"));
    }

    #[test]
    fn test_rewrite_uri_authority_non_default_port() {
        // Validates: Requirement 1.1 - non-default ports preserved
        let uri: Uri = "https://s3.amazonaws.com:8443/bucket/key".parse().unwrap();
        let ip: IpAddr = "52.92.17.224".parse().unwrap();

        let result = rewrite_uri_authority(&uri, &ip).unwrap();

        assert_eq!(result.host(), Some("52.92.17.224"));
        assert_eq!(result.port_u16(), Some(8443));
        assert_eq!(result.path(), "/bucket/key");
    }

    #[test]
    fn test_rewrite_uri_authority_default_https_port_omitted() {
        // Default port 443 for https should not appear in the rewritten URI
        let uri: Uri = "https://s3.amazonaws.com:443/bucket/key".parse().unwrap();
        let ip: IpAddr = "10.0.0.1".parse().unwrap();

        let result = rewrite_uri_authority(&uri, &ip).unwrap();

        assert_eq!(result.port_u16(), None);
        assert_eq!(result.host(), Some("10.0.0.1"));
    }

    #[test]
    fn test_rewrite_uri_authority_http_scheme() {
        let uri: Uri = "http://s3.amazonaws.com/bucket/key".parse().unwrap();
        let ip: IpAddr = "52.92.17.224".parse().unwrap();

        let result = rewrite_uri_authority(&uri, &ip).unwrap();

        assert_eq!(result.scheme_str(), Some("http"));
        assert_eq!(result.host(), Some("52.92.17.224"));
    }

    #[test]
    fn test_rewrite_uri_authority_carries_the_original_host_as_userinfo() {
        // The carrier proof, properties 1 and 3 (property 2, nothing on the wire,
        // is pinned by `https_connector`'s loopback-origin test, which reads the
        // bytes an origin receives).
        let uri: Uri = "https://my.dotted.bucket.s3.us-west-2.amazonaws.com/bucket/key"
            .parse()
            .unwrap();
        let ip: IpAddr = "52.92.17.224".parse().unwrap();
        let result = rewrite_uri_authority(&uri, &ip).unwrap();
        // 1. The connector still dials the address IP distribution chose: `host()`
        //    and `port_u16()` read past the userinfo.
        assert_eq!(result.host(), Some("52.92.17.224"));
        assert_eq!(result.port_u16(), None);
        assert_eq!(result.scheme_str(), Some("https"));
        assert_eq!(result.path(), "/bucket/key");
        // 3. hyper's pool key is `(scheme, authority)`, and the authority carries the
        //    host, so the pool holds one entry per host-and-address pair.
        assert_eq!(
            result.authority().map(|a| a.as_str()),
            Some("my.dotted.bucket.s3.us-west-2.amazonaws.com@52.92.17.224"),
            "the targeted host must survive in the authority for the connector to read"
        );
    }

    #[test]
    fn test_rewrite_uri_authority_carrier_survives_a_non_default_port() {
        let uri: Uri = "http://bucket.s3.eu-west-2.amazonaws.com:8080/key"
            .parse()
            .unwrap();
        let ip: IpAddr = "52.92.17.224".parse().unwrap();
        let result = rewrite_uri_authority(&uri, &ip).unwrap();
        assert_eq!(result.host(), Some("52.92.17.224"));
        assert_eq!(result.port_u16(), Some(8080));
        assert_eq!(
            result.authority().map(|a| a.as_str()),
            Some("bucket.s3.eu-west-2.amazonaws.com@52.92.17.224:8080")
        );
    }

    #[test]
    fn test_rewrite_uri_authority_does_not_carry_an_ip_literal_host() {
        // An address names no certificate, and an IPv6 literal's brackets are not
        // valid in userinfo, so neither is carried and the rewrite is unchanged.
        let ip: IpAddr = "52.92.17.224".parse().unwrap();
        for host in ["http://10.1.2.3/key", "http://[2600:1f18::1]/key"] {
            let uri: Uri = host.parse().unwrap();
            let result = rewrite_uri_authority(&uri, &ip).unwrap();
            assert_eq!(
                result.authority().map(|a| a.as_str()),
                Some("52.92.17.224"),
                "{host} must rewrite to the bare address"
            );
        }
    }

    #[test]
    fn test_pool_max_idle_per_host_ip_distribution_enabled() {
        // Validates: Requirement 5.2 - max_idle_per_ip (10) used when IP distribution enabled
        let mut config = create_test_config();
        config.ip_distribution_enabled = true;
        config.max_idle_per_ip = 10;
        config.max_idle_per_host = 100;

        let pool_max_idle = if config.ip_distribution_enabled {
            config.max_idle_per_ip
        } else {
            config.max_idle_per_host
        };

        assert_eq!(pool_max_idle, 10);
    }

    #[test]
    fn test_pool_max_idle_per_host_ip_distribution_disabled() {
        // Validates: Requirement 5.3 - max_idle_per_host (100) used when IP distribution disabled
        let mut config = create_test_config();
        config.ip_distribution_enabled = false;
        config.max_idle_per_ip = 10;
        config.max_idle_per_host = 100;

        let pool_max_idle = if config.ip_distribution_enabled {
            config.max_idle_per_ip
        } else {
            config.max_idle_per_host
        };

        assert_eq!(pool_max_idle, 100);
    }

    // --- Graceful degradation tests (Task 11.3, Requirements 7.1, 7.2) ---

    #[test]
    fn test_rewrite_uri_authority_path_only_uri() {
        // Validates: Requirement 7.2
        // Edge case: a URI with no scheme or authority (path-only).
        // rewrite_uri_authority falls back to scheme "https" and path "/".
        // The function should still produce a valid URI without panicking.
        let uri: Uri = "/bucket/key".parse().unwrap();
        let ip: IpAddr = "10.0.0.1".parse().unwrap();

        let result = rewrite_uri_authority(&uri, &ip);

        // Should succeed — the function fills in defaults for missing components
        assert!(result.is_ok());
        let rewritten = result.unwrap();
        assert_eq!(rewritten.scheme_str(), Some("https"));
        assert_eq!(rewritten.host(), Some("10.0.0.1"));
        assert_eq!(rewritten.path(), "/bucket/key");
    }

    #[test]
    fn test_rewrite_uri_authority_root_path_no_query() {
        // Validates: Requirement 7.2
        // Edge case: URI with scheme and authority but no path or query.
        // path_and_query() returns None, so the function falls back to "/".
        let uri: Uri = "https://s3.amazonaws.com".parse().unwrap();
        let ip: IpAddr = "52.92.17.224".parse().unwrap();

        let result = rewrite_uri_authority(&uri, &ip).unwrap();

        assert_eq!(result.scheme_str(), Some("https"));
        assert_eq!(result.host(), Some("52.92.17.224"));
        assert_eq!(result.path(), "/");
    }

    #[test]
    fn test_format_authority_host_brackets_ipv6() {
        // Validates: Requirements 6.1, 6.2
        assert_eq!(format_authority_host("::1", Some(443)), "[::1]:443");
    }

    #[test]
    fn test_format_authority_host_plain_hostname() {
        // Validates: Requirements 6.2
        assert_eq!(
            format_authority_host("example.com", Some(443)),
            "example.com:443"
        );
    }

    #[test]
    fn test_format_authority_host_no_port() {
        // Validates: Requirements 6.1
        assert_eq!(format_authority_host("::1", None), "[::1]");
    }

    // --- forward_request_pinned override-matching tests (Task 3, Req 4.3) ---

    #[test]
    fn test_forward_request_pinned_override_matcher_ignores_pin() {
        // Validates: Requirement 4.3
        //
        // When the URI destination matches a configured upstream_overrides entry,
        // forward_request_pinned MUST ignore pinned_ip and take the override path.
        // This test validates the decision logic by checking that the override
        // matcher resolves the target that would be checked in forward_request_pinned.
        use crate::config::UpstreamScheme;
        use crate::upstream_overrides::UpstreamOverrides;

        let raw = override_map(&[
            ("10.0.41.100:9000", UpstreamScheme::Http, true),
            ("s3.us-west-2.amazonaws.com:80", UpstreamScheme::Http, true),
        ]);
        let overrides = UpstreamOverrides::from_config(&raw);

        // A request to an override-matched IP literal: forward_request_pinned
        // should detect the match and ignore any pinned_ip.
        let uri: Uri = "http://10.0.41.100:9000/bucket/key".parse().unwrap();
        let target_host = uri.host().unwrap();
        let target_port = uri.port_u16().unwrap_or(80);
        assert!(
            overrides.resolve(target_host, target_port).is_some(),
            "IP-literal override must match — pinned_ip would be ignored"
        );

        // A request to an override-matched hostname: same logic applies.
        let uri2: Uri = "http://s3.us-west-2.amazonaws.com:80/bucket/key"
            .parse()
            .unwrap();
        let host2 = uri2.host().unwrap();
        let port2 = uri2.port_u16().unwrap_or(80);
        assert!(
            overrides.resolve(host2, port2).is_some(),
            "hostname override must match — pinned_ip would be ignored"
        );

        // A request NOT matching any override: forward_request_pinned should
        // honour the pinned_ip and rewrite the URI authority.
        let uri3: Uri = "http://s3.us-west-2.amazonaws.com:443/bucket/key"
            .parse()
            .unwrap();
        let host3 = uri3.host().unwrap();
        let port3 = uri3.port_u16().unwrap_or(80);
        assert!(
            overrides.resolve(host3, port3).is_none(),
            "non-override port must NOT match — pinned_ip should be applied"
        );
    }

    #[test]
    fn test_forward_request_pinned_rewrite_preserves_sigv4_host() {
        // Validates: Requirements 2.4, 4.1
        //
        // When forward_request_pinned(ctx, Some(ip)) applies the pin, the URI
        // authority is rewritten to the IP but the Host header must stay as the
        // original hostname for SigV4. Verify rewrite_uri_authority produces the
        // expected URI and that the host parameter is distinct from the IP.
        let uri: Uri = "https://s3.us-east-1.amazonaws.com/bucket/key"
            .parse()
            .unwrap();
        let ip: IpAddr = "52.92.17.200".parse().unwrap();

        let rewritten = rewrite_uri_authority(&uri, &ip).unwrap();

        // Authority is the IP
        assert_eq!(rewritten.host(), Some("52.92.17.200"));
        // But the original host (which becomes the Host header) is different
        assert_ne!(rewritten.host().unwrap(), "s3.us-east-1.amazonaws.com");
        // Path is preserved
        assert_eq!(rewritten.path(), "/bucket/key");
        // Scheme is preserved
        assert_eq!(rewritten.scheme_str(), Some("https"));
    }
}

// Test-only: run synchronously at each send, before the send's future is first polled.
// `lost_connection_tests` installs one so a paused-clock test can hold the clock still
// while a loopback connection is still in the kernel. Thread-local because each
// `#[tokio::test]` runs its current-thread runtime on its own thread.
#[cfg(test)]
thread_local! {
    static SEND_HOOK: std::cell::RefCell<Option<std::rc::Rc<dyn Fn()>>> =
        const { std::cell::RefCell::new(None) };
}

#[cfg(test)]
fn note_send() {
    let hook = SEND_HOOK.with(|h| h.borrow().clone());
    if let Some(hook) = hook {
        hook();
    }
}

#[cfg(test)]
mod lost_connection_tests {
    //! The lost-connection retry and the idle timeout, against a loopback "S3" that
    //! answers each connection's first request and then drops the connection when the
    //! next request arrives: the shape S3's idle close produces on a reused
    //! connection, where the request is written and the connection then dies before
    //! any response head.
    use super::*;
    use crate::config::{ConnectionPoolConfig, UpstreamOverrideConfig, UpstreamScheme};
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    /// Loopback upstream. Counts accepted connections; on each connection it answers
    /// the first request (after `first_delay`) and drops the connection on the second.
    async fn start_upstream(first_delay: Duration) -> (u16, Arc<AtomicUsize>) {
        let upstream = start_upstream_on("127.0.0.1:0", first_delay).await;
        (upstream.port, upstream.accepts)
    }

    /// What a loopback upstream saw: connections accepted, the local address each
    /// arrived on, and how many it dropped on reuse.
    struct Upstream {
        port: u16,
        accepts: Arc<AtomicUsize>,
        // Read only by the Linux-only tests below, so `dead_code` fires elsewhere.
        #[cfg_attr(
            not(target_os = "linux"),
            allow(
                dead_code,
                reason = "read only by the Linux-only tests; no gate lints another target, so an expect there would go unchecked"
            )
        )]
        arrived_on: Arc<std::sync::Mutex<Vec<std::net::IpAddr>>>,
        #[cfg_attr(
            not(target_os = "linux"),
            allow(
                dead_code,
                reason = "read only by the Linux-only tests; no gate lints another target, so an expect there would go unchecked"
            )
        )]
        dropped: Arc<AtomicUsize>,
    }

    /// `start_upstream` listening on `bind`, so one port can answer on several
    /// loopback addresses.
    async fn start_upstream_on(bind: &str, first_delay: Duration) -> Upstream {
        let listener = TcpListener::bind(bind).await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let accepts = Arc::new(AtomicUsize::new(0));
        let arrived_on = Arc::new(std::sync::Mutex::new(Vec::new()));
        let dropped = Arc::new(AtomicUsize::new(0));
        let (counter, addresses, drops) = (
            Arc::clone(&accepts),
            Arc::clone(&arrived_on),
            Arc::clone(&dropped),
        );
        tokio::spawn(async move {
            loop {
                let Ok((mut sock, _)) = listener.accept().await else {
                    return;
                };
                counter.fetch_add(1, Ordering::SeqCst);
                if let Ok(local) = sock.local_addr() {
                    addresses.lock().unwrap().push(local.ip());
                }
                let drops = Arc::clone(&drops);
                tokio::spawn(async move {
                    let mut buf = vec![0u8; 16 * 1024];
                    let mut served = 0usize;
                    loop {
                        let mut got = 0usize;
                        loop {
                            match sock.read(&mut buf[got..]).await {
                                Ok(0) | Err(_) => return,
                                Ok(n) => got += n,
                            }
                            if buf[..got].windows(4).any(|w| w == b"\r\n\r\n") {
                                break;
                            }
                        }
                        if served >= 1 {
                            // Reused connection: the request was written, now die.
                            drops.fetch_add(1, Ordering::SeqCst);
                            return;
                        }
                        tokio::time::sleep(first_delay).await;
                        let resp = b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: keep-alive\r\n\r\nok";
                        if sock.write_all(resp).await.is_err() {
                            return;
                        }
                        served += 1;
                    }
                });
            }
        });
        Upstream {
            port,
            accepts,
            arrived_on,
            dropped,
        }
    }

    /// Loopback upstream that answers each connection's first request and resets the
    /// connection (RST rather than FIN) when the next request arrives.
    async fn start_resetting_upstream() -> u16 {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        tokio::spawn(async move {
            while let Ok((mut sock, _)) = listener.accept().await {
                tokio::spawn(async move {
                    let mut buf = vec![0u8; 16 * 1024];
                    let mut served = 0usize;
                    loop {
                        let mut got = 0usize;
                        while !buf[..got].windows(4).any(|w| w == b"\r\n\r\n") {
                            match sock.read(&mut buf[got..]).await {
                                Ok(0) | Err(_) => return,
                                Ok(n) => got += n,
                            }
                        }
                        if served >= 1 {
                            // A zero linger turns the close into a reset.
                            let _ = socket2::SockRef::from(&sock).set_linger(Some(Duration::ZERO));
                            return;
                        }
                        let resp = b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: keep-alive\r\n\r\nok";
                        if sock.write_all(resp).await.is_err() {
                            return;
                        }
                        served += 1;
                    }
                });
            }
        });
        port
    }

    /// The error from a call that must fail. `S3Response` has no `Debug`, so the usual
    /// `unwrap_err` is not available.
    fn failure(result: Result<S3Response>) -> ProxyError {
        match result {
            Err(e) => e,
            Ok(response) => panic!("expected a failure, got status {}", response.status),
        }
    }

    fn client_for(port: u16, idle_timeout: Duration) -> S3Client {
        let mut config = ConnectionPoolConfig {
            ip_distribution_enabled: false,
            keepalive_enabled: true,
            idle_timeout,
            ..Default::default()
        };
        config.upstream_overrides.insert(
            format!("127.0.0.1:{port}"),
            UpstreamOverrideConfig {
                scheme: UpstreamScheme::Http,
                validate_tls: false,
            },
        );
        S3Client::new(&config, None).expect("client builds")
    }

    fn request(port: u16, method: Method, body: Option<Bytes>) -> S3RequestContext {
        S3RequestContext {
            method,
            uri: format!("http://127.0.0.1:{port}/bucket/key")
                .parse()
                .unwrap(),
            headers: HashMap::new(),
            body,
            host: format!("127.0.0.1:{port}"),
            request_size: None,
            operation_type: None,
            allow_streaming: false,
            body_reserved_by_caller: None,
        }
    }

    /// Loopback upstream that answers every request with a head declaring 100 bytes, sends
    /// three of them and then sends nothing more, holding the connection open.
    async fn start_stalling_upstream() -> u16 {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        tokio::spawn(async move {
            let mut held = Vec::new();
            while let Ok((mut sock, _)) = listener.accept().await {
                let mut buf = vec![0u8; 16 * 1024];
                let mut got = 0usize;
                while !buf[..got].windows(4).any(|w| w == b"\r\n\r\n") {
                    match sock.read(&mut buf[got..]).await {
                        Ok(0) | Err(_) => break,
                        Ok(n) => got += n,
                    }
                }
                let _ = sock
                    .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 100\r\n\r\nabc")
                    .await;
                held.push(sock);
            }
        });
        port
    }

    /// An origin that sends its response head and then stalls fails a buffered fetch with
    /// `TimeoutError` within the ladder's bound: four attempts, each ended after
    /// `upstream_idle_timeout` of body silence, plus the 100, 200 and 400 ms waits. A
    /// streamed body collected by `into_bytes` fails the same way. Before the bound, both
    /// waited for as long as the origin held the connection.
    #[tokio::test]
    async fn a_buffered_body_that_stalls_after_its_head_fails_within_the_idle_bound() {
        let port = start_stalling_upstream().await;
        let idle = Duration::from_millis(300);
        let mut config = ConnectionPoolConfig {
            ip_distribution_enabled: false,
            upstream_idle_timeout: idle,
            ..Default::default()
        };
        config.upstream_overrides.insert(
            format!("127.0.0.1:{port}"),
            UpstreamOverrideConfig {
                scheme: UpstreamScheme::Http,
                validate_tls: false,
            },
        );
        let client = S3Client::new(&config, None).expect("client builds");
        let bound = 4 * idle + Duration::from_millis(700);
        let start = Instant::now();
        let buffered =
            tokio::time::timeout(Duration::from_secs(10), client.forward_request(request(port, Method::GET, None)))
                .await
                .expect("A BUFFERED BODY THAT STALLED AFTER ITS HEAD WAS NOT ENDED: the fetch was still waiting after 10 s");
        let elapsed = start.elapsed();
        let error = failure(buffered);
        assert!(
            matches!(error, ProxyError::TimeoutError(_)),
            "a stalled body must fail as a timeout, got {error:?}"
        );
        assert!(
            elapsed < bound + Duration::from_secs(1),
            "the stalled fetch took {elapsed:?}, over the bound {bound:?}"
        );
        let mut streamed = request(port, Method::GET, None);
        streamed.allow_streaming = true;
        let response = client
            .forward_request(streamed)
            .await
            .unwrap_or_else(|e| panic!("the streamed head must arrive: {e}"));
        let collected = tokio::time::timeout(
            Duration::from_secs(10),
            response
                .body
                .expect("a body")
                .into_bytes(client.upstream_idle_timeout),
        )
        .await
        .expect("A STREAMED BODY COLLECTED BY into_bytes THAT STALLED WAS NOT ENDED after 10 s");
        assert!(
            matches!(collected, Err(ProxyError::TimeoutError(_))),
            "into_bytes on a stalled body must fail as a timeout, got {:?}",
            collected.err()
        );
    }

    /// The longest a [`Handshake`] holds the clock for one step, in wall time. Only a broken
    /// ladder or fixture reaches it (a send that never reaches the server); the clock then
    /// moves on and the test's own assertions report what happened.
    const HANDSHAKE_CAP: Duration = Duration::from_secs(60);

    /// Holds a paused clock still while the kernel still has work for a loopback
    /// connection. With `start_paused`, tokio advances the clock whenever every task is
    /// idle, and a connect or a request still being delivered over loopback leaves every
    /// task idle: under load the 30 s request timer could fire before the server saw the
    /// connection at all (`accepts` 0). A blocking task inhibits that auto-advance until it
    /// returns (tokio's `BlockingSchedule` on a current-thread runtime), so each step below
    /// holds one until the server has seen what the client sent.
    #[derive(Default)]
    struct Handshake {
        /// (sends the client started, request heads the server has read)
        seen: std::sync::Mutex<(usize, usize)>,
        changed: std::sync::Condvar,
    }

    impl Handshake {
        /// Holds the clock until `done(sends, heads)`, or `HANDSHAKE_CAP` of wall time.
        fn hold_until(self: &Arc<Self>, done: impl Fn(usize, usize) -> bool + Send + 'static) {
            let me = Arc::clone(self);
            drop(tokio::task::spawn_blocking(move || {
                let seen = me.seen.lock().unwrap();
                let _ = me
                    .changed
                    .wait_timeout_while(seen, HANDSHAKE_CAP, |(sends, heads)| {
                        !done(*sends, *heads)
                    });
            }));
        }

        /// The client starts a send: hold the clock until the server has read its head.
        fn on_send(self: &Arc<Self>) {
            let sends = {
                let mut seen = self.seen.lock().unwrap();
                seen.0 += 1;
                seen.0
            };
            self.changed.notify_all();
            self.hold_until(move |_, heads| heads >= sends);
        }

        /// The server has read one request head.
        fn on_head(&self) {
            self.seen.lock().unwrap().1 += 1;
            self.changed.notify_all();
        }

        /// The server is about to drop a connection: hold the clock until the client has
        /// seen the loss and started its next send.
        fn hold_until_next_send(self: &Arc<Self>) {
            let sends = self.seen.lock().unwrap().0;
            self.hold_until(move |now, _| now > sends);
        }

        /// Calls `on_send` at each of this thread's sends until the guard drops.
        fn install(self: &Arc<Self>) -> SendHookGuard {
            let me = Arc::clone(self);
            super::SEND_HOOK
                .with(|h| *h.borrow_mut() = Some(std::rc::Rc::new(move || me.on_send())));
            SendHookGuard
        }
    }

    struct SendHookGuard;

    impl Drop for SendHookGuard {
        fn drop(&mut self) {
            super::SEND_HOOK.with(|h| *h.borrow_mut() = None);
        }
    }

    /// Loopback upstream that holds its first three connections silent after reading the
    /// request head, drops the fourth `drop_after` after reading it, and holds every later one
    /// silent. Reports each head read, and each drop, to `handshake`. Returns the port and the
    /// accept count.
    async fn start_black_hole_then_a_late_drop(
        drop_after: Duration,
        handshake: Arc<Handshake>,
    ) -> (u16, Arc<AtomicUsize>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let accepts = Arc::new(AtomicUsize::new(0));
        let counter = Arc::clone(&accepts);
        tokio::spawn(async move {
            while let Ok((mut sock, _)) = listener.accept().await {
                let n = counter.fetch_add(1, Ordering::SeqCst) + 1;
                let handshake = Arc::clone(&handshake);
                tokio::spawn(async move {
                    let mut buf = vec![0u8; 16 * 1024];
                    let mut got = 0usize;
                    while !buf[..got].windows(4).any(|w| w == b"\r\n\r\n") {
                        match sock.read(&mut buf[got..]).await {
                            Ok(0) | Err(_) => return,
                            Ok(read) => got += read,
                        }
                    }
                    handshake.on_head();
                    if n == 4 {
                        tokio::time::sleep(drop_after).await;
                        handshake.hold_until_next_send();
                        return;
                    }
                    std::future::pending::<()>().await;
                });
            }
        });
        (port, accepts)
    }
    /// A GET to an origin that never answers fails within the ladder's bound: three sends end
    /// at the 30 s request timeout, a connection lost just before the fourth send's deadline
    /// gets one replay on a fresh connection, and that replay times out. That is 5 sends and
    /// about 4 x 30 s + 30 s + 0.7 s of waits, the figure `forward_range_with_coordination`'s
    /// comment states. Time is paused, so the 150 s costs no wall time; a [`Handshake`]
    /// keeps the paused clock from moving while a send or a drop is still in the kernel.
    #[tokio::test(start_paused = true)]
    async fn a_black_holed_origin_ends_a_get_within_the_ladders_bound() {
        let handshake = Arc::new(Handshake::default());
        let _hook = handshake.install();
        let (port, accepts) = start_black_hole_then_a_late_drop(
            Duration::from_millis(29_900),
            Arc::clone(&handshake),
        )
        .await;
        let client = client_for(port, Duration::from_secs(55));
        let start = tokio::time::Instant::now();
        let error = failure(
            client
                .forward_request(request(port, Method::GET, None))
                .await,
        );
        let elapsed = start.elapsed();
        assert!(
            matches!(error, ProxyError::TimeoutError(_)),
            "a black-holed origin must end as a timeout, got {error:?}"
        );
        assert_eq!(
            accepts.load(Ordering::SeqCst),
            5,
            "THE LADDER MADE AN UNEXPECTED NUMBER OF SENDS: three timeouts, a lost connection and its replay are 5 connections"
        );
        let bound = Duration::from_millis(150_700);
        assert!(
            elapsed <= bound + Duration::from_millis(100) && elapsed >= Duration::from_secs(149),
            "the black-holed fetch took {elapsed:?}, outside 149 s to the stated bound {bound:?}"
        );
    }
    /// Two pooled connections, both lost: the retry still succeeds, because it dials a
    /// new connection instead of taking the second (equally dead) pooled one.
    /// Mutation that must break this: retry on `self.client` instead of `fresh_client`.
    #[tokio::test]
    async fn a_head_on_a_lost_pooled_connection_is_retried_once_on_a_fresh_one() {
        let (port, accepts) = start_upstream(Duration::from_millis(200)).await;
        let client = client_for(port, Duration::from_secs(55));
        let (a, b) = tokio::join!(
            client.forward_request(request(port, Method::GET, None)),
            client.forward_request(request(port, Method::GET, None)),
        );
        assert!(a.is_ok() && b.is_ok());
        assert_eq!(
            accepts.load(Ordering::SeqCst),
            2,
            "two pooled connections primed"
        );

        let response = client
            .forward_request(request(port, Method::HEAD, None))
            .await;

        assert_eq!(
            response.expect("retried on a fresh connection").status,
            StatusCode::OK
        );
        assert_eq!(
            accepts.load(Ordering::SeqCst),
            3,
            "exactly one new connection"
        );
    }

    /// A bodiless PUT, such as CopyObject, so only the method check can keep it from
    /// being replayed. Mutation that must break this: drop the method check.
    #[tokio::test]
    async fn a_put_on_a_lost_pooled_connection_is_not_retried() {
        let (port, accepts) = start_upstream(Duration::ZERO).await;
        let client = client_for(port, Duration::from_secs(55));
        client
            .forward_request(request(port, Method::GET, None))
            .await
            .unwrap();

        let err = failure(
            client
                .forward_request(request(port, Method::PUT, None))
                .await,
        );

        assert!(matches!(
            err,
            ProxyError::UpstreamSendFailed {
                kind: UpstreamSendFailureKind::ConnectionLost,
                ..
            }
        ));
        assert_eq!(
            accepts.load(Ordering::SeqCst),
            1,
            "no new connection for the PUT"
        );
    }

    /// The detail carries the cause hyper-util's own Display leaves out.
    /// Mutation that must break this: build `detail` from `e.to_string()`.
    #[tokio::test]
    async fn a_lost_connection_names_its_cause_in_the_detail() {
        let (port, _) = start_upstream(Duration::ZERO).await;
        let client = client_for(port, Duration::from_secs(55));
        client
            .forward_request(request(port, Method::GET, None))
            .await
            .unwrap();

        let err = failure(
            client
                .forward_request(request(port, Method::PUT, Some(Bytes::from_static(b"x"))))
                .await,
        );

        let ProxyError::UpstreamSendFailed {
            message, detail, ..
        } = err
        else {
            panic!("expected a typed send failure, got {err:?}");
        };
        assert_eq!(
            message,
            "Failed to send request: client error (SendRequest)"
        );
        assert!(
            detail.contains("connection closed before message completed"),
            "{detail}"
        );
    }

    /// A reset under a sent request is a lost connection too, found through the io-error
    /// check rather than hyper's incomplete-message one. The request is a PUT, so it is
    /// not retried and the error stays visible. Mutation that must break this: drop the
    /// io-error check in `classify_send_failure`, which names a reset `Other`.
    #[tokio::test]
    async fn a_reset_connection_is_a_lost_connection() {
        let port = start_resetting_upstream().await;
        let client = client_for(port, Duration::from_secs(55));
        client
            .forward_request(request(port, Method::GET, None))
            .await
            .unwrap();

        let err = failure(
            client
                .forward_request(request(port, Method::PUT, None))
                .await,
        );

        let ProxyError::UpstreamSendFailed { kind, detail, .. } = err else {
            panic!("expected a typed send failure, got {err:?}");
        };
        assert_eq!(kind, UpstreamSendFailureKind::ConnectionLost, "{detail}");
        assert!(detail.to_lowercase().contains("reset"), "{detail}");
    }

    /// A loopback port that refuses every connect, and the socket that holds it. The socket
    /// is bound, never listening and has no SO_REUSEADDR, so no other test's listener can
    /// be given the port while the caller keeps the socket alive. A listener dropped to free
    /// the port could be re-bound by another test running in parallel, which would accept
    /// the connect the caller needs refused.
    fn refused_port() -> (socket2::Socket, u16) {
        let held =
            socket2::Socket::new(socket2::Domain::IPV4, socket2::Type::STREAM, None).unwrap();
        held.bind(
            &"127.0.0.1:0"
                .parse::<std::net::SocketAddr>()
                .unwrap()
                .into(),
        )
        .unwrap();
        let port = held.local_addr().unwrap().as_socket().unwrap().port();
        (held, port)
    }
    /// Mutation that must break this: drop the `is_connect` check, which names a
    /// refused connection some other failure, so its 502 reports the wrong cause.
    #[tokio::test]
    async fn a_refused_connection_is_a_connect_failure() {
        let (_held, port) = refused_port();
        let client = client_for(port, Duration::from_secs(55));

        let err = failure(
            client
                .forward_request(request(port, Method::HEAD, None))
                .await,
        );

        assert!(
            matches!(
                err,
                ProxyError::UpstreamSendFailed {
                    kind: UpstreamSendFailureKind::Connect,
                    ..
                }
            ),
            "{err:?}"
        );
    }

    /// An idle connection past `idle_timeout` is not reused. The second request is a
    /// bodiless PUT, which is never retried, so reusing the connection the upstream
    /// closed fails it rather than being hidden by the retry. Mutation that must break
    /// this: build the pooled client without `config.idle_timeout`, which keeps
    /// hyper-util's own 90 s default.
    #[tokio::test]
    async fn a_connection_idle_past_the_timeout_is_not_reused() {
        let (port, accepts) = start_upstream(Duration::ZERO).await;
        let client = client_for(port, Duration::from_secs(1));
        client
            .forward_request(request(port, Method::GET, None))
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_millis(1500)).await;

        let response = client
            .forward_request(request(port, Method::PUT, None))
            .await;

        assert_eq!(response.unwrap().status, StatusCode::OK);
        assert_eq!(
            accepts.load(Ordering::SeqCst),
            2,
            "the expired connection was not reused"
        );
    }

    #[test]
    fn the_idle_timeout_floor_admits_values_under_s3s_close() {
        let at = |secs| ConnectionPoolConfig {
            idle_timeout: Duration::from_secs(secs),
            ..Default::default()
        };
        assert!(at(4).validate().is_ok());
        assert!(at(1).validate().is_ok(), "the floor is 1 s");
        assert!(at(0).validate().is_err());
    }

    /// A lost connection about to be retried is not held against its IP; every other
    /// failure is, the retry's own loss included. Mutations that must break this: count
    /// every failure, or skip every lost connection whatever the attempt.
    #[test]
    fn a_retried_lost_connection_does_not_count_against_its_ip() {
        let lost = ProxyError::UpstreamSendFailed {
            message: String::new(),
            detail: String::new(),
            kind: UpstreamSendFailureKind::ConnectionLost,
        };
        let refused = ProxyError::UpstreamSendFailed {
            message: String::new(),
            detail: String::new(),
            kind: UpstreamSendFailureKind::Connect,
        };
        let get = request(1, Method::GET, None);
        assert!(!S3Client::counts_against_ip(&lost, &get, Attempt::First));
        assert!(S3Client::counts_against_ip(&lost, &get, Attempt::Retry));
        assert!(S3Client::counts_against_ip(
            &lost,
            &request(1, Method::PUT, Some(Bytes::from_static(b"x"))),
            Attempt::First
        ));
        assert!(
            !S3Client::counts_against_ip(&refused, &get, Attempt::First),
            "the connector has already recorded a failed connect"
        );
    }
    /// One failed connect is one failure against its address. The connector records
    /// it, so the client must not record it again. At threshold 2, one failed connect
    /// leaves the address in rotation and a second takes it out.
    #[tokio::test]
    async fn one_failed_connect_counts_once_against_its_address() {
        use crate::connection_pool::IpDistributor;
        let (_held, port) = refused_port();
        let ip: std::net::IpAddr = "127.0.0.1".parse().unwrap();
        let mut config = ConnectionPoolConfig {
            ip_distribution_enabled: true,
            ip_failure_threshold: 2,
            ..Default::default()
        };
        config.upstream_overrides.insert(
            format!("{ip}:{port}"),
            UpstreamOverrideConfig {
                scheme: UpstreamScheme::Http,
                validate_tls: false,
            },
        );
        let client = S3Client::new(&config, None).expect("client builds");
        client
            .pool_manager
            .write()
            .await
            .ip_distributors
            .insert("fake-s3.test".into(), IpDistributor::new(vec![ip]));
        let get = S3RequestContext {
            method: Method::GET,
            uri: format!("http://fake-s3.test:{port}/bucket/key")
                .parse()
                .unwrap(),
            headers: HashMap::new(),
            body: None,
            host: "fake-s3.test".into(),
            request_size: None,
            operation_type: None,
            allow_streaming: false,
            body_reserved_by_caller: None,
        };
        let first = tokio::time::timeout(Duration::from_secs(10), client.try_forward_request(&get))
            .await
            .expect("one connect is bounded");
        assert!(first.is_err(), "nothing listens on port {port}");
        assert!(
            !client.health_tracker.is_unhealthy(&ip),
            "one failed connect was counted twice: the threshold of 2 was reached after one"
        );
        let second =
            tokio::time::timeout(Duration::from_secs(10), client.try_forward_request(&get))
                .await
                .expect("one connect is bounded");
        assert!(second.is_err(), "nothing listens on port {port}");
        assert!(
            client.health_tracker.is_unhealthy(&ip),
            "a second failed connect must reach the threshold of 2"
        );
    }

    /// With IP distribution on, a lost connection the retry recovers on another
    /// address is not held against the first one. The failure threshold is 1, so one
    /// counted failure would mark it unhealthy. Mutations that must break this: count
    /// every failure, or drop the `counts` check where the failure is recorded.
    /// Linux only: it needs 127.0.0.2 to answer, which other systems do not by default.
    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn a_recovered_lost_connection_leaves_its_ip_healthy() {
        use crate::connection_pool::IpDistributor;
        let upstream = start_upstream_on("0.0.0.0:0", Duration::ZERO).await;
        let port = upstream.port;
        let ip1: std::net::IpAddr = "127.0.0.1".parse().unwrap();
        let ip2: std::net::IpAddr = "127.0.0.2".parse().unwrap();
        let mut config = ConnectionPoolConfig {
            ip_distribution_enabled: true,
            keepalive_enabled: true,
            idle_timeout: Duration::from_secs(55),
            ip_failure_threshold: 1,
            ..Default::default()
        };
        // Keyed on the addresses the distributor rewrites to, so the client sees no
        // override for the hostname and distributes, and the connector dials plain HTTP.
        for ip in [ip1, ip2] {
            config.upstream_overrides.insert(
                format!("{ip}:{port}"),
                UpstreamOverrideConfig {
                    scheme: UpstreamScheme::Http,
                    validate_tls: false,
                },
            );
        }
        let client = S3Client::new(&config, None).expect("client builds");
        client
            .pool_manager
            .write()
            .await
            .ip_distributors
            .insert("fake-s3.test".into(), IpDistributor::new(vec![ip1, ip2]));
        let get = || S3RequestContext {
            method: Method::GET,
            uri: format!("http://fake-s3.test:{port}/bucket/key")
                .parse()
                .unwrap(),
            headers: HashMap::new(),
            body: None,
            host: "fake-s3.test".into(),
            request_size: None,
            operation_type: None,
            allow_streaming: false,
            body_reserved_by_caller: None,
        };
        // Round robin: one pooled connection on each address, which the upstream drops
        // when it is reused.
        client.forward_request(get()).await.unwrap();
        client.forward_request(get()).await.unwrap();

        // Back on ip1's dropped connection; the retry rotates to ip2 on a new one.
        let response = client.forward_request(get()).await;

        assert_eq!(response.unwrap().status, StatusCode::OK);
        // The third GET really was lost on ip1's reused connection and recovered on a
        // new connection to ip2, rather than simply dialling ip1 afresh.
        assert_eq!(
            upstream.dropped.load(Ordering::SeqCst),
            1,
            "one reused connection dropped"
        );
        assert_eq!(
            *upstream.arrived_on.lock().unwrap(),
            vec![ip1, ip2, ip2],
            "the two primed connections, then the retry's"
        );
        assert_eq!(upstream.accepts.load(Ordering::SeqCst), 3);
        assert!(
            !client.health_tracker.is_unhealthy(&ip1),
            "a recovered loss counted against ip1"
        );
    }

    fn dial_policy_for(host: &str) -> Arc<crate::destination_policy::DestinationPolicy> {
        Arc::new(crate::destination_policy::DestinationPolicy::new(
            80,
            Some(vec![host.to_string()]),
            std::collections::HashSet::new(),
        ))
    }

    /// Send one GET for `host` through the hostname-resolving connector, with the
    /// seam answering `[127.0.0.1, 192.0.2.10]`, and return how many connections a
    /// loopback listener on the request's port accepted.
    async fn loopback_connections_for_a_mixed_answer(
        policy: Option<Arc<crate::destination_policy::DestinationPolicy>>,
    ) -> usize {
        let host = "allowlisted.example.test";
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let accepts = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let counted = Arc::clone(&accepts);
        tokio::spawn(async move {
            let mut held = Vec::new();
            while let Ok((stream, _)) = listener.accept().await {
                counted.fetch_add(1, Ordering::SeqCst);
                held.push(stream);
            }
        });
        let mut config = ConnectionPoolConfig {
            ip_distribution_enabled: false,
            ..Default::default()
        };
        config.upstream_overrides.insert(
            format!("{host}:{port}"),
            UpstreamOverrideConfig {
                scheme: UpstreamScheme::Http,
                validate_tls: false,
            },
        );
        let client = S3Client::new_with_dial_policy(&config, None, policy).expect("client builds");
        client.pool_manager.read().await.seed_dns_answer_for_test(
            host,
            vec!["127.0.0.1".parse().unwrap(), "192.0.2.10".parse().unwrap()],
        );
        let context = S3RequestContext {
            method: Method::GET,
            uri: format!("http://{host}:{port}/bucket/key").parse().unwrap(),
            headers: HashMap::new(),
            body: None,
            host: host.into(),
            request_size: None,
            operation_type: None,
            allow_streaming: false,
            body_reserved_by_caller: None,
        };
        let _ = tokio::time::timeout(Duration::from_secs(2), client.forward_request(context)).await;
        tokio::time::sleep(Duration::from_millis(100)).await;
        accepts.load(Ordering::SeqCst)
    }

    /// With an allowlist the pooled path never dials an address the policy refuses.
    #[tokio::test]
    async fn pooled_dial_skips_an_address_the_policy_refuses() {
        let accepted = loopback_connections_for_a_mixed_answer(Some(dial_policy_for(
            "allowlisted.example.test",
        )))
        .await;
        assert_eq!(accepted, 0, "the loopback address must never be dialled");
    }

    /// Control: with no policy the same answer dials its first address, loopback.
    #[tokio::test]
    async fn pooled_dial_without_a_policy_still_dials_loopback() {
        let accepted = loopback_connections_for_a_mixed_answer(None).await;
        assert!(
            accepted >= 1,
            "fixture: unfiltered, the first address is dialled"
        );
    }

    /// A lookup that is stuck must not stall reads of the pool for another host.
    #[tokio::test]
    async fn a_blocked_lookup_does_not_stall_reads_for_another_host() {
        let (known, slow) = ("known.example.test", "slow.example.test");
        let ip: std::net::IpAddr = "192.0.2.10".parse().unwrap();
        let client =
            Arc::new(S3Client::new(&ConnectionPoolConfig::default(), None).expect("client builds"));
        let (gate, started) = {
            let pm = client.pool_manager.read().await;
            pm.seed_dns_answer_for_test(known, vec![ip]);
            pm.seed_dns_answer_for_test(slow, vec!["192.0.2.11".parse().unwrap()]);
            (
                pm.gate_dns_lookups_for_test(slow),
                pm.dns_lookups_counter_for_test(slow),
            )
        };
        client.register_endpoint(known).await;
        let blocked = {
            let client = Arc::clone(&client);
            tokio::spawn(async move { client.register_endpoint(slow).await })
        };
        for _ in 0..200 {
            if started.load(Ordering::SeqCst) == 1 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }

        let read = tokio::time::timeout(Duration::from_secs(1), async {
            client.pool_manager.read().await.get_distributed_ip(known)
        })
        .await;

        gate.add_permits(1);
        blocked.await.unwrap();
        assert_eq!(
            read.expect("a read of the pool waited on another host's lookup"),
            Some(ip)
        );
    }

    /// A host that does not resolve is looked up once within `dns_refresh_interval`.
    #[tokio::test]
    async fn a_failing_host_is_resolved_once_not_once_per_request() {
        let host = "missing.example.test";
        let client = S3Client::new(&ConnectionPoolConfig::default(), None).expect("client builds");
        client
            .pool_manager
            .read()
            .await
            .seed_dns_failure_for_test(host);

        for _ in 0..5 {
            client.register_endpoint(host).await;
        }

        assert_eq!(
            client
                .pool_manager
                .read()
                .await
                .dns_lookups_started_for_test(host),
            1
        );
    }

    /// With an allowlist and IP distribution on, a request dials only the approved address
    /// of a mixed answer, and the refused one is never counted against the health tracker.
    #[tokio::test]
    async fn a_refused_address_is_never_dialled_or_counted_by_the_distributor_path() {
        let host = "allowlisted.example.test";
        let loopback: std::net::IpAddr = "127.0.0.1".parse().unwrap();
        let public: std::net::IpAddr = "192.0.2.10".parse().unwrap();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let accepts = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let counted = Arc::clone(&accepts);
        tokio::spawn(async move {
            while let Ok((stream, _)) = listener.accept().await {
                counted.fetch_add(1, Ordering::SeqCst);
                drop(stream);
            }
        });
        let config = ConnectionPoolConfig {
            ip_distribution_enabled: true,
            ip_failure_threshold: 1,
            ..Default::default()
        };
        let client = S3Client::new_with_dial_policy(&config, None, Some(dial_policy_for(host)))
            .expect("client builds");
        client
            .pool_manager
            .read()
            .await
            .seed_dns_answer_for_test(host, vec![loopback, public]);
        client.register_endpoint(host).await;
        let context = S3RequestContext {
            method: Method::GET,
            uri: format!("http://{host}:{port}/bucket/key").parse().unwrap(),
            headers: HashMap::new(),
            body: None,
            host: host.into(),
            request_size: None,
            operation_type: None,
            allow_streaming: false,
            body_reserved_by_caller: None,
        };
        let _ = tokio::time::timeout(Duration::from_secs(2), client.forward_request(context)).await;
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert_eq!(
            accepts.load(Ordering::SeqCst),
            0,
            "the loopback address must never be dialled"
        );
        assert!(
            !client
                .health_tracker
                .tracked_unhealthy_ips()
                .contains(&loopback),
            "a filtered address must never be counted as a failure"
        );
    }
    /// A refresh whose lookup is stuck must not stall reads of the pool: the lookup runs
    /// with no guard held.
    #[tokio::test]
    async fn a_blocked_refresh_lookup_does_not_stall_reads_of_the_pool() {
        let host = "refreshing.example.test";
        let ip: std::net::IpAddr = "192.0.2.10".parse().unwrap();
        let config = ConnectionPoolConfig {
            dns_refresh_interval: Duration::from_millis(1),
            ..Default::default()
        };
        let client = Arc::new(S3Client::new(&config, None).expect("client builds"));
        let (gate, started) = {
            let pm = client.pool_manager.read().await;
            pm.seed_dns_answer_for_test(host, vec![ip]);
            (
                pm.gate_dns_lookups_for_test(host),
                pm.dns_lookups_counter_for_test(host),
            )
        };
        gate.add_permits(1);
        client.register_endpoint(host).await;
        assert_eq!(started.load(Ordering::SeqCst), 1);
        tokio::time::sleep(Duration::from_millis(20)).await;
        let refreshing = {
            let client = Arc::clone(&client);
            tokio::spawn(async move { client.refresh_dns().await })
        };
        for _ in 0..200 {
            if started.load(Ordering::SeqCst) == 2 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert_eq!(
            started.load(Ordering::SeqCst),
            2,
            "fixture: the refresh looked up"
        );
        let read = tokio::time::timeout(Duration::from_secs(1), async {
            client.pool_manager.read().await.get_distributed_ip(host)
        })
        .await;
        gate.add_permits(1);
        refreshing.await.unwrap().unwrap();
        assert_eq!(
            read.expect("a read of the pool waited on a refresh's lookup"),
            Some(ip)
        );
    }
    /// The hedge arms send through `forward_request_pinned`. A bodiless GET whose pooled
    /// connection to the pinned IP is lost is retried once, on a new connection to the
    /// same IP, and that loss is not held against the IP (the failure threshold is 1, so
    /// one counted failure would mark it unhealthy). Mutations that must break this: drop
    /// the retry in `forward_request_pinned`, or count every pinned send failure.
    #[tokio::test]
    async fn a_pinned_get_on_a_lost_pooled_connection_is_retried_on_the_same_ip() {
        let upstream = start_upstream_on("127.0.0.1:0", Duration::ZERO).await;
        let port = upstream.port;
        let ip: std::net::IpAddr = "127.0.0.1".parse().unwrap();
        let mut config = ConnectionPoolConfig {
            ip_distribution_enabled: true,
            keepalive_enabled: true,
            idle_timeout: Duration::from_secs(55),
            ip_failure_threshold: 1,
            ..Default::default()
        };
        // Keyed on the pinned address, so the hostname has no override (the pinned
        // branch is taken) and the rewritten authority dials plain HTTP.
        config.upstream_overrides.insert(
            format!("{ip}:{port}"),
            UpstreamOverrideConfig {
                scheme: UpstreamScheme::Http,
                validate_tls: false,
            },
        );
        let client = S3Client::new(&config, None).expect("client builds");
        // A distributor holding the pinned IP, so a counted failure is observable: at
        // threshold 1 it removes the IP, and the retry's later success on the same IP
        // resets the health counter but does not restore the distributor entry.
        client.pool_manager.write().await.ip_distributors.insert(
            "fake-s3.test".into(),
            crate::connection_pool::IpDistributor::new(vec![ip]),
        );
        let get = || S3RequestContext {
            method: Method::GET,
            uri: format!("http://fake-s3.test:{port}/bucket/key")
                .parse()
                .unwrap(),
            headers: HashMap::new(),
            body: None,
            host: "fake-s3.test".into(),
            request_size: None,
            operation_type: None,
            allow_streaming: false,
            body_reserved_by_caller: None,
        };
        client
            .forward_request_pinned(get(), Some(ip))
            .await
            .expect("fixture: the first pinned GET primes one pooled connection");
        assert_eq!(upstream.accepts.load(Ordering::SeqCst), 1, "fixture");

        let response = client.forward_request_pinned(get(), Some(ip)).await;

        assert_eq!(
            response
                .expect("the pinned GET must be retried on a fresh connection")
                .status,
            StatusCode::OK
        );
        assert_eq!(
            upstream.dropped.load(Ordering::SeqCst),
            1,
            "the second GET really went out on the reused connection and lost it"
        );
        assert_eq!(
            upstream.accepts.load(Ordering::SeqCst),
            2,
            "exactly one new connection, for the retry"
        );
        // The removal a counted failure triggers runs on a spawned task.
        tokio::time::sleep(Duration::from_millis(200)).await;
        assert_eq!(
            client
                .pool_manager
                .read()
                .await
                .get_distinct_distributed_ips("fake-s3.test", 2),
            vec![ip],
            "a recovered pinned loss counted against its IP and took it out of rotation"
        );
    }

    /// A lost connection is retryable only for a bodiless GET or HEAD.
    #[test]
    fn only_bodiless_gets_and_heads_are_retryable() {
        let lost = ProxyError::UpstreamSendFailed {
            message: String::new(),
            detail: String::new(),
            kind: UpstreamSendFailureKind::ConnectionLost,
        };
        let other = ProxyError::UpstreamSendFailed {
            message: String::new(),
            detail: String::new(),
            kind: UpstreamSendFailureKind::Other,
        };
        assert!(S3Client::is_retryable_lost_connection(
            &lost,
            &request(1, Method::GET, None)
        ));
        assert!(S3Client::is_retryable_lost_connection(
            &lost,
            &request(1, Method::HEAD, None)
        ));
        assert!(!S3Client::is_retryable_lost_connection(
            &lost,
            &request(1, Method::POST, None)
        ));
        assert!(!S3Client::is_retryable_lost_connection(
            &lost,
            &request(1, Method::GET, Some(Bytes::from_static(b"x")))
        ));
        assert!(!S3Client::is_retryable_lost_connection(
            &other,
            &request(1, Method::GET, None)
        ));
    }

    /// The ladder reads `message`, and the text it carries for these failures is not
    /// one it retries. That the chain stays out of `message` is pinned by
    /// `a_lost_connection_names_its_cause_in_the_detail`.
    #[test]
    fn the_retry_ladder_reads_the_same_text_as_before() {
        let send_failed = ProxyError::UpstreamSendFailed {
            message: "Failed to send request: client error (SendRequest)".into(),
            detail: "client error (SendRequest): connection closed before message completed".into(),
            kind: UpstreamSendFailureKind::ConnectionLost,
        };
        let client = client_for(1, Duration::from_secs(55));
        assert!(!client.should_retry_error(&send_failed));
        assert!(!client.should_retry_error(&ProxyError::HttpError(
            "Failed to send request: client error (SendRequest)".into()
        )));
    }

    /// A failure to connect sent no request byte, so the ladder retries it, and with
    /// IP distribution the retry takes the next address. hyper-util's message for it,
    /// "client error (Connect)", matches none of the ladder's text tests.
    #[test]
    fn the_retry_ladder_retries_a_connect_failure() {
        let connect_failed = ProxyError::UpstreamSendFailed {
            message: "Failed to send request: client error (Connect)".into(),
            detail: "client error (Connect): tcp connect error: Connection refused (os error 111)"
                .into(),
            kind: UpstreamSendFailureKind::Connect,
        };
        let client = client_for(1, Duration::from_secs(55));
        assert!(client.should_retry_error(&connect_failed));
    }
    #[test]
    fn io_kinds_that_mean_a_lost_connection() {
        use std::io::ErrorKind::*;
        for kind in [
            ConnectionReset,
            ConnectionAborted,
            BrokenPipe,
            UnexpectedEof,
        ] {
            assert!(is_lost_connection_io_kind(kind), "{kind:?}");
        }
        for kind in [ConnectionRefused, TimedOut, NotFound, PermissionDenied] {
            assert!(!is_lost_connection_io_kind(kind), "{kind:?}");
        }
    }
    /// A loopback upstream answering every request with a chunked `200` of `body` bytes and no
    /// `Content-Length`, and a connection-pool configuration that reaches it over plain HTTP.
    async fn chunked_upstream(body: usize) -> (u16, ConnectionPoolConfig) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        tokio::spawn(async move {
            while let Ok((mut sock, _)) = listener.accept().await {
                tokio::spawn(async move {
                    let mut buf = vec![0u8; 16 * 1024];
                    let mut got = 0usize;
                    loop {
                        match sock.read(&mut buf[got..]).await {
                            Ok(0) | Err(_) => return,
                            Ok(n) => got += n,
                        }
                        if buf[..got].windows(4).any(|w| w == b"\r\n\r\n") {
                            break;
                        }
                    }
                    let mut resp =
                        b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n".to_vec();
                    let chunk = vec![b'x'; 64 * 1024];
                    for _ in 0..body / chunk.len() {
                        resp.extend_from_slice(format!("{:x}\r\n", chunk.len()).as_bytes());
                        resp.extend_from_slice(&chunk);
                        resp.extend_from_slice(b"\r\n");
                    }
                    resp.extend_from_slice(b"0\r\n\r\n");
                    let _ = sock.write_all(&resp).await;
                });
            }
        });
        let mut config = ConnectionPoolConfig::default();
        config.upstream_overrides.insert(
            format!("127.0.0.1:{port}"),
            UpstreamOverrideConfig {
                scheme: UpstreamScheme::Http,
                validate_tls: false,
            },
        );
        (port, config)
    }
    /// A caller-reserved buffered fetch whose answer has no `Content-Length` reserves each
    /// byte past the range it asked for as the body arrives. The upstream answers `bytes=0-99`
    /// with a chunked `200` of 2 MiB. Under a 4 MiB ceiling the collected body is held under a
    /// reservation of all but the caller's 100 bytes until it is dropped; under a 1 MiB ceiling
    /// the collection is refused with `InflightCeilingExceeded`. Vacuity traps: the first case
    /// compares the ledger's `reserved_bytes` with the bytes buffered, not the status, and
    /// both run under a configured ceiling with the caller's flag set, on a body that really has
    /// no `Content-Length`. Both hold again for `bytes=0-18446744073709551615`, a range far
    /// longer than the caller's 100 bytes, which is covered for those 100 only. Mutations that
    /// must break it: collect a caller-reserved body without reserving its excess, or count it
    /// covered for its range's length alone.
    #[tokio::test]
    async fn a_caller_reserved_body_with_no_content_length_counts_its_excess() {
        const BODY: usize = 2 * 1024 * 1024;
        let (port, config) = chunked_upstream(BODY).await;
        for range in ["bytes=0-99", "bytes=0-18446744073709551615"] {
            let get = S3RequestContext {
                method: Method::GET,
                uri: format!("http://127.0.0.1:{port}/bucket/key")
                    .parse()
                    .unwrap(),
                headers: HashMap::from([("Range".to_string(), range.to_string())]),
                body: None,
                host: format!("127.0.0.1:{port}"),
                request_size: None,
                operation_type: None,
                allow_streaming: false,
                body_reserved_by_caller: Some(100),
            };
            for (ceiling, fits) in [(4 * 1024 * 1024, true), (1024 * 1024, false)] {
                let ledger = Arc::new(crate::inflight_ledger::InflightLedger::new(ceiling));
                let client = S3Client::new(&config, None)
                    .expect("client builds")
                    .with_inflight_ledger(Arc::clone(&ledger));
                let result =
                    tokio::time::timeout(Duration::from_secs(10), client.try_forward_request(&get))
                        .await
                        .expect("one fetch is bounded");
                if fits {
                    let response = result.expect("a 2 MiB body fits a 4 MiB ceiling");
                    assert!(
                        response.headers.keys().all(|k| k != "content-length"),
                        "fixture: the answer carried a Content-Length"
                    );
                    let buffered = response
                        .body
                        .as_ref()
                        .and_then(|b| b.as_bytes())
                        .map_or(0, |b| b.len());
                    assert_eq!(buffered, BODY, "fixture: the buffered body");
                    assert_eq!(
                    ledger.reserved_bytes(),
                    BODY as u64 - 100,
                    "A {buffered}-BYTE BUFFERED BODY ANSWERING {range}, OF WHICH THE CALLER RESERVED 100, IS HELD UNDER THIS MANY reserved_bytes"
                );
                    drop(response);
                    assert_eq!(ledger.reserved_bytes(), 0, "the excess ends with the bytes");
                } else {
                    let buffered = result
                        .as_ref()
                        .ok()
                        .and_then(|r| r.body.as_ref())
                        .and_then(|b| b.as_bytes())
                        .map_or(0, |b| b.len());
                    assert!(
                    matches!(result, Err(ProxyError::InflightCeilingExceeded { .. })),
                    "UNDER A 1 MiB CEILING A {buffered}-BYTE BODY ANSWERING {range} WAS COLLECTED, reserved_bytes {}",
                    ledger.reserved_bytes()
                );
                    assert_eq!(
                        ledger.reserved_bytes(),
                        0,
                        "the refused collection holds nothing"
                    );
                }
            }
        }
    }
    /// A buffered fetch whose caller holds no reservation, as the hedge arm of a hedged range
    /// sub-fetch does, and whose answer has no `Content-Length`, reserves each byte as it
    /// arrives and releases them when the collection returns, as a declared length is. The
    /// upstream answers with a chunked `200` of 2 MiB. Under a 4 MiB ceiling the body is
    /// collected and the ledger grants at least its 2 MiB; under a 1 MiB ceiling the
    /// collection is refused with `InflightCeilingExceeded` and the ledger counts one refusal.
    /// Vacuity traps: the verdict reads the ledger's grant and refusal counters, not only the
    /// outcome; the answer really has no `Content-Length`, the caller's flag is `None`, and both
    /// cases run under a configured ceiling. Mutation that must break it: collect such a body
    /// under the declared length's reservation, which is 0.
    #[tokio::test]
    async fn an_unreserved_body_with_no_content_length_is_counted_as_it_arrives() {
        const BODY: usize = 2 * 1024 * 1024;
        let (port, config) = chunked_upstream(BODY).await;
        let get = S3RequestContext {
            method: Method::GET,
            uri: format!("http://127.0.0.1:{port}/bucket/key")
                .parse()
                .unwrap(),
            headers: HashMap::from([("Range".to_string(), "bytes=0-99".to_string())]),
            body: None,
            host: format!("127.0.0.1:{port}"),
            request_size: None,
            operation_type: None,
            allow_streaming: false,
            body_reserved_by_caller: None,
        };
        for (ceiling, fits) in [(4 * 1024 * 1024, true), (1024 * 1024, false)] {
            let ledger = Arc::new(crate::inflight_ledger::InflightLedger::new(ceiling));
            let client = S3Client::new(&config, None)
                .expect("client builds")
                .with_inflight_ledger(Arc::clone(&ledger));
            let result =
                tokio::time::timeout(Duration::from_secs(10), client.try_forward_request(&get))
                    .await
                    .expect("one fetch is bounded");
            if let Ok(response) = &result {
                assert!(
                    response.headers.keys().all(|k| k != "content-length"),
                    "fixture: the answer carried a Content-Length"
                );
            }
            let outcome = match &result {
                Ok(_) => "collected",
                Err(ProxyError::InflightCeilingExceeded { .. }) => "refused",
                Err(_) => "failed otherwise",
            };
            let buffered = result
                .as_ref()
                .ok()
                .and_then(|r| r.body.as_ref())
                .and_then(|b| b.as_bytes())
                .map_or(0, |b| b.len());
            let verdict = (
                outcome,
                buffered,
                ledger.granted_bytes_total() >= BODY as u64,
                ledger.rejected_total(),
            );
            let want = if fits {
                ("collected", BODY, true, 0)
            } else {
                ("refused", 0, false, 1)
            };
            assert_eq!(
                verdict,
                want,
                "(outcome, bytes buffered, ledger granted the whole body, ledger refusals) FOR A {BODY}-BYTE ANSWER WITH NO Content-Length AND NO CALLER RESERVATION UNDER A {ceiling}-BYTE CEILING; granted_bytes_total {}",
                ledger.granted_bytes_total()
            );
            assert_eq!(
                ledger.reserved_bytes(),
                0,
                "the collection's reservation ends when it returns"
            );
        }
    }
}
