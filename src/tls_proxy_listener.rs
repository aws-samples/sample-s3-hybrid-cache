//! TLS Proxy Listener Module
//!
//! Accepts TLS connections using the proxy's own certificate, terminates TLS,
//! and passes the decrypted HTTP stream to the existing HTTP proxy request
//! handler for caching and forwarding. This enables encrypted client-to-proxy
//! traffic while maintaining full caching capability.

use crate::accept_policy::{ConnectionLimiter, ConnectionRefusal, PermitIo};
use crate::{
    cache::CacheManager,
    config::Config,
    destination_policy::{DestinationPolicy, OwnAddresses},
    http_proxy::HttpProxy,
    inflight_tracker::InFlightTracker,
    logging::LoggerManager,
    range_handler::RangeHandler,
    s3_client::S3ClientApi,
    shutdown::ShutdownSignal,
    ProxyError, Result,
};
use bytes::Bytes;

use hickory_resolver::TokioResolver;
use http_body_util::Full;
use hyper::body::Incoming;
use hyper::service::service_fn;
use hyper::{Method, Request, Response, StatusCode};
use hyper_util::rt::TokioIo;
use rustls::pki_types::pem::PemObject;
use rustls::pki_types::CertificateDer;
use std::collections::HashSet;
use std::net::{IpAddr, SocketAddr};
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tokio::io::AsyncWriteExt;
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{Mutex, RwLock, Semaphore};
use tokio_rustls::TlsAcceptor;
use tracing::{debug, error, info, warn};

/// TLS proxy listener that terminates TLS and delegates to the HTTP proxy pipeline.
///
/// Shares the same `Arc` references as `HttpProxy` so that concurrency limits,
/// metrics, logging, and caching are unified across all listener types.
pub struct TlsProxyListener {
    listen_addr: SocketAddr,
    tls_acceptor: TlsAcceptor,
    config: Arc<Config>,
    cache_manager: Arc<CacheManager>,
    s3_client: Arc<dyn S3ClientApi + Send + Sync>,
    range_handler: Arc<RangeHandler>,
    request_semaphore: Arc<Semaphore>,
    active_connections: Arc<AtomicUsize>,
    metrics_manager: Option<Arc<RwLock<crate::metrics::MetricsManager>>>,
    logger_manager: Option<Arc<Mutex<LoggerManager>>>,
    inflight_tracker: Arc<InFlightTracker>,
    proxy_referer: Option<String>,
    destination_policy: Arc<DestinationPolicy>,
    /// Destination policy for the **HTTP forwarding path** (non-CONNECT requests),
    /// built at `server.http_port` rather than 443.
    ///
    /// Separate from `destination_policy` because `DestinationPolicy::check` gates
    /// on the port before the allowlist and before DNS, so the 443-valued CONNECT
    /// policy rejects every plain-HTTP forward outright. `None` when
    /// `server.tls.connect_allowlist` is unset, which is the gating that keeps the
    /// default deployment free of any policy evaluation on either listener.
    http_destination_policy: Option<Arc<DestinationPolicy>>,
    resolver: Arc<TokioResolver>,
    /// Addresses a CONNECT tunnel is never relayed to, because they lead back to a proxy.
    own_addresses: Arc<OwnAddresses>,
    /// The data-plane connection caps and header-read timeout. Built from `config` here;
    /// `main` replaces it with the HTTP proxy's through [`Self::with_connection_limiter`] so
    /// all three listeners count against one cap.
    connection_limiter: Arc<ConnectionLimiter>,
}

impl TlsProxyListener {
    /// Create a new TLS proxy listener.
    ///
    /// Loads the TLS certificate and private key from the given PEM file paths,
    /// builds a `TlsAcceptor`, and stores shared references for request handling.
    pub fn new(
        listen_addr: SocketAddr,
        cert_path: &str,
        key_path: &str,
        config: Arc<Config>,
        cache_manager: Arc<CacheManager>,
        s3_client: Arc<dyn S3ClientApi + Send + Sync>,
        range_handler: Arc<RangeHandler>,
        request_semaphore: Arc<Semaphore>,
        active_connections: Arc<AtomicUsize>,
        metrics_manager: Option<Arc<RwLock<crate::metrics::MetricsManager>>>,
        logger_manager: Option<Arc<Mutex<LoggerManager>>>,
        inflight_tracker: Arc<InFlightTracker>,
        proxy_referer: Option<String>,
    ) -> Result<Self> {
        let server_config = load_tls_config(cert_path, key_path)?;
        let tls_acceptor = TlsAcceptor::from(Arc::new(server_config));

        // Build DNS resolver (bypass /etc/hosts; servers from connection_pool.dns_servers, as for
        // TcpProxy and ConnectionPoolManager)
        let resolver_config =
            crate::connection_pool::upstream_resolver_config(&config.connection_pool.dns_servers);
        let resolver = Arc::new(
            crate::connection_pool::build_resolver(
                resolver_config,
                config.connection_pool.dns_ip_strategy,
            )
            .expect("Failed to build DNS resolver for TLS proxy listener"),
        );

        // Build DestinationPolicy from config
        let connect_allowlist = config
            .server
            .tls
            .as_ref()
            .and_then(|tls| tls.connect_allowlist.clone());

        // Extract IPs from endpoint_overrides for the carve-out
        let mut endpoint_override_ips: HashSet<IpAddr> = HashSet::new();
        for ips in config.connection_pool.endpoint_overrides.values() {
            for ip_str in ips {
                if let Ok(ip) = ip_str.parse::<IpAddr>() {
                    endpoint_override_ips.insert(ip);
                }
            }
        }

        let endpoint_overrides = crate::connection_pool::EndpointOverrides::from_config(
            &config.connection_pool.endpoint_overrides,
        );
        let destination_policy = Arc::new(
            DestinationPolicy::new(
                443,
                connect_allowlist.clone(),
                endpoint_override_ips.clone(),
            )
            .with_endpoint_overrides(endpoint_overrides.clone()),
        );

        // Second policy for the non-CONNECT HTTP forwarding path, built the way
        // `HttpProxy::new` builds its own: same allowlist, same endpoint-override
        // carve-out, but `allowed_port` at the HTTP endpoint port. `map` over the
        // allowlist gives the gate — no allowlist, no policy, no evaluation.
        let http_destination_policy = connect_allowlist.map(|allowlist| {
            Arc::new(
                DestinationPolicy::new(
                    config.server.http_port,
                    Some(allowlist),
                    endpoint_override_ips,
                )
                .with_endpoint_overrides(endpoint_overrides),
            )
        });

        let own_addresses = Arc::new(OwnAddresses::new(
            config
                .server
                .tls
                .as_ref()
                .map(|tls| tls.tunnel_refused_addresses.as_slice())
                .unwrap_or_default(),
        ));

        let connection_limiter = Arc::new(ConnectionLimiter::from_config(&config.server));

        Ok(Self {
            listen_addr,
            tls_acceptor,
            config,
            cache_manager,
            s3_client,
            range_handler,
            request_semaphore,
            active_connections,
            metrics_manager,
            logger_manager,
            inflight_tracker,
            proxy_referer,
            destination_policy,
            http_destination_policy,
            resolver,
            own_addresses,
            connection_limiter,
        })
    }

    /// Count this listener's connections against `limiter`, the one the other data-plane
    /// listeners use.
    pub fn with_connection_limiter(mut self, limiter: Arc<ConnectionLimiter>) -> Self {
        self.connection_limiter = limiter;
        self
    }

    /// Start the TLS proxy listener accept loop.
    ///
    /// Binds to `listen_addr`, accepts TCP connections, performs TLS handshakes,
    /// and delegates decrypted HTTP streams to the HTTP proxy request handler.
    /// Follows the same pattern as `HttpProxy::start()` including shutdown
    /// handling and connection draining.
    pub async fn start(&self, shutdown_signal: ShutdownSignal) -> Result<()> {
        let listener = self.bind().await?;
        self.serve(listener, shutdown_signal).await
    }

    /// Bind `listen_addr` without accepting. Connections arriving before [`Self::serve`]
    /// wait in the kernel backlog, as the HTTP listener's do while the cache initializes.
    pub async fn bind(&self) -> Result<TcpListener> {
        let listener = TcpListener::bind(self.listen_addr).await?;
        info!("TLS proxy listener bound on {}", self.listen_addr);
        Ok(listener)
    }

    /// Run the accept loop on a listener from [`Self::bind`] until shutdown.
    pub async fn serve(
        &self,
        listener: TcpListener,
        mut shutdown_signal: ShutdownSignal,
    ) -> Result<()> {
        info!("TLS proxy listener accepting on {}", self.listen_addr);
        // Tells the open connections to stop taking requests once the accept loop has stopped.
        let (draining_tx, draining_rx) = tokio::sync::watch::channel(false);
        let mut accept_errors = crate::accept_policy::AcceptErrorLog::new();

        loop {
            tokio::select! {
                accept_result = listener.accept() => {
                    match accept_result {
                        Ok((stream, addr)) => {
                            debug!("TLS connection from {}", addr);

                            // Closed with no response: a response needs the TLS handshake,
                            // which is the work the cap exists to refuse.
                            let connection_permit =
                                match self.connection_limiter.try_acquire(addr.ip()) {
                                    Ok(permit) => permit,
                                    Err(reason) => {
                                        self.connection_limiter.record_refusal(reason, addr);
                                        drop(stream);
                                        continue;
                                    }
                                };

                            // Set TCP_NODELAY to disable Nagle's algorithm for lower latency
                            if let Err(e) = stream.set_nodelay(true) {
                                warn!("Failed to set TCP_NODELAY for {}: {}", addr, e);
                            }

                            let tls_acceptor = self.tls_acceptor.clone();
                            let config = Arc::clone(&self.config);
                            let cache_manager = Arc::clone(&self.cache_manager);
                            let s3_client = Arc::clone(&self.s3_client);
                            let range_handler = Arc::clone(&self.range_handler);
                            let request_semaphore = Arc::clone(&self.request_semaphore);
                            let active_connections = Arc::clone(&self.active_connections);
                            let metrics_manager = self.metrics_manager.clone();
                            let logger_manager = self.logger_manager.clone();
                            let inflight_tracker = Arc::clone(&self.inflight_tracker);
                            let proxy_referer = self.proxy_referer.clone();
                            let destination_policy = Arc::clone(&self.destination_policy);
                            let http_destination_policy = self.http_destination_policy.clone();
                            let resolver = Arc::clone(&self.resolver);
                            let own_addresses = Arc::clone(&self.own_addresses);
                            let limiter = Arc::clone(&self.connection_limiter);
                            let mut draining = draining_rx.clone();

                            tokio::spawn(async move {
                                // The handshake is bounded by the header-read timeout: a client
                                // that never finishes it holds a connection as long as one that
                                // never sends a request head.
                                let handshake = tls_acceptor.accept(stream);
                                let handshake = match limiter.header_read_timeout() {
                                    Some(timeout) => {
                                        match tokio::time::timeout(timeout, handshake).await {
                                            Ok(result) => result,
                                            Err(_) => {
                                                limiter.record_refusal(
                                                    ConnectionRefusal::HeaderReadTimeout,
                                                    addr,
                                                );
                                                return;
                                            }
                                        }
                                    }
                                    None => handshake.await,
                                };
                                let tls_stream = match handshake {
                                    Ok(tls_stream) => tls_stream,
                                    Err(e) => {
                                        warn!("TLS handshake failed for {}: {}", addr, e);
                                        return;
                                    }
                                };

                                // The permit rides on the socket, so a CONNECT tunnel, which
                                // keeps the socket after hyper's connection future completes,
                                // stays counted until it closes.
                                let io = TokioIo::new(PermitIo::new(tls_stream, connection_permit));
                                let requests_started = Arc::new(AtomicU64::new(0));
                                let requests_seen = Arc::clone(&requests_started);

                                // Track active connection
                                active_connections.fetch_add(1, Ordering::Relaxed);
                                // Its requests can credit or debit the size figure until it
                                // closes.
                                let _cache_work = crate::shutdown::CacheWorkGuard::begin();

                                let service = service_fn(move |req: Request<Incoming>| {
                                    requests_seen.fetch_add(1, Ordering::Relaxed);
                                    let config = Arc::clone(&config);
                                    let cache_manager = Arc::clone(&cache_manager);
                                    let s3_client = Arc::clone(&s3_client);
                                    let range_handler = Arc::clone(&range_handler);
                                    let request_semaphore = Arc::clone(&request_semaphore);
                                    let metrics_manager = metrics_manager.clone();
                                    let logger_manager = logger_manager.clone();
                                    let inflight_tracker = Arc::clone(&inflight_tracker);
                                    let proxy_referer = proxy_referer.clone();
                                    let destination_policy = Arc::clone(&destination_policy);
                                    let http_destination_policy = http_destination_policy.clone();
                                    let resolver = Arc::clone(&resolver);
                                    let own_addresses = Arc::clone(&own_addresses);

                                    async move {
                                        // Intercept CONNECT requests for TCP passthrough
                                        // (e.g., when HTTPS_PROXY is set instead of HTTP_PROXY)
                                        if req.method() == Method::CONNECT {
                                            return handle_connect(
                                                req,
                                                addr,
                                                &destination_policy,
                                                &resolver,
                                                &own_addresses,
                                            )
                                            .await;
                                        }

                                        // Non-CONNECT requests take the HTTP forwarding
                                        // path and are evaluated against
                                        // `http_destination_policy`, a second policy
                                        // built at `server.http_port`. Two policies
                                        // rather than one because
                                        // `DestinationPolicy::check` gates on the port
                                        // before the allowlist and before DNS, so the
                                        // 443-valued policy the CONNECT handler above
                                        // uses would reject every plain-HTTP forward.
                                        // Both are built from the same
                                        // `server.tls.connect_allowlist`, and both are
                                        // absent when no allowlist is configured — so
                                        // the default deployment evaluates no policy on
                                        // either listener, and configuring an allowlist
                                        // covers both.
                                        //
                                        // `handle_request` discards the IPs `check` returns,
                                        // because `S3Client` resolves the name again through
                                        // the connection pool when it dials. That pool was
                                        // built with this policy, so it keeps only the
                                        // addresses the policy accepts and the connection
                                        // cannot leave for one the check refused.
                                        let (http_policy, http_policy_resolver) =
                                            match &http_destination_policy {
                                                // Reuse the CONNECT path's resolver
                                                // rather than building a third. Its
                                                // `use_hosts_file = Never` is
                                                // load-bearing: the deployment model
                                                // routes S3 hostnames back to the proxy
                                                // through /etc/hosts, so a policy check
                                                // that consulted it would classify every
                                                // destination as loopback.
                                                Some(policy) => (
                                                    Some(Arc::clone(policy)),
                                                    Some(Arc::clone(&resolver)),
                                                ),
                                                None => (None, None),
                                            };
                                        let inflight_ledger = s3_client.get_inflight_ledger();
                                        HttpProxy::handle_request(
                                            req,
                                            addr,
                                            config,
                                            cache_manager,
                                            s3_client,
                                            range_handler,
                                            request_semaphore,
                                            metrics_manager,
                                            logger_manager,
                                            inflight_tracker,
                                            proxy_referer,
                                            http_policy,
                                            http_policy_resolver,
                                            inflight_ledger,
                                        )
                                        .await
                                    }
                                });

                                let connection = crate::accept_policy::http1_builder(
                                    limiter.header_read_timeout(),
                                )
                                .serve_connection(io, service)
                                .with_upgrades();
                                tokio::pin!(connection);
                                // At graceful shutdown the connection stops taking requests: the
                                // one in flight finishes, then the connection closes.
                                let mut drain_started = false;
                                let result = loop {
                                    tokio::select! {
                                        result = connection.as_mut() => break result,
                                        _ = crate::shutdown::connection_drain_requested(&mut draining), if !drain_started => {
                                            drain_started = true;
                                            connection.as_mut().graceful_shutdown();
                                        }
                                    }
                                };
                                if result.as_ref().is_err_and(|err| err.is_timeout()) {
                                    limiter.on_header_read_timeout(
                                        requests_started.load(Ordering::Relaxed),
                                        addr,
                                    );
                                } else if let Err(err) = result {
                                    let err_str = err.to_string();
                                    if err_str.contains("connection closed")
                                        || err_str.contains("broken pipe")
                                        || err_str.contains("reset by peer")
                                        || err_str.contains("error writing")
                                        || err_str.contains("write error")
                                        || err.is_canceled()
                                    {
                                        debug!("TLS client disconnected from {}: {}", addr, err);
                                    } else {
                                        error!("Error serving TLS connection from {}: {}", addr, err);
                                    }
                                }

                                // Decrement active connection count
                                active_connections.fetch_sub(1, Ordering::Relaxed);
                            });
                        }
                        Err(e) => {
                            accept_errors.on_accept_error("TLS proxy listener", &e).await;
                        }
                    }
                }
                _ = shutdown_signal.wait_for_shutdown() => {
                    info!("TLS proxy listener received shutdown signal, stopping accept loop");
                    break;
                }
            }
        }

        // Stop taking requests on the open connections, so graceful shutdown's wait for
        // size-changing work can end.
        let _ = draining_tx.send(true);
        // Drain period: wait for in-flight connections to complete
        let drain_timeout = Duration::from_secs(5);
        let drain_start = std::time::Instant::now();
        let active = self.active_connections.load(Ordering::Relaxed);
        if active > 0 {
            info!(
                "TLS proxy listener draining {} active connections (timeout: {:?})",
                active, drain_timeout
            );
            while self.active_connections.load(Ordering::Relaxed) > 0
                && drain_start.elapsed() < drain_timeout
            {
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
            let remaining = self.active_connections.load(Ordering::Relaxed);
            if remaining > 0 {
                warn!(
                    "TLS proxy listener shutdown with {} connections still active",
                    remaining
                );
            } else {
                info!("TLS proxy listener all connections drained");
            }
        }

        info!("TLS proxy listener stopped");
        Ok(())
    }
}

/// Handle an HTTP CONNECT request by establishing a TCP tunnel to the target.
///
/// When a client sets `HTTPS_PROXY`, the SDK sends `CONNECT host:443` asking
/// the proxy to create an end-to-end encrypted tunnel. The proxy cannot cache
/// traffic inside the tunnel (it's opaque bytes), but we handle it gracefully
/// as a passthrough — the same behavior as the HTTPS listener on port 443.
///
/// Before connecting, the destination policy is checked to reject prohibited
/// destinations (wrong port, private/loopback/link-local IPs, allowlist miss).
///
/// Returns a `200 Connection Established` response on success, or `403 Forbidden`
/// if the destination policy rejects the target or every address it allows leads back
/// to a proxy.
async fn handle_connect(
    req: Request<Incoming>,
    client_addr: SocketAddr,
    policy: &DestinationPolicy,
    resolver: &TokioResolver,
    own_addresses: &OwnAddresses,
) -> std::result::Result<
    Response<http_body_util::combinators::BoxBody<Bytes, hyper::Error>>,
    std::convert::Infallible,
> {
    use http_body_util::BodyExt;

    // Extract target host:port from the CONNECT URI (e.g., "s3.us-west-2.amazonaws.com:443")
    let target = req
        .uri()
        .authority()
        .map(|a| a.to_string())
        .unwrap_or_default();

    if target.is_empty() {
        warn!("CONNECT request from {} with empty target", client_addr);
        let resp = Response::builder()
            .status(StatusCode::BAD_REQUEST)
            .body(
                Full::new(Bytes::from("Bad Request: missing CONNECT target\n"))
                    .map_err(|never| match never {})
                    .boxed(),
            )
            .unwrap();
        return Ok(resp);
    }

    let (host, port) = parse_connect_target(&target);
    // Check destination policy before connecting
    let allowed_ips = match policy.check(&host, port, resolver).await {
        Ok(ips) => ips,
        Err(reason) => {
            // Determine the resolved IP string for logging
            let resolved_ip_str = match &reason {
                crate::destination_policy::RejectionReason::IpRangeBlocked { ips, .. } => {
                    format!("{:?}", ips)
                }
                _ => "N/A".to_string(),
            };

            warn!(
                hostname = %host,
                resolved_ip = %resolved_ip_str,
                port = port,
                reason = %reason,
                "CONNECT destination rejected by policy"
            );

            let resp = Response::builder()
                .status(StatusCode::FORBIDDEN)
                .body(
                    Full::new(Bytes::from("Forbidden\n"))
                        .map_err(|never| match never {})
                        .boxed(),
                )
                .unwrap();
            return Ok(resp);
        }
    };

    // Never relay to an address that leads back to a proxy, carved-out override
    // addresses included: on 443 the tunnel would arrive at a passthrough again.
    let allowed_ips = match own_addresses.filter_tunnel_targets(allowed_ips) {
        Ok(rest) => rest,
        Err(refused) => {
            own_addresses.warn_refused("CONNECT", &host, port, &refused);
            let resp = Response::builder()
                .status(StatusCode::FORBIDDEN)
                .body(
                    Full::new(Bytes::from(
                        "Forbidden: the destination leads back to a proxy\n",
                    ))
                    .map_err(|never| match never {})
                    .boxed(),
                )
                .unwrap();
            return Ok(resp);
        }
    };

    info!(
        "CONNECT tunnel request from {} to {}:{} (HTTPS_PROXY passthrough, no caching)",
        client_addr, host, port
    );

    // Spawn the tunnel task that runs after the upgrade completes
    let target_addr = format!("{}:{}", host, port);
    tokio::spawn(async move {
        // Wait for hyper to hand us the upgraded (raw) connection
        match hyper::upgrade::on(req).await {
            Ok(upgraded) => {
                let mut client_io = TokioIo::new(upgraded);

                // Every policy-approved address, in resolver order, until one connects.
                match connect_tunnel_upstream(&allowed_ips, port).await {
                    Ok(mut server_stream) => {
                        debug!(
                            "CONNECT tunnel established: {} <-> {}",
                            client_addr, target_addr
                        );

                        // Bidirectional copy
                        match tokio::io::copy_bidirectional(&mut client_io, &mut server_stream)
                            .await
                        {
                            Ok((tx, rx)) => {
                                debug!(
                                    "CONNECT tunnel closed: {} <-> {} | tx={} rx={}",
                                    client_addr, target_addr, tx, rx
                                );
                            }
                            Err(e) => {
                                debug!(
                                    "CONNECT tunnel error: {} <-> {} | {}",
                                    client_addr, target_addr, e
                                );
                            }
                        }
                    }
                    Err(e) => {
                        warn!("CONNECT tunnel failed to connect to {}: {}", target_addr, e);
                        // Try to send an error back to the client
                        let _ = AsyncWriteExt::shutdown(&mut client_io).await;
                    }
                }
            }
            Err(e) => {
                warn!("CONNECT upgrade failed for {}: {}", client_addr, e);
            }
        }
    });

    // Return 200 to tell the client the tunnel is established
    let resp = Response::builder()
        .status(StatusCode::OK)
        .body(
            Full::new(Bytes::new())
                .map_err(|never| match never {})
                .boxed(),
        )
        .unwrap();
    Ok(resp)
}

/// Split a CONNECT target into host and port. A bracketed IPv6 literal
/// (`[2001:db8::1]:443`) yields the bare address, which the destination policy then
/// classifies by range. A missing or unparsable port is 443.
fn parse_connect_target(target: &str) -> (String, u16) {
    if let Some((h, after)) = target
        .strip_prefix('[')
        .and_then(|rest| rest.split_once(']'))
    {
        let p = after
            .strip_prefix(':')
            .and_then(|p| p.parse::<u16>().ok())
            .unwrap_or(443);
        return (h.to_string(), p);
    }
    if let Some(colon) = target.rfind(':') {
        let h = &target[..colon];
        let p = target[colon + 1..].parse::<u16>().unwrap_or(443);
        (h.to_string(), p)
    } else {
        (target.to_string(), 443u16)
    }
}

/// Dial a CONNECT tunnel's upstream: each address the policy allowed, in order,
/// once, each attempt bounded at 10 seconds and all of them together at 30.
async fn connect_tunnel_upstream(allowed_ips: &[IpAddr], port: u16) -> Result<TcpStream> {
    crate::tcp_proxy::TcpProxy::connect_first_reachable(
        allowed_ips,
        port,
        1,
        std::time::Duration::from_secs(10),
        crate::tcp_proxy::TUNNEL_CONNECT_DEADLINE,
    )
    .await
    .map(|(stream, _ip)| stream)
}

/// Load TLS certificate chain and private key from PEM files and build a
/// `rustls::ServerConfig`.
///
/// Returns `ProxyError::TlsError` with the file path in the message on any
/// I/O or parsing failure, enabling operators to diagnose misconfiguration at
/// startup rather than at runtime.
fn load_tls_config(cert_path: &str, key_path: &str) -> Result<rustls::ServerConfig> {
    let certs: Vec<CertificateDer<'static>> = CertificateDer::pem_file_iter(cert_path)
        .map_err(|e| ProxyError::TlsError(format!("Cannot read cert file '{}': {}", cert_path, e)))?
        .collect::<std::result::Result<Vec<_>, _>>()
        .map_err(|e| {
            ProxyError::TlsError(format!("Invalid certificate in '{}': {}", cert_path, e))
        })?;

    let key = rustls::pki_types::PrivateKeyDer::from_pem_file(key_path).map_err(|e| {
        // from_pem_file returns Error::NoItemsFound when the file contains no
        // recognised private key block — map that to the same message as before.
        let msg = format!("{}", e);
        if msg.contains("NoItemsFound") || msg.contains("no items") {
            ProxyError::TlsError(format!("No private key found in '{}'", key_path))
        } else {
            ProxyError::TlsError(format!("Invalid private key in '{}': {}", key_path, e))
        }
    })?;

    let config = rustls::ServerConfig::builder()
        .with_no_client_auth()
        .with_single_cert(certs, key)
        .map_err(|e| ProxyError::TlsError(format!("Certificate/key mismatch: {}", e)))?;

    Ok(config)
}

#[cfg(test)]
mod tests {
    use super::*;
    use quickcheck::TestResult;
    use quickcheck_macros::quickcheck;

    /// Generate a file path from alphanumeric + '/' characters that is guaranteed
    /// not to exist on disk. We prefix with a non-existent root directory to
    /// ensure no accidental collision with real files.
    fn make_nonexistent_path(seed: Vec<u8>) -> String {
        let chars: String = seed
            .iter()
            .map(|b| {
                let idx = (*b as usize) % 37; // 26 letters + 10 digits + '/'
                if idx < 26 {
                    (b'a' + idx as u8) as char
                } else if idx < 36 {
                    (b'0' + (idx - 26) as u8) as char
                } else {
                    '/'
                }
            })
            .collect();
        // Prefix with a directory that cannot exist to avoid real file collisions
        format!("/nonexistent_qc_test_dir/{}", chars)
    }

    /// **Feature: tls-proxy-listener, Property 8: Certificate loading errors include file paths**
    ///
    /// *For any* non-existent file path provided as `cert_path`, the error message
    /// returned by `load_tls_config` SHALL contain the cert file path string.
    /// Since the cert file is opened first, a non-existent cert path always triggers
    /// the cert error path.
    ///
    /// **Validates: Requirements 9.2, 9.3**
    #[quickcheck]
    fn prop_cert_loading_error_contains_file_path(seed: Vec<u8>) -> TestResult {
        if seed.is_empty() {
            return TestResult::discard();
        }

        let cert_path = make_nonexistent_path(seed.clone());
        let key_path = make_nonexistent_path(seed.iter().map(|b| b.wrapping_add(1)).collect());

        // Both paths are non-existent, so load_tls_config must fail on the cert path first
        let result = load_tls_config(&cert_path, &key_path);
        match result {
            Ok(_) => TestResult::failed(), // Should never succeed with non-existent files
            Err(e) => {
                let error_msg = e.to_string();
                TestResult::from_bool(error_msg.contains(&cert_path))
            }
        }
    }
}

#[cfg(test)]
mod connect_target_tests {
    use super::*;
    use std::time::Duration;

    /// A bracketed IPv6 CONNECT authority splits into the bare address and its port,
    /// and the destination policy then classifies that address.
    #[tokio::test]
    async fn a_bracketed_ipv6_connect_target_is_parsed_to_the_address() {
        assert_eq!(
            parse_connect_target("[::1]:8443"),
            ("::1".to_string(), 8443)
        );
        assert_eq!(
            parse_connect_target("[2001:db8::1]:443"),
            ("2001:db8::1".to_string(), 443)
        );
        assert_eq!(
            parse_connect_target("s3.amazonaws.com:443"),
            ("s3.amazonaws.com".to_string(), 443)
        );
        assert_eq!(
            parse_connect_target("s3.amazonaws.com"),
            ("s3.amazonaws.com".to_string(), 443)
        );
        let (host, port) = parse_connect_target("[::1]:443");
        let loopback: IpAddr = "::1".parse().unwrap();
        let policy = DestinationPolicy::new(443, None, HashSet::from([loopback]));
        let resolver = crate::connection_pool::build_resolver(
            hickory_resolver::config::ResolverConfig::default(),
            crate::config::DnsIpStrategy::Ipv6AndIpv4,
        )
        .unwrap();
        let checked = tokio::time::timeout(
            Duration::from_secs(10),
            policy.check(&host, port, &resolver),
        )
        .await
        .expect("the check must not hang");
        assert_eq!(
            checked.ok(),
            Some(vec![loopback]),
            "the bare address must pass the policy's carve-out"
        );
    }

    /// The CONNECT tunnel's dial moves on to the next allowed address when the first
    /// refuses. The first is `::1`, where nothing listens on this port; on a host
    /// with no IPv6 loopback that connect fails at once as well. The second is
    /// 127.0.0.1, where the upstream listens.
    #[tokio::test]
    async fn the_connect_tunnel_dials_the_second_address_when_the_first_refuses() {
        let upstream = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = upstream.local_addr().unwrap().port();
        let allowed: Vec<IpAddr> = vec!["::1".parse().unwrap(), "127.0.0.1".parse().unwrap()];
        let dialled = tokio::time::timeout(
            Duration::from_secs(15),
            connect_tunnel_upstream(&allowed, port),
        )
        .await
        .expect("the dial must connect or give up");
        let stream = dialled.expect("the second address accepts");
        assert_eq!(stream.peer_addr().unwrap().ip(), allowed[1]);
        let reached = tokio::time::timeout(Duration::from_secs(5), upstream.accept()).await;
        assert!(matches!(reached, Ok(Ok(_))));
    }
}
