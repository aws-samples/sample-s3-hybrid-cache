//! Signed Request Proxy Module
//!
//! Handles AWS Signature Version 4 signed requests by preserving the original
//! HTTP request exactly as received, only changing the destination IP address.
//! This prevents signature validation failures that occur when headers are modified.

use crate::{ProxyError, Result};
use bytes::Bytes;
use http_body_util::{combinators::BoxBody, BodyExt, Full};
use hyper::body::Body;
use hyper::{Request, Response, StatusCode};
use std::collections::HashMap;
use std::future::Future;
use std::io;
use std::net::IpAddr;
use std::pin::Pin;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, LazyLock, OnceLock};
use std::task::{Context, Poll};
use std::time::{Duration, Instant};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, ReadBuf};
use tokio::net::TcpStream;
use tokio::sync::{mpsc, oneshot};
use tokio_rustls::TlsConnector;
use tracing::{debug, error, info, warn};

/// Process-wide cache-tee backpressure counters for the signed-PUT/UploadPart
/// streaming path — the PUT-side analogue of `tee_stream::BACKPRESSURE_EVENTS_TOTAL`.
/// Incremented directly at the point backpressure occurs, mirroring
/// `crate::metrics::LAST_OVER_BOUND_WARN_SECS`'s process-wide-atomic pattern.
///
/// A non-zero value means the cache writer, not the upstream, was the
/// bottleneck for at least one streamed PUT/UploadPart request.
///
/// Spec: cache-eviction-at-scale Requirement 18.4
static TEE_BACKPRESSURE_EVENTS_TOTAL_PUT: AtomicU64 = AtomicU64::new(0);
static TEE_BACKPRESSURE_WAIT_MS_TOTAL_PUT: AtomicU64 = AtomicU64::new(0);

/// Cumulative count of cache-tee backpressure events across all streamed
/// PUT/UploadPart requests since process start.
pub fn tee_backpressure_events_total_put() -> u64 {
    TEE_BACKPRESSURE_EVENTS_TOTAL_PUT.load(Ordering::Relaxed)
}

/// Cumulative milliseconds spent applying cache-tee backpressure across all
/// streamed PUT/UploadPart requests since process start.
pub fn tee_backpressure_wait_ms_total_put() -> u64 {
    TEE_BACKPRESSURE_WAIT_MS_TOTAL_PUT.load(Ordering::Relaxed)
}

/// Maximum body accepted by S3 for a single-part PUT or UploadPart.
///
/// This streamed-path cap prevents the proxy from relaying a body S3 will reject,
/// avoiding unnecessary proxy-to-S3 egress. It is intentionally separate from the
/// smaller buffered-body bound used only by the remaining buffering sites.
pub(crate) const STREAMED_BODY_CAP: u64 = 5 * 1024 * 1024 * 1024;

/// Maximum request body retained whole in memory on the remaining buffered paths.
///
/// A DeleteObjects request for its maximum 1,000 keys is only a few hundred KiB.
/// One MiB leaves headroom for that API without making an object-sized upload a
/// buffered allocation. Do not use this for streamed PUT or UploadPart paths;
/// [`STREAMED_BODY_CAP`] is their separate S3-derived limit.
pub(crate) const BUFFERED_BODY_BOUND: u64 = 1024 * 1024;

/// How the signed-write path (single-part PUT and the multipart operations)
/// reaches the upstream for one request.
///
/// Built once per request from `connection_pool.upstream_overrides`, mirroring
/// the GET-path connector (`CustomHttpsConnector`):
/// - **no override** → `tls: Some(verified-443 connector)`, `port: 443`
///   (Secure_Default_Behaviour — byte-for-byte the prior egress).
/// - **`scheme: https`** → `tls: Some(connector)` (system-roots-validated, or the
///   accept-any verifier when `validate_tls: false`), `port`: the authority port.
/// - **`scheme: http`** → `tls: None` (plaintext HTTP), `port`: the authority port.
///
/// The signed `Host`/SNI hostname is passed separately (it is forwarded verbatim
/// to preserve SigV4); this descriptor only carries the connect target and the
/// transport decision.
#[derive(Clone)]
pub struct UpstreamTransport {
    /// Resolved IP address to connect to.
    pub ip: IpAddr,
    /// Port to connect to: 443 for the default path, else the request authority port.
    pub port: u16,
    /// `Some` → perform a TLS handshake with this connector; `None` → plaintext HTTP.
    pub tls: Option<Arc<TlsConnector>>,
    /// For a `TlsValidated` override only: `Some("host:port")`. When set, a TLS
    /// *handshake* failure is surfaced as a non-retryable
    /// [`ProxyError::UpstreamTlsValidationFailed`] naming this endpoint (Requirement
    /// 4), mirroring the GET-path connector. `None` for the default-443 path and the
    /// `TlsUnvalidated`/`Plaintext` modes, which keep the generic-error behaviour.
    pub validated_endpoint: Option<String>,
    /// Bounds on this attempt's waits on the upstream.
    pub timeouts: UpstreamTimeouts,
    /// The in-flight ledger the buffered response is reserved against. `None`
    /// reserves nothing; the response bound applies either way.
    pub response_ledger: Option<Arc<crate::inflight_ledger::InflightLedger>>,
    /// Where the outcome of connecting to `ip` is recorded, so an address that keeps
    /// failing is excluded from the host's distributor as it is for GETs. `None`
    /// records nothing: an override target, which no distributor serves, or a test.
    pub health: Option<UpstreamHealth>,
}

/// The per-address health record a signed write's connect outcome goes into: the
/// tracker the GET path uses, and the distributor an address is excluded from.
#[derive(Clone)]
pub struct UpstreamHealth {
    pub tracker: Arc<crate::connection_pool::IpHealthTracker>,
    pub pool: Arc<tokio::sync::RwLock<crate::connection_pool::ConnectionPoolManager>>,
    /// The request host, whose distributor holds `ip`.
    pub host: String,
}

impl UpstreamHealth {
    /// Record one connect outcome for `ip`. A failure that reaches the tracker's
    /// threshold removes `ip` from the host's distributor, as the GET path does. A
    /// transport carries this whenever its connect address came from a distributor: with
    /// IP distribution on, and with it off for an exact `endpoint_overrides` host's
    /// startup distributor. The recovery probe, which re-admits an excluded address, runs
    /// only with IP distribution on; with it off the address stays out until a restart.
    pub(crate) fn record(&self, ip: IpAddr, connected: bool) {
        if connected {
            self.tracker.record_success(&ip);
            return;
        }
        if self.tracker.record_failure(&ip) {
            warn!(ip = %ip, host = %self.host, "IP failure threshold reached on a signed-write connect, excluding from distributor");
            let pool = Arc::clone(&self.pool);
            let host = self.host.clone();
            tokio::spawn(async move {
                let mut pm = pool.write().await;
                if let Some(dist) = pm.get_distributor_mut(&host) {
                    dist.remove_ip(ip, "signed-write connect failure");
                }
            });
        }
    }
}
/// Bounds on one signed-write attempt's waits on the upstream.
///
/// Every deadline is per attempt and inside the forward: nothing here times the
/// client's request body.
#[derive(Clone)]
pub struct UpstreamTimeouts {
    /// One deadline around the whole connect: every TCP attempt, every TLS
    /// handshake and the backoff sleeps between them
    /// (`connection_pool.connection_timeout`).
    pub connect: Duration,
    /// How long the upstream may move no byte while the proxy is writing the
    /// request to it or waiting on its response
    /// (`connection_pool.upstream_write_idle_timeout`).
    pub idle: Duration,
    /// The pool settings applied to the write socket after the TCP connect and
    /// before TLS: `keepalive_idle_secs`, `keepalive_interval_secs`,
    /// `keepalive_retries`, `tcp_recv_buffer_size` and `TCP_NODELAY`, as on the
    /// pooled path ([`crate::https_connector::apply_socket_options`]).
    pub socket: Arc<crate::config::ConnectionPoolConfig>,
}

/// The default pool settings, shared so a default [`UpstreamTimeouts`] allocates
/// nothing.
static DEFAULT_SOCKET_SETTINGS: LazyLock<Arc<crate::config::ConnectionPoolConfig>> =
    LazyLock::new(|| Arc::new(crate::config::ConnectionPoolConfig::default()));

impl Default for UpstreamTimeouts {
    fn default() -> Self {
        Self {
            connect: Duration::from_secs(10),
            idle: Duration::from_secs(120),
            socket: Arc::clone(&DEFAULT_SOCKET_SETTINGS),
        }
    }
}

/// What [`send_request`] wrote: when the last request byte was flushed, and how
/// many body bytes went upstream.
pub(crate) struct RequestSent {
    pub(crate) at: Instant,
    pub(crate) body_bytes: u64,
}

/// The upstream response of one signed write, read into memory under a bound and
/// reserved against the in-flight ledger as it grows.
///
/// The ledger never refuses this growth. The request has already been sent, so S3 may
/// have executed the write, and refusing its answer would tell the client the write was
/// shed when it was not. Every byte read is recorded on the ledger at once, past its
/// ceiling if need be, so the figure and its peak show what is held; `bound` still caps
/// the buffer.
struct ResponseBuffer {
    bytes: Vec<u8>,
    bound: usize,
    reservation: crate::inflight_ledger::Reservation,
}

impl ResponseBuffer {
    fn new(bound: usize, ledger: Option<&Arc<crate::inflight_ledger::InflightLedger>>) -> Self {
        let reservation = ledger.map_or_else(crate::inflight_ledger::Reservation::none, |ledger| {
            ledger.reserve_unrefused()
        });
        Self {
            bytes: Vec::new(),
            bound,
            reservation,
        }
    }

    /// Read once from `stream` and append what arrived. Growth past `bound` is refused
    /// before the append; what is appended is accounted on the ledger even past its
    /// ceiling. Returns the number of bytes read, 0 at end of stream.
    async fn read_from<S: AsyncRead + Unpin>(
        &mut self,
        stream: &mut S,
        scratch: &mut [u8],
        phase: &str,
    ) -> Result<usize> {
        let n = stream
            .read(scratch)
            .await
            .map_err(|e| upstream_io_error(e, phase, "Failed to read response"))?;
        if n == 0 {
            return Ok(0);
        }
        let total = self.bytes.len() + n;
        if total > self.bound {
            warn!(
                bound_bytes = self.bound,
                "Upstream response to a signed write exceeds the buffered-response bound; refusing it"
            );
            return Err(ProxyError::HttpError(format!(
                "upstream response exceeds the {}-byte bound for a buffered write response",
                self.bound
            )));
        }
        self.reservation.force_grow(n as u64);
        self.bytes.extend_from_slice(&scratch[..n]);
        Ok(n)
    }
}

/// A signed write's upstream response, held in memory: its head, its body, and the
/// in-flight ledger reservation that accounts for it until the response is dropped.
pub(crate) struct BufferedResponse {
    pub(crate) parts: hyper::http::response::Parts,
    pub(crate) body: Bytes,
    reservation: crate::inflight_ledger::Reservation,
}

impl BufferedResponse {
    pub(crate) fn status(&self) -> StatusCode {
        self.parts.status
    }

    /// S3's `<Code>` in this response's body, when the status is a `5xx` and the code can be
    /// read ([`s3_error_code`]).
    pub(crate) fn s3_server_error_code(&self) -> Option<String> {
        if self.parts.status.is_server_error() {
            s3_error_code(&self.body)
        } else {
            None
        }
    }

    /// The client response. It holds the reservation until its body has been sent or
    /// dropped: the body is served in several frames, so hyper does not drop it at
    /// the first poll.
    pub(crate) fn into_response(self) -> Response<BoxBody<Bytes, hyper::Error>> {
        Self::respond(self.parts, self.body, self.reservation)
    }

    pub(crate) fn respond(
        mut parts: hyper::http::response::Parts,
        body: Bytes,
        reservation: crate::inflight_ledger::Reservation,
    ) -> Response<BoxBody<Bytes, hyper::Error>> {
        // Every response built here is S3's own answer, so a `5xx` is marked as S3's and
        // carries its error code for [`write_effect`]. A `5xx` the proxy builds has no mark.
        if parts.status.is_server_error() {
            parts.extensions.insert(S3ServerError {
                code: s3_error_code(&body),
            });
        }
        let body =
            crate::permit_body::PermitBody::new(crate::permit_body::ChunkedBytes::new(body), None)
                .with_reservation(reservation);
        Response::from_parts(parts, body.map_err(|never| match never {}).boxed())
    }
}

impl UpstreamTransport {
    /// The verified-TLS-on-443 default transport (Secure_Default_Behaviour). A
    /// handshake failure here stays a generic (retryable) error, exactly as before.
    pub(crate) fn verified_tls_443(ip: IpAddr, tls_connector: Arc<TlsConnector>) -> Self {
        Self {
            ip,
            port: 443,
            tls: Some(tls_connector),
            validated_endpoint: None,
            timeouts: UpstreamTimeouts::default(),
            response_ledger: None,
            health: None,
        }
    }
}

/// Outbound stream for the signed-write path — either a TLS stream (the
/// verified-TLS-on-443 default path plus the `TlsValidated`/`TlsUnvalidated`
/// override modes) or a plaintext TCP stream (the `Plaintext` override mode).
///
/// Mirrors the GET-path `HttpsStream` enum. Both `TlsStream<TcpStream>` and
/// `TcpStream` implement tokio's `AsyncRead`/`AsyncWrite`, so each arm delegates
/// to its inner stream. The TLS variant is boxed to keep the enum small
/// (clippy `large_enum_variant`).
pub(crate) enum UpstreamStream {
    Tls(Box<tokio_rustls::client::TlsStream<TcpStream>>),
    Plain(TcpStream),
}

impl AsyncRead for UpstreamStream {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        match &mut *self {
            UpstreamStream::Tls(s) => Pin::new(s.as_mut()).poll_read(cx, buf),
            UpstreamStream::Plain(s) => Pin::new(s).poll_read(cx, buf),
        }
    }
}

impl AsyncWrite for UpstreamStream {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        match &mut *self {
            UpstreamStream::Tls(s) => Pin::new(s.as_mut()).poll_write(cx, buf),
            UpstreamStream::Plain(s) => Pin::new(s).poll_write(cx, buf),
        }
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        match &mut *self {
            UpstreamStream::Tls(s) => Pin::new(s.as_mut()).poll_flush(cx),
            UpstreamStream::Plain(s) => Pin::new(s).poll_flush(cx),
        }
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        match &mut *self {
            UpstreamStream::Tls(s) => Pin::new(s.as_mut()).poll_shutdown(cx),
            UpstreamStream::Plain(s) => Pin::new(s).poll_shutdown(cx),
        }
    }
}

/// An upstream stream whose reads, writes and flushes fail once one of them has
/// waited `idle` without moving a byte.
///
/// The timer is armed when an upstream poll returns `Pending` with no timer armed,
/// and disarmed by every poll that returns `Ready`, which is every poll that moves
/// a byte. So it measures how long the current upstream operation has waited since
/// the last byte moved, and it is re-armed by any progress: a large `write_all` to
/// a slow but steady upstream is never cut off. It runs only inside these polls,
/// and an awaited upstream operation always ends in a `Ready` before the next
/// client body frame is read, so the time spent waiting on the client's body is
/// never counted.
///
/// Over TLS this wraps the TLS stream, so a byte means a plaintext byte. A read
/// poll that receives part of a TLS record, or a write poll that drains part of
/// the TLS send buffer, returns `Pending` and does not re-arm the timer, so an
/// upstream that takes longer than `idle` to deliver one whole record is cut off
/// although TCP bytes moved. An upstream sending small records is timed per record.
pub(crate) struct IdleBoundStream<S> {
    inner: S,
    idle: Duration,
    deadline: Pin<Box<tokio::time::Sleep>>,
    armed: bool,
}

/// The `io::Error` payload of an [`IdleBoundStream`] timeout.
#[derive(Debug)]
struct IdleElapsed(Duration);

impl std::fmt::Display for IdleElapsed {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "no byte moved to or from the upstream for {:?}", self.0)
    }
}

impl std::error::Error for IdleElapsed {}

impl<S> IdleBoundStream<S> {
    pub(crate) fn new(inner: S, idle: Duration) -> Self {
        Self {
            inner,
            idle,
            deadline: Box::pin(tokio::time::sleep(idle)),
            armed: false,
        }
    }

    /// Account for one inner poll's result: disarm on `Ready`; on `Pending`, arm
    /// the timer if it is not armed and fail once it has expired.
    fn bound<T>(
        &mut self,
        cx: &mut Context<'_>,
        polled: Poll<io::Result<T>>,
    ) -> Poll<io::Result<T>> {
        if polled.is_ready() {
            self.armed = false;
            return polled;
        }
        if !self.armed {
            self.armed = true;
            let at = tokio::time::Instant::now() + self.idle;
            self.deadline.as_mut().reset(at);
        }
        if self.deadline.as_mut().poll(cx).is_ready() {
            self.armed = false;
            return Poll::Ready(Err(io::Error::new(
                io::ErrorKind::TimedOut,
                IdleElapsed(self.idle),
            )));
        }
        Poll::Pending
    }
}

/// The idle bound an `io::Error` reports, when it is an [`IdleBoundStream`] timeout.
fn idle_elapsed(e: &io::Error) -> Option<Duration> {
    e.get_ref()?.downcast_ref::<IdleElapsed>().map(|i| i.0)
}

/// Prefix on the message of every error a signed write raises after its whole
/// request was sent upstream: waiting for or reading the response, refusing it for
/// size, or parsing it. S3 may have executed the write, so its outcome is unknown.
const AFTER_SEND: &str = "request sent, outcome unknown: ";

/// Mark `e`, raised after the request was sent, with [`AFTER_SEND`].
fn after_send(e: ProxyError) -> ProxyError {
    match e {
        ProxyError::TimeoutError(m) => ProxyError::TimeoutError(format!("{AFTER_SEND}{m}")),
        ProxyError::HttpError(m) => ProxyError::HttpError(format!("{AFTER_SEND}{m}")),
        other => other,
    }
}

/// Whether `e` ended a signed write after its whole request was sent upstream, so S3
/// may have executed the write. A failure before the last request byte was sent
/// leaves S3 an incomplete request, which it does not commit, and is not one.
pub(crate) fn write_outcome_unknown(e: &ProxyError) -> bool {
    matches!(e, ProxyError::TimeoutError(m) | ProxyError::HttpError(m) if m.starts_with(AFTER_SEND))
}

/// Response extension on a client error response answering a signed write whose
/// outcome is unknown (see [`write_outcome_unknown`]), for a caller that receives the
/// response rather than the error.
#[derive(Clone, Copy, Debug)]
pub(crate) struct WriteOutcomeUnknown;

/// Response extension on a `5xx` that S3 itself sent: the S3-origin marker, with S3's error
/// code when its body could be read. Set by [`BufferedResponse::respond`], which builds every
/// client response from an upstream answer to a signed write; a `502`, `503` or `504` the
/// proxy builds never carries it.
#[derive(Clone, Debug)]
pub(crate) struct S3ServerError {
    pub(crate) code: Option<String>,
}

/// The most body bytes [`s3_error_code`] scans for `<Code>`. S3's error documents are well
/// under 1 KiB; a code past this is reported as unreadable.
pub(crate) const S3_ERROR_CODE_SCAN_BOUND: usize = 16 * 1024;

/// S3's error code in an error document: the text of the first `<Code>` element within the
/// first [`S3_ERROR_CODE_SCAN_BOUND`] bytes. `None` when there is none or it is empty: an
/// unreadable code.
pub(crate) fn s3_error_code(body: &[u8]) -> Option<String> {
    let scanned = &body[..body.len().min(S3_ERROR_CODE_SCAN_BOUND)];
    let text = String::from_utf8_lossy(scanned);
    let start = text.find("<Code>")? + "<Code>".len();
    let end = start + text[start..].find("</Code>")?;
    let code = text[start..end].trim();
    (!code.is_empty()).then(|| code.to_string())
}

/// What a write's response says about whether S3 applied the write, which decides what the
/// cache does with the key's entry.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum WriteEffect {
    /// S3 answered `2xx`, or the request was sent in full and no answer was read
    /// ([`WriteOutcomeUnknown`]): the entry is invalidated.
    Applied,
    /// S3 answered a `5xx` that leaves the write possibly applied: `500 InternalError` to any
    /// write, and any S3 `5xx` to a DELETE. The entry is kept, expired, so the next read
    /// revalidates it.
    MayHaveApplied,
    /// Anything else: a `4xx`, an S3 `5xx` to a write other than DELETE whose code is
    /// `SlowDown`, another throttling or unavailable code, or unreadable, and every `5xx` the
    /// proxy built itself. The entry is left as it is.
    NotApplied,
}

/// [`WriteEffect`] of an S3 `5xx` answer with error code `code`, to a DELETE when `delete`.
/// S3 documents that a request answered `InternalError` may or may not have been processed.
pub(crate) fn s3_server_error_effect(code: Option<&str>, delete: bool) -> WriteEffect {
    if delete || code == Some("InternalError") {
        WriteEffect::MayHaveApplied
    } else {
        WriteEffect::NotApplied
    }
}

/// [`WriteEffect`] of `response`, the client response to a write (a DELETE when `delete`).
pub(crate) fn write_effect(
    response: &Response<BoxBody<Bytes, hyper::Error>>,
    delete: bool,
) -> WriteEffect {
    if response.status().is_success()
        || response.extensions().get::<WriteOutcomeUnknown>().is_some()
    {
        return WriteEffect::Applied;
    }
    match response.extensions().get::<S3ServerError>() {
        Some(error) if response.status().is_server_error() => {
            s3_server_error_effect(error.code.as_deref(), delete)
        }
        _ => WriteEffect::NotApplied,
    }
}

/// [`write_effect`] of a forward's result: an `Err` is [`WriteEffect::Applied`] when the
/// request was sent in full ([`write_outcome_unknown`]) and [`WriteEffect::NotApplied`]
/// otherwise.
pub(crate) fn write_effect_of(
    forwarded: &Result<Response<BoxBody<Bytes, hyper::Error>>>,
    delete: bool,
) -> WriteEffect {
    match forwarded {
        Ok(response) => write_effect(response, delete),
        Err(e) if write_outcome_unknown(e) => WriteEffect::Applied,
        Err(_) => WriteEffect::NotApplied,
    }
}

/// Map an upstream I/O error in `phase` to a `TimeoutError` naming the phase when
/// the idle bound expired, and otherwise to the `HttpError` it always was.
fn upstream_io_error(e: io::Error, phase: &str, failure: &str) -> ProxyError {
    match idle_elapsed(&e) {
        Some(idle) => {
            warn!("Upstream {} stalled: no byte moved for {:?}", phase, idle);
            ProxyError::TimeoutError(format!("{}: no byte moved for {:?}", phase, idle))
        }
        None => ProxyError::HttpError(format!("{}: {}", failure, e)),
    }
}

impl<S: AsyncRead + Unpin> AsyncRead for IdleBoundStream<S> {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let polled = Pin::new(&mut self.inner).poll_read(cx, buf);
        self.bound(cx, polled)
    }
}

impl<S: AsyncWrite + Unpin> AsyncWrite for IdleBoundStream<S> {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        let polled = Pin::new(&mut self.inner).poll_write(cx, buf);
        self.bound(cx, polled)
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        let polled = Pin::new(&mut self.inner).poll_flush(cx);
        self.bound(cx, polled)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        let polled = Pin::new(&mut self.inner).poll_shutdown(cx);
        self.bound(cx, polled)
    }
}

/// Connect to the upstream per the resolved [`UpstreamTransport`], with retry.
///
/// TLS modes go through [`establish_tls_with_retry`] (TCP + TLS handshake);
/// the plaintext mode performs a plain TCP connect with the same retry/backoff
/// policy. `hostname` is the SNI/Host name (used only for the TLS handshake and
/// log lines); the connect target is `transport.ip:transport.port`.
pub(crate) async fn connect_upstream_with_retry(
    transport: &UpstreamTransport,
    hostname: &str,
    max_retries: usize,
) -> Result<UpstreamStream> {
    match &transport.tls {
        Some(connector) => {
            if let Some(endpoint) = &transport.validated_endpoint {
                // TlsValidated override: retry only the transient TCP connect, then
                // perform a single TLS handshake. A handshake failure is a
                // configuration error that cannot succeed on retry, so it is surfaced
                // immediately as a non-retryable `UpstreamTlsValidationFailed` naming
                // the endpoint (Requirement 4) — never retried, never downgraded.
                let tcp = connect_tcp_with_retry(
                    transport.ip,
                    transport.port,
                    hostname,
                    max_retries,
                    &transport.timeouts.socket,
                )
                .await?;
                let tls = establish_tls(tcp, hostname, connector.as_ref())
                    .await
                    .map_err(|e| ProxyError::UpstreamTlsValidationFailed {
                        endpoint: endpoint.clone(),
                        source_err: e.to_string(),
                    })?;
                Ok(UpstreamStream::Tls(Box::new(tls)))
            } else {
                // Default-443 path and TlsUnvalidated override: existing TCP+TLS retry
                // behaviour, generic error on failure (transient, retryable).
                let tls = establish_tls_with_retry(
                    transport.ip,
                    transport.port,
                    hostname,
                    connector.as_ref(),
                    max_retries,
                    &transport.timeouts.socket,
                )
                .await?;
                Ok(UpstreamStream::Tls(Box::new(tls)))
            }
        }
        None => {
            let tcp = connect_tcp_with_retry(
                transport.ip,
                transport.port,
                hostname,
                max_retries,
                &transport.timeouts.socket,
            )
            .await?;
            Ok(UpstreamStream::Plain(tcp))
        }
    }
}

/// Plain TCP connect with exponential-backoff retry. Used for the `Plaintext`
/// override mode and for the TCP leg of a `TlsValidated` override (where the TLS
/// handshake itself is then attempted once, non-retryably). Mirrors the
/// TCP-connect retry policy of [`establish_tls_with_retry`].
async fn connect_tcp_with_retry(
    target_ip: IpAddr,
    port: u16,
    hostname: &str,
    max_retries: usize,
    socket: &crate::config::ConnectionPoolConfig,
) -> Result<TcpStream> {
    let mut last_error = None;
    let mut had_failures = false;

    for attempt in 0..max_retries {
        match connect_to_target(target_ip, port, socket).await {
            Ok(stream) => {
                if had_failures {
                    info!(
                        "TCP connection succeeded on attempt {} for {} after previous failures",
                        attempt + 1,
                        hostname
                    );
                }
                return Ok(stream);
            }
            Err(e) => {
                had_failures = true;
                warn!(
                    "TCP connection attempt {} failed for {} ({}:{}): {}",
                    attempt + 1,
                    hostname,
                    target_ip,
                    port,
                    e
                );
                last_error = Some(e);
                if attempt < max_retries - 1 {
                    let clamped_attempt = attempt.min(20) as u32;
                    let delay_ms = 100u64
                        .saturating_mul(1u64.checked_shl(clamped_attempt).unwrap_or(u64::MAX))
                        .min(60_000);
                    tokio::time::sleep(std::time::Duration::from_millis(delay_ms)).await;
                    continue;
                }
                error!(
                    "TCP connection failed after {} attempts for {}: {}",
                    max_retries,
                    hostname,
                    last_error.as_ref().unwrap()
                );
                return Err(last_error.unwrap());
            }
        }
    }

    Err(last_error
        .unwrap_or_else(|| ProxyError::ConnectionError("All retry attempts failed".to_string())))
}

/// Check whether an Authorization header value uses an AWS SigV4-family algorithm
/// with proper structural validation.
///
/// Recognizes both classic SigV4 (`AWS4-HMAC-SHA256`) and SigV4A
/// (`AWS4-ECDSA-P256-SHA256`), which the AWS CLI uses by default for
/// Multi-Region Access Point (MRAP) requests. Both share the same
/// `Credential=.../SignedHeaders=.../Signature=...` wire format, so every
/// downstream parser that treats them identically is correct.
///
/// Validates that the header:
/// 1. Starts with the algorithm identifier followed by a space
/// 2. Contains `Credential=`, `SignedHeaders=`, and `Signature=` components
///
/// This prevents a random string containing the substring "AWS4-HMAC-SHA256"
/// from being misclassified as a SigV4-signed request.
pub(crate) fn is_sigv4_algorithm(auth: &str) -> bool {
    let has_algorithm_prefix =
        auth.starts_with("AWS4-HMAC-SHA256 ") || auth.starts_with("AWS4-ECDSA-P256-SHA256 ");

    has_algorithm_prefix
        && auth.contains("Credential=")
        && auth.contains("SignedHeaders=")
        && auth.contains("Signature=")
}

/// Per-process `Via` token, random at process start so instances differ and a restart rotates it.
static VIA_TOKEN: OnceLock<String> = OnceLock::new();

/// The `Via` received-by pseudonym this process appends to forwarded requests
/// (`s3-proxy-` plus 16 random hex digits). A request that comes back carrying it has
/// passed through this process already.
pub fn via_pseudonym() -> &'static str {
    static PSEUDONYM: OnceLock<String> = OnceLock::new();
    PSEUDONYM.get_or_init(|| {
        let token =
            VIA_TOKEN.get_or_init(|| uuid::Uuid::new_v4().simple().to_string()[..16].to_string());
        format!("s3-proxy-{}", token)
    })
}

/// True when any entry of a `Via` header value names `pseudonym` as its received-by.
///
/// Compares the whole received-by token, never a prefix, so `s3-proxy-ab` does not
/// match `s3-proxy-abc`. Entries are `<protocol> <received-by> [comment]`, comma separated.
pub(crate) fn via_names_pseudonym(value: &str, pseudonym: &str) -> bool {
    value.split(',').any(|entry| {
        let mut parts = entry.split_whitespace();
        let _protocol = parts.next();
        parts.next() == Some(pseudonym)
    })
}

/// True when any inbound `Via` header line names this process. Checked at ingress.
pub(crate) fn via_loop_detected(headers: &hyper::HeaderMap) -> bool {
    let pseudonym = via_pseudonym();
    headers
        .get_all(hyper::header::VIA)
        .iter()
        .filter_map(|v| v.to_str().ok())
        .any(|v| via_names_pseudonym(v, pseudonym))
}

/// True when `name` is listed in the SigV4 `SignedHeaders` of an Authorization value.
pub(crate) fn auth_signs_header(auth: &str, name: &str) -> bool {
    if !is_sigv4_algorithm(auth) {
        return false;
    }
    match auth.find("SignedHeaders=") {
        Some(pos) => {
            let after_param = &auth[pos + 14..];
            let end = after_param
                .find(',')
                .or_else(|| after_param.find(' '))
                .unwrap_or(after_param.len());
            after_param[..end].split(';').any(|h| h == name)
        }
        None => false,
    }
}

/// The `Via` value to send: any inbound value kept intact, this process appended last
/// (RFC 9110 section 7.6.3).
pub(crate) fn append_via(existing: Option<&str>) -> String {
    let ours = format!("1.1 {}", via_pseudonym());
    match existing {
        Some(prev) if !prev.trim().is_empty() => format!("{}, {}", prev.trim(), ours),
        _ => ours,
    }
}

/// Append this process to the request's `Via` header, unless `via` is in the request's
/// SigV4 `SignedHeaders` (a signed header is never modified).
///
/// Idempotent: a value that already names this process is left as it is, so a header set
/// that passes through more than one egress helper gets one entry.
pub(crate) fn maybe_add_via(headers: &mut HashMap<String, String>, auth: Option<&str>) {
    if auth.is_some_and(|a| auth_signs_header(a, "via")) {
        return;
    }
    let existing_key = headers
        .keys()
        .find(|k| k.eq_ignore_ascii_case("via"))
        .cloned();
    if let Some(v) = existing_key.as_ref().and_then(|k| headers.get(k)) {
        if via_names_pseudonym(v, via_pseudonym()) {
            return;
        }
    }
    let existing = existing_key.as_ref().and_then(|k| headers.remove(k));
    headers.insert("Via".to_string(), append_via(existing.as_deref()));
}

/// Add this process's `Via` to the headers of an upstream request, for every egress
/// that builds an `S3RequestContext`. `uri` is the client request target, so a `via`
/// listed in a presigned URL's `X-Amz-SignedHeaders` is left alone as well as one
/// listed in the `Authorization` header.
pub(crate) fn add_via_for_egress(headers: &mut HashMap<String, String>, uri: &hyper::Uri) {
    if is_header_signed_in_query(request_target(uri), "via") {
        return;
    }
    let auth = headers
        .get("authorization")
        .or_else(|| headers.get("Authorization"))
        .cloned();
    maybe_add_via(headers, auth.as_deref());
}

/// Check if a request is signed with AWS Signature Version 4 (or SigV4A)
pub(crate) fn is_aws_sigv4_signed(headers: &HashMap<String, String>) -> bool {
    headers
        .get("authorization")
        .or_else(|| headers.get("Authorization"))
        .map(|auth| is_sigv4_algorithm(auth))
        .unwrap_or(false)
}

/// Check if the Range header is included in the request's SigV4 signed headers
///
/// Reads both places a client records what it signed: the `Authorization`
/// header's `SignedHeaders=` and a presigned URL's `X-Amz-SignedHeaders` query
/// parameter. If either lists `range`, modifying the Range header would
/// invalidate the signature.
///
/// Accepts both SigV4 (`AWS4-HMAC-SHA256`) and SigV4A
/// (`AWS4-ECDSA-P256-SHA256`); the `SignedHeaders=...` portion has identical
/// syntax in both.
///
/// # Arguments
/// * `headers` - Request headers including Authorization
/// * `uri` - The client's request target (path and query), as the client sent
///   it; see [`request_target`]
///
/// # Returns
/// * `true` if Range is in SignedHeaders, `false` otherwise
///
/// # Example Authorization Header
/// ```text
/// AWS4-HMAC-SHA256 Credential=AKIAIOSFODNN7EXAMPLE/20130524/us-east-1/s3/aws4_request, #gitleaks:allow
/// SignedHeaders=host;range;x-amz-content-sha256;x-amz-date,
/// Signature=...
/// ```
///
/// # Requirements
/// - Requirement 1.2: Check if request contains Authorization header with AWS SigV4 signature
/// - Requirement 1.3: Mark request as signed range request if SignedHeaders includes "range"
/// - Requirement 1.4: Return false if SignedHeaders does not include "range"
/// - Requirement 1.5: Return false for malformed or absent Authorization header
pub fn is_range_signed(headers: &HashMap<String, String>, uri: &str) -> bool {
    is_header_signed(headers, "range") || is_header_signed_in_query(uri, "range")
}

/// The request target (path and query) of `uri`, the form
/// [`is_header_signed_in_query`] and [`is_range_signed`] read.
pub(crate) fn request_target(uri: &hyper::Uri) -> &str {
    uri.path_and_query()
        .map(|pq| pq.as_str())
        .unwrap_or_else(|| uri.path())
}

/// Check whether a named header is included in AWS SigV4 `SignedHeaders`.
///
/// Generalization of [`is_range_signed`] for any header the proxy may want to
/// rewrite or strip: doing so to a SIGNED header invalidates the client's
/// signature and earns a `SignatureDoesNotMatch` from S3, so every such
/// rewrite must be gated on this returning `false`.
///
/// `header_name` must be given lowercase, matching the canonical form used in
/// the `SignedHeaders` list.
///
/// Returns `false` for an absent or malformed `Authorization` header, and for
/// a non-SigV4-family signature — in those cases there is no signature for a
/// rewrite to invalidate. Matching is exact per semicolon-separated entry, so
/// `x-range` and `content-range` never match `range`.
pub(crate) fn is_header_signed(headers: &HashMap<String, String>, header_name: &str) -> bool {
    // Get Authorization header (case-insensitive)
    let auth = headers
        .get("authorization")
        .or_else(|| headers.get("Authorization"));

    let auth_value = match auth {
        Some(v) => v,
        None => return false, // No Authorization header (Requirement 1.5)
    };

    // Check if this is a SigV4-family signature (SigV4 or SigV4A)
    if !is_sigv4_algorithm(auth_value) {
        return false; // Not SigV4 signature (Requirement 1.5)
    }

    // Find SignedHeaders parameter
    let signed_headers_start = match auth_value.find("SignedHeaders=") {
        Some(pos) => pos,
        None => return false, // Malformed header - no SignedHeaders (Requirement 1.5)
    };

    let after_param = &auth_value[signed_headers_start + 14..]; // Skip "SignedHeaders="

    // Extract until comma, space, or end of string
    let signed_headers_end = after_param
        .find(',')
        .or_else(|| after_param.find(' '))
        .unwrap_or(after_param.len());

    let signed_headers = &after_param[..signed_headers_end];

    // Check if the named header is in the semicolon-separated list.
    // Must be exact match to avoid matching "x-range" or similar (Requirement 1.3, 1.4)
    signed_headers.split(';').any(|h| h == header_name)
}

/// Whether a presigned SigV4 URL's `X-Amz-SignedHeaders` query parameter lists
/// `header_name`.
///
/// The query-string counterpart of [`is_header_signed`]: a presigned URL carries
/// its signed-header list in the query, not in an `Authorization` header, so a
/// header-only check reports "unsigned" for every presigned request. The value is
/// matched after decoding `%3B`/`%3b` to `;`, the encoding SDKs emit.
///
/// `header_name` must be lowercase. Returns `false` when the URI has no such
/// parameter.
pub(crate) fn is_header_signed_in_query(uri: &str, header_name: &str) -> bool {
    let query = match uri.split_once('?') {
        Some((_, q)) => q,
        None => return false,
    };
    query.split('&').any(|pair| {
        let (name, value) = pair.split_once('=').unwrap_or((pair, ""));
        name.eq_ignore_ascii_case("x-amz-signedheaders")
            && value
                .replace("%3B", ";")
                .replace("%3b", ";")
                .split(';')
                .any(|h| h.eq_ignore_ascii_case(header_name))
    })
}

/// Whether the proxy may ADD `header_name` to a forwarded request without
/// invalidating its signature.
///
/// Adding a header SigV4 signs breaks the signature exactly as removing one does,
/// because the server recomputes the canonical request from what arrives. A header
/// that appears in neither the `Authorization` header's `SignedHeaders` nor a
/// presigned URL's `X-Amz-SignedHeaders` is outside the signature, so adding it is
/// safe; SigV2 never signs conditional headers.
pub(crate) fn may_add_unsigned_header(
    headers: &HashMap<String, String>,
    uri: &str,
    header_name: &str,
) -> bool {
    !is_header_signed(headers, header_name) && !is_header_signed_in_query(uri, header_name)
}

/// Buffer and forward a request whose caller must inspect or retain its full body.
///
/// This is the buffered counterpart to [`forward_signed_request_streaming_verbatim`].
/// It reserves against the in-flight buffered-byte ledger before allocation and is
/// correct only when the caller needs a complete `Bytes` body. Callers that only
/// forward must use [`forward_signed_request_streaming_verbatim`] so they do not
/// materialize the request body or participate in the buffered-byte ledger.
pub(crate) async fn forward_signed_request_bounded_with_ledger(
    req: Request<hyper::body::Incoming>,
    target_host: &str,
    transport: &UpstreamTransport,
    proxy_referer: Option<&str>,
    max_body_bytes: u64,
    inflight_ledger: &Arc<crate::inflight_ledger::InflightLedger>,
) -> Result<Response<BoxBody<Bytes, hyper::Error>>> {
    debug!(
        "Forwarding signed request to {} ({}:{})",
        target_host, transport.ip, transport.port
    );

    // Extract request components
    let method = req.method().clone();
    let uri = req.uri().clone();
    let headers = req.headers().clone();
    let version = req.version();

    // Read request body with bounded size (Requirement 11.4), reserving
    // against the ledger before allocating (Requirement IMA 1.2). This
    // enforces the cap up front and returns the fully-buffered body, exactly
    // as before.
    let body_bytes =
        read_request_body_bounded_with_ledger(req, max_body_bytes, inflight_ledger).await?;

    // Delegate to the single streaming forward implementation, wrapping the
    // pre-buffered body in a single-frame `Full<Bytes>`. Header serialization and
    // Referer-injection live in `forward_signed_request_streaming` and are identical
    // to the prior inline logic, so this is byte-for-byte unchanged on the wire.
    // `tee = None` keeps caching off; passing `max_body_bytes` preserves the same cap
    // value this function already applied.
    forward_signed_request_streaming(
        &method,
        &uri,
        &headers,
        version,
        Full::new(body_bytes),
        target_host,
        transport,
        proxy_referer,
        max_body_bytes,
        None,
    )
    .await
}

/// Stream a request that only needs verbatim forwarding to the upstream.
///
/// This is the non-buffering counterpart to
/// [`forward_signed_request_bounded_with_ledger`]. It decomposes the inbound
/// request and forwards its original body frame-by-frame with `tee = None`, so it
/// neither materializes the body nor accepts a ledger parameter. Use it for
/// forward-only callers; callers that need to inspect or retain the complete body
/// must use the bounded forward instead.
pub(crate) async fn forward_signed_request_streaming_verbatim(
    req: Request<hyper::body::Incoming>,
    target_host: &str,
    transport: &UpstreamTransport,
    proxy_referer: Option<&str>,
    cap: u64,
) -> Result<Response<BoxBody<Bytes, hyper::Error>>> {
    debug!(
        "Streaming verbatim request to {} ({}:{}) without caching",
        target_host, transport.ip, transport.port
    );

    let (parts, body) = req.into_parts();
    forward_signed_request_streaming(
        &parts.method,
        &parts.uri,
        &parts.headers,
        parts.version,
        body,
        target_host,
        transport,
        proxy_referer,
        cap,
        None,
    )
    .await
}

/// [`forward_signed_request_streaming_verbatim`], returning the buffered response
/// for a caller that reads its body.
pub(crate) async fn forward_signed_request_streaming_verbatim_buffered(
    req: Request<hyper::body::Incoming>,
    target_host: &str,
    transport: &UpstreamTransport,
    proxy_referer: Option<&str>,
    cap: u64,
) -> Result<BufferedResponse> {
    let (parts, body) = req.into_parts();
    forward_signed_request_streaming_buffered(
        &parts.method,
        &parts.uri,
        &parts.headers,
        parts.version,
        body,
        target_host,
        transport,
        proxy_referer,
        cap,
        None,
    )
    .await
}

/// [`forward_signed_request_with_body`] for CompleteMultipartUpload's cache handler, which
/// parses the result: a `2xx` is passed through, its result going to the work the handler
/// registers with [`after_result`], and every other response is buffered.
pub(crate) async fn forward_completion_with_body(
    method: hyper::Method,
    uri: hyper::Uri,
    headers: hyper::HeaderMap,
    version: hyper::Version,
    body_bytes: Bytes,
    target_host: &str,
    transport: &UpstreamTransport,
    proxy_referer: Option<&str>,
) -> Result<CompletionResponse> {
    let head = forward_and_await_head(
        &method,
        &uri,
        &headers,
        version,
        Full::new(body_bytes),
        target_host,
        transport,
        proxy_referer,
        u64::MAX,
        None,
    )
    .await?;
    match head.pass_through(transport.response_ledger.as_ref())? {
        Ok(passed) => Ok(CompletionResponse::PassedThrough(passed)),
        Err(head) => Ok(CompletionResponse::Buffered(
            head.into_buffered(&method).await?,
        )),
    }
}

/// A CompleteMultipartUpload's upstream response, as [`forward_completion_with_body`]
/// returns it.
pub(crate) enum CompletionResponse {
    /// A `2xx`, passed through. Its result reaches the work registered on its response with
    /// [`after_result`].
    PassedThrough(PassedThrough),
    /// Every other response, buffered.
    Buffered(BufferedResponse),
}

/// Whether the request is one of the three writes whose `200` S3 may send before the
/// write is done, with the XML declaration and then whitespace until the result document is
/// ready: CompleteMultipartUpload (`POST` with `uploadId` and no `partNumber`), and CopyObject
/// and UploadPartCopy (`PUT` with `x-amz-copy-source`). Their `2xx` response is not buffered:
/// its head and the body's XML prolog pass to the client as they arrive
/// ([`PassThroughBody`]), so the client sees bytes while S3 works, and the result document
/// follows once the result's cache work has run ([`ResultHold`]). Decided from the request,
/// before any response byte is read.
pub(crate) fn response_passes_through(
    method: &hyper::Method,
    uri: &hyper::Uri,
    headers: &hyper::HeaderMap,
) -> bool {
    let query = uri.query().unwrap_or("");
    match *method {
        hyper::Method::POST => {
            crate::signed_put_handler::query_has_param(query, "uploadId")
                && !crate::signed_put_handler::query_has_param(query, "partNumber")
        }
        hyper::Method::PUT => headers.contains_key("x-amz-copy-source"),
        _ => false,
    }
}

/// A `2xx` response head with its body passed through. The head carries the body's
/// [`ResultHold`] as an extension, for [`after_result`].
pub(crate) struct PassedThrough {
    pub(crate) parts: hyper::http::response::Parts,
    pub(crate) body: PassThroughBody,
}

impl PassedThrough {
    /// The client response: S3's head, then the body's XML prolog as the upstream sends it,
    /// then the result document once the result's cache work has run ([`ResultHold`]).
    pub(crate) fn into_response(self) -> Response<BoxBody<Bytes, hyper::Error>> {
        Response::from_parts(self.parts, self.body.boxed())
    }
}

/// The copy of a passed-through body that reached its end, and the in-flight ledger
/// reservation that accounts for it until it is dropped.
pub(crate) struct KeptBody {
    pub(crate) body: Bytes,
    _reservation: crate::inflight_ledger::Reservation,
}

/// Why a passed-through body left no copy to parse.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum NoKeptBody {
    /// Past the XML prolog the body ran over `BUFFERED_OPERATION_BOUND`; it was still
    /// passed to the client whole.
    OverBound,
    /// The body did not reach its end: the upstream stalled, closed or sent a malformed
    /// chunk, or the client went away.
    Aborted,
}

/// How a passed-through write's response ended: the copy of its body when it reached its
/// end, or why there is none.
pub(crate) struct PassedResult {
    pub(crate) kept: std::result::Result<KeptBody, NoKeptBody>,
}

impl PassedResult {
    /// What the result says about the write, for the cache. A result document means S3
    /// applied it. A `200` carrying an `<Error>` document is judged by its code as an S3
    /// `5xx` to the write would be ([`s3_server_error_effect`]): `InternalError` may have
    /// applied it, any other code did not. A body that did not reach its end (the upstream
    /// stalled, closed or sent a malformed chunk, or the client went away) or that ran past
    /// the parse bound leaves the outcome unknown, which is treated as applied, as for every
    /// write whose request was sent in full and whose answer was not read.
    pub(crate) fn effect(&self) -> WriteEffect {
        match &self.kept {
            Ok(kept) if kept.body.windows(7).any(|w| w == b"<Error>") => {
                s3_server_error_effect(s3_error_code(&kept.body).as_deref(), false)
            }
            _ => WriteEffect::Applied,
        }
    }
}

/// Work to run on a passed-through write's [`PassedResult`].
type ResultWork =
    Box<dyn FnOnce(Arc<PassedResult>) -> Pin<Box<dyn Future<Output = ()> + Send>> + Send>;

enum HoldState {
    /// The body has not ended; the work registered so far.
    Waiting(Vec<ResultWork>),
    /// The body ended with this result.
    Ended(Arc<PassedResult>),
}

/// The end of a passed-through body, held for the work its result requires.
///
/// S3 sends the `200` head of a CompleteMultipartUpload, CopyObject or UploadPartCopy before
/// it has done the write, so an invalidation run when the head arrives can be followed by a
/// GET that reads the replaced version from S3 and caches it. The handler registers the
/// work that must follow S3's result ([`after_result`]), typically a second invalidation and
/// stamp of the key. The body passes the XML prolog on as it arrives and holds back
/// everything after it: the result document. When the body reaches its end,
/// that work runs with the result, and the body hands the result document (and, chunked, the
/// terminator) to hyper only once the work has finished, however the upstream split the
/// document from its end across reads. The work draws on the write's cache-delay budget, so
/// the result is held about as long as any write's response waits for its cache steps. A body
/// that fails ends with its error once the work has finished, without the part of the result
/// it held; one dropped before its end (the client went away) runs the work without waiting
/// for it.
#[derive(Clone)]
pub(crate) struct ResultHold(Arc<std::sync::Mutex<HoldState>>);

impl ResultHold {
    fn new() -> Self {
        Self(Arc::new(std::sync::Mutex::new(HoldState::Waiting(
            Vec::new(),
        ))))
    }

    fn state(&self) -> std::sync::MutexGuard<'_, HoldState> {
        self.0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// Run `work` on the result: when the body ends, or now if it already has.
    fn register<F, Fut>(&self, work: F)
    where
        F: FnOnce(Arc<PassedResult>) -> Fut + Send + 'static,
        Fut: Future<Output = ()> + Send + 'static,
    {
        let work: ResultWork =
            Box::new(move |result| -> Pin<Box<dyn Future<Output = ()> + Send>> {
                Box::pin(work(result))
            });
        let mut state = self.state();
        match &mut *state {
            HoldState::Waiting(works) => works.push(work),
            HoldState::Ended(result) => {
                let result = Arc::clone(result);
                drop(state);
                tokio::spawn(work(result));
            }
        }
    }

    /// End the body with `result`: run the registered work, one after another, on a task of
    /// its own. Resolves once that work has finished; `None` when there is none to wait for.
    fn end(&self, result: Arc<PassedResult>) -> Option<oneshot::Receiver<()>> {
        let previous = std::mem::replace(&mut *self.state(), HoldState::Ended(Arc::clone(&result)));
        let HoldState::Waiting(works) = previous else {
            return None;
        };
        if works.is_empty() {
            return None;
        }
        let Ok(runtime) = tokio::runtime::Handle::try_current() else {
            warn!(
                "Passed-through response to a signed write ended outside the runtime; the cache \
                 work its result requires did not run"
            );
            return None;
        };
        let (done, finished) = oneshot::channel();
        runtime.spawn(async move {
            for work in works {
                work(Arc::clone(&result)).await;
            }
            let _ = done.send(());
        });
        Some(finished)
    }
}

/// Run `work` on the result of `response`'s passed-through body before the end of that body
/// reaches the client ([`ResultHold`]). Nothing for a response that was not passed through.
/// Work registered after the body ended runs at once.
pub(crate) fn after_result<F, Fut>(response: &Response<BoxBody<Bytes, hyper::Error>>, work: F)
where
    F: FnOnce(Arc<PassedResult>) -> Fut + Send + 'static,
    Fut: Future<Output = ()> + Send + 'static,
{
    if let Some(hold) = response.extensions().get::<ResultHold>() {
        hold.register(work);
    }
}

/// The longest the end of a passed-through body waits for its [`after_result`] work. That
/// work draws on the write's cache-delay budget and hands a stamp that does not finish within
/// it to the background stamp retry, so it ends within about
/// [`crate::cache::WRITE_CACHE_DELAY_BUDGET`]; this bound only keeps a client from waiting on
/// work that never ends.
fn result_hold_bound() -> Duration {
    crate::cache::WRITE_CACHE_DELAY_BUDGET * 2
}

/// The copy a passed-through body keeps for the handler's parse, because a `200` can carry
/// an `<Error>` document, and the bytes it holds back from the client until the result's
/// work has run ([`ResultHold`]): one buffer serves both. The body's XML prolog
/// ([`ParseCopy::prolog_len`]) is neither kept nor held: S3 sends the declaration with the
/// head and then one LF every 15 s to hold the connection open while it works, which can run
/// for minutes. The declaration carries no part of the result, so passing it early lets no
/// client read the result before its work. The rest is capped at `BUFFERED_OPERATION_BOUND`,
/// checked before the append, and each growth is reserved against the in-flight ledger
/// unrefused, as [`ResponseBuffer`] does: the request was sent, so S3 may have executed the
/// write. Past the cap the copy is dropped, what it held goes to the client at once, and the
/// body streams unheld from there: such a body is not an S3 result document, and its outcome
/// is unknown.
struct ParseCopy {
    bytes: Vec<u8>,
    reservation: crate::inflight_ledger::Reservation,
    over_bound: bool,
    /// The body's XML declaration has passed: a later one is kept.
    declaration_passed: bool,
}

impl ParseCopy {
    fn new(ledger: Option<&Arc<crate::inflight_ledger::InflightLedger>>) -> Self {
        let reservation = ledger.map_or_else(crate::inflight_ledger::Reservation::none, |ledger| {
            ledger.reserve_unrefused()
        });
        Self {
            bytes: Vec::new(),
            reservation,
            over_bound: false,
            declaration_passed: false,
        }
    }
    /// How many bytes at the start of `data`, read while nothing is kept, are XML prolog that
    /// passes at once: whitespace, then the body's first XML declaration (`<?xml`, whitespace,
    /// through `?>`) when this read holds all of it, then whitespace. A declaration split across
    /// reads is kept from its `<`, as is a second one, and every byte after it is then held. A
    /// `<` or a `>` before the `?>` cannot be in a declaration, so that read is kept from its
    /// `<?xml` too: no element's byte passes early.
    fn prolog_len(&mut self, data: &[u8]) -> usize {
        let after_whitespace = |from: usize| {
            from + data[from..]
                .iter()
                .take_while(|b| b.is_ascii_whitespace())
                .count()
        };
        let start = after_whitespace(0);
        if self.declaration_passed
            || !data[start..].starts_with(b"<?xml")
            || !data.get(start + 5).is_some_and(u8::is_ascii_whitespace)
        {
            return start;
        }
        let rest = &data[start + 5..];
        match rest.iter().position(|b| matches!(b, b'<' | b'>')) {
            Some(close) if rest[close] == b'>' && rest[..close].ends_with(b"?") => {
                self.declaration_passed = true;
                after_whitespace(start + 5 + close + 1)
            }
            _ => start,
        }
    }

    /// Keep the bytes of `data` from the first one past the XML prolog, and leave in `data`
    /// what goes to the client now: the prolog, or, once the copy runs
    /// past the bound, everything held so far followed by the rest of `data`.
    fn push(&mut self, data: &mut Vec<u8>) {
        if self.over_bound {
            return;
        }
        let first = if self.bytes.is_empty() {
            self.prolog_len(data)
        } else {
            0
        };
        let kept = data.len() - first;
        if kept == 0 {
            return;
        }
        let bound = crate::http_proxy::BUFFERED_OPERATION_BOUND as usize;
        if self.bytes.len() + kept > bound {
            warn!(
                bound_bytes = bound,
                "Passed-through response to a signed write exceeds the buffered-response bound; \
                 its body is passed on, but not kept for parsing or held for its result's cache \
                 work"
            );
            self.over_bound = true;
            // With bytes held, `first` is 0: they precede all of `data`.
            let mut held = std::mem::take(&mut self.bytes);
            if !held.is_empty() {
                held.extend_from_slice(data);
                *data = held;
            }
            self.reservation = crate::inflight_ledger::Reservation::none();
            return;
        }
        self.reservation.force_grow(kept as u64);
        self.bytes.extend_from_slice(&data[first..]);
        data.truncate(first);
    }

    /// The copy: the body when it reached its end (`complete`) within the bound.
    fn finish(self, complete: bool) -> std::result::Result<KeptBody, NoKeptBody> {
        if !complete {
            Err(NoKeptBody::Aborted)
        } else if self.over_bound {
            Err(NoKeptBody::OverBound)
        } else {
            Ok(KeptBody {
                body: Bytes::from(self.bytes),
                _reservation: self.reservation,
            })
        }
    }
}

/// How a passed-through body is framed on the upstream connection.
enum Framing {
    Chunked(ChunkedDecoder),
    Length(u64),
    /// No chunking and no usable `Content-Length`: the body runs until the upstream closes
    /// the connection (RFC 9112 § 6.3). `true` once it has.
    Close(bool),
}

/// The body of a `2xx` to one of [`response_passes_through`]'s operations, read from the
/// upstream only when hyper polls for the next frame, under the framing its head declared;
/// a head with no chunking and no usable `Content-Length` is read until the upstream closes.
/// The body's XML prolog, S3's declaration and keep-alive whitespace, is passed on as it
/// arrives; the result document after it is held until the result's cache work has run
/// ([`ResultHold`]).
///
/// The upstream stream is the forward's [`IdleBoundStream`], whose timer is armed only by
/// a read that finds no byte waiting and disarmed by every read that returns one. A read
/// happens only when hyper asks for a frame, so while the client is not reading the timer
/// is not running and cannot expire: it measures origin silence only.
///
/// The status has reached the client by the time the body is read, so an upstream stall,
/// close or malformed chunk cannot become a `504` or `502`: the body ends with an error
/// and hyper aborts the client connection, without the chunked terminator that would
/// mark a cut body complete.
///
/// The result document, every byte from the first past the XML prolog, is held
/// back ([`ParseCopy`]) and goes to the client only with the end of the body, after the work
/// its [`ResultHold`] runs: the held document and the terminator, or the error. So a client
/// cannot read the result before that work, even when the upstream sends the document in an
/// earlier read than its terminator. The prolog passes at once.
pub(crate) struct PassThroughBody(std::sync::Mutex<PassThroughState>);

struct PassThroughState {
    upstream: Box<dyn AsyncRead + Send + Unpin>,
    /// Upstream bytes read and not yet decoded.
    raw: Vec<u8>,
    framing: Framing,
    copy: Option<ParseCopy>,
    hold: ResultHold,
    /// The end of the body, waiting for the hold's work.
    release: Option<Pin<Box<dyn Future<Output = ()> + Send>>>,
    /// The last body bytes, handed on once `release` resolves.
    tail: Option<Bytes>,
    /// The result `tail` was cut from, kept until `tail` is handed on so that the held bytes
    /// stay accounted on the in-flight ledger.
    tail_result: Option<Arc<PassedResult>>,
    ended: bool,
    abort: Option<Pin<Box<dyn Future<Output = Option<hyper::Error>> + Send>>>,
}

impl PassThroughBody {
    fn new(
        upstream: Box<dyn AsyncRead + Send + Unpin>,
        raw: Vec<u8>,
        framing: Framing,
        copy: ParseCopy,
        hold: ResultHold,
    ) -> Self {
        Self(std::sync::Mutex::new(PassThroughState {
            upstream,
            raw,
            framing,
            copy: Some(copy),
            hold,
            release: None,
            tail: None,
            tail_result: None,
            ended: false,
            abort: None,
        }))
    }
}

impl Body for PassThroughBody {
    type Data = Bytes;
    type Error = hyper::Error;

    fn poll_frame(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<std::result::Result<hyper::body::Frame<Bytes>, hyper::Error>>> {
        self.get_mut()
            .0
            .get_mut()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .poll_frame(cx)
    }
}

impl PassThroughState {
    fn poll_frame(
        &mut self,
        cx: &mut Context<'_>,
    ) -> Poll<Option<std::result::Result<hyper::body::Frame<Bytes>, hyper::Error>>> {
        if let Some(release) = self.release.as_mut() {
            std::task::ready!(release.as_mut().poll(cx));
            self.release = None;
        }
        if let Some(tail) = self.tail.take() {
            self.tail_result = None;
            return Poll::Ready(Some(Ok(hyper::body::Frame::data(tail))));
        }
        if let Some(abort) = self.abort.as_mut() {
            let error = std::task::ready!(abort.as_mut().poll(cx));
            self.abort = None;
            return Poll::Ready(error.map(Err));
        }
        if self.ended {
            return Poll::Ready(None);
        }
        loop {
            let mut out = Vec::new();
            let done = match self.decode(&mut out) {
                Ok(done) => done,
                Err(reason) => return self.fail(cx, &reason),
            };
            // Leaves in `out` only what passes now; the copy holds the rest.
            if let Some(copy) = self.copy.as_mut() {
                copy.push(&mut out);
            }
            if done {
                // The result goes to the hold's work before the held document and the last
                // bytes go to hyper, which may drop the body without polling it again once a
                // declared length is met. Prolog bytes read with the end pass first.
                self.ended = true;
                let held = self.end_with(true);
                if held.is_some() {
                    self.tail = held;
                } else if !out.is_empty() {
                    self.tail = Some(Bytes::from(std::mem::take(&mut out)));
                }
                if !out.is_empty() {
                    return Poll::Ready(Some(Ok(hyper::body::Frame::data(Bytes::from(out)))));
                }
                return self.poll_frame(cx);
            }
            if !out.is_empty() {
                return Poll::Ready(Some(Ok(hyper::body::Frame::data(Bytes::from(out)))));
            }
            let mut scratch = [0u8; 8192];
            let mut buf = ReadBuf::new(&mut scratch);
            match Pin::new(&mut self.upstream).poll_read(cx, &mut buf) {
                Poll::Pending => return Poll::Pending,
                Poll::Ready(Err(e)) => {
                    let e =
                        upstream_io_error(e, "upstream response body", "Failed to read response");
                    return self.fail(cx, &e.to_string());
                }
                Poll::Ready(Ok(())) if buf.filled().is_empty() => {
                    if let Framing::Close(closed) = &mut self.framing {
                        *closed = true;
                        continue;
                    }
                    return self.fail(cx, "the upstream closed before the end of the body");
                }
                Poll::Ready(Ok(())) => self.raw.extend_from_slice(buf.filled()),
            }
        }
    }

    /// Move the body bytes in `raw` to `out`; `true` once the body's end has been read.
    fn decode(&mut self, out: &mut Vec<u8>) -> std::result::Result<bool, String> {
        match &mut self.framing {
            Framing::Chunked(decoder) => {
                decoder
                    .decode(&mut self.raw, out)
                    .map_err(|e| e.to_string())?;
                Ok(decoder.is_done())
            }
            Framing::Length(remaining) => {
                let take = self
                    .raw
                    .len()
                    .min(usize::try_from(*remaining).unwrap_or(usize::MAX));
                out.extend_from_slice(&self.raw[..take]);
                self.raw.drain(..take);
                *remaining -= take as u64;
                Ok(*remaining == 0)
            }
            Framing::Close(closed) => {
                out.append(&mut self.raw);
                Ok(*closed)
            }
        }
    }

    fn fail(
        &mut self,
        cx: &mut Context<'_>,
        reason: &str,
    ) -> Poll<Option<std::result::Result<hyper::body::Frame<Bytes>, hyper::Error>>> {
        warn!(
            "Passed-through response to a signed write aborted after its head was sent to the \
             client: {}",
            reason
        );
        self.ended = true;
        self.end_with(false);
        self.abort = Some(Box::pin(body_abort_error()));
        self.poll_frame(cx)
    }

    /// End the hold with the copy, `complete` when the body reached its end, and set the end
    /// of the body to wait for its work, if any. Returns the result document the copy held back
    /// from the client, to hand on once that work has finished: none for a body that did not
    /// reach its end, whose held bytes are dropped, or whose copy ran past the bound and so
    /// held nothing.
    fn end_with(&mut self, complete: bool) -> Option<Bytes> {
        let kept = self
            .copy
            .take()
            .map_or(Err(NoKeptBody::Aborted), |copy| copy.finish(complete));
        let held = kept
            .as_ref()
            .ok()
            .map(|kept| kept.body.clone())
            .filter(|body| !body.is_empty());
        let result = Arc::new(PassedResult { kept });
        if held.is_some() {
            self.tail_result = Some(Arc::clone(&result));
        }
        if let Some(finished) = self.hold.end(result) {
            self.release = Some(Box::pin(async move {
                if tokio::time::timeout(result_hold_bound(), finished)
                    .await
                    .is_err()
                {
                    warn!(
                        "The cache work a passed-through write's result requires did not \
                         finish within {:?}; the result and the end of the response go to the \
                         client without it",
                        result_hold_bound()
                    );
                }
            }));
        }
        held
    }
}

impl Drop for PassThroughState {
    /// A body dropped before its end: the client went away, and S3 may still apply the write.
    /// The hold's work runs on the unknown outcome; nothing is left to wait for it.
    fn drop(&mut self) {
        if !self.ended {
            self.ended = true;
            self.end_with(false);
        }
    }
}

/// A `hyper::Error` to end a passed-through body with, so that hyper aborts the client
/// connection. hyper has no public constructor for one; this takes the parse error of a
/// client connection that reads a malformed response from an in-memory pipe. `None` only
/// if that connection does not fail, which hyper's response parser rules out.
async fn body_abort_error() -> Option<hyper::Error> {
    let (ours, mut theirs) = tokio::io::duplex(1024);
    let (mut sender, conn) = match hyper::client::conn::http1::handshake::<
        _,
        http_body_util::Empty<Bytes>,
    >(hyper_util::rt::TokioIo::new(ours))
    .await
    {
        Ok(pair) => pair,
        Err(e) => return Some(e),
    };
    let reply = async move {
        let _ = theirs.write_all(b"\0\r\n\r\n").await;
        theirs
    };
    let request = Request::new(http_body_util::Empty::<Bytes>::new());
    let (sent, conn, _theirs) = tokio::join!(sender.send_request(request), conn, reply);
    sent.err().or(conn.err())
}

/// The longest chunk-size or trailer line a passed-through chunked body may carry.
const CHUNK_LINE_BOUND: usize = 16 * 1024;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ChunkState {
    Size,
    Data(u64),
    DataEnd,
    Trailer,
    Done,
}

/// A chunked body decoder fed bytes as they arrive, under the rules
/// [`decode_chunked_body_bounded`] applies to a whole body: a hex size line, the data and
/// its CRLF, and a zero-size chunk to end. Trailer lines after it are read and dropped.
/// Chunk data is passed on as it arrives, so no chunk is held whole.
struct ChunkedDecoder {
    state: ChunkState,
}

impl ChunkedDecoder {
    fn new() -> Self {
        Self {
            state: ChunkState::Size,
        }
    }

    fn is_done(&self) -> bool {
        self.state == ChunkState::Done
    }

    /// Decode what `raw` holds, appending chunk data to `out` and removing the bytes
    /// consumed. An incomplete line stays in `raw` for the next call.
    fn decode(
        &mut self,
        raw: &mut Vec<u8>,
        out: &mut Vec<u8>,
    ) -> std::result::Result<(), ChunkedDecodeError> {
        let mut pos = 0;
        loop {
            match self.state {
                ChunkState::Done => break,
                ChunkState::Size | ChunkState::Trailer => {
                    let Some(end) = find_crlf(&raw[pos..]) else {
                        if raw.len() - pos > CHUNK_LINE_BOUND {
                            return Err(ChunkedDecodeError::MalformedChunkSize(
                                "line too long".to_string(),
                            ));
                        }
                        break;
                    };
                    let line = &raw[pos..pos + end];
                    let empty = line.is_empty();
                    let size = String::from_utf8_lossy(line).trim().to_string();
                    pos += end + 2;
                    if self.state == ChunkState::Trailer {
                        if empty {
                            self.state = ChunkState::Done;
                        }
                        continue;
                    }
                    let n = u64::from_str_radix(&size, 16)
                        .map_err(|_| ChunkedDecodeError::MalformedChunkSize(size.clone()))?;
                    self.state = if n == 0 {
                        ChunkState::Trailer
                    } else {
                        ChunkState::Data(n)
                    };
                }
                ChunkState::Data(n) => {
                    let available = raw.len() - pos;
                    if available == 0 {
                        break;
                    }
                    let take = available.min(usize::try_from(n).unwrap_or(usize::MAX));
                    out.extend_from_slice(&raw[pos..pos + take]);
                    pos += take;
                    self.state = if take as u64 == n {
                        ChunkState::DataEnd
                    } else {
                        ChunkState::Data(n - take as u64)
                    };
                }
                ChunkState::DataEnd => {
                    if raw.len() - pos < 2 {
                        break;
                    }
                    if &raw[pos..pos + 2] != b"\r\n" {
                        return Err(ChunkedDecodeError::TruncatedBeforeTerminator);
                    }
                    pos += 2;
                    self.state = ChunkState::Size;
                }
            }
        }
        raw.drain(..pos);
        Ok(())
    }
}

/// Forward a signed request with a pre-buffered body
///
/// This function is similar to `forward_signed_request` but accepts a pre-buffered body
/// instead of reading from the request. This is useful when the body needs to be parsed
/// before forwarding (e.g., CompleteMultipartUpload).
///
/// # Arguments
///
/// * `method` - HTTP method
/// * `uri` - Request URI
/// * `headers` - Request headers
/// * `version` - HTTP version
/// * `body_bytes` - Pre-buffered request body
/// * `target_host` - Target hostname for TLS SNI / `Host`
/// * `transport` - Resolved upstream transport (connect IP/port + TLS-or-plaintext)
///
/// # Returns
///
/// Returns the S3 response on success
pub(crate) async fn forward_signed_request_with_body(
    method: hyper::Method,
    uri: hyper::Uri,
    headers: hyper::HeaderMap,
    version: hyper::Version,
    body_bytes: Bytes,
    target_host: &str,
    transport: &UpstreamTransport,
    proxy_referer: Option<&str>,
) -> Result<Response<BoxBody<Bytes, hyper::Error>>> {
    debug!(
        "Forwarding signed request with pre-buffered body to {} ({}:{})",
        target_host, transport.ip, transport.port
    );

    // Delegate to the single streaming forward implementation, wrapping the
    // pre-buffered body in a single-frame `Full<Bytes>`. Header serialization and
    // Referer-injection live in `forward_signed_request_streaming` and are identical
    // to the prior inline logic here, so this is byte-for-byte unchanged on the wire.
    //
    // This caller (CompleteMultipartUpload, the only buffered-body caller) reads the
    // small completion XML and never applied a body cap, so `cap = u64::MAX`
    // preserves that no-cap behaviour exactly. `tee = None` keeps caching off — this
    // path forwards only; cache finalization is handled by the caller.
    forward_signed_request_streaming(
        &method,
        &uri,
        &headers,
        version,
        Full::new(body_bytes),
        target_host,
        transport,
        proxy_referer,
        u64::MAX,
        None,
    )
    .await
}

/// Does the serialized outbound header block advertise `Transfer-Encoding:
/// chunked`?
///
/// chunked-request-framing (GitHub issue #19) R1.3: the re-framing decision is
/// evaluated against the header block actually being sent to the upstream —
/// not the inbound request's header map and not a config field or heuristic —
/// so that a future header rewrite between "decide the headers" and "send the
/// headers" cannot desynchronize the framing decision from what really goes on
/// the wire. `header_block` is the exact bytes `forward_signed_request_streaming`
/// writes to the socket, so scanning it directly is the ground truth.
///
/// This is a plain case-insensitive substring scan of the raw serialized
/// header block, matching the header name followed by its value, on its own
/// line. HTTP header names and the `chunked` token are case-insensitive; the
/// header block itself is built with `\r\n`-terminated lines by this same
/// function, so scanning for `\r\ntransfer-encoding:` (with a leading `\r\n`
/// this function's own request line ends with) is a real line-boundary match,
/// not a substring that could appear inside a header value.
fn header_block_advertises_chunked_transfer_encoding(header_block: &[u8]) -> bool {
    let lower = header_block.to_ascii_lowercase();
    // Each header line in `header_block` is written as `\r\n{name}: {value}\r\n`,
    // so prefixing the needle with `\r\n` anchors the match to a line start
    // rather than to a byte sequence that happens to appear inside a header
    // value (e.g. a `Referer` URL path segment).
    let needle = b"\r\ntransfer-encoding:";
    let Some(pos) = lower
        .windows(needle.len())
        .position(|w| w == needle)
        .map(|p| p + needle.len())
    else {
        return false;
    };
    // From the end of the header name to the end of that line is the value.
    let rest = &lower[pos..];
    let line_end = rest
        .windows(2)
        .position(|w| w == b"\r\n")
        .unwrap_or(rest.len());
    let value = &rest[..line_end];
    value.windows(b"chunked".len()).any(|w| w == b"chunked")
}

/// Forward a signed request by **streaming** the body to the upstream
/// frame-by-frame (the Streaming_Write_Path), instead of buffering the whole body
/// in RAM first.
///
/// This is the single streaming forward implementation the signed-write path
/// converges on. Header serialization is **byte-for-byte identical** to
/// [`forward_signed_request_with_body`]: the same request line, the same
/// `headers.iter()` order and casing, and the same Referer-injection rules. This
/// is load-bearing for SigV4 — any drift in header order, casing, or values
/// invalidates the signature (Requirements 4.1, 4.2, 4.3, 4.4). The signed bytes
/// and the header block are always forwarded verbatim; the body, however, is
/// re-transmitted rather than merely relayed (chunked-request-framing, GitHub
/// issue #19): each client body frame is written to the upstream with an
/// awaited `write_all`, so the proxy never holds the whole body in memory
/// (Requirements 1.1, 1.2, 1.3) and the awaited write provides the primary
/// backpressure to the client (Requirement 2.1). WHEN the outbound request
/// advertises `Transfer-Encoding: chunked`, the frame's bytes are wrapped in a
/// fresh HTTP chunk (`{len:x}\r\n{data}\r\n`), because hyper has already
/// stripped that outer framing on the way in and this function is what
/// restores it on the way out — the bytes forwarded are the client's, but the
/// transport framing around them is the proxy's, not a passthrough of what it
/// received. For every other request shape (no `Transfer-Encoding: chunked`
/// header on the outbound side) the frame is still written raw, unchanged from
/// before this fix. See [`header_block_advertises_chunked_transfer_encoding`] for
/// the exact condition and R1-R2 in the chunked request framing feature for
/// why this is required rather than optional: a raw write of a chunked body's
/// already-unwrapped frames produces bytes S3 cannot parse as either valid
/// HTTP chunking or a valid Content-Length body.
///
/// The upstream connection, transport selection, and the
/// `UpstreamTlsValidationFailed` mapping are unchanged — they live entirely in
/// [`connect_upstream_with_retry`] (Requirements 5.3, 5.4), which this function
/// calls exactly as the buffered path does.
///
/// # Parameters
/// * `cap` — an internal body-size cap enforced without buffering the whole
///   body (Requirements 8.1, 8.2, 8.3, 8.4): a declared `Content-Length`
///   exceeding `cap` is rejected with HTTP 413 `EntityTooLarge` before any
///   body byte is read, and a body whose streamed bytes exceed `cap` mid-stream
///   stops the upload and fails with the same 413. `cap == u64::MAX` means
///   "no cap" for the already-buffered CompleteMultipartUpload caller and can
///   never trip either check.
/// * `tee` — optional cache tee (`None` means no caching). When `Some`, each
///   frame forwarded to the upstream is also sent to this bounded channel using
///   the `TeeStream` discipline (`try_send`; on `Full` an awaited `send`; on
///   `Closed` the tee is dropped and forwarding continues verbatim). The bounded
///   channel plus one in-flight frame is the whole per-request streaming memory
///   budget (Req 2.2, 2.3, 7.1, 7.3). The background cache task that *consumes*
///   this channel (incremental decode + `WriteCacheRangeSink`) is wired in a
///   later task; this function only owns the send side.
///
/// It returns once the final response head has arrived, with the connection and every
/// byte read so far ([`UpstreamHead`]), for the caller to buffer the rest or pass it
/// through.
async fn forward_and_await_head<B>(
    method: &hyper::Method,
    uri: &hyper::Uri,
    headers: &hyper::HeaderMap,
    version: hyper::Version,
    body: B,
    target_host: &str,
    transport: &UpstreamTransport,
    proxy_referer: Option<&str>,
    cap: u64,
    tee: Option<mpsc::Sender<Bytes>>,
) -> Result<UpstreamHead>
where
    B: Body<Data = Bytes> + Unpin,
    B::Error: std::fmt::Display,
{
    // `cap` is enforced below without buffering the whole body (Req 8). When `tee`
    // is `Some`, each forwarded frame is also tee'd to the bounded cache channel in
    // the body loop below (the send side of the TeeStream discipline); the
    // background task that consumes the channel is wired in a later task.
    debug!(
        "Streaming signed request to {} ({}:{}), body_cap={}, caching={}",
        target_host,
        transport.ip,
        transport.port,
        cap,
        tee.is_some()
    );

    // Body_Size_Cap fast-reject (Req 8.1): if the client declares a `Content-Length`
    // exceeding the cap, reject with HTTP 413 `EntityTooLarge` *before* reading any
    // body bytes — and before connecting to the upstream, so an oversized upload
    // never opens an upstream connection or streams a single byte. This mirrors the
    // up-front Content-Length check of the buffered body reader. The same
    // `RequestBodyTooLarge` variant is mapped to HTTP 413 by the handler error
    // mapping. `cap == u64::MAX` (no-cap callers) can never trip this.
    let content_length_hint = headers
        .get("content-length")
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.parse::<u64>().ok());
    if let Some(cl) = content_length_hint {
        if cl > cap {
            warn!(
                content_length = cl,
                max_bytes = cap,
                "Streamed request body exceeds S3 upload size limit (Content-Length)"
            );
            return Err(ProxyError::RequestBodyTooLarge {
                content_length: Some(cl),
                max_bytes: cap,
            });
        }
    }

    // Determine if we should inject the Referer header. These rules are identical to
    // the buffered forward functions and MUST stay so: they decide which headers are
    // sent, and SigV4 covers the signed header set.
    let should_inject_referer = if proxy_referer.is_some() {
        let has_referer = headers.contains_key("referer");
        if has_referer {
            false
        } else {
            let auth_value = headers.get("authorization").and_then(|v| v.to_str().ok());
            if let Some(auth) = auth_value {
                if is_sigv4_algorithm(auth) {
                    if let Some(pos) = auth.find("SignedHeaders=") {
                        let after_param = &auth[pos + 14..];
                        let end = after_param
                            .find(',')
                            .or_else(|| after_param.find(' '))
                            .unwrap_or(after_param.len());
                        let signed_headers = &after_param[..end];
                        !signed_headers.split(';').any(|h| h == "referer")
                    } else {
                        true
                    }
                } else {
                    true
                }
            } else {
                true
            }
        }
    } else {
        false
    };

    // Serialize the request line + headers + terminating CRLF exactly as the
    // buffered path does (byte-for-byte — SigV4 depends on it). This header block is
    // small and bounded, so buffering it is fine; only the body is streamed.
    let mut header_block = Vec::new();

    // Request line: METHOD /path?query HTTP/1.1
    let path_and_query = uri.path_and_query().map(|pq| pq.as_str()).unwrap_or("/");
    header_block
        .extend_from_slice(format!("{} {} {:?}\r\n", method, path_and_query, version).as_bytes());

    // Loop detection: append this process to `Via` unless the client signed `via`,
    // in the Authorization header or in a presigned URL's `X-Amz-SignedHeaders`.
    let via_signed = headers
        .get("authorization")
        .and_then(|v| v.to_str().ok())
        .is_some_and(|a| auth_signs_header(a, "via"))
        || is_header_signed_in_query(path_and_query, "via");

    // Headers - preserve exactly as received (a `Via` is merged below, unless signed)
    let mut inbound_via: Vec<String> = Vec::new();
    for (name, value) in headers.iter() {
        if let Ok(value_str) = value.to_str() {
            if !via_signed && name == hyper::header::VIA {
                inbound_via.push(value_str.to_string());
                continue;
            }
            header_block
                .extend_from_slice(format!("{}: {}\r\n", name.as_str(), value_str).as_bytes());
        }
    }
    if !via_signed {
        let existing = (!inbound_via.is_empty()).then(|| inbound_via.join(", "));
        header_block
            .extend_from_slice(format!("via: {}\r\n", append_via(existing.as_deref())).as_bytes());
    }

    // Inject Referer header if conditions are met
    if should_inject_referer {
        if let Some(referer_value) = proxy_referer {
            debug!(
                "Adding proxy identification Referer header to signed request: {}",
                referer_value
            );
            header_block.extend_from_slice(format!("Referer: {}\r\n", referer_value).as_bytes());
        }
    }

    // End of headers
    header_block.extend_from_slice(b"\r\n");

    // chunked-request-framing (GitHub issue #19, R1.1-R1.3): decide whether the
    // body must be re-framed as HTTP chunked transfer-encoding, or written raw
    // as before. Evaluated against the serialized `header_block` actually being
    // sent — not the inbound `headers` map and not a config field or client
    // heuristic — so that a future header rewrite cannot desynchronize the
    // condition from what really goes on the wire. Today `header_block` is a
    // byte-for-byte copy of `headers` (plus an optional Referer line that never
    // sets this header), so this is equivalent to testing `headers` directly,
    // but testing the sent bytes is what R1.3 requires.
    let chunked_outbound = header_block_advertises_chunked_transfer_encoding(&header_block);

    // Establish the upstream connection per the resolved transport (unchanged: TLS
    // on the default/validated/unvalidated paths, plaintext for the http override;
    // the UpstreamTlsValidationFailed mapping is preserved inside this call).
    let mut stream = IdleBoundStream::new(
        open_upstream(transport, target_host).await?,
        transport.timeouts.idle,
    );

    let sent = send_request(
        &mut stream,
        &header_block,
        chunked_outbound,
        body,
        cap,
        content_length_hint,
        tee,
    )
    .await?;
    let mut response = ResponseBuffer::new(
        crate::http_proxy::BUFFERED_OPERATION_BOUND as usize,
        transport.response_ledger.as_ref(),
    );
    let start = await_final_head(&mut stream, &sent, &mut response)
        .await
        .map_err(after_send)?;
    Ok(UpstreamHead {
        stream,
        response,
        start,
        path_and_query: path_and_query.to_string(),
    })
}

/// [`forward_and_await_head`], with the response read to its end under the completeness
/// rules of [`has_complete_response_from_pos`] and buffered.
pub(crate) async fn forward_signed_request_streaming_buffered<B>(
    method: &hyper::Method,
    uri: &hyper::Uri,
    headers: &hyper::HeaderMap,
    version: hyper::Version,
    body: B,
    target_host: &str,
    transport: &UpstreamTransport,
    proxy_referer: Option<&str>,
    cap: u64,
    tee: Option<mpsc::Sender<Bytes>>,
) -> Result<BufferedResponse>
where
    B: Body<Data = Bytes> + Unpin,
    B::Error: std::fmt::Display,
{
    forward_and_await_head(
        method,
        uri,
        headers,
        version,
        body,
        target_host,
        transport,
        proxy_referer,
        cap,
        tee,
    )
    .await?
    .into_buffered(method)
    .await
}

/// A signed write's upstream connection once its final response head has arrived, or
/// the upstream closed first (`start` is `None`), with every byte read so far.
struct UpstreamHead {
    stream: IdleBoundStream<UpstreamStream>,
    response: ResponseBuffer,
    start: Option<usize>,
    path_and_query: String,
}

impl UpstreamHead {
    /// Read the rest of the response and buffer it.
    async fn into_buffered(self, method: &hyper::Method) -> Result<BufferedResponse> {
        let UpstreamHead {
            mut stream,
            mut response,
            start,
            path_and_query,
            ..
        } = self;
        let received: Result<BufferedResponse> = async move {
            read_response_rest(&mut stream, start, &mut response, method).await?;
            let ResponseBuffer {
                bytes, reservation, ..
            } = response;
            debug!("Received raw HTTP response: {} bytes", bytes.len());

            let (parts, body) = parse_http_response(bytes, method, &path_and_query)?;
            Ok(BufferedResponse {
                parts,
                body,
                reservation,
            })
        }
        .await;
        received.map_err(after_send)
    }

    /// The response with its body passed through when the final head is a `2xx`, keeping a
    /// copy of the body accounted on `ledger` for the [`ResultHold`] the head carries. Any
    /// other head, or none, is handed back to be buffered.
    fn pass_through(
        self,
        ledger: Option<&Arc<crate::inflight_ledger::InflightLedger>>,
    ) -> Result<std::result::Result<PassedThrough, UpstreamHead>> {
        let Some(start) = self.start else {
            return Ok(Err(self));
        };
        let Some(header_end) = find_header_end_from_pos(&self.response.bytes, start) else {
            return Ok(Err(self));
        };
        let (mut parts, framing) =
            parse_response_head(&self.response.bytes[start..header_end]).map_err(after_send)?;
        if !parts.status.is_success() {
            return Ok(Err(self));
        }
        let UpstreamHead {
            stream,
            response,
            path_and_query,
            ..
        } = self;
        let leftover = response.bytes[header_end + 4..].to_vec();
        drop(response);
        // The client gets one `Content-Length` naming the body it is sent, or none, and hyper
        // frames the body itself: a forwarded unparsable or conflicting value would make hyper
        // refuse the head. A body with no valid length is read until the upstream closes,
        // although RFC 9112 § 6.3 item 5 has a proxy answer `502` to an invalid one: the write
        // may already be applied, and this connection carries only this request, so reading to
        // its close cannot misframe another response.
        //
        // `Transfer-Encoding: identity` names no coding. Forwarded, hyper would send it to the
        // client as `identity, chunked`, which a client that only recognises the exact value
        // `chunked` reads as an unframed body.
        let identity_only = parts
            .headers
            .get_all(hyper::header::TRANSFER_ENCODING)
            .iter()
            .all(|v| {
                v.to_str().is_ok_and(|v| {
                    v.split(',')
                        .all(|coding| coding.trim().eq_ignore_ascii_case("identity"))
                })
            });
        if identity_only {
            parts.headers.remove(hyper::header::TRANSFER_ENCODING);
        }
        let framing = match (framing, declared_length(&parts.headers)) {
            (BodyFraming::Chunked, _) => {
                parts.headers.remove(hyper::header::CONTENT_LENGTH);
                Framing::Chunked(ChunkedDecoder::new())
            }
            (_, Ok(Some(n))) => {
                parts
                    .headers
                    .insert(hyper::header::CONTENT_LENGTH, n.into());
                Framing::Length(n)
            }
            (_, Ok(None)) if parts.status == StatusCode::NO_CONTENT => Framing::Length(0),
            _ => {
                parts.headers.remove(hyper::header::CONTENT_LENGTH);
                Framing::Close(false)
            }
        };
        debug!(
            "Signed {} response: status={}, body passed through, its result document held for \
             the result's cache work",
            path_and_query, parts.status
        );
        let hold = ResultHold::new();
        parts.extensions.insert(hold.clone());
        let body = PassThroughBody::new(
            Box::new(stream),
            leftover,
            framing,
            ParseCopy::new(ledger),
            hold,
        );
        Ok(Ok(PassedThrough { parts, body }))
    }
}

/// Connect to the upstream for one signed-write attempt.
///
/// `timeouts.connect` is one deadline around the whole of
/// [`connect_upstream_with_retry`]: every TCP attempt, every TLS handshake and the
/// backoff between them, so the retries cannot multiply it. No request byte has
/// been written when it expires. The outcome, connected or not, is recorded against
/// `transport.ip` when the transport carries a health record.
async fn open_upstream(transport: &UpstreamTransport, target_host: &str) -> Result<UpstreamStream> {
    let connect = transport.timeouts.connect;
    let opened = match tokio::time::timeout(
        connect,
        connect_upstream_with_retry(transport, target_host, 5),
    )
    .await
    {
        Ok(stream) => stream,
        Err(_) => {
            warn!(
                "Upstream connect to {} ({}:{}) did not complete within {:?}",
                target_host, transport.ip, transport.port, connect
            );
            Err(ProxyError::TimeoutError(format!(
                "upstream connect: not connected within {:?}",
                connect
            )))
        }
    };
    if let Some(health) = &transport.health {
        health.record(transport.ip, opened.is_ok());
    }
    opened
}
/// Write the request head, then the body frame by frame, then the chunked
/// terminator or trailers, and flush.
///
/// The awaited `write_all` is the primary backpressure source: the next client
/// frame is not pulled until the upstream socket accepts the current one
/// (Requirement 2.1), and no whole-body buffer is ever materialized.
async fn send_request<S, B>(
    stream: &mut S,
    header_block: &[u8],
    chunked_outbound: bool,
    body: B,
    cap: u64,
    content_length_hint: Option<u64>,
    tee: Option<mpsc::Sender<Bytes>>,
) -> Result<RequestSent>
where
    S: AsyncWrite + Unpin,
    B: Body<Data = Bytes> + Unpin,
    B::Error: std::fmt::Display,
{
    stream.write_all(header_block).await.map_err(|e| {
        upstream_io_error(
            e,
            "upstream request write",
            "Failed to write request headers",
        )
    })?;

    // Stream the body frame-by-frame, verbatim. The awaited `write_all` is the
    // primary backpressure source: the next client frame is not pulled until the
    // upstream socket accepts the current one (Requirement 2.1), and no whole-body
    // buffer is ever materialized (Requirements 1.1, 1.2, 1.3, 4.1, 4.3).
    //
    // `sent` tracks the running count of body bytes forwarded so the Body_Size_Cap
    // is enforced mid-stream without buffering the whole body (Req 8.2, 8.3): on
    // exceeding `cap` we stop reading the client body and fail with the same 413
    // `EntityTooLarge` behaviour the buffered body reader produces, before
    // writing the offending frame.
    let mut body = body;
    // `tee` is rebound mutable so the channel-closed branch below can drop it
    // (set it to `None`) and stop teeing while continuing to forward verbatim.
    let mut tee = tee;
    let mut sent: u64 = 0;
    // Observability for the streaming-write tuning question (write_cache_tee_channel_depth):
    // record the body-frame size distribution the tee actually sees and how often the
    // bounded tee channel backpressured (`Full` → awaited send). `tee_full_waits > 0`
    // means the cache writer, not the upstream, was the bottleneck for this request.
    let mut frame_count: u64 = 0;
    let mut max_frame: usize = 0;
    let mut tee_full_waits: u64 = 0;
    // R2.1/R2.3: set when a trailers frame has already written the zero-length
    // chunk plus trailer section, so the fallback terminator after the loop is
    // not written a second time.
    let mut wrote_terminator = false;
    while let Some(frame) = body.frame().await {
        let frame = frame
            .map_err(|e| ProxyError::HttpError(format!("Failed to read request body: {}", e)))?;
        // A trailers frame carries no entity bytes to forward as body data, but
        // when the outbound request is chunked it must still be re-emitted as an
        // HTTP trailer section after the terminating zero-length chunk (R2.1,
        // R2.2): S3 was told via `x-amz-trailer` to expect it, and dropping it
        // means a promised checksum trailer never arrives. `into_trailers()`
        // consumes `frame`, so try it first and fall through to `into_data()`
        // only on its `Err` (which returns the original frame unchanged).
        let frame = match frame.into_trailers() {
            Ok(trailer_map) => {
                if chunked_outbound {
                    // The zero-length chunk terminator comes first, then the
                    // trailer section (`name: value\r\n` lines), then the
                    // terminating blank line (R2.1, R2.3).
                    let mut trailer_bytes = Vec::from(&b"0\r\n"[..]);
                    for (name, value) in trailer_map.iter() {
                        if let Ok(value_str) = value.to_str() {
                            trailer_bytes.extend_from_slice(
                                format!("{}: {}\r\n", name.as_str(), value_str).as_bytes(),
                            );
                        }
                    }
                    trailer_bytes.extend_from_slice(b"\r\n");
                    stream.write_all(&trailer_bytes).await.map_err(|e| {
                        upstream_io_error(
                            e,
                            "upstream request write",
                            "Failed to write request trailers",
                        )
                    })?;
                    wrote_terminator = true;
                }
                // A trailers frame is always the last frame in a body (RFC 9112
                // §7.1.2); nothing else to do with it here.
                continue;
            }
            Err(original_frame) => original_frame,
        };
        // Only data frames carry body bytes; any other non-data frame kind (not
        // used by hyper's request bodies today) carries no entity bytes to
        // forward either.
        if let Ok(data) = frame.into_data() {
            // Under raw (non-chunked) framing this guard exists only to skip a
            // no-op write. Under chunked framing (R1.4) it is load-bearing: an
            // empty data frame emitted as `0\r\n\r\n` would be indistinguishable
            // from the real terminating zero-length chunk and would end the
            // body early, corrupting every subsequent frame and any trailer
            // section that follows.
            if data.is_empty() {
                continue;
            }
            frame_count += 1;
            if data.len() > max_frame {
                max_frame = data.len();
            }
            // Running cap enforcement (Req 8.2), counting payload bytes only —
            // never the chunk-framing overhead this fix adds (R5.1), so the
            // effective limit does not shift for a chunked request.
            // `saturating_add` makes the `cap == u64::MAX` (no-cap) callers
            // safe: the sum caps at `u64::MAX` and `u64::MAX > u64::MAX` is
            // false, so they never trip this check.
            if sent.saturating_add(data.len() as u64) > cap {
                warn!(
                    sent_bytes = sent,
                    chunk_bytes = data.len(),
                    max_bytes = cap,
                    content_length = ?content_length_hint,
                    "Streamed request body exceeds S3 upload size limit"
                );
                return Err(ProxyError::RequestBodyTooLarge {
                    content_length: content_length_hint,
                    max_bytes: cap,
                });
            }
            // Forward the frame to the upstream. When the outbound request
            // advertises `Transfer-Encoding: chunked` (R1.1), re-establish HTTP
            // chunked framing around this frame's bytes — a hex length, CRLF,
            // the frame bytes, CRLF — since hyper already stripped that outer
            // layer on the way in and never restores it on a raw write.
            // Otherwise (R1.2) write the frame raw, exactly as before: no
            // existing working request shape changes on the wire. Either way
            // this happens at the point of the socket write only — `data`
            // itself is never mutated, so the tee below still receives the
            // original unframed bytes (R4.1, R4.2).
            if chunked_outbound {
                let mut framed = Vec::with_capacity(data.len() + 16);
                framed.extend_from_slice(format!("{:x}\r\n", data.len()).as_bytes());
                framed.extend_from_slice(&data);
                framed.extend_from_slice(b"\r\n");
                stream.write_all(&framed).await.map_err(|e| {
                    upstream_io_error(e, "upstream request write", "Failed to write request body")
                })?;
            } else {
                // The awaited `write_all` is the primary backpressure source and
                // must happen for every forwarded frame regardless of the tee
                // (Req 4.1, 4.3, 2.1).
                stream.write_all(&data).await.map_err(|e| {
                    upstream_io_error(e, "upstream request write", "Failed to write request body")
                })?;
            }
            sent = sent.saturating_add(data.len() as u64);

            // Tee the forwarded frame to the cache, applying the same bounded-channel
            // discipline as `TeeStream` on the GET path. Only frames actually
            // forwarded to the upstream are tee'd (a frame rejected by the cap check
            // above returns before reaching here, so it is never tee'd). The tee
            // receives a cheap `Bytes` clone of the ORIGINAL unframed `data` (a
            // refcount bump), never the HTTP-chunk-framed bytes written to the
            // socket above — re-framing happens only at the write call, so the
            // tee can never see anything but the frame's original bytes (Req
            // 4.1, 4.2, 4.3, 7.3).
            //
            // Channel discipline (mirrors `tee_stream.rs`):
            //   - `try_send` fast path: on `Ok`, the frame is queued, continue.
            //   - `Full`: the bounded channel is at capacity, so switch to an awaited
            //     `send` — the one place the cache can briefly backpressure the upload
            //     (a bounded wait gated by the channel capacity, Req 2.2). The channel
            //     bounds the buffered bytes to its capacity; there is no unbounded
            //     internal queue, so per-request streaming memory is one in-flight
            //     frame plus the channel capacity (Req 2.3, 1.4).
            //   - `Closed`: the background cache task is gone. Drop the tee (set it to
            //     `None`) and keep forwarding to the upstream verbatim — a cache
            //     failure must never fail an upload the upstream would accept
            //     (Req 7.1, 7.3).
            if let Some(sender) = tee.as_ref() {
                let mut tee_gone = false;
                match sender.try_send(data.clone()) {
                    Ok(()) => {}
                    Err(mpsc::error::TrySendError::Full(frame)) => {
                        tee_full_waits += 1;
                        TEE_BACKPRESSURE_EVENTS_TOTAL_PUT.fetch_add(1, Ordering::Relaxed);
                        let backpressure_start = Instant::now();
                        let send_result = sender.send(frame).await;
                        TEE_BACKPRESSURE_WAIT_MS_TOTAL_PUT.fetch_add(
                            backpressure_start.elapsed().as_millis() as u64,
                            Ordering::Relaxed,
                        );
                        if send_result.is_err() {
                            debug!(
                                "Cache tee channel closed during backpressure, \
                                 continuing to forward without caching"
                            );
                            tee_gone = true;
                        }
                    }
                    Err(mpsc::error::TrySendError::Closed(_)) => {
                        debug!("Cache tee channel closed, continuing to forward without caching");
                        tee_gone = true;
                    }
                }
                if tee_gone {
                    // Stop teeing for the remainder of this request; keep forwarding.
                    tee = None;
                }
            }
        }
    }

    // R2.3: when the outbound request is chunked and no trailers frame arrived
    // (so `wrote_terminator` is still `false`), the body must end with the
    // zero-length chunk terminator `0\r\n\r\n`. When a trailers frame DID arrive,
    // the trailer-section write above already emitted the zero chunk followed
    // by the trailer lines and the final blank line, which is the correct
    // terminator for that case — do not write a second one.
    if chunked_outbound && !wrote_terminator {
        stream.write_all(b"0\r\n\r\n").await.map_err(|e| {
            upstream_io_error(
                e,
                "upstream request write",
                "Failed to write chunk terminator",
            )
        })?;
    }

    stream
        .flush()
        .await
        .map_err(|e| upstream_io_error(e, "upstream request write", "Failed to flush request"))?;

    debug!("Streamed signed request to upstream");

    // Frame-size / backpressure summary for streaming-write tuning. `mean_frame` and
    // `max_frame` reveal whether the tee channel holds KB-scale socket reads or
    // multi-MB client chunks (the write_cache_tee_channel_depth memory question), and
    // `tee_full_waits` reveals whether the bounded tee ever throttled the upload.
    if frame_count > 0 {
        debug!(
            frame_count,
            max_frame_bytes = max_frame,
            mean_frame_bytes = sent.checked_div(frame_count).unwrap_or(0),
            total_bytes = sent,
            tee_full_waits,
            "Streamed-write body frame summary"
        );
    }

    Ok(RequestSent {
        at: Instant::now(),
        body_bytes: sent,
    })
}

/// Read until the final (non-1xx) response head is complete, skipping any 1xx
/// heads before it. Returns where that head starts in `response`, or `None` when the
/// upstream closed first (`response` then holds everything it sent).
async fn await_final_head<S: AsyncRead + Unpin>(
    stream: &mut S,
    sent: &RequestSent,
    response: &mut ResponseBuffer,
) -> Result<Option<usize>> {
    let mut scratch = vec![0u8; 8192];
    loop {
        if let Some(start) = final_head_start(&response.bytes)? {
            debug!(
                post_body_wait_ms = sent.at.elapsed().as_millis() as u64,
                body_bytes = sent.body_bytes,
                "Upstream final response head received"
            );
            return Ok(Some(start));
        }
        if response
            .read_from(stream, &mut scratch, "upstream response head")
            .await?
            == 0
        {
            return Ok(None);
        }
    }
}

/// Read the rest of the final response to `method` under the completeness rules of
/// [`has_complete_response_from_pos`], leaving the final response alone in `response`, with
/// any 1xx heads before it dropped. A body with no usable framing ends at the close, and a
/// chunked body that ends without its zero-size chunk is refused when it is decoded. A close
/// before the final head is complete, or before a body framed by `Content-Length` has all its
/// bytes, is an error: the response was cut short.
async fn read_response_rest<S: AsyncRead + Unpin>(
    stream: &mut S,
    start: Option<usize>,
    response: &mut ResponseBuffer,
    method: &hyper::Method,
) -> Result<()> {
    let Some(start) = start else {
        // Any 1xx heads the upstream sent before closing are not the answer. This is the
        // error `parse_http_response` gives a close with no complete head.
        return Err(ProxyError::HttpError(
            "Invalid HTTP response: no header end found".to_string(),
        ));
    };
    let mut scratch = vec![0u8; 8192];
    while !has_complete_response_from_pos(&response.bytes, start, method) {
        if response
            .read_from(stream, &mut scratch, "upstream response body")
            .await?
            == 0
        {
            if let Some((declared, received)) =
                short_of_content_length(&response.bytes, start, method)
            {
                return Err(ProxyError::HttpError(format!(
                    "Invalid HTTP response: upstream closed after {received} of {declared} body bytes"
                )));
            }
            break;
        }
    }
    response.bytes.drain(..start);
    Ok(())
}

/// [`forward_signed_request_streaming_buffered`], answered as a client response. A `2xx`
/// to CompleteMultipartUpload, CopyObject or UploadPartCopy ([`response_passes_through`])
/// is passed through, its XML prolog as it arrives and its result document once the
/// result's cache work has run ([`ResultHold`]); every other response is buffered.
pub(crate) async fn forward_signed_request_streaming<B>(
    method: &hyper::Method,
    uri: &hyper::Uri,
    headers: &hyper::HeaderMap,
    version: hyper::Version,
    body: B,
    target_host: &str,
    transport: &UpstreamTransport,
    proxy_referer: Option<&str>,
    cap: u64,
    tee: Option<mpsc::Sender<Bytes>>,
) -> Result<Response<BoxBody<Bytes, hyper::Error>>>
where
    B: Body<Data = Bytes> + Unpin,
    B::Error: std::fmt::Display,
{
    let passes_through = response_passes_through(method, uri, headers);
    let head = forward_and_await_head(
        method,
        uri,
        headers,
        version,
        body,
        target_host,
        transport,
        proxy_referer,
        cap,
        tee,
    )
    .await?;
    let head = if passes_through {
        match head.pass_through(transport.response_ledger.as_ref())? {
            Ok(passed) => return Ok(passed.into_response()),
            Err(head) => head,
        }
    } else {
        head
    };
    head.into_buffered(method)
        .await
        .map(BufferedResponse::into_response)
}

/// Compute the allocation capacity for a body the buffered path must retain.
///
/// A declared length has already passed the request-body cap before this is called.
/// Reserving exactly that bounded length avoids `Vec` growth reallocations, whose
/// simultaneous old and new allocations previously raised peak memory above the body
/// size. Unknown-length requests retain the small initial allocation and grow only as
/// frames arrive.
fn buffered_body_initial_capacity(content_length_hint: Option<u64>, max_bytes: u64) -> usize {
    content_length_hint.unwrap_or(8192).min(max_bytes) as usize
}

/// Read the request body up to `max_bytes`, reserving against the in-flight
/// buffered-byte ledger before allocating.
///
/// A declared `Content-Length` is reserved up front, before the
/// `Vec::with_capacity` below — the Admission_Check happens before allocation
/// (Requirement IMA 1.2). Absent a declared length, this is an Unknown_Size_Site:
/// the reservation grows per chunk received via [`Reservation::try_grow`], and an
/// over-ceiling growth aborts the accumulation (committing nothing — there is no
/// cache write on this path to commit, so "abort" here means returning the
/// rejection error) rather than continuing to allocate (Requirements 3.2, 3.3,
/// 3.5). A disabled ledger (`Ledger_Disabled`) reserves nothing and this function
/// is byte-for-byte the pre-feature behaviour.
///
/// # Requirements
/// - Requirement 11.1, 11.2, 11.4 (Body_Size_Cap, unchanged from the original)
/// - Requirement IMA 1.2, 1.3, 2.1, 2.5, 3.2, 3.3, 3.5, 4.1
pub(crate) async fn read_request_body_bounded_with_ledger(
    req: Request<hyper::body::Incoming>,
    max_bytes: u64,
    ledger: &Arc<crate::inflight_ledger::InflightLedger>,
) -> Result<Bytes> {
    use http_body_util::BodyExt;

    let content_length_hint = req
        .headers()
        .get("content-length")
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.parse::<u64>().ok());

    // Fast reject if Content-Length already exceeds cap
    if let Some(cl) = content_length_hint {
        if cl > max_bytes {
            warn!(
                content_length = cl,
                max_bytes = max_bytes,
                "Request body exceeds max_buffered_request_body_bytes (Content-Length)"
            );
            return Err(ProxyError::RequestBodyTooLarge {
                content_length: Some(cl),
                max_bytes,
            });
        }
    }

    // Admission_Check before allocation. A declared Content-Length is reserved
    // up front in full; an absent one starts at zero and grows per chunk below
    // (Unknown_Size_Site treatment).
    let mut reservation = match ledger.try_reserve(content_length_hint.unwrap_or(0)) {
        Some(r) => r,
        None => {
            return Err(ProxyError::InflightCeilingExceeded {
                ceiling_bytes: ledger.ceiling_bytes(),
                requested_bytes: content_length_hint.unwrap_or(0),
            });
        }
    };

    let mut body = req.into_body();
    // The up-front cap check above constrains a declared length before this
    // allocation. Matching the capacity to that bounded length prevents
    // `Vec` from doubling through progressively larger allocations while it
    // accumulates a known-size body.
    let initial_capacity = buffered_body_initial_capacity(content_length_hint, max_bytes);
    let mut accumulated = Vec::with_capacity(initial_capacity);

    while let Some(frame) = body.frame().await {
        let frame = frame
            .map_err(|e| ProxyError::HttpError(format!("Failed to read request body: {}", e)))?;
        if let Ok(data) = frame.into_data() {
            if accumulated.len() as u64 + data.len() as u64 > max_bytes {
                warn!(
                    accumulated_bytes = accumulated.len(),
                    chunk_bytes = data.len(),
                    max_bytes = max_bytes,
                    content_length = ?content_length_hint,
                    "Request body exceeds max_buffered_request_body_bytes"
                );
                return Err(ProxyError::RequestBodyTooLarge {
                    content_length: content_length_hint,
                    max_bytes,
                });
            }
            // Grow the reservation only for bytes beyond what was already
            // reserved from the declared Content-Length (avoids double-
            // reserving the same bytes when a length was declared).
            let already_reserved = reservation.held_bytes();
            let new_total = accumulated.len() as u64 + data.len() as u64;
            if new_total > already_reserved {
                let growth = new_total - already_reserved;
                if !reservation.try_grow(growth) {
                    // `try_grow` already emitted the rate-limited rejection log
                    // (Requirement 2.6, `InflightLedger::log_rejection_rate_limited`);
                    // don't duplicate it here.
                    ledger.record_aborted_accumulation();
                    return Err(ProxyError::InflightCeilingExceeded {
                        ceiling_bytes: ledger.ceiling_bytes(),
                        requested_bytes: new_total,
                    });
                }
            }
            accumulated.extend_from_slice(&data);
        }
    }

    Ok(Bytes::from(accumulated))
}

/// Connect to target IP address, then apply the pool's socket settings (keepalive,
/// receive buffer, `TCP_NODELAY`) before any TLS handshake.
async fn connect_to_target(
    ip: IpAddr,
    port: u16,
    socket: &crate::config::ConnectionPoolConfig,
) -> Result<TcpStream> {
    let addr = std::net::SocketAddr::new(ip, port);

    debug!("Connecting to {}", addr);

    let tcp_stream = TcpStream::connect(addr).await.map_err(|e| {
        ProxyError::ConnectionError(format!("Failed to connect to {}: {}", addr, e))
    })?;

    crate::https_connector::apply_socket_options(tcp_stream, socket)
}

/// Establish TLS connection
async fn establish_tls(
    tcp_stream: TcpStream,
    hostname: &str,
    tls_connector: &TlsConnector,
) -> Result<tokio_rustls::client::TlsStream<TcpStream>> {
    // A dotted bucket's virtual-hosted name is sent and checked as its S3
    // endpoint; the Host header in the request bytes is unchanged.
    let server_name = rustls::pki_types::ServerName::try_from(
        crate::https_connector::upstream_certificate_name(hostname),
    )
    .map_err(|e| ProxyError::TlsError(format!("Invalid server name {}: {}", hostname, e)))?
    .to_owned();

    debug!("Establishing TLS connection to {}", hostname);

    let tls_stream = tls_connector
        .connect(server_name, tcp_stream)
        .await
        .map_err(|e| {
            ProxyError::TlsError(format!("TLS handshake failed to {}: {}", hostname, e))
        })?;

    debug!(
        "TLS connection established to {} {}",
        hostname,
        crate::https_connector::negotiated_tls(&tls_stream)
    );
    Ok(tls_stream)
}
/// Establish TLS connection with retry logic
///
/// Attempts to establish a TLS connection with exponential backoff retry.
/// Retries on both TCP connection failures and TLS handshake failures.
///
/// # Arguments
///
/// * `target_ip` - IP address to connect to
/// * `port` - Port number (typically 443)
/// * `hostname` - Hostname for TLS SNI
/// * `tls_connector` - TLS connector instance
/// * `max_retries` - Maximum number of retry attempts (default: 5)
///
/// # Returns
///
/// Returns a TLS stream on success, or ProxyError on failure after all retries
///
/// # Requirements
///
/// - Requirement 1.1: Retry TLS handshake failures up to 5 times
/// - Requirement 1.2: Retry with exponential backoff
/// - Requirement 1.3: Return last error on exhaustion
/// - Requirement 1.4: Stop retrying on success
/// - Requirement 1.5: Treat timeouts as retryable errors
/// - Requirement 2.2: Log each retry attempt with details
/// - Requirement 2.4: Use exponential backoff starting at 100ms
/// - Requirement 3.1: Log warnings with attempt number and error
/// - Requirement 3.3: Log successful recovery after failures
/// - Requirement 3.4: Include hostname and attempt number in logs
pub(crate) async fn establish_tls_with_retry(
    target_ip: IpAddr,
    port: u16,
    hostname: &str,
    tls_connector: &TlsConnector,
    max_retries: usize,
    socket: &crate::config::ConnectionPoolConfig,
) -> Result<tokio_rustls::client::TlsStream<TcpStream>> {
    let mut last_error = None;
    let mut had_failures = false;

    for attempt in 0..max_retries {
        // Connect to target (Requirement 1.1, 1.5)
        let tcp_stream = match connect_to_target(target_ip, port, socket).await {
            Ok(stream) => stream,
            Err(e) => {
                had_failures = true;
                // Log retry attempt with details (Requirement 2.2, 3.1, 3.4)
                warn!(
                    "TLS connection attempt {} failed for {}: TCP connection error: {}",
                    attempt + 1,
                    hostname,
                    e
                );
                last_error = Some(e);
                if attempt < max_retries - 1 {
                    // Exponential backoff with overflow protection (Requirement 2.4, 29.2, 29.3, 29.4)
                    // Clamp attempt to prevent shift overflow, use checked_shl/saturating_mul, cap at 60s
                    let clamped_attempt = attempt.min(20) as u32;
                    let delay_ms = 100u64
                        .saturating_mul(1u64.checked_shl(clamped_attempt).unwrap_or(u64::MAX))
                        .min(60_000);
                    tokio::time::sleep(std::time::Duration::from_millis(delay_ms)).await;
                    continue;
                }
                // Log final failure (Requirement 3.2)
                error!(
                    "TLS connection failed after {} attempts for {}: {}",
                    max_retries,
                    hostname,
                    last_error.as_ref().unwrap()
                );
                return Err(last_error.unwrap());
            }
        };

        // Establish TLS (Requirement 1.1, 1.5)
        match establish_tls(tcp_stream, hostname, tls_connector).await {
            Ok(stream) => {
                // Log successful recovery if we had previous failures (Requirement 3.3)
                if had_failures {
                    info!(
                        "TLS connection succeeded on attempt {} for {} after previous failures",
                        attempt + 1,
                        hostname
                    );
                }
                // Stop retrying on success (Requirement 1.4)
                return Ok(stream);
            }
            Err(e) => {
                had_failures = true;
                // Log retry attempt with details (Requirement 2.2, 3.1, 3.4)
                warn!(
                    "TLS handshake attempt {} failed for {}: {}",
                    attempt + 1,
                    hostname,
                    e
                );
                last_error = Some(e);
                if attempt < max_retries - 1 {
                    // Exponential backoff with overflow protection (Requirement 2.4, 29.2, 29.3, 29.4)
                    // Clamp attempt to prevent shift overflow, use checked_shl/saturating_mul, cap at 60s
                    let clamped_attempt = attempt.min(20) as u32;
                    let delay_ms = 100u64
                        .saturating_mul(1u64.checked_shl(clamped_attempt).unwrap_or(u64::MAX))
                        .min(60_000);
                    tokio::time::sleep(std::time::Duration::from_millis(delay_ms)).await;
                    continue;
                }
                // Log final failure (Requirement 3.2)
                error!(
                    "TLS handshake failed after {} attempts for {}: {}",
                    max_retries,
                    hostname,
                    last_error.as_ref().unwrap()
                );
                // Return last error on exhaustion (Requirement 1.3)
                return Err(last_error.unwrap());
            }
        }
    }

    // Should never reach here, but just in case
    Err(last_error.unwrap_or_else(|| ProxyError::TlsError("All retry attempts failed".to_string())))
}

/// Where the final (non-1xx) response head starts, once that head is complete.
/// Any 1xx heads before it are skipped.
fn final_head_start(bytes: &[u8]) -> Result<Option<usize>> {
    let mut pos = 0;
    while pos < bytes.len() {
        let header_end = match find_header_end_from_pos(bytes, pos) {
            Some(end_pos) => end_pos,
            None => return Ok(None),
        };
        let header_str = String::from_utf8_lossy(&bytes[pos..header_end]);
        let status_line = match header_str.lines().next() {
            Some(line) => line,
            None => {
                return Err(ProxyError::HttpError(
                    "Invalid HTTP response: no status line".to_string(),
                ))
            }
        };
        let status_code = parse_status_code(status_line)?;
        if status_code.is_informational() {
            info!(
                "Received informational response: {} - skipping",
                status_code
            );
            // A 1xx response has no body: the next response starts after its head.
            pos = header_end + 4;
            continue;
        }
        return Ok(Some(pos));
    }
    Ok(None)
}

/// Whether `bytes` from `start_pos` hold a complete response to `method`. A response with no
/// usable `Content-Length` and no chunked coding ends when the origin closes the connection
/// (RFC 9112 § 6.3 item 8), so it is complete at its head only when it cannot carry a body:
/// a response to HEAD, or a `1xx`, `204` or `304` (item 1). The caller reads on until the
/// close.
fn has_complete_response_from_pos(bytes: &[u8], start_pos: usize, method: &hyper::Method) -> bool {
    // Find the end of headers (double CRLF)
    let header_end = match find_header_end_from_pos(bytes, start_pos) {
        Some(pos) => pos,
        None => return false, // Headers not complete yet
    };

    // Parse headers to find Content-Length or Transfer-Encoding
    let header_section = &bytes[start_pos..header_end];
    let header_str = String::from_utf8_lossy(header_section);

    // Check for Content-Length
    for line in header_str.lines() {
        let lower = line.to_ascii_lowercase();
        if lower.starts_with("content-length:") {
            if let Some(length_str) = line.split(':').nth(1) {
                if let Ok(content_length) = length_str.trim().parse::<usize>() {
                    let body_start = header_end + 4; // Skip \r\n\r\n
                    let current_body_length = bytes.len().saturating_sub(body_start);
                    return current_body_length >= content_length;
                }
            }
        }

        // Check for chunked encoding. Transfer-coding names are case-insensitive (RFC 9112 § 7).
        if lower.starts_with("transfer-encoding:") && lower.contains("chunked") {
            // Check for end of chunked encoding (0\r\n\r\n)
            let remaining_bytes = &bytes[start_pos..];
            return remaining_bytes.ends_with(b"0\r\n\r\n")
                || remaining_bytes.ends_with(b"0\r\n\r\n\r\n");
        }
    }

    // No usable framing: the body runs to the close, unless the response has none.
    *method == hyper::Method::HEAD
        || header_str
            .lines()
            .next()
            .and_then(|status_line| parse_status_code(status_line).ok())
            .is_none_or(|status| {
                status.is_informational()
                    || status == StatusCode::NO_CONTENT
                    || status == StatusCode::NOT_MODIFIED
            })
}

/// The `Content-Length` and the body bytes held, when the response from `start_pos` frames
/// its body by `Content-Length` as [`has_complete_response_from_pos`] reads it and holds fewer
/// bytes than that. A chunked body, a body with no usable length, and a response that cannot
/// carry a body are never short.
fn short_of_content_length(
    bytes: &[u8],
    start_pos: usize,
    method: &hyper::Method,
) -> Option<(usize, usize)> {
    let header_end = find_header_end_from_pos(bytes, start_pos)?;
    let header_str = String::from_utf8_lossy(&bytes[start_pos..header_end]);
    let mut lines = header_str.lines();
    let status = parse_status_code(lines.next()?).ok()?;
    if *method == hyper::Method::HEAD
        || status.is_informational()
        || status == StatusCode::NO_CONTENT
        || status == StatusCode::NOT_MODIFIED
    {
        return None;
    }
    for line in lines {
        let lower = line.to_ascii_lowercase();
        if lower.starts_with("content-length:") {
            if let Some(Ok(declared)) = line.split(':').nth(1).map(|v| v.trim().parse::<usize>()) {
                let received = bytes.len().saturating_sub(header_end + 4);
                return (received < declared).then_some((declared, received));
            }
        }
        if lower.starts_with("transfer-encoding:") && lower.contains("chunked") {
            return None;
        }
    }
    None
}

/// Find the end of HTTP headers (position of \r\n\r\n)
fn find_header_end(bytes: &[u8]) -> Option<usize> {
    find_header_end_from_pos(bytes, 0)
}

/// Find the end of HTTP headers starting from a specific position
fn find_header_end_from_pos(bytes: &[u8], start_pos: usize) -> Option<usize> {
    (start_pos..bytes.len().saturating_sub(3)).find(|&i| &bytes[i..i + 4] == b"\r\n\r\n")
}

/// How a response body is framed, as its head declares.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum BodyFraming {
    Chunked,
    Length(usize),
    Unframed,
}

/// The body length `headers` declare (RFC 9112 § 6.3): `Ok(None)` with no `Content-Length`,
/// `Ok(Some(n))` when every `Content-Length` value, comma-separated lists included, is the
/// same decimal `n`, and `Err(())` when a value is not a decimal number or two disagree.
fn declared_length(headers: &hyper::HeaderMap) -> std::result::Result<Option<u64>, ()> {
    let mut length = None;
    for value in headers.get_all(hyper::header::CONTENT_LENGTH) {
        for part in value.to_str().map_err(|_| ())?.split(',') {
            let part = part.trim();
            if part.is_empty() || !part.bytes().all(|b| b.is_ascii_digit()) {
                return Err(());
            }
            let n: u64 = part.parse().map_err(|_| ())?;
            if length.is_some_and(|known| known != n) {
                return Err(());
            }
            length = Some(n);
        }
    }
    Ok(length)
}

/// The status and headers of a response head (`head` stops before its blank line), and
/// how its body is framed. `Transfer-Encoding: chunked` is left out of the headers, since
/// the proxy decodes the body and hyper frames it again for the client.
fn parse_response_head(head: &[u8]) -> Result<(hyper::http::response::Parts, BodyFraming)> {
    let header_str = String::from_utf8_lossy(head);
    let mut lines = header_str.lines();

    // Parse status line: HTTP/1.1 200 OK
    let status_line = lines.next().ok_or_else(|| {
        ProxyError::HttpError("Invalid HTTP response: no status line".to_string())
    })?;
    let status_code = parse_status_code(status_line)?;

    let mut is_chunked = false;
    let mut content_length: Option<usize> = None;
    let mut response_builder = Response::builder().status(status_code);
    for line in lines {
        if let Some((name, value)) = line.split_once(':') {
            let name = name.trim();
            let value = value.trim();
            let lower = name.to_lowercase();
            if lower == "transfer-encoding" && value.to_ascii_lowercase().contains("chunked") {
                is_chunked = true;
                continue;
            }
            if lower == "content-length" {
                content_length = value.parse().ok();
            }
            response_builder = response_builder.header(name, value);
        }
    }

    let (parts, ()) = response_builder
        .body(())
        .map_err(|e| {
            error!("Failed to build HTTP response: {}", e);
            ProxyError::HttpError(format!("Failed to build response: {}", e))
        })?
        .into_parts();
    let framing = match (is_chunked, content_length) {
        (true, _) => BodyFraming::Chunked,
        (false, Some(length)) => BodyFraming::Length(length),
        (false, None) => BodyFraming::Unframed,
    };
    Ok((parts, framing))
}

/// Parse raw HTTP response bytes into a Hyper Response
fn parse_http_response(
    bytes: Vec<u8>,
    method: &hyper::Method,
    path: &str,
) -> Result<(hyper::http::response::Parts, Bytes)> {
    // Owned: the body below is a slice of this buffer, not a copy.
    let bytes = Bytes::from(bytes);
    // Find end of headers
    let header_end = find_header_end(&bytes).ok_or_else(|| {
        ProxyError::HttpError("Invalid HTTP response: no header end found".to_string())
    })?;
    let body_start = header_end + 4; // Skip \r\n\r\n

    let (mut parts, framing) = parse_response_head(&bytes[..header_end])?;
    let status_code = parts.status;
    let is_chunked = framing == BodyFraming::Chunked;

    // Extract and decode body based on encoding
    let body_bytes = if body_start < bytes.len() {
        let raw_body = bytes.slice(body_start..);

        if is_chunked {
            debug!("Decoding chunked response body");
            decode_chunked_body(&raw_body)?
        } else if let BodyFraming::Length(length) = framing {
            // Content-Length specified
            let actual_length = std::cmp::min(length, raw_body.len());
            raw_body.slice(..actual_length)
        } else {
            // No encoding specified, use as-is
            raw_body
        }
    } else if is_chunked
        && method != hyper::Method::HEAD
        && !matches!(status_code.as_u16(), 204 | 304)
    {
        // The head promised chunks and none arrived, not even the zero-size one.
        return Err(ProxyError::from(
            ChunkedDecodeError::TruncatedBeforeTerminator,
        ));
    } else {
        Bytes::new()
    };

    // Add Content-Length header for decoded body
    if is_chunked {
        parts
            .headers
            .append(hyper::header::CONTENT_LENGTH, body_bytes.len().into());
    }

    // Debug log for raw signed request response - detailed logging is in operation handlers
    debug!(
        "Signed {} {} response: status={}, body_len={}",
        method,
        path,
        status_code,
        body_bytes.len()
    );

    // Debug logging for multipart upload responses
    if path.contains("uploads") {
        debug!(
            "CreateMultipartUpload response details: status={}, body_len={}, chunked={}",
            status_code,
            body_bytes.len(),
            is_chunked
        );
        if status_code != StatusCode::OK {
            error!("Non-200 status for CreateMultipartUpload: {}", status_code);
        }
        if is_chunked {
            debug!(
                "Decoded chunked CreateMultipartUpload response: {} bytes",
                body_bytes.len()
            );
        }
    }

    debug!(
        "Successfully built HTTP response with status: {}",
        status_code
    );
    Ok((parts, body_bytes))
}

/// Parse HTTP status code from status line
fn parse_status_code(status_line: &str) -> Result<StatusCode> {
    // Status line format: HTTP/1.1 200 OK
    let parts: Vec<&str> = status_line.split_whitespace().collect();

    if parts.len() < 2 {
        return Err(ProxyError::HttpError(format!(
            "Invalid status line: {}",
            status_line
        )));
    }

    let code_str = parts[1];
    let code = code_str
        .parse::<u16>()
        .map_err(|e| ProxyError::HttpError(format!("Invalid status code {}: {}", code_str, e)))?;

    StatusCode::from_u16(code)
        .map_err(|e| ProxyError::HttpError(format!("Invalid status code {}: {}", code, e)))
}

/// Configuration for chunked transfer decoding bounds.
///
/// Enforces per-chunk and total-body size limits to prevent silent truncation
/// or unbounded memory consumption from malformed chunked responses.
#[derive(Debug, Clone)]
struct ChunkedDecodeConfig {
    /// Maximum allowed size for a single chunk (default: 16 MiB)
    pub max_chunk_size: usize,
    /// Maximum total decoded body size (default: 100 MiB)
    pub max_total_decoded: usize,
}

impl Default for ChunkedDecodeConfig {
    fn default() -> Self {
        Self {
            max_chunk_size: 16 * 1024 * 1024,     // 16 MiB
            max_total_decoded: 100 * 1024 * 1024, // 100 MiB
        }
    }
}

/// Structured error type for chunked transfer decoding failures.
///
/// Callers that receive a `ChunkedDecodeError` must NOT commit the partial body
/// to the cache and must NOT return it to the client as a 200 response.
#[derive(Debug, Clone, PartialEq, Eq)]
enum ChunkedDecodeError {
    /// A single chunk declared a size exceeding the configured maximum.
    ChunkTooLarge { declared: usize, max: usize },
    /// The accumulated decoded body exceeded the configured maximum.
    BodyTooLarge { accumulated: usize, max: usize },
    /// The read cap was reached before the zero-size terminator chunk.
    TruncatedBeforeTerminator,
    /// The chunk size line could not be parsed as a valid hex number.
    MalformedChunkSize(String),
}

impl std::fmt::Display for ChunkedDecodeError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::ChunkTooLarge { declared, max } => {
                write!(
                    f,
                    "Chunk too large: declared {} bytes, max {} bytes",
                    declared, max
                )
            }
            Self::BodyTooLarge { accumulated, max } => {
                write!(
                    f,
                    "Body too large: accumulated {} bytes, max {} bytes",
                    accumulated, max
                )
            }
            Self::TruncatedBeforeTerminator => {
                write!(
                    f,
                    "Truncated before terminator: read cap reached before zero-size chunk"
                )
            }
            Self::MalformedChunkSize(s) => {
                write!(f, "Malformed chunk size: '{}'", s)
            }
        }
    }
}

impl std::error::Error for ChunkedDecodeError {}

impl From<ChunkedDecodeError> for ProxyError {
    fn from(err: ChunkedDecodeError) -> Self {
        ProxyError::HttpError(format!("Chunked decode error: {}", err))
    }
}

/// Decode chunked HTTP response body with bounds checking.
///
/// Parses chunked encoding format:
/// - Each chunk starts with hex size followed by \r\n
/// - Chunk data follows, terminated by \r\n
/// - Final chunk has size 0 followed by \r\n\r\n
///
/// Returns a structured `ChunkedDecodeError` if:
/// - A chunk declares a size exceeding `config.max_chunk_size`
/// - The accumulated decoded body exceeds `config.max_total_decoded`
/// - The data is truncated before the zero-size terminator chunk
/// - A chunk size line cannot be parsed as hex
///
/// # Arguments
/// * `chunked_data` - Raw chunked response body
/// * `config` - Bounds configuration for decoding
///
/// # Returns
/// * `Ok(Bytes)` - Decoded body bytes without chunk markers
/// * `Err(ChunkedDecodeError)` - Structured error describing the failure
fn decode_chunked_body_bounded(
    chunked_data: &[u8],
    config: &ChunkedDecodeConfig,
) -> std::result::Result<Bytes, ChunkedDecodeError> {
    let mut decoded = Vec::new();
    let mut pos = 0;
    // Set only when the zero-size chunk is read. A body that ends at a chunk boundary
    // without it is cut short, however cleanly the cut falls.
    let mut terminated = false;

    debug!("Decoding chunked body: {} bytes", chunked_data.len());

    while pos < chunked_data.len() {
        // Find the end of the chunk size line (look for \r\n)
        let size_line_end = match find_crlf(&chunked_data[pos..]) {
            Some(offset) => pos + offset,
            None => {
                // No CRLF found — data is truncated before we could read a complete chunk header
                return Err(ChunkedDecodeError::TruncatedBeforeTerminator);
            }
        };

        // Parse chunk size (hex)
        let size_str = String::from_utf8_lossy(&chunked_data[pos..size_line_end]);
        let trimmed = size_str.trim();
        let chunk_size = usize::from_str_radix(trimmed, 16)
            .map_err(|_| ChunkedDecodeError::MalformedChunkSize(trimmed.to_string()))?;

        debug!("Chunk size: {} bytes", chunk_size);

        // Move past the size line and \r\n
        pos = size_line_end + 2;

        // If chunk size is 0, this is the final chunk
        if chunk_size == 0 {
            debug!("Found final chunk, decoding complete");
            terminated = true;
            break;
        }

        // Check per-chunk size limit
        if chunk_size > config.max_chunk_size {
            return Err(ChunkedDecodeError::ChunkTooLarge {
                declared: chunk_size,
                max: config.max_chunk_size,
            });
        }

        // Check total decoded body limit
        if decoded.len() + chunk_size > config.max_total_decoded {
            return Err(ChunkedDecodeError::BodyTooLarge {
                accumulated: decoded.len() + chunk_size,
                max: config.max_total_decoded,
            });
        }

        // Check if we have enough data for the chunk (truncation detection)
        if pos + chunk_size > chunked_data.len() {
            return Err(ChunkedDecodeError::TruncatedBeforeTerminator);
        }

        // Extract chunk data
        decoded.extend_from_slice(&chunked_data[pos..pos + chunk_size]);
        pos += chunk_size;

        // Skip the trailing \r\n after chunk data
        if pos + 2 <= chunked_data.len() && &chunked_data[pos..pos + 2] == b"\r\n" {
            pos += 2;
        } else {
            // Missing CRLF after chunk data means truncation
            return Err(ChunkedDecodeError::TruncatedBeforeTerminator);
        }
    }

    if !terminated {
        return Err(ChunkedDecodeError::TruncatedBeforeTerminator);
    }
    debug!("Decoded chunked body: {} bytes total", decoded.len());
    Ok(Bytes::from(decoded))
}

/// Decode chunked HTTP response body with default bounds.
///
/// Convenience wrapper around `decode_chunked_body_bounded` using `ChunkedDecodeConfig::default()`.
/// Returns a `ProxyError` on failure with structured logging.
fn decode_chunked_body(chunked_data: &[u8]) -> Result<Bytes> {
    let config = ChunkedDecodeConfig::default();
    decode_chunked_body_bounded(chunked_data, &config).map_err(|e| {
        warn!(
            error = %e,
            accumulated_bytes = chunked_data.len(),
            "Chunked transfer decode failed"
        );
        ProxyError::from(e)
    })
}

/// Find the position of \r\n in a byte slice
fn find_crlf(data: &[u8]) -> Option<usize> {
    (0..data.len().saturating_sub(1)).find(|&i| &data[i..i + 2] == b"\r\n")
}

#[cfg(test)]
mod tests {
    use super::*;

    const AUTH_SIGNING_VIA: &str = "AWS4-HMAC-SHA256 Credential=AKID/20250101/us-east-1/s3/aws4_request, SignedHeaders=host;via;x-amz-date, Signature=abcdef";
    const AUTH_NOT_SIGNING_VIA: &str = "AWS4-HMAC-SHA256 Credential=AKID/20250101/us-east-1/s3/aws4_request, SignedHeaders=host;x-amz-date, Signature=abcdef";

    #[test]
    fn via_match_is_exact_not_prefix() {
        assert!(via_names_pseudonym("1.1 s3-proxy-abc", "s3-proxy-abc"));
        // A shorter token that is a prefix of another instance's token is not a loop.
        assert!(!via_names_pseudonym("1.1 s3-proxy-abc", "s3-proxy-ab"));
        assert!(!via_names_pseudonym("1.1 s3-proxy-ab", "s3-proxy-abc"));
    }

    #[test]
    fn via_match_finds_entry_in_list_with_comment() {
        assert!(via_names_pseudonym(
            "1.0 fred, 1.1 s3-proxy-abc (chained), 1.1 other",
            "s3-proxy-abc"
        ));
        assert!(!via_names_pseudonym("1.0 fred, 1.1 other", "s3-proxy-abc"));
    }

    #[test]
    fn loop_detected_only_for_this_process_token() {
        let mut own = hyper::HeaderMap::new();
        own.append("via", format!("1.1 {}", via_pseudonym()).parse().unwrap());
        assert!(via_loop_detected(&own));

        let mut foreign = hyper::HeaderMap::new();
        foreign.append("via", "1.1 s3-proxy-0000000000000000".parse().unwrap());
        assert!(!via_loop_detected(&foreign));

        // Second header line is also inspected.
        let mut second_line = hyper::HeaderMap::new();
        second_line.append("via", "1.1 other".parse().unwrap());
        second_line.append("via", format!("1.1 {}", via_pseudonym()).parse().unwrap());
        assert!(via_loop_detected(&second_line));
    }

    #[test]
    fn maybe_add_via_appends_and_preserves_foreign_entry() {
        let mut headers = HashMap::new();
        headers.insert("via".to_string(), "1.1 upstream-proxy".to_string());
        maybe_add_via(&mut headers, Some(AUTH_NOT_SIGNING_VIA));
        assert_eq!(headers.len(), 1);
        assert_eq!(
            headers.get("Via").unwrap(),
            &format!("1.1 upstream-proxy, 1.1 {}", via_pseudonym())
        );
    }

    #[test]
    fn add_via_for_egress_is_idempotent_and_respects_presigned_via() {
        let uri: hyper::Uri = "/b/k".parse().unwrap();
        let mut headers = HashMap::new();
        add_via_for_egress(&mut headers, &uri);
        add_via_for_egress(&mut headers, &uri);
        assert_eq!(headers.len(), 1);
        assert_eq!(headers.get("Via").unwrap(), &append_via(None));

        let presigned: hyper::Uri = "/b/k?X-Amz-SignedHeaders=host%3Bvia&X-Amz-Signature=s"
            .parse()
            .unwrap();
        let mut signed = HashMap::new();
        signed.insert("via".to_string(), "1.1 signed-value".to_string());
        let before = signed.clone();
        add_via_for_egress(&mut signed, &presigned);
        assert_eq!(signed, before);
    }

    #[test]
    fn maybe_add_via_adds_when_absent() {
        let mut headers = HashMap::new();
        maybe_add_via(&mut headers, None);
        assert_eq!(
            headers.get("Via").unwrap(),
            &format!("1.1 {}", via_pseudonym())
        );
    }

    #[test]
    fn maybe_add_via_leaves_signed_via_byte_identical() {
        let mut headers = HashMap::new();
        headers.insert("via".to_string(), "1.1 signed-value".to_string());
        let before = headers.clone();
        maybe_add_via(&mut headers, Some(AUTH_SIGNING_VIA));
        assert_eq!(headers, before);

        let mut none = HashMap::new();
        maybe_add_via(&mut none, Some(AUTH_SIGNING_VIA));
        assert!(none.is_empty());
    }

    const RANGE_SIGNED_HEADER_AUTH: &str = "AWS4-HMAC-SHA256 Credential=TESTACCESSKEY/20130524/us-east-1/s3/aws4_request, SignedHeaders=host;range;x-amz-date, Signature=abc123";
    const RANGE_UNSIGNED_HEADER_AUTH: &str = "AWS4-HMAC-SHA256 Credential=TESTACCESSKEY/20130524/us-east-1/s3/aws4_request, SignedHeaders=host;x-amz-date, Signature=abc123";
    fn presigned_target(signed_headers_param: &str) -> String {
        format!(
            "/bucket/key?X-Amz-Algorithm=AWS4-HMAC-SHA256&{}&X-Amz-Date=20130524T000000Z&X-Amz-Expires=3600&X-Amz-Signature=abc123",
            signed_headers_param
        )
    }
    #[test]
    fn test_is_range_signed_query_form_encodings() {
        let none = HashMap::new();
        for param in [
            "X-Amz-SignedHeaders=host%3Brange",
            "X-Amz-SignedHeaders=host%3brange",
            "X-Amz-SignedHeaders=host;range",
            "X-Amz-SignedHeaders=range%3Bhost",
            "x-amz-signedheaders=host%3Brange",
            "X-AMZ-SIGNEDHEADERS=host%3BRange",
        ] {
            assert!(
                is_range_signed(&none, &presigned_target(param)),
                "{param} signs range"
            );
        }
        // An absolute-form target is read the same way.
        assert!(is_range_signed(
            &none,
            "https://s3.amazonaws.com/bucket/key?X-Amz-SignedHeaders=host%3Brange"
        ));
    }
    #[test]
    fn test_is_range_signed_query_form_exact_entry_match() {
        let none = HashMap::new();
        for param in [
            "X-Amz-SignedHeaders=host%3Brange-extra",
            "X-Amz-SignedHeaders=host%3Bx-range",
            "X-Amz-SignedHeaders=host%3Bcontent-range",
            "X-Amz-SignedHeaders=host",
            "X-Amz-Other=host%3Brange",
            "range=bytes%3D0-1",
        ] {
            assert!(
                !is_range_signed(&none, &presigned_target(param)),
                "{param} does not sign range"
            );
        }
        assert!(!is_range_signed(&none, "/bucket/key"));
        assert!(!is_range_signed(&none, "/bucket/key?"));
    }
    #[test]
    fn test_is_range_signed_header_form_query_form_both_and_neither() {
        let mut header_signed = HashMap::new();
        header_signed.insert(
            "authorization".to_string(),
            RANGE_SIGNED_HEADER_AUTH.to_string(),
        );
        let mut header_unsigned = HashMap::new();
        header_unsigned.insert(
            "authorization".to_string(),
            RANGE_UNSIGNED_HEADER_AUTH.to_string(),
        );
        let none = HashMap::new();
        let query_signed = presigned_target("X-Amz-SignedHeaders=host%3Brange");
        let query_unsigned = presigned_target("X-Amz-SignedHeaders=host");
        // Header form only.
        assert!(is_range_signed(&header_signed, "/bucket/key"));
        assert!(is_range_signed(&header_signed, &query_unsigned));
        // Query form only.
        assert!(is_range_signed(&none, &query_signed));
        assert!(is_range_signed(&header_unsigned, &query_signed));
        // Both.
        assert!(is_range_signed(&header_signed, &query_signed));
        // Neither.
        assert!(!is_range_signed(&none, "/bucket/key"));
        assert!(!is_range_signed(&header_unsigned, &query_unsigned));
        assert!(!is_range_signed(&none, &query_unsigned));
    }
    #[test]
    fn test_request_target_keeps_the_query() {
        let origin: hyper::Uri = "/bucket/key?X-Amz-SignedHeaders=host%3Brange"
            .parse()
            .unwrap();
        assert_eq!(
            request_target(&origin),
            "/bucket/key?X-Amz-SignedHeaders=host%3Brange"
        );
        let absolute: hyper::Uri = "https://s3.amazonaws.com/bucket/key?a=b".parse().unwrap();
        assert_eq!(request_target(&absolute), "/bucket/key?a=b");
    }
    #[test]
    fn test_is_range_signed_with_range_in_signed_headers() {
        let mut headers = HashMap::new();
        headers.insert(
            "authorization".to_string(),
            "AWS4-HMAC-SHA256 Credential=AKIAIOSFODNN7EXAMPLE/20130524/us-east-1/s3/aws4_request, SignedHeaders=host;range;x-amz-content-sha256;x-amz-date, Signature=abc123".to_string() // #gitleaks:allow
        );
        assert!(is_range_signed(&headers, "/bucket/key"));
    }

    #[test]
    fn test_is_range_signed_without_range_in_signed_headers() {
        let mut headers = HashMap::new();
        headers.insert(
            "authorization".to_string(),
            "AWS4-HMAC-SHA256 Credential=AKIAIOSFODNN7EXAMPLE/20130524/us-east-1/s3/aws4_request, SignedHeaders=host;x-amz-content-sha256;x-amz-date, Signature=abc123".to_string() // #gitleaks:allow
        );
        assert!(!is_range_signed(&headers, "/bucket/key"));
    }

    #[test]
    fn test_is_range_signed_uppercase_authorization_header() {
        let mut headers = HashMap::new();
        headers.insert(
            "Authorization".to_string(),
            "AWS4-HMAC-SHA256 Credential=AKIAIOSFODNN7EXAMPLE/20130524/us-east-1/s3/aws4_request, SignedHeaders=host;range;x-amz-date, Signature=abc123".to_string() // #gitleaks:allow
        );
        assert!(is_range_signed(&headers, "/bucket/key"));
    }

    #[test]
    fn test_is_range_signed_no_authorization_header() {
        let headers = HashMap::new();
        assert!(!is_range_signed(&headers, "/bucket/key"));
    }

    #[test]
    fn test_is_range_signed_non_sigv4_auth() {
        let mut headers = HashMap::new();
        headers.insert("authorization".to_string(), "Bearer token123".to_string());
        assert!(!is_range_signed(&headers, "/bucket/key"));
    }

    #[test]
    fn test_is_range_signed_malformed_no_signed_headers() {
        let mut headers = HashMap::new();
        headers.insert(
            "authorization".to_string(),
            "AWS4-HMAC-SHA256 Credential=AKIAIOSFODNN7EXAMPLE/20130524/us-east-1/s3/aws4_request, Signature=abc123".to_string() // #gitleaks:allow
        );
        assert!(!is_range_signed(&headers, "/bucket/key"));
    }

    #[test]
    fn test_is_range_signed_range_at_end_of_signed_headers() {
        let mut headers = HashMap::new();
        headers.insert(
            "authorization".to_string(),
            "AWS4-HMAC-SHA256 Credential=AKIAIOSFODNN7EXAMPLE/20130524/us-east-1/s3/aws4_request, SignedHeaders=host;x-amz-date;range, Signature=abc123".to_string() // #gitleaks:allow
        );
        assert!(is_range_signed(&headers, "/bucket/key"));
    }

    #[test]
    fn test_is_range_signed_range_at_start_of_signed_headers() {
        let mut headers = HashMap::new();
        headers.insert(
            "authorization".to_string(),
            "AWS4-HMAC-SHA256 Credential=AKIAIOSFODNN7EXAMPLE/20130524/us-east-1/s3/aws4_request, SignedHeaders=range;host;x-amz-date, Signature=abc123".to_string() // #gitleaks:allow
        );
        assert!(is_range_signed(&headers, "/bucket/key"));
    }

    #[test]
    fn test_is_range_signed_range_only_header() {
        let mut headers = HashMap::new();
        headers.insert(
            "authorization".to_string(),
            "AWS4-HMAC-SHA256 Credential=AKIAIOSFODNN7EXAMPLE/20130524/us-east-1/s3/aws4_request, SignedHeaders=range, Signature=abc123".to_string() // #gitleaks:allow
        );
        assert!(is_range_signed(&headers, "/bucket/key"));
    }

    #[test]
    fn test_is_range_signed_x_range_should_not_match() {
        // "x-range" should NOT match "range"
        let mut headers = HashMap::new();
        headers.insert(
            "authorization".to_string(),
            "AWS4-HMAC-SHA256 Credential=AKIAIOSFODNN7EXAMPLE/20130524/us-east-1/s3/aws4_request, SignedHeaders=host;x-range;x-amz-date, Signature=abc123".to_string() // #gitleaks:allow
        );
        assert!(!is_range_signed(&headers, "/bucket/key"));
    }

    #[test]
    fn test_is_range_signed_content_range_should_not_match() {
        // "content-range" should NOT match "range"
        let mut headers = HashMap::new();
        headers.insert(
            "authorization".to_string(),
            "AWS4-HMAC-SHA256 Credential=AKIAIOSFODNN7EXAMPLE/20130524/us-east-1/s3/aws4_request, SignedHeaders=host;content-range;x-amz-date, Signature=abc123".to_string() // #gitleaks:allow
        );
        assert!(!is_range_signed(&headers, "/bucket/key"));
    }

    #[test]
    fn test_is_range_signed_signed_headers_at_end_no_comma() {
        // SignedHeaders at end of string without trailing comma
        let mut headers = HashMap::new();
        headers.insert(
            "authorization".to_string(),
            "AWS4-HMAC-SHA256 Credential=AKIAIOSFODNN7EXAMPLE/20130524/us-east-1/s3/aws4_request, Signature=abc123, SignedHeaders=host;range;x-amz-date".to_string() // #gitleaks:allow
        );
        assert!(is_range_signed(&headers, "/bucket/key"));
    }

    #[test]
    fn test_is_aws_sigv4_signed() {
        let mut headers = HashMap::new();

        // Test with full valid AWS4-HMAC-SHA256 signature
        headers.insert(
            "authorization".to_string(),
            "AWS4-HMAC-SHA256 Credential=AKIAIOSFODNN7EXAMPLE/20130524/us-east-1/s3/aws4_request, SignedHeaders=host;x-amz-date, Signature=abc123" // #gitleaks:allow
                .to_string(),
        );
        assert!(is_aws_sigv4_signed(&headers));

        // Test with uppercase header name
        headers.clear();
        headers.insert(
            "Authorization".to_string(),
            "AWS4-HMAC-SHA256 Credential=AKIAIOSFODNN7EXAMPLE/20130524/us-east-1/s3/aws4_request, SignedHeaders=host;x-amz-date, Signature=abc123" // #gitleaks:allow
                .to_string(),
        );
        assert!(is_aws_sigv4_signed(&headers));

        // Test without signature
        headers.clear();
        assert!(!is_aws_sigv4_signed(&headers));

        // Test with different auth type
        headers.insert("authorization".to_string(), "Bearer token123".to_string());
        assert!(!is_aws_sigv4_signed(&headers));

        // Test with algorithm substring but missing components (Req 12.3)
        headers.clear();
        headers.insert(
            "authorization".to_string(),
            "AWS4-HMAC-SHA256 Credential=AKIAIOSFODNN7EXAMPLE/20130524/us-east-1/s3/aws4_request" // #gitleaks:allow
                .to_string(),
        );
        assert!(!is_aws_sigv4_signed(&headers));

        // Test with algorithm substring embedded in random text (Req 12.1)
        headers.clear();
        headers.insert(
            "authorization".to_string(),
            "something AWS4-HMAC-SHA256 Credential=x, SignedHeaders=host, Signature=abc"
                .to_string(),
        );
        assert!(!is_aws_sigv4_signed(&headers));
    }

    #[test]
    fn test_is_aws_sigv4_signed_accepts_sigv4a() {
        // SigV4A (AWS4-ECDSA-P256-SHA256) is used by default for MRAP requests.
        // The algorithm string differs from classic SigV4 but the rest of the
        // Authorization header follows the same Credential/SignedHeaders/Signature format.
        let mut headers = HashMap::new();
        headers.insert(
            "authorization".to_string(),
            "AWS4-ECDSA-P256-SHA256 Credential=AKIAIOSFODNN7EXAMPLE/20250101/us-east-1/s3/aws4_request, \
             SignedHeaders=host;x-amz-content-sha256;x-amz-date;x-amz-region-set, \
             Signature=abcdef1234567890" // #gitleaks:allow
                .to_string(),
        );
        assert!(is_aws_sigv4_signed(&headers));
    }

    #[test]
    fn test_is_range_signed_with_sigv4a_range_signed() {
        // Range in SignedHeaders under a SigV4A Authorization header should still be detected.
        let mut headers = HashMap::new();
        headers.insert(
            "authorization".to_string(),
            "AWS4-ECDSA-P256-SHA256 Credential=AKIAIOSFODNN7EXAMPLE/20250101/us-east-1/s3/aws4_request, \
             SignedHeaders=host;range;x-amz-content-sha256;x-amz-date;x-amz-region-set, \
             Signature=abcdef1234567890" // #gitleaks:allow
                .to_string(),
        );
        assert!(is_range_signed(&headers, "/bucket/key"));
    }

    #[test]
    fn test_is_range_signed_with_sigv4a_range_not_signed() {
        let mut headers = HashMap::new();
        headers.insert(
            "authorization".to_string(),
            "AWS4-ECDSA-P256-SHA256 Credential=AKIAIOSFODNN7EXAMPLE/20250101/us-east-1/s3/aws4_request, \
             SignedHeaders=host;x-amz-content-sha256;x-amz-date;x-amz-region-set, \
             Signature=abcdef1234567890" // #gitleaks:allow
                .to_string(),
        );
        assert!(!is_range_signed(&headers, "/bucket/key"));
    }

    #[test]
    fn test_is_sigv4_algorithm_helper() {
        // Full valid SigV4 header
        assert!(is_sigv4_algorithm(
            "AWS4-HMAC-SHA256 Credential=AKIAIOSFODNN7EXAMPLE/20130524/us-east-1/s3/aws4_request, SignedHeaders=host;x-amz-date, Signature=abc123" // #gitleaks:allow
        ));
        // Full valid SigV4A header
        assert!(is_sigv4_algorithm(
            "AWS4-ECDSA-P256-SHA256 Credential=AKIAIOSFODNN7EXAMPLE/20250101/us-east-1/s3/aws4_request, SignedHeaders=host;x-amz-date, Signature=abc123" // #gitleaks:allow
        ));
        // Not SigV4 at all
        assert!(!is_sigv4_algorithm("Bearer token"));
        assert!(!is_sigv4_algorithm(""));
        // Guard against partial/misspelled algorithms
        assert!(!is_sigv4_algorithm("AWS4-ECDSA Credential=..."));
        // Algorithm present but not at start (substring match should fail)
        assert!(!is_sigv4_algorithm(
            "Basic AWS4-HMAC-SHA256 Credential=x, SignedHeaders=host, Signature=abc"
        ));
        // Algorithm at start but missing required components
        assert!(!is_sigv4_algorithm("AWS4-HMAC-SHA256 Credential=x"));
        assert!(!is_sigv4_algorithm(
            "AWS4-HMAC-SHA256 Credential=x, SignedHeaders=host"
        ));
        assert!(!is_sigv4_algorithm(
            "AWS4-HMAC-SHA256 Credential=x, Signature=abc"
        ));
        assert!(!is_sigv4_algorithm(
            "AWS4-HMAC-SHA256 SignedHeaders=host, Signature=abc"
        ));
        // Algorithm without trailing space (should fail)
        assert!(!is_sigv4_algorithm(
            "AWS4-HMAC-SHA256Credential=x, SignedHeaders=host, Signature=abc"
        ));
    }

    #[test]
    fn test_find_header_end() {
        let response = b"HTTP/1.1 200 OK\r\nContent-Length: 5\r\n\r\nHello";
        assert_eq!(find_header_end(response), Some(34));

        let incomplete = b"HTTP/1.1 200 OK\r\nContent-Length: 5\r\n";
        assert_eq!(find_header_end(incomplete), None);
    }

    #[test]
    fn test_parse_status_code() {
        assert_eq!(
            parse_status_code("HTTP/1.1 200 OK").unwrap(),
            StatusCode::OK
        );
        assert_eq!(
            parse_status_code("HTTP/1.1 404 Not Found").unwrap(),
            StatusCode::NOT_FOUND
        );
        assert_eq!(
            parse_status_code("HTTP/1.1 500 Internal Server Error").unwrap(),
            StatusCode::INTERNAL_SERVER_ERROR
        );

        assert!(parse_status_code("Invalid").is_err());
        assert!(parse_status_code("HTTP/1.1").is_err());
    }

    #[test]
    fn test_decode_chunked_body() {
        // Test simple chunked response
        let chunked_data = b"5\r\nHello\r\n6\r\n World\r\n0\r\n\r\n";
        let result = decode_chunked_body(chunked_data).unwrap();
        assert_eq!(result, Bytes::from("Hello World"));

        // Test single chunk
        let chunked_data = b"C\r\nHello World!\r\n0\r\n\r\n";
        let result = decode_chunked_body(chunked_data).unwrap();
        assert_eq!(result, Bytes::from("Hello World!"));

        // Test hex chunk size (like 172 from the AWS response)
        let xml_content = b"<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n<InitiateMultipartUploadResult xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\"><Bucket>test</Bucket><Key>test</Key><UploadId>123</UploadId></InitiateMultipartUploadResult>";
        let chunk_size = format!("{:x}", xml_content.len());
        let mut chunked_data = Vec::new();
        chunked_data.extend_from_slice(chunk_size.as_bytes());
        chunked_data.extend_from_slice(b"\r\n");
        chunked_data.extend_from_slice(xml_content);
        chunked_data.extend_from_slice(b"\r\n0\r\n\r\n");

        let result = decode_chunked_body(&chunked_data).unwrap();
        assert_eq!(result, Bytes::from(xml_content.as_slice()));

        // Test empty body
        let chunked_data = b"0\r\n\r\n";
        let result = decode_chunked_body(chunked_data).unwrap();
        assert_eq!(result, Bytes::new());
    }

    #[test]
    fn a_chunked_body_without_the_zero_chunk_is_refused() {
        // Cut exactly after a chunk's trailing CRLF, and after a whole number of chunks.
        for cut in [
            &b"5\r\nHello\r\n"[..],
            &b"5\r\nHello\r\n6\r\n World\r\n"[..],
            &b""[..],
        ] {
            let result = decode_chunked_body_bounded(cut, &ChunkedDecodeConfig::default());
            assert_eq!(
                result,
                Err(ChunkedDecodeError::TruncatedBeforeTerminator),
                "body {:?} has no zero-size chunk",
                String::from_utf8_lossy(cut)
            );
        }
        // The same body with its terminator decodes.
        let whole = decode_chunked_body_bounded(
            b"5\r\nHello\r\n0\r\n\r\n",
            &ChunkedDecodeConfig::default(),
        );
        assert_eq!(whole, Ok(Bytes::from("Hello")));
    }
    #[test]
    fn a_chunked_response_with_no_body_bytes_is_refused_except_where_none_is_allowed() {
        let head = b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n".to_vec();
        assert!(parse_http_response(head.clone(), &hyper::Method::POST, "/b/k").is_err());
        assert!(parse_http_response(head, &hyper::Method::HEAD, "/b/k").is_ok());
        let no_content = b"HTTP/1.1 204 No Content\r\nTransfer-Encoding: chunked\r\n\r\n".to_vec();
        assert!(parse_http_response(no_content, &hyper::Method::DELETE, "/b/k").is_ok());
    }
    /// Serve one connection on loopback: read the request head, write `reply`, close.
    async fn replying_upstream(reply: &'static [u8]) -> UpstreamTransport {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            if let Ok((mut sock, _)) = listener.accept().await {
                let mut seen = Vec::new();
                let mut byte = [0u8; 1];
                while !seen.ends_with(b"\r\n\r\n") {
                    if sock.read(&mut byte).await.unwrap_or(0) == 0 {
                        return;
                    }
                    seen.push(byte[0]);
                }
                let _ = sock.write_all(reply).await;
            }
        });
        UpstreamTransport {
            ip: addr.ip(),
            port: addr.port(),
            tls: None,
            validated_endpoint: None,
            timeouts: UpstreamTimeouts::default(),
            response_ledger: None,
            health: None,
        }
    }
    async fn forward_empty_put(transport: &UpstreamTransport) -> Result<StatusCode> {
        forward_signed_request_streaming(
            &hyper::Method::PUT,
            &"/bucket/key".parse::<hyper::Uri>().unwrap(),
            &hyper::HeaderMap::new(),
            hyper::Version::HTTP_11,
            Full::new(Bytes::new()),
            "example.com",
            transport,
            None,
            100,
            None,
        )
        .await
        .map(|response| response.status())
    }
    /// Every way a forward can fail after its request was sent in full is marked as an
    /// unknown outcome, and keeps the wording the client-visible 502 and 504 bodies show.
    /// A failure before that (no connection) is not marked.
    #[tokio::test]
    async fn every_exit_after_the_request_was_sent_is_an_unknown_outcome() {
        let replies: [(&str, &'static [u8]); 4] = [
            ("closed without a byte", b""),
            ("closed inside the head", b"HTTP/1.1 200 OK\r\nContent-Le"),
            ("not a status line", b"garbage\r\n\r\n"),
            (
                "chunked body cut at a chunk boundary",
                b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n5\r\nHello\r\n",
            ),
        ];
        for (what, reply) in replies {
            let transport = replying_upstream(reply).await;
            let error = forward_empty_put(&transport).await.expect_err(what);
            assert!(
                write_outcome_unknown(&error),
                "{what}: a failure after the request was sent must be an unknown outcome: {error}"
            );
            assert!(
                error
                    .to_string()
                    .contains("request sent, outcome unknown: "),
                "{what}: the client-visible wording must be kept: {error}"
            );
        }
        // Nothing listens: the request was never sent. The socket is bound, never listening,
        // has no SO_REUSEADDR and is held to the end of the test, so no other test's listener
        // can be given the port and accept the connect this test needs refused.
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
        let transport = UpstreamTransport {
            ip: "127.0.0.1".parse().unwrap(),
            port,
            tls: None,
            validated_endpoint: None,
            timeouts: UpstreamTimeouts::default(),
            response_ledger: None,
            health: None,
        };
        let error = forward_empty_put(&transport)
            .await
            .expect_err("no connection");
        assert!(
            !write_outcome_unknown(&error),
            "a failure before the request was sent is not an unknown outcome: {error}"
        );
    }
    /// A response that arrives when the ledger is at its ceiling is still held in
    /// memory, so the ledger must show it: the figure and its peak cover every byte read.
    #[tokio::test]
    async fn a_response_that_arrives_at_the_ceiling_is_still_accounted() {
        let ledger = Arc::new(crate::inflight_ledger::InflightLedger::new(1000));
        let _held = ledger.try_reserve(900).expect("room for the held bytes");
        let mut buffer = ResponseBuffer::new(4096, Some(&ledger));
        let mut stream: &[u8] = &[b'x'; 300];
        let mut scratch = vec![0u8; 8192];
        let read = buffer
            .read_from(&mut stream, &mut scratch, "test")
            .await
            .unwrap();
        assert_eq!(read, 300);
        assert_eq!(
            ledger.reserved_bytes(),
            1200,
            "the 300 bytes held must be on the ledger beside the 900 already reserved"
        );
        assert_eq!(
            ledger.peak_reserved_bytes(),
            1200,
            "the peak must cover the bytes held"
        );
        drop(buffer);
        assert_eq!(
            ledger.reserved_bytes(),
            900,
            "dropping the buffer releases them"
        );
    }
    #[test]
    fn test_decode_chunked_body_bounded_chunk_too_large() {
        let config = ChunkedDecodeConfig {
            max_chunk_size: 10,
            max_total_decoded: 100,
        };
        // Declare a chunk of 20 bytes (exceeds max_chunk_size of 10)
        let chunked_data = b"14\r\n01234567890123456789\r\n0\r\n\r\n";
        let result = decode_chunked_body_bounded(chunked_data, &config);
        assert_eq!(
            result,
            Err(ChunkedDecodeError::ChunkTooLarge {
                declared: 20,
                max: 10
            })
        );
    }

    #[test]
    fn test_decode_chunked_body_bounded_body_too_large() {
        let config = ChunkedDecodeConfig {
            max_chunk_size: 100,
            max_total_decoded: 15,
        };
        // Two chunks of 10 bytes each = 20 total, exceeds max_total_decoded of 15
        let chunked_data = b"a\r\n0123456789\r\na\r\n0123456789\r\n0\r\n\r\n";
        let result = decode_chunked_body_bounded(chunked_data, &config);
        assert_eq!(
            result,
            Err(ChunkedDecodeError::BodyTooLarge {
                accumulated: 20,
                max: 15
            })
        );
    }

    #[test]
    fn test_decode_chunked_body_bounded_truncated_before_terminator() {
        let config = ChunkedDecodeConfig::default();
        // Data ends without a zero-size terminator chunk
        let chunked_data = b"5\r\nHello\r\n6\r\n World";
        let result = decode_chunked_body_bounded(chunked_data, &config);
        assert_eq!(result, Err(ChunkedDecodeError::TruncatedBeforeTerminator));
    }

    #[test]
    fn test_decode_chunked_body_bounded_malformed_chunk_size() {
        let config = ChunkedDecodeConfig::default();
        // "ZZ" is not valid hex
        let chunked_data = b"ZZ\r\nHello\r\n0\r\n\r\n";
        let result = decode_chunked_body_bounded(chunked_data, &config);
        assert_eq!(
            result,
            Err(ChunkedDecodeError::MalformedChunkSize("ZZ".to_string()))
        );
    }

    #[test]
    fn test_decode_chunked_body_bounded_success_within_limits() {
        let config = ChunkedDecodeConfig {
            max_chunk_size: 100,
            max_total_decoded: 100,
        };
        let chunked_data = b"5\r\nHello\r\n6\r\n World\r\n0\r\n\r\n";
        let result = decode_chunked_body_bounded(chunked_data, &config).unwrap();
        assert_eq!(result, Bytes::from("Hello World"));
    }

    #[test]
    fn test_decode_chunked_body_bounded_missing_crlf_after_data() {
        let config = ChunkedDecodeConfig::default();
        // Chunk data not followed by \r\n
        let chunked_data = b"5\r\nHello5\r\nWorld\r\n0\r\n\r\n";
        let result = decode_chunked_body_bounded(chunked_data, &config);
        assert_eq!(result, Err(ChunkedDecodeError::TruncatedBeforeTerminator));
    }

    #[test]
    fn test_find_crlf() {
        assert_eq!(find_crlf(b"Hello\r\nWorld"), Some(5));
        assert_eq!(find_crlf(b"\r\n"), Some(0));
        assert_eq!(find_crlf(b"No CRLF here"), None);
        assert_eq!(find_crlf(b"Multiple\r\nCRLF\r\nHere"), Some(8));
    }

    #[tokio::test]
    async fn test_streaming_cap_rejects_declared_length_above_s3_limit_before_connecting() {
        // Requirement 4.3 / 2.6: a declared length above S3's 5 GiB single-part
        // PUT and UploadPart maximum is rejected before any upstream connection.
        let mut headers = hyper::HeaderMap::new();
        let oversized_length = STREAMED_BODY_CAP + 1;
        headers.insert(
            "content-length",
            oversized_length.to_string().parse().unwrap(),
        );

        let transport = UpstreamTransport {
            ip: "127.0.0.1".parse().unwrap(),
            port: 1,
            tls: None,
            validated_endpoint: None,
            timeouts: UpstreamTimeouts::default(),
            response_ledger: None,
            health: None,
        };

        let result = forward_signed_request_streaming(
            &hyper::Method::PUT,
            &"/bucket/key".parse::<hyper::Uri>().unwrap(),
            &headers,
            hyper::Version::HTTP_11,
            Full::new(Bytes::new()),
            "example.com",
            &transport,
            None,
            STREAMED_BODY_CAP,
            None,
        )
        .await;

        match result {
            Err(ProxyError::RequestBodyTooLarge {
                content_length,
                max_bytes,
            }) => {
                assert_eq!(content_length, Some(oversized_length));
                assert_eq!(max_bytes, STREAMED_BODY_CAP);
            }
            Err(e) => panic!("expected RequestBodyTooLarge, got error: {}", e),
            Ok(_) => panic!("expected RequestBodyTooLarge, got Ok response"),
        }
    }

    #[tokio::test]
    async fn test_streaming_cap_rejects_oversized_body_midstream() {
        // Req 8.2/8.3: with no declared `Content-Length`, the running byte counter
        // trips the cap mid-stream and fails with the same `RequestBodyTooLarge`
        // behaviour, without buffering the whole body. A mock upstream accepts the
        // connection (so the header write succeeds) and drains bytes; the function
        // fails on the first oversized data frame before forwarding it.
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();

        tokio::spawn(async move {
            if let Ok((mut sock, _)) = listener.accept().await {
                let mut buf = [0u8; 1024];
                loop {
                    match sock.read(&mut buf).await {
                        Ok(0) | Err(_) => break,
                        Ok(_) => continue,
                    }
                }
            }
        });

        let transport = UpstreamTransport {
            ip: addr.ip(),
            port: addr.port(),
            tls: None,
            validated_endpoint: None,
            timeouts: UpstreamTimeouts::default(),
            response_ledger: None,
            health: None,
        };

        // 200-byte body, cap 100, no Content-Length header → first frame trips.
        let body = Full::new(Bytes::from(vec![b'x'; 200]));

        let result = forward_signed_request_streaming(
            &hyper::Method::PUT,
            &"/bucket/key".parse::<hyper::Uri>().unwrap(),
            &hyper::HeaderMap::new(),
            hyper::Version::HTTP_11,
            body,
            "example.com",
            &transport,
            None,
            100,
            None,
        )
        .await;

        match result {
            Err(ProxyError::RequestBodyTooLarge {
                content_length,
                max_bytes,
            }) => {
                assert_eq!(content_length, None);
                assert_eq!(max_bytes, 100);
            }
            Err(e) => panic!("expected RequestBodyTooLarge, got error: {}", e),
            Ok(_) => panic!("expected RequestBodyTooLarge, got Ok response"),
        }
    }

    /// Drive `body` through a loopback HTTP/1 connection to obtain a real
    /// `Request<Incoming>`. The returned sender keeps the server connection alive
    /// until the consumer has drained the body; otherwise a multi-megabyte test body
    /// can stop yielding when the service returns.
    async fn incoming_request(
        body: Vec<u8>,
    ) -> (
        Request<hyper::body::Incoming>,
        tokio::sync::oneshot::Sender<()>,
    ) {
        incoming_request_with_details("PUT", "/bucket/key?part=1", None, body).await
    }

    /// Construct a real inbound request with a caller-selected method, target, and
    /// Content-Type so streaming tests exercise the same `Incoming` body the proxy
    /// receives from a client connection.
    async fn incoming_request_with_details(
        method: &str,
        path_and_query: &str,
        content_type: Option<&str>,
        body: Vec<u8>,
    ) -> (
        Request<hyper::body::Incoming>,
        tokio::sync::oneshot::Sender<()>,
    ) {
        use hyper::server::conn::http1;
        use hyper::service::service_fn;
        use hyper_util::rt::TokioIo;
        use std::convert::Infallible;
        use tokio::sync::oneshot;

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let (request_tx, request_rx) = oneshot::channel::<Request<hyper::body::Incoming>>();
        let request_tx = std::sync::Arc::new(std::sync::Mutex::new(Some(request_tx)));
        let (done_tx, done_rx) = oneshot::channel::<()>();
        let done_rx = std::sync::Arc::new(std::sync::Mutex::new(Some(done_rx)));

        tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let request_tx = request_tx.clone();
            let service = service_fn(move |request: Request<hyper::body::Incoming>| {
                if let Some(sender) = request_tx.lock().unwrap().take() {
                    let _ = sender.send(request);
                }
                let done = done_rx.lock().unwrap().take();
                async move {
                    if let Some(done) = done {
                        let _ = done.await;
                    }
                    Ok::<_, Infallible>(
                        Response::builder()
                            .status(StatusCode::OK)
                            .body(Full::new(Bytes::new()))
                            .unwrap(),
                    )
                }
            });
            let _ = http1::Builder::new()
                .serve_connection(TokioIo::new(stream), service)
                .await;
        });

        let content_length = body.len();
        let method: hyper::Method = method.parse().expect("test HTTP method must be valid");
        let path_and_query = path_and_query.to_owned();
        let content_type = content_type.map(str::to_owned);
        tokio::spawn(async move {
            use hyper_util::client::legacy::Client;
            use hyper_util::rt::TokioExecutor;

            let client = Client::builder(TokioExecutor::new()).build_http::<Full<Bytes>>();
            let mut request_builder = Request::builder()
                .method(method)
                .uri(format!("http://{address}{path_and_query}"))
                .header("content-length", content_length.to_string());
            if let Some(content_type) = content_type {
                request_builder = request_builder.header("content-type", content_type);
            }
            let request = request_builder.body(Full::new(Bytes::from(body))).unwrap();
            let _ = client.request(request).await;
        });

        (request_rx.await.unwrap(), done_tx)
    }

    #[tokio::test]
    async fn streaming_verbatim_forward_handles_body_larger_than_buffering_thresholds() {
        // Task 4: a forward-only caller must pass a body well beyond the historical
        // 8 MiB allocation clamp without materializing it in the wrapper. Keep the
        // Incoming connection alive until the stream has reached the mock upstream.
        const BODY_SIZE: usize = 16 * 1024 * 1024;
        let payload: Vec<u8> = (0..BODY_SIZE).map(|index| (index % 251) as u8).collect();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let upstream = tokio::spawn(capture_upstream_body(listener, payload.len()));
        let (request, _connection_keepalive) = incoming_request(payload.clone()).await;

        let transport = UpstreamTransport {
            ip: address.ip(),
            port: address.port(),
            tls: None,
            validated_endpoint: None,
            timeouts: UpstreamTimeouts::default(),
            response_ledger: None,
            health: None,
        };
        let response = tokio::time::timeout(
            std::time::Duration::from_secs(30),
            forward_signed_request_streaming_verbatim(
                request,
                "example.com",
                &transport,
                None,
                BODY_SIZE as u64,
            ),
        )
        .await
        .expect("forward-only streaming must not stall on a multi-megabyte body")
        .expect("forward-only streaming must succeed");

        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(upstream.await.unwrap(), payload);
    }

    #[tokio::test]
    async fn streaming_verbatim_forward_posts_multipart_upload_without_a_cache_tee() {
        // Task 5a / Validates: Requirements 2.5a. A POST object upload is a
        // multipart/form-data envelope, so the forward-only helper must send it
        // verbatim while `tee = None` ensures those envelope bytes cannot become a
        // write-cache entry. The 204 is the mocked direct-S3 result; the proxied
        // path must return that same upstream status.
        let boundary = "----s3-proxy-test-boundary";
        let payload = format!(
            "--{boundary}\r\nContent-Disposition: form-data; name=\"key\"\r\n\r\npost-object\r\n--{boundary}\r\nContent-Disposition: form-data; name=\"file\"; filename=\"upload.txt\"\r\nContent-Type: text/plain\r\n\r\nobject bytes from browser form\r\n--{boundary}--\r\n"
        )
        .into_bytes();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let upstream = tokio::spawn(capture_upstream_body_with_status(
            listener,
            payload.len(),
            "204 No Content",
        ));
        let (request, _connection_keepalive) = incoming_request_with_details(
            "POST",
            "/bucket?uploads=browser-form",
            Some(&format!("multipart/form-data; boundary={boundary}")),
            payload.clone(),
        )
        .await;

        let transport = UpstreamTransport {
            ip: address.ip(),
            port: address.port(),
            tls: None,
            validated_endpoint: None,
            timeouts: UpstreamTimeouts::default(),
            response_ledger: None,
            health: None,
        };
        let response = forward_signed_request_streaming_verbatim(
            request,
            "example.com",
            &transport,
            None,
            payload.len() as u64,
        )
        .await
        .expect("POST object upload must stream to S3");

        assert_eq!(response.status(), StatusCode::NO_CONTENT);
        assert_eq!(upstream.await.unwrap(), payload);
    }

    /// Mock upstream: accept one connection, read the request line + headers (up to
    /// the `\r\n\r\n` terminator), then read exactly `body_len` body bytes, capture
    /// them, send a minimal `200 OK`, and return the captured body so the test can
    /// assert verbatim forwarding. Reading the whole body before responding mirrors
    /// a real upstream draining the request.
    async fn capture_upstream_body(listener: tokio::net::TcpListener, body_len: usize) -> Vec<u8> {
        capture_upstream_body_with_status(listener, body_len, "200 OK").await
    }

    async fn capture_upstream_body_with_status(
        listener: tokio::net::TcpListener,
        body_len: usize,
        status: &str,
    ) -> Vec<u8> {
        let (mut sock, _) = listener.accept().await.unwrap();
        let mut buf = Vec::new();
        let mut tmp = [0u8; 4096];

        // Read until end-of-headers.
        let header_end = loop {
            let n = sock.read(&mut tmp).await.unwrap();
            if n == 0 {
                return Vec::new();
            }
            buf.extend_from_slice(&tmp[..n]);
            if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
                break pos + 4;
            }
        };

        // Anything past the header terminator is the start of the body; keep reading
        // until we have the full body.
        let mut body = buf[header_end..].to_vec();
        while body.len() < body_len {
            let n = sock.read(&mut tmp).await.unwrap();
            if n == 0 {
                break;
            }
            body.extend_from_slice(&tmp[..n]);
        }

        let response = format!("HTTP/1.1 {status}\r\nContent-Length: 0\r\n\r\n");
        let _ = sock.write_all(response.as_bytes()).await;
        let _ = sock.flush().await;
        body
    }

    #[tokio::test]
    async fn streaming_verbatim_forward_preserves_presigned_put_query() {
        // Task 5 regression: the former unsigned PUT reconstruction omitted this
        // query string, dropping X-Amz-Signature and producing S3 AccessDenied.
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let upstream = tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut request = Vec::new();
            let mut buffer = [0u8; 1024];
            loop {
                let bytes_read = socket.read(&mut buffer).await.unwrap();
                assert!(bytes_read > 0, "upstream received an incomplete request");
                request.extend_from_slice(&buffer[..bytes_read]);
                if request.windows(4).any(|window| window == b"\r\n\r\n") {
                    break;
                }
            }
            socket
                .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n")
                .await
                .unwrap();
            String::from_utf8(request)
                .unwrap()
                .lines()
                .next()
                .unwrap()
                .to_owned()
        });

        let transport = UpstreamTransport {
            ip: address.ip(),
            port: address.port(),
            tls: None,
            validated_endpoint: None,
            timeouts: UpstreamTimeouts::default(),
            response_ledger: None,
            health: None,
        };
        let uri = "/bucket/object?X-Amz-Algorithm=AWS4-HMAC-SHA256&X-Amz-Signature=signature";
        let response = forward_signed_request_streaming(
            &hyper::Method::PUT,
            &uri.parse::<hyper::Uri>().unwrap(),
            &hyper::HeaderMap::new(),
            hyper::Version::HTTP_11,
            Full::new(Bytes::from_static(b"payload")),
            "example.com",
            &transport,
            None,
            u64::MAX,
            None,
        )
        .await
        .expect("presigned PUT must forward successfully");

        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(
            upstream.await.unwrap(),
            format!("PUT {} HTTP/1.1", uri),
            "the upstream request line must retain every presigning parameter"
        );
    }

    /// Forward one PUT through the streaming serializer with the given client headers and
    /// return the lowercase header lines the mock upstream received.
    async fn streamed_header_lines(uri: &str, client_headers: &[(&str, &str)]) -> Vec<String> {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let upstream = tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut request = Vec::new();
            let mut buffer = [0u8; 1024];
            loop {
                let n = socket.read(&mut buffer).await.unwrap();
                assert!(n > 0, "upstream received an incomplete request");
                request.extend_from_slice(&buffer[..n]);
                if request.windows(4).any(|w| w == b"\r\n\r\n") {
                    break;
                }
            }
            socket
                .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n")
                .await
                .unwrap();
            String::from_utf8(request)
                .unwrap()
                .lines()
                .skip(1)
                .take_while(|l| !l.is_empty())
                .map(|l| l.to_ascii_lowercase())
                .collect::<Vec<_>>()
        });
        let transport = UpstreamTransport {
            ip: address.ip(),
            port: address.port(),
            tls: None,
            validated_endpoint: None,
            timeouts: UpstreamTimeouts::default(),
            response_ledger: None,
            health: None,
        };
        let mut headers = hyper::HeaderMap::new();
        for (k, v) in client_headers {
            headers.append(
                hyper::header::HeaderName::from_bytes(k.as_bytes()).unwrap(),
                hyper::header::HeaderValue::from_str(v).unwrap(),
            );
        }
        forward_signed_request_streaming(
            &hyper::Method::PUT,
            &uri.parse::<hyper::Uri>().unwrap(),
            &headers,
            hyper::Version::HTTP_11,
            Full::new(Bytes::from_static(b"payload")),
            "example.com",
            &transport,
            None,
            u64::MAX,
            None,
        )
        .await
        .expect("forward must succeed");
        upstream.await.unwrap()
    }

    #[tokio::test]
    async fn streaming_forward_via_signed_branch_leaves_signed_via_untouched() {
        let ours = format!("1.1 {}", via_pseudonym());

        // Authorization header signs `via`: forwarded byte-identical, ours not appended.
        let lines = streamed_header_lines(
            "/bucket/key",
            &[
                ("authorization", AUTH_SIGNING_VIA),
                ("via", "1.1 signed-value"),
            ],
        )
        .await;
        assert_eq!(
            lines
                .iter()
                .filter(|l| l.starts_with("via:"))
                .collect::<Vec<_>>(),
            vec!["via: 1.1 signed-value"]
        );

        // Presigned URL signs `via` in X-Amz-SignedHeaders: same.
        let lines = streamed_header_lines(
            "/bucket/key?X-Amz-SignedHeaders=host%3Bvia&X-Amz-Signature=s",
            &[("via", "1.1 signed-value")],
        )
        .await;
        assert_eq!(
            lines
                .iter()
                .filter(|l| l.starts_with("via:"))
                .collect::<Vec<_>>(),
            vec!["via: 1.1 signed-value"]
        );

        // Control: not signed, so ours is appended after the client's.
        let lines = streamed_header_lines(
            "/bucket/key",
            &[
                ("authorization", AUTH_NOT_SIGNING_VIA),
                ("via", "1.1 client"),
            ],
        )
        .await;
        assert_eq!(
            lines
                .iter()
                .filter(|l| l.starts_with("via:"))
                .collect::<Vec<_>>(),
            vec![&format!("via: 1.1 client, {}", ours)]
        );
    }

    /// Capture the exact request bytes written to the mock upstream. The caller
    /// supplies the expected body length so this handles the request-header/body
    /// coalescing that is normal on a loopback TCP connection.
    async fn capture_upstream_request(
        listener: tokio::net::TcpListener,
        body_len: usize,
    ) -> Vec<u8> {
        let (mut socket, _) = listener.accept().await.unwrap();
        let mut request = Vec::new();
        let mut buffer = [0u8; 4096];
        let header_end = loop {
            let bytes_read = socket.read(&mut buffer).await.unwrap();
            assert!(bytes_read > 0, "upstream received an incomplete request");
            request.extend_from_slice(&buffer[..bytes_read]);
            if let Some(position) = request.windows(4).position(|window| window == b"\r\n\r\n") {
                break position + 4;
            }
        };

        while request.len() - header_end < body_len {
            let bytes_read = socket.read(&mut buffer).await.unwrap();
            assert!(
                bytes_read > 0,
                "upstream received an incomplete request body"
            );
            request.extend_from_slice(&buffer[..bytes_read]);
        }

        socket
            .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n")
            .await
            .unwrap();
        request
    }

    #[tokio::test]
    async fn converted_forward_only_request_shapes_are_byte_identical() {
        // Task 8 / Validates: Requirements 2.2, 3.4.
        //
        // Every converted call site reaches the same streaming serializer. Cover the
        // concrete request shapes rather than only PUT: unsigned PUT (with or
        // without write caching), POST object upload, signed-PUT/UploadPart bypass,
        // CreateMultipartUpload, unsafe uploadId forwards, and AbortMultipartUpload.
        // The exact raw TCP request is the oracle: changing request-line query,
        // header order/casing/value, or a body byte makes this test fail before S3 can
        // report SignatureDoesNotMatch in production.
        let cases = [
            (
                "unsigned PUT and signed PUT bypass",
                "PUT",
                "/bucket/object?X-Amz-Signature=put-signature",
                b"put-body".as_slice(),
            ),
            (
                "unsigned POST object upload",
                "POST",
                "/bucket?uploads=browser-form",
                b"--form\r\nfile\r\n--form--\r\n".as_slice(),
            ),
            (
                "CreateMultipartUpload",
                "POST",
                "/bucket/object?uploads",
                b"".as_slice(),
            ),
            (
                "unsafe UploadPart forward",
                "PUT",
                "/bucket/object?partNumber=1&uploadId=../unsafe",
                b"part-body".as_slice(),
            ),
            (
                "unsafe CompleteMultipartUpload forward",
                "POST",
                "/bucket/object?uploadId=../unsafe",
                b"<CompleteMultipartUpload/>".as_slice(),
            ),
            (
                "unsafe AbortMultipartUpload forward",
                "DELETE",
                "/bucket/object?uploadId=../unsafe",
                b"".as_slice(),
            ),
            (
                "AbortMultipartUpload",
                "DELETE",
                "/bucket/object?uploadId=safe-upload-id",
                b"".as_slice(),
            ),
            (
                "SSE-C or write-cache-disabled signed PUT",
                "PUT",
                "/bucket/object?x-id=PutObject",
                b"sse-c-body".as_slice(),
            ),
        ];

        for (site, method, path_and_query, payload) in cases {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let address = listener.local_addr().unwrap();
            let upstream = tokio::spawn(capture_upstream_request(listener, payload.len()));

            let mut headers = hyper::HeaderMap::new();
            headers.append("x-amz-meta-first", "first".parse().unwrap());
            headers.append("content-type", "application/octet-stream".parse().unwrap());
            headers.append("x-amz-meta-second", "second".parse().unwrap());
            headers.append("content-length", payload.len().to_string().parse().unwrap());

            let expected_headers: Vec<u8> = headers
                .iter()
                .flat_map(|(name, value)| {
                    format!("{}: {}\r\n", name.as_str(), value.to_str().unwrap()).into_bytes()
                })
                // Loop detection appends this process's `Via` after the client's headers.
                .chain(format!("via: 1.1 {}\r\n", via_pseudonym()).into_bytes())
                .collect();
            let expected = [
                format!("{method} {path_and_query} HTTP/1.1\r\n").into_bytes(),
                expected_headers,
                b"\r\n".to_vec(),
                payload.to_vec(),
            ]
            .concat();

            let transport = UpstreamTransport {
                ip: address.ip(),
                port: address.port(),
                tls: None,
                validated_endpoint: None,
                timeouts: UpstreamTimeouts::default(),
                response_ledger: None,
                health: None,
            };
            let response = forward_signed_request_streaming(
                &method.parse().unwrap(),
                &path_and_query.parse::<hyper::Uri>().unwrap(),
                &headers,
                hyper::Version::HTTP_11,
                Full::new(Bytes::copy_from_slice(payload)),
                "example.com",
                &transport,
                None,
                u64::MAX,
                None,
            )
            .await
            .unwrap_or_else(|error| panic!("{site} forwarding failed: {error}"));

            assert_eq!(response.status(), StatusCode::OK, "{site} status");
            assert_eq!(upstream.await.unwrap(), expected, "{site} raw request");
        }
    }

    #[test]
    fn known_length_buffered_body_preallocates_at_one_times_body_size() {
        // Task 8 / Validates: Requirement 5.3. A known-length buffered body now
        // allocates exactly its bounded length (1.0x). This fails against the former
        // 8 MiB clamp: a 32 MiB body began at 8 MiB and had to grow through doubling
        // reallocations, which measured at 1.67x peak RSS on the fleet.
        const BODY_SIZE: u64 = 32 * 1024 * 1024;
        let capacity = buffered_body_initial_capacity(Some(BODY_SIZE), BODY_SIZE);
        assert_eq!(capacity as u64, BODY_SIZE);
        assert!(
            capacity as u64 <= BODY_SIZE,
            "known-length allocation must stay at or below 1.0x the body size"
        );
    }

    #[tokio::test]
    async fn test_tee_closed_channel_keeps_forwarding() {
        // Req 7.1/7.3: when the cache tee channel is closed (the background cache task
        // is gone), the forward loop drops the tee and keeps streaming the original
        // bytes to the upstream verbatim — a dead cache never fails an upload the
        // upstream would accept.
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();

        let payload = Bytes::from(vec![b'z'; 4096]);
        let payload_len = payload.len();
        let upstream = tokio::spawn(capture_upstream_body(listener, payload_len));

        // Bounded tee channel whose receiver is dropped immediately → every send sees
        // `Closed`.
        let (tee_tx, tee_rx) = mpsc::channel::<Bytes>(4);
        drop(tee_rx);

        let transport = UpstreamTransport {
            ip: addr.ip(),
            port: addr.port(),
            tls: None,
            validated_endpoint: None,
            timeouts: UpstreamTimeouts::default(),
            response_ledger: None,
            health: None,
        };

        let result = forward_signed_request_streaming(
            &hyper::Method::PUT,
            &"/bucket/key".parse::<hyper::Uri>().unwrap(),
            &hyper::HeaderMap::new(),
            hyper::Version::HTTP_11,
            Full::new(payload.clone()),
            "example.com",
            &transport,
            None,
            u64::MAX,
            Some(tee_tx),
        )
        .await;

        assert!(
            result.is_ok(),
            "closed cache tee must not fail the upload: {:?}",
            result.err().map(|e| e.to_string())
        );

        let forwarded = upstream.await.unwrap();
        assert_eq!(
            forwarded.len(),
            payload_len,
            "upstream must receive the full body even when the tee is closed"
        );
        assert_eq!(
            forwarded,
            payload.to_vec(),
            "upstream bytes must be verbatim regardless of tee state"
        );
    }

    #[tokio::test]
    async fn test_tee_full_channel_backpressures_then_forwards() {
        // Req 2.2/2.3: with a small bounded channel and a slow cache consumer, the
        // forward loop hits `Full` and switches to an awaited `send` (bounded
        // backpressure) rather than buffering an unbounded queue. Every forwarded
        // frame still reaches both the upstream (verbatim) and the tee (in order).
        //
        // Also asserts the process-wide backpressure counters (cache-eviction-at-scale
        // Requirement 18.4): a >= delta per `testing.md` § "Never assert an exact
        // delta on a process-global counter", since other tests in this binary can
        // concurrently increment the same atomics.
        use futures::stream;
        use http_body_util::StreamBody;
        use hyper::body::Frame;

        let events_before = tee_backpressure_events_total_put();
        let wait_ms_before = tee_backpressure_wait_ms_total_put();

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();

        // Multi-frame body so the channel can fill (capacity 1).
        let frames: Vec<Bytes> = vec![
            Bytes::from(vec![b'a'; 1024]),
            Bytes::from(vec![b'b'; 1024]),
            Bytes::from(vec![b'c'; 1024]),
            Bytes::from(vec![b'd'; 1024]),
        ];
        let expected: Vec<u8> = frames.iter().flat_map(|f| f.to_vec()).collect();
        let expected_len = expected.len();

        let upstream = tokio::spawn(capture_upstream_body(listener, expected_len));

        let stream_frames: Vec<std::result::Result<Frame<Bytes>, std::io::Error>> =
            frames.iter().cloned().map(|b| Ok(Frame::data(b))).collect();
        let body = StreamBody::new(stream::iter(stream_frames));

        // Capacity-1 channel; a deliberately slow consumer forces the sender to block
        // on `send().await` after the first queued frame.
        let (tee_tx, mut tee_rx) = mpsc::channel::<Bytes>(1);
        let consumer = tokio::spawn(async move {
            let mut received = Vec::new();
            while let Some(b) = tee_rx.recv().await {
                tokio::time::sleep(std::time::Duration::from_millis(5)).await;
                received.extend_from_slice(&b);
            }
            received
        });

        let transport = UpstreamTransport {
            ip: addr.ip(),
            port: addr.port(),
            tls: None,
            validated_endpoint: None,
            timeouts: UpstreamTimeouts::default(),
            response_ledger: None,
            health: None,
        };

        let result = forward_signed_request_streaming(
            &hyper::Method::PUT,
            &"/bucket/key".parse::<hyper::Uri>().unwrap(),
            &hyper::HeaderMap::new(),
            hyper::Version::HTTP_11,
            body,
            "example.com",
            &transport,
            None,
            u64::MAX,
            Some(tee_tx),
        )
        .await;

        assert!(
            result.is_ok(),
            "streamed upload should succeed: {:?}",
            result.err().map(|e| e.to_string())
        );

        let forwarded = upstream.await.unwrap();
        let teed = consumer.await.unwrap();

        assert_eq!(
            forwarded, expected,
            "upstream must receive every byte verbatim"
        );
        assert_eq!(
            teed, expected,
            "the tee must receive every forwarded byte in order under backpressure"
        );

        let events_after = tee_backpressure_events_total_put();
        let wait_ms_after = tee_backpressure_wait_ms_total_put();
        assert!(
            events_after > events_before,
            "expected genuine backpressure with a 1-capacity channel and a slow \
             consumer, but tee_backpressure_events_total_put did not move: \
             before={events_before} after={events_after}"
        );
        assert!(
            wait_ms_after >= wait_ms_before,
            "tee_backpressure_wait_ms_total_put must be monotonic: \
             before={wait_ms_before} after={wait_ms_after}"
        );
    }

    #[tokio::test]
    async fn test_tee_closes_midstream_keeps_forwarding() {
        // Req 7.1/7.3 (cache-failure isolation, Task 4.2): when the cache task bails
        // *mid-drain* — e.g. a disk-full sink write error or an aws-chunked decode
        // error, both of which call `tee_rx.close()` in `run_streaming_cache_write`
        // — the forward loop must see `Closed`, drop the tee, and keep streaming the
        // remaining body to the upstream verbatim. This complements
        // `test_tee_closed_channel_keeps_forwarding` (which closes the channel
        // *before* any frame is sent) by closing it partway through the stream,
        // matching the real mid-stream-failure timing.
        use futures::stream;
        use http_body_util::StreamBody;
        use hyper::body::Frame;

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();

        // Eight frames so the channel (capacity 1) is mid-stream when it closes.
        let frames: Vec<Bytes> = (0..8u8)
            .map(|i| Bytes::from(vec![b'a' + i; 1024]))
            .collect();
        let expected: Vec<u8> = frames.iter().flat_map(|f| f.to_vec()).collect();
        let expected_len = expected.len();

        let upstream = tokio::spawn(capture_upstream_body(listener, expected_len));

        let stream_frames: Vec<std::result::Result<Frame<Bytes>, std::io::Error>> =
            frames.iter().cloned().map(|b| Ok(Frame::data(b))).collect();
        let body = StreamBody::new(stream::iter(stream_frames));

        // Capacity-1 channel; the consumer drains two frames, then `close()`s the
        // receiver and stops — exactly what the cache task does when it discards the
        // sink and abandons the tee mid-stream.
        let (tee_tx, mut tee_rx) = mpsc::channel::<Bytes>(1);
        let consumer = tokio::spawn(async move {
            let mut drained = 0usize;
            while let Some(_b) = tee_rx.recv().await {
                drained += 1;
                if drained == 2 {
                    tee_rx.close();
                    break;
                }
            }
            drained
        });

        let transport = UpstreamTransport {
            ip: addr.ip(),
            port: addr.port(),
            tls: None,
            validated_endpoint: None,
            timeouts: UpstreamTimeouts::default(),
            response_ledger: None,
            health: None,
        };

        let result = forward_signed_request_streaming(
            &hyper::Method::PUT,
            &"/bucket/key".parse::<hyper::Uri>().unwrap(),
            &hyper::HeaderMap::new(),
            hyper::Version::HTTP_11,
            body,
            "example.com",
            &transport,
            None,
            u64::MAX,
            Some(tee_tx),
        )
        .await;

        assert!(
            result.is_ok(),
            "a tee that closes mid-stream must not fail the upload: {:?}",
            result.err().map(|e| e.to_string())
        );

        let forwarded = upstream.await.unwrap();
        let _ = consumer.await.unwrap();

        assert_eq!(
            forwarded.len(),
            expected_len,
            "upstream must receive the full body even after the tee closes mid-stream"
        );
        assert_eq!(
            forwarded, expected,
            "upstream bytes must be verbatim regardless of when the tee closes"
        );
    }

    /// **Feature: streaming-write-path, Property 1: Verbatim forwarding**
    /// **Validates: Requirements 4.1, 10.2**
    ///
    /// For arbitrary client body bytes split into an arbitrary sequence of frames,
    /// the concatenation of bytes received by the (mock plaintext) upstream equals
    /// the original client body bytes exactly. The cache branch's decoding never
    /// affects the upstream-bound bytes, so this drives the forward with
    /// `tee = None` and `cap = u64::MAX` and asserts the upstream sees the body
    /// verbatim regardless of how the client framed it.
    ///
    /// Reuses the loopback-TCP mock upstream (`capture_upstream_body`) and a
    /// `StreamBody` of `Frame::data(...)` chunks, mirroring
    /// `test_tee_full_channel_backpressures_then_forwards`. quickcheck is
    /// synchronous, so each case drives the async forward via a per-case tokio
    /// runtime (`Runtime::block_on`). Body size is bounded for speed since every
    /// case spins a real loopback listener.
    #[quickcheck_macros::quickcheck]
    fn prop_verbatim_forwarding_arbitrary_frame_splits(
        frames: Vec<Vec<u8>>,
    ) -> quickcheck::TestResult {
        use futures::stream;
        use http_body_util::StreamBody;
        use hyper::body::Frame;

        // Bound the body: each case opens a loopback TCP listener and builds a
        // tokio runtime, so keep arbitrary inputs small for test speed.
        let total: usize = frames.iter().map(|f| f.len()).sum();
        if frames.len() > 32 || total > 32 * 1024 {
            return quickcheck::TestResult::discard();
        }

        // The verbatim oracle: concatenation of every frame, in order.
        let expected: Vec<u8> = frames.iter().flatten().copied().collect();
        let expected_len = expected.len();

        let rt = tokio::runtime::Runtime::new().unwrap();
        let forwarded = rt.block_on(async move {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap();
            let upstream = tokio::spawn(capture_upstream_body(listener, expected_len));

            let stream_frames: Vec<std::result::Result<Frame<Bytes>, std::io::Error>> = frames
                .iter()
                .cloned()
                .map(|f| Ok(Frame::data(Bytes::from(f))))
                .collect();
            let body = StreamBody::new(stream::iter(stream_frames));

            let transport = UpstreamTransport {
                ip: addr.ip(),
                port: addr.port(),
                tls: None,
                validated_endpoint: None,
                timeouts: UpstreamTimeouts::default(),
                response_ledger: None,
                health: None,
            };

            let result = forward_signed_request_streaming(
                &hyper::Method::PUT,
                &"/bucket/key".parse::<hyper::Uri>().unwrap(),
                &hyper::HeaderMap::new(),
                hyper::Version::HTTP_11,
                body,
                "example.com",
                &transport,
                None,
                u64::MAX,
                None,
            )
            .await;
            assert!(
                result.is_ok(),
                "streamed upload should succeed: {:?}",
                result.err().map(|e| e.to_string())
            );
            upstream.await.unwrap()
        });

        quickcheck::TestResult::from_bool(forwarded == expected)
    }

    /// Mock **slow** upstream for the bounded-memory test (Task 4.3). Accept one
    /// connection, read the request line + headers (up to `\r\n\r\n`), then read
    /// exactly `body_len` body bytes in chunks with a small delay between reads —
    /// the delay makes the upstream slower than the client so the awaited
    /// `write_all` to the upstream exercises the primary backpressure path
    /// (Req 2.1). Sends a minimal `200 OK` once the body is fully drained and
    /// returns the number of body bytes read so the caller can assert the whole
    /// body was forwarded verbatim.
    async fn slow_drain_upstream(listener: tokio::net::TcpListener, body_len: usize) -> usize {
        let (mut sock, _) = listener.accept().await.unwrap();
        let mut buf = Vec::new();
        let mut tmp = vec![0u8; 64 * 1024];

        // Read until end-of-headers.
        let header_end = loop {
            let n = sock.read(&mut tmp).await.unwrap();
            if n == 0 {
                return 0;
            }
            buf.extend_from_slice(&tmp[..n]);
            if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
                break pos + 4;
            }
        };

        // Anything past the header terminator is the start of the body.
        let mut body_read = buf.len() - header_end;
        while body_read < body_len {
            // Drain slowly to keep the upstream the slower side (backpressure).
            tokio::time::sleep(std::time::Duration::from_micros(50)).await;
            let n = sock.read(&mut tmp).await.unwrap();
            if n == 0 {
                break;
            }
            body_read += n;
        }

        let _ = sock
            .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n")
            .await;
        let _ = sock.flush().await;
        body_read
    }

    /// Drive `forward_signed_request_streaming` for one object of `num_frames`
    /// `frame_size`-byte frames against the slow mock upstream, teeing to a bounded
    /// channel of `capacity` with a deliberately slow consumer.
    ///
    /// The live-buffer proxy: the body producer increments a shared counter when a
    /// frame is pulled into the pipeline (handed toward the upstream + tee) and the
    /// consumer decrements it after it has drained the frame (simulating the cache
    /// task processing a frame). The returned `max_outstanding` is the high-water
    /// mark of frames simultaneously live in the pipeline.
    ///
    /// Returns `(max_outstanding, forwarded_len, teed_len, total_len)`.
    async fn run_bounded_memory_case(
        num_frames: usize,
        frame_size: usize,
        capacity: usize,
        consumer_delay: std::time::Duration,
    ) -> (usize, usize, usize, usize) {
        use futures::stream;
        use http_body_util::StreamBody;
        use hyper::body::Frame;
        use std::sync::atomic::{AtomicUsize, Ordering};

        let total_len = num_frames * frame_size;

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let upstream = tokio::spawn(slow_drain_upstream(listener, total_len));

        // Live-frame accounting (our unit-level proxy for "live buffer").
        let outstanding = std::sync::Arc::new(AtomicUsize::new(0));
        let max_outstanding = std::sync::Arc::new(AtomicUsize::new(0));

        // Producer: increment at pull time (frame handed into the pipeline) and
        // record the high-water mark. `fetch_add(..) + 1` is the exact live count
        // right after this increment; a concurrent consumer decrement only makes the
        // true value smaller, so the recorded max is a safe upper bound.
        let produced = outstanding.clone();
        let high_water = max_outstanding.clone();
        let frame_iter = (0..num_frames).map(move |i| {
            let cur = produced.fetch_add(1, Ordering::SeqCst) + 1;
            high_water.fetch_max(cur, Ordering::SeqCst);
            let byte = b'a'.wrapping_add((i % 26) as u8);
            Ok::<_, std::io::Error>(Frame::data(Bytes::from(vec![byte; frame_size])))
        });
        let body = StreamBody::new(stream::iter(frame_iter));

        // Small bounded tee channel + a deliberately slow consumer: forces the
        // channel to fill so the forward loop exercises the `Full` → awaited `send`
        // backpressure path. The consumer holds exactly one frame "in processing" at
        // a time (decrementing only after the delay).
        let (tee_tx, mut tee_rx) = mpsc::channel::<Bytes>(capacity);
        let consumed = outstanding.clone();
        let consumer = tokio::spawn(async move {
            let mut teed_len = 0usize;
            while let Some(b) = tee_rx.recv().await {
                tokio::time::sleep(consumer_delay).await;
                teed_len += b.len();
                consumed.fetch_sub(1, Ordering::SeqCst);
            }
            teed_len
        });

        let transport = UpstreamTransport {
            ip: addr.ip(),
            port: addr.port(),
            tls: None,
            validated_endpoint: None,
            timeouts: UpstreamTimeouts::default(),
            response_ledger: None,
            health: None,
        };

        let result = forward_signed_request_streaming(
            &hyper::Method::PUT,
            &"/bucket/key".parse::<hyper::Uri>().unwrap(),
            &hyper::HeaderMap::new(),
            hyper::Version::HTTP_11,
            body,
            "example.com",
            &transport,
            None,
            u64::MAX,
            Some(tee_tx),
        )
        .await;
        assert!(
            result.is_ok(),
            "streamed upload should succeed: {:?}",
            result.err().map(|e| e.to_string())
        );

        let forwarded_len = upstream.await.unwrap();
        let teed_len = consumer.await.unwrap();
        let max = max_outstanding.load(Ordering::SeqCst);
        (max, forwarded_len, teed_len, total_len)
    }

    #[tokio::test]
    async fn test_bounded_memory_independent_of_object_size() {
        // Task 4.3 / Design Property 2 — bounded memory (Req 1.2, 1.3, 2.2, 10.1).
        //
        // Stream a large synthetic body through `forward_signed_request_streaming`
        // against a mock SLOW upstream while teeing to a small bounded channel with a
        // slow consumer. Directly measuring RSS in a unit test is impractical, so we
        // use a unit-level proxy for "live buffer": the high-water mark of frames
        // simultaneously live in the pipeline (incremented when a frame is pulled
        // toward the upstream + tee, decremented when the consumer drains it).
        //
        // The structural invariant of the bounded `mpsc` channel guarantees this
        // high-water mark never exceeds `capacity + 2`: at most `capacity` frames
        // buffered in the channel, at most one frame held by the forward loop (being
        // written to the upstream / blocked in the awaited `send`), and at most one
        // frame the consumer is actively processing. Combined with the awaited
        // upstream `write_all` (one in-flight frame), this proves the live buffer is
        // the Per_Connection_Buffer and does NOT grow with the total object size.
        let frame_size = 32 * 1024; // 32 KiB frames
        let capacity = 4; // Per_Connection_Buffer ≈ capacity * frame_size = 128 KiB
        let bound = capacity + 2;
        let consumer_delay = std::time::Duration::from_micros(200);

        // Small object: 24 frames = 768 KiB (already ≫ the 128 KiB buffer).
        let (small_max, small_fwd, small_teed, small_total) =
            run_bounded_memory_case(24, frame_size, capacity, consumer_delay).await;

        // Large object: 192 frames = 6 MiB — 8× the small object, ~48× the buffer.
        let (large_max, large_fwd, large_teed, large_total) =
            run_bounded_memory_case(192, frame_size, capacity, consumer_delay).await;

        // The pipeline completed: both objects were streamed verbatim to the upstream
        // and fully tee'd to the cache consumer, so the bound below is over a real,
        // completed run rather than a stalled one.
        assert_eq!(small_fwd, small_total, "small object fully forwarded");
        assert_eq!(small_teed, small_total, "small object fully tee'd");
        assert_eq!(large_fwd, large_total, "large object fully forwarded");
        assert_eq!(large_teed, large_total, "large object fully tee'd");

        // Headline assertion (Req 1.2, 2.2): the live-buffer high-water mark stays
        // within the Per_Connection_Buffer bound for the small object.
        assert!(
            small_max <= bound,
            "small-object live buffer {} exceeded bound {}",
            small_max,
            bound
        );

        // Independence from object size (Req 1.3, 10.1): the SAME fixed bound — a
        // function only of the channel capacity, not the frame count — holds for the
        // 8×-larger object. Peak live memory does not grow with object size.
        assert!(
            large_max <= bound,
            "large-object live buffer {} exceeded the object-size-independent bound {}",
            large_max,
            bound
        );

        // Sanity: a slow consumer on a small channel must actually exercise the
        // backpressure path (the channel filled), otherwise the bound is vacuous.
        assert!(
            large_max >= 2,
            "expected the bounded channel to fill under a slow consumer, got max={}",
            large_max
        );
    }

    // ---------------------------------------------------------------------
    // chunked-request-framing (GitHub issue #19, second half): a chunked
    // request body must be re-framed on the wire.
    // ---------------------------------------------------------------------

    /// Mock upstream for the chunked-framing fixture: accept one connection,
    /// read the request line + headers (up to `\r\n\r\n`), then read raw body
    /// bytes for a bounded settle window (there is no reliable "body length" to
    /// wait for here — the point of this fixture is to capture whatever framing,
    /// correct or not, the proxy actually puts on the wire) and return the raw
    /// captured bytes so the test can assert on their shape directly.
    async fn capture_upstream_raw_body(
        listener: tokio::net::TcpListener,
        settle: std::time::Duration,
    ) -> Vec<u8> {
        let (mut sock, _) = listener.accept().await.unwrap();
        let mut buf = Vec::new();
        let mut tmp = [0u8; 4096];

        let header_end = loop {
            let n = sock.read(&mut tmp).await.unwrap();
            if n == 0 {
                return Vec::new();
            }
            buf.extend_from_slice(&tmp[..n]);
            if let Some(pos) = buf.windows(4).position(|w| w == b"\r\n\r\n") {
                break pos + 4;
            }
        };

        let mut body = buf[header_end..].to_vec();
        // Keep draining until the client goes quiet for `settle`, rather than
        // waiting for a known length: this fixture's whole point is to observe
        // whatever bytes actually landed on the wire, including a shape that
        // never sends a valid terminator.
        loop {
            match tokio::time::timeout(settle, sock.read(&mut tmp)).await {
                Ok(Ok(0)) => break,
                Ok(Ok(n)) => body.extend_from_slice(&tmp[..n]),
                Ok(Err(_)) => break,
                Err(_) => break, // settle window elapsed with no more data
            }
        }

        let response = "HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n";
        let _ = sock.write_all(response.as_bytes()).await;
        let _ = sock.flush().await;
        body
    }

    /// Build the genuine `Transfer-Encoding: chunked` body with a trailer
    /// section that Phase 1 requires (R10.3): a multi-frame `StreamBody` ending
    /// in a `Frame::trailers`, mirroring the inner aws-chunked-over-outer-HTTP
    /// shape pyarrow sends. This is deliberately NOT `Full::new(Bytes::from(...))`
    /// (single data frame, exact size hint, no trailers — the one shape a raw
    /// write handles correctly) and NOT `permit_body::ChunkedBytes` (exists to
    /// make hyper emit Content-Length framing instead of chunked).
    fn chunked_body_with_trailer(
        chunks: Vec<Bytes>,
        trailer_name: &'static str,
        trailer_value: &'static str,
    ) -> impl Body<Data = Bytes, Error = std::io::Error> + Unpin {
        use futures::stream;
        use http_body_util::StreamBody;
        use hyper::body::Frame;

        let mut trailer_map = hyper::HeaderMap::new();
        trailer_map.insert(
            hyper::header::HeaderName::from_static(trailer_name),
            hyper::header::HeaderValue::from_static(trailer_value),
        );

        let mut frames: Vec<std::result::Result<Frame<Bytes>, std::io::Error>> =
            chunks.into_iter().map(|c| Ok(Frame::data(c))).collect();
        frames.push(Ok(Frame::trailers(trailer_map)));

        StreamBody::new(stream::iter(frames))
    }

    /// Headers for a request that genuinely advertises `Transfer-Encoding:
    /// chunked` on the outbound side, mirroring pyarrow's captured shape
    /// (Phase 0.2/0.3 measurement): `content-encoding: aws-chunked`,
    /// `x-amz-content-sha256: STREAMING-UNSIGNED-PAYLOAD-TRAILER`, and
    /// `x-amz-trailer` naming the trailer this fixture actually sends.
    fn pyarrow_shaped_chunked_headers() -> hyper::HeaderMap {
        let mut headers = hyper::HeaderMap::new();
        headers.insert(
            hyper::header::TRANSFER_ENCODING,
            hyper::header::HeaderValue::from_static("chunked"),
        );
        headers.insert(
            hyper::header::CONTENT_ENCODING,
            hyper::header::HeaderValue::from_static("aws-chunked"),
        );
        headers.insert(
            hyper::header::HeaderName::from_static("x-amz-content-sha256"),
            hyper::header::HeaderValue::from_static("STREAMING-UNSIGNED-PAYLOAD-TRAILER"),
        );
        headers.insert(
            hyper::header::HeaderName::from_static("x-amz-decoded-content-length"),
            hyper::header::HeaderValue::from_static("11"),
        );
        headers.insert(
            hyper::header::HeaderName::from_static("x-amz-trailer"),
            hyper::header::HeaderValue::from_static("x-amz-checksum-crc64nvme"),
        );
        headers
    }

    #[tokio::test]
    async fn chunked_request_is_forwarded_with_valid_http_chunked_framing() {
        // R10.3/R10.4: drive `forward_signed_request_streaming` with a genuine
        // `Transfer-Encoding: chunked` body carrying a trailer section, against a
        // stub upstream that records raw received bytes, and assert the bytes
        // received are correctly HTTP-chunked and terminated (R1.1, R2.1, R2.3).
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let upstream = tokio::spawn(capture_upstream_raw_body(
            listener,
            std::time::Duration::from_millis(300),
        ));

        let body = chunked_body_with_trailer(
            vec![Bytes::from_static(b"hello"), Bytes::from_static(b"world")],
            "x-amz-checksum-crc64nvme",
            "abcd1234",
        );
        let headers = pyarrow_shaped_chunked_headers();

        let transport = UpstreamTransport {
            ip: addr.ip(),
            port: addr.port(),
            tls: None,
            validated_endpoint: None,
            timeouts: UpstreamTimeouts::default(),
            response_ledger: None,
            health: None,
        };

        let result = forward_signed_request_streaming(
            &hyper::Method::PUT,
            &"/bucket/key?partNumber=1&uploadId=up"
                .parse::<hyper::Uri>()
                .unwrap(),
            &headers,
            hyper::Version::HTTP_11,
            body,
            "example.com",
            &transport,
            None,
            u64::MAX,
            None,
        )
        .await;
        assert!(
            result.is_ok(),
            "chunked upload should succeed: {:?}",
            result.err().map(|e| e.to_string())
        );

        let received = upstream.await.unwrap();

        // R1.1: each data frame is HTTP-chunked — hex length, CRLF, bytes, CRLF.
        let expected =
            b"5\r\nhello\r\n5\r\nworld\r\n0\r\nx-amz-checksum-crc64nvme: abcd1234\r\n\r\n";
        assert_eq!(
            received,
            expected,
            "received bytes must be valid HTTP chunked framing with the trailer \
             section after the terminating zero chunk, got: {:?}",
            String::from_utf8_lossy(&received)
        );
    }

    #[tokio::test]
    async fn chunked_request_without_trailers_ends_with_zero_chunk_only() {
        // R2.3: when there are no trailers, the body must end with `0\r\n\r\n` and
        // nothing after it.
        use futures::stream;
        use http_body_util::StreamBody;
        use hyper::body::Frame;

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let upstream = tokio::spawn(capture_upstream_raw_body(
            listener,
            std::time::Duration::from_millis(300),
        ));

        let frames: Vec<std::result::Result<Frame<Bytes>, std::io::Error>> =
            vec![Ok(Frame::data(Bytes::from_static(b"abc")))];
        let body = StreamBody::new(stream::iter(frames));

        let mut headers = hyper::HeaderMap::new();
        headers.insert(
            hyper::header::TRANSFER_ENCODING,
            hyper::header::HeaderValue::from_static("chunked"),
        );

        let transport = UpstreamTransport {
            ip: addr.ip(),
            port: addr.port(),
            tls: None,
            validated_endpoint: None,
            timeouts: UpstreamTimeouts::default(),
            response_ledger: None,
            health: None,
        };

        let result = forward_signed_request_streaming(
            &hyper::Method::PUT,
            &"/bucket/key".parse::<hyper::Uri>().unwrap(),
            &headers,
            hyper::Version::HTTP_11,
            body,
            "example.com",
            &transport,
            None,
            u64::MAX,
            None,
        )
        .await;
        assert!(result.is_ok(), "chunked upload should succeed");

        let received = upstream.await.unwrap();
        assert_eq!(received, b"3\r\nabc\r\n0\r\n\r\n");
    }

    #[tokio::test]
    async fn content_length_body_is_forwarded_raw_byte_identical_to_today() {
        // R1.2/R2.7 companion: a Content-Length body (no Transfer-Encoding header
        // at all) must be written byte-identically to today — no framing added.
        // This is the non-regression assertion that must pass BOTH before and
        // after the R1 fix: a raw write is already correct for this shape.
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let payload = Bytes::from_static(b"hello world, this is a content-length body");
        let payload_len = payload.len();
        let upstream = tokio::spawn(capture_upstream_body(listener, payload_len));

        let mut headers = hyper::HeaderMap::new();
        headers.insert(
            hyper::header::CONTENT_LENGTH,
            hyper::header::HeaderValue::from_str(&payload_len.to_string()).unwrap(),
        );

        let transport = UpstreamTransport {
            ip: addr.ip(),
            port: addr.port(),
            tls: None,
            validated_endpoint: None,
            timeouts: UpstreamTimeouts::default(),
            response_ledger: None,
            health: None,
        };

        let result = forward_signed_request_streaming(
            &hyper::Method::PUT,
            &"/bucket/key".parse::<hyper::Uri>().unwrap(),
            &headers,
            hyper::Version::HTTP_11,
            Full::new(payload.clone()),
            "example.com",
            &transport,
            None,
            u64::MAX,
            None,
        )
        .await;
        assert!(result.is_ok(), "content-length upload should succeed");

        let received = upstream.await.unwrap();
        assert_eq!(
            received,
            payload.to_vec(),
            "a Content-Length body must be written raw, byte-identical to today \
             — no chunk framing added"
        );
    }

    #[tokio::test]
    async fn no_transfer_encoding_header_at_all_is_forwarded_raw() {
        // R1.3 companion: the framing condition is evaluated against the
        // outbound header block actually being sent, not a heuristic. A request
        // with neither Content-Length nor Transfer-Encoding (the unsigned-write
        // multi-frame case with an unknown length) must also go out raw/unframed
        // — there is nothing in the header block advertising chunked framing.
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let chunks = [Bytes::from_static(b"aa"), Bytes::from_static(b"bb")];
        let expected: Vec<u8> = chunks.iter().flat_map(|c| c.to_vec()).collect();
        let expected_len = expected.len();
        let upstream = tokio::spawn(capture_upstream_body(listener, expected_len));

        use futures::stream;
        use http_body_util::StreamBody;
        use hyper::body::Frame;
        let frames: Vec<std::result::Result<Frame<Bytes>, std::io::Error>> =
            chunks.iter().cloned().map(|c| Ok(Frame::data(c))).collect();
        let body = StreamBody::new(stream::iter(frames));

        let transport = UpstreamTransport {
            ip: addr.ip(),
            port: addr.port(),
            tls: None,
            validated_endpoint: None,
            timeouts: UpstreamTimeouts::default(),
            response_ledger: None,
            health: None,
        };

        let result = forward_signed_request_streaming(
            &hyper::Method::PUT,
            &"/bucket/key".parse::<hyper::Uri>().unwrap(),
            &hyper::HeaderMap::new(),
            hyper::Version::HTTP_11,
            body,
            "example.com",
            &transport,
            None,
            u64::MAX,
            None,
        )
        .await;
        assert!(result.is_ok(), "unframed upload should succeed");

        let received = upstream.await.unwrap();
        assert_eq!(
            received, expected,
            "a request with no Transfer-Encoding header must be forwarded raw"
        );
    }

    #[tokio::test]
    async fn r4_tee_receives_unframed_data_even_when_outbound_is_chunked() {
        // R4.1/R4.2/R4.3: the cache tee must keep receiving the original
        // unframed `data`, not the framed wire bytes. Assert this directly by
        // comparing the tee's received bytes to the plain concatenation of the
        // input chunks, while the upstream (observed separately) gets the framed
        // wire bytes. This is the assertion the spec calls out as mandatory,
        // because framing `data` before both consumers would corrupt every
        // cached chunked upload rather than merely failing to forward — a
        // plausible-looking cached object rather than a visible error.
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let upstream = tokio::spawn(capture_upstream_raw_body(
            listener,
            std::time::Duration::from_millis(300),
        ));

        let chunks = vec![Bytes::from_static(b"foo"), Bytes::from_static(b"bar")];
        let expected_unframed: Vec<u8> = chunks.iter().flat_map(|c| c.to_vec()).collect();
        let body = chunked_body_with_trailer(chunks, "x-amz-checksum-crc64nvme", "deadbeef");
        let headers = pyarrow_shaped_chunked_headers();

        let (tee_tx, mut tee_rx) = mpsc::channel::<Bytes>(8);
        let tee_consumer = tokio::spawn(async move {
            let mut received = Vec::new();
            while let Some(b) = tee_rx.recv().await {
                received.extend_from_slice(&b);
            }
            received
        });

        let transport = UpstreamTransport {
            ip: addr.ip(),
            port: addr.port(),
            tls: None,
            validated_endpoint: None,
            timeouts: UpstreamTimeouts::default(),
            response_ledger: None,
            health: None,
        };

        let result = forward_signed_request_streaming(
            &hyper::Method::PUT,
            &"/bucket/key".parse::<hyper::Uri>().unwrap(),
            &headers,
            hyper::Version::HTTP_11,
            body,
            "example.com",
            &transport,
            None,
            u64::MAX,
            Some(tee_tx),
        )
        .await;
        assert!(result.is_ok(), "chunked upload with tee should succeed");

        let upstream_bytes = upstream.await.unwrap();
        let tee_bytes = tee_consumer.await.unwrap();

        // The tee must see the original unframed bytes...
        assert_eq!(
            tee_bytes, expected_unframed,
            "R4.1: the cache tee must receive the frame's original unframed \
             `data`, not HTTP-chunk-framed bytes"
        );
        // ...while the upstream sees the framed wire bytes — proving framing
        // happens only at the socket-write point (R4.2), not by transforming
        // `data` before both consumers.
        assert_ne!(
            upstream_bytes, tee_bytes,
            "R4.2: the upstream must receive different (framed) bytes than the \
             tee (unframed) — if they matched, framing was skipped or applied \
             to both consumers instead of just the socket write"
        );
        assert!(
            upstream_bytes.starts_with(b"3\r\nfoo\r\n3\r\nbar\r\n0\r\n"),
            "upstream must receive valid HTTP chunked framing: {:?}",
            String::from_utf8_lossy(&upstream_bytes)
        );
    }
}

#[cfg(test)]
mod property_tests {
    use super::*;
    use quickcheck::TestResult;
    use quickcheck_macros::quickcheck;

    /// Helper function to generate a valid AWS SigV4 Authorization header
    fn generate_sigv4_auth_header(signed_headers: &[&str]) -> String {
        let signed_headers_str = signed_headers.join(";");
        format!(
            "AWS4-HMAC-SHA256 Credential=AKIAIOSFODNN7EXAMPLE/20130524/us-east-1/s3/aws4_request, SignedHeaders={}, Signature=abc123def456", // #gitleaks:allow
            signed_headers_str
        )
    }

    /// **Feature: signed-range-requests, Property 3: Signed range identification**
    /// **Validates: Requirements 1.3**
    ///
    /// For any Authorization header where SignedHeaders contains "range",
    /// the is_range_signed function should return true.
    #[quickcheck]
    fn prop_signed_range_identification(
        other_headers: Vec<String>,
        include_range: bool,
    ) -> TestResult {
        // Filter out empty strings and "range" from other_headers
        let other_headers: Vec<&str> = other_headers
            .iter()
            .filter(|h| !h.is_empty() && *h != "range" && !h.contains(';') && !h.contains(','))
            .map(|s| s.as_str())
            .take(5) // Limit to 5 headers
            .collect();

        // Build signed headers list
        let mut signed_headers: Vec<&str> = vec!["host", "x-amz-date"];
        signed_headers.extend(other_headers.iter().cloned());

        if include_range {
            signed_headers.push("range");
        }

        let auth_value = generate_sigv4_auth_header(&signed_headers);

        let mut headers = HashMap::new();
        headers.insert("authorization".to_string(), auth_value);

        let result = is_range_signed(&headers, "/bucket/key");

        // Result should match whether we included "range"
        TestResult::from_bool(result == include_range)
    }

    /// **Feature: signed-range-requests, Property 4: Unsigned range handling**
    /// **Validates: Requirements 1.4, 1.5**
    ///
    /// For any Authorization header where SignedHeaders does not contain "range",
    /// or when no Authorization header exists, is_range_signed should return false.
    #[quickcheck]
    fn prop_unsigned_range_handling(
        other_headers: Vec<String>,
        has_auth_header: bool,
    ) -> TestResult {
        // Filter out "range" from other_headers
        let other_headers: Vec<&str> = other_headers
            .iter()
            .filter(|h| !h.is_empty() && *h != "range" && !h.contains(';') && !h.contains(','))
            .map(|s| s.as_str())
            .take(5)
            .collect();

        let mut headers = HashMap::new();

        if has_auth_header {
            // Build signed headers WITHOUT "range"
            let mut signed_headers: Vec<&str> = vec!["host", "x-amz-date"];
            signed_headers.extend(other_headers.iter().cloned());

            let auth_value = generate_sigv4_auth_header(&signed_headers);
            headers.insert("authorization".to_string(), auth_value);
        }

        let result = is_range_signed(&headers, "/bucket/key");

        // Should always return false since we never include "range"
        TestResult::from_bool(!result)
    }

    /// **Feature: signed-range-requests, Property 22: Signature detection failure handling**
    /// **Validates: Requirements 8.1**
    ///
    /// For any malformed Authorization header, is_range_signed should return false
    /// without panicking.
    #[quickcheck]
    fn prop_signature_detection_failure_handling(random_auth_value: String) -> TestResult {
        let mut headers = HashMap::new();
        headers.insert("authorization".to_string(), random_auth_value);

        // Should not panic and should return false for malformed headers
        let _result = is_range_signed(&headers, "/bucket/key");

        // The key property is that it doesn't panic
        TestResult::from_bool(true) // Passes as long as is_range_signed doesn't panic
    }

    /// **Feature: signed-range-requests, Property 3: Exact header matching**
    /// **Validates: Requirements 1.3**
    ///
    /// For any header name that contains "range" as a substring but is not exactly "range",
    /// is_range_signed should return false.
    #[quickcheck]
    fn prop_exact_range_header_matching(prefix: String, suffix: String) -> TestResult {
        // Skip if both prefix and suffix are empty (that would be exactly "range")
        if prefix.is_empty() && suffix.is_empty() {
            return TestResult::discard();
        }

        // Skip if prefix or suffix contains special characters
        if prefix.contains(';')
            || prefix.contains(',')
            || prefix.contains(' ')
            || suffix.contains(';')
            || suffix.contains(',')
            || suffix.contains(' ')
        {
            return TestResult::discard();
        }

        // Create a header name that contains "range" but isn't exactly "range"
        let fake_range_header = format!("{}range{}", prefix, suffix);

        let auth_value = generate_sigv4_auth_header(&["host", &fake_range_header, "x-amz-date"]);

        let mut headers = HashMap::new();
        headers.insert("authorization".to_string(), auth_value);

        let result = is_range_signed(&headers, "/bucket/key");

        // Should return false because the header is not exactly "range"
        TestResult::from_bool(!result)
    }
}

#[cfg(test)]
mod upstream_timeout_tests {
    //! Each wait the signed-write path makes on the upstream ends with a
    //! `TimeoutError` naming its phase, and neither a slow-but-steady upstream nor a
    //! client pausing between body frames is cut off.
    use super::*;
    use std::net::SocketAddr;
    use tokio::net::TcpListener;

    /// Bound on every test here, well above any bound the tests configure.
    const TEST_BOUND: Duration = Duration::from_secs(10);

    fn transport(
        addr: SocketAddr,
        tls: Option<Arc<TlsConnector>>,
        connect: Duration,
        idle: Duration,
    ) -> UpstreamTransport {
        UpstreamTransport {
            ip: addr.ip(),
            port: addr.port(),
            tls,
            validated_endpoint: None,
            timeouts: UpstreamTimeouts {
                connect,
                idle,
                ..UpstreamTimeouts::default()
            },
            response_ledger: None,
            health: None,
        }
    }

    async fn forward<B>(
        t: &UpstreamTransport,
        content_length: usize,
        body: B,
    ) -> Result<Response<BoxBody<Bytes, hyper::Error>>>
    where
        B: Body<Data = Bytes> + Unpin,
        B::Error: std::fmt::Display,
    {
        let method = hyper::Method::PUT;
        let uri: hyper::Uri = "/bucket/key".parse().unwrap();
        let mut headers = hyper::HeaderMap::new();
        headers.insert("host", "localhost".parse().unwrap());
        headers.insert(
            "content-length",
            content_length.to_string().parse().unwrap(),
        );
        let forwarded = tokio::time::timeout(
            TEST_BOUND,
            forward_signed_request_streaming(
                &method,
                &uri,
                &headers,
                hyper::Version::HTTP_11,
                body,
                "localhost",
                t,
                None,
                u64::MAX,
                None,
            ),
        )
        .await;
        forwarded.expect("the forward must end within the test bound")
    }

    fn timeout_message(r: Result<Response<BoxBody<Bytes, hyper::Error>>>) -> String {
        match r {
            Err(ProxyError::TimeoutError(m)) => m,
            Err(e) => panic!("expected a TimeoutError, got {e}"),
            Ok(resp) => panic!("expected a TimeoutError, got status {}", resp.status()),
        }
    }

    /// Accept one connection and hand it to `serve`, which keeps it as long as it likes.
    async fn origin<F, Fut>(serve: F) -> SocketAddr
    where
        F: FnOnce(TcpStream) -> Fut + Send + 'static,
        Fut: std::future::Future<Output = ()> + Send + 'static,
    {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            if let Ok((stream, _)) = listener.accept().await {
                serve(stream).await;
            }
        });
        addr
    }

    /// Read a request head and `body_len` body bytes.
    async fn read_request(stream: &mut TcpStream, body_len: usize) {
        let mut seen = Vec::new();
        let mut byte = [0u8; 1];
        while !seen.ends_with(b"\r\n\r\n") {
            if stream.read(&mut byte).await.unwrap_or(0) == 0 {
                return;
            }
            seen.push(byte[0]);
        }
        let mut body = vec![0u8; body_len];
        let _ = stream.read_exact(&mut body).await;
    }

    #[tokio::test]
    async fn a_full_accept_backlog_times_out_as_upstream_connect() {
        use socket2::{Domain, Socket, Type};
        let socket = Socket::new(Domain::IPV4, Type::STREAM, None).unwrap();
        let bind: SocketAddr = "127.0.0.1:0".parse().unwrap();
        socket.bind(&bind.into()).unwrap();
        socket.listen(0).unwrap();
        let addr = socket.local_addr().unwrap().as_socket().unwrap();
        // Nothing accepts, so once the queue holds its one or two connections the
        // kernel drops further SYNs and a connect waits for retransmissions.
        let mut queued = Vec::new();
        for _ in 0..16 {
            match std::net::TcpStream::connect_timeout(&addr, Duration::from_millis(200)) {
                Ok(s) => queued.push(s),
                Err(_) => break,
            }
        }
        assert!(queued.len() < 16, "precondition: the accept queue filled");
        let t = transport(
            addr,
            None,
            Duration::from_millis(300),
            Duration::from_secs(120),
        );
        let started = Instant::now();
        let msg = timeout_message(forward(&t, 0, Full::new(Bytes::new())).await);
        assert!(msg.contains("upstream connect"), "{msg}");
        assert!(
            started.elapsed() < Duration::from_secs(3),
            "{:?}",
            started.elapsed()
        );
    }

    #[tokio::test]
    async fn an_unanswered_client_hello_times_out_as_upstream_connect() {
        let addr = origin(|stream| async move {
            let _held = stream;
            std::future::pending::<()>().await;
        })
        .await;
        let cfg = crate::https_connector::build_tls_accept_any_config();
        let tls = Arc::new(TlsConnector::from(Arc::new(cfg)));
        let t = transport(
            addr,
            Some(tls),
            Duration::from_millis(300),
            Duration::from_secs(120),
        );
        let msg = timeout_message(forward(&t, 0, Full::new(Bytes::new())).await);
        assert!(msg.contains("upstream connect"), "{msg}");
    }

    const IDLE: Duration = Duration::from_millis(300);

    fn idle_transport(addr: SocketAddr) -> UpstreamTransport {
        transport(addr, None, Duration::from_secs(5), IDLE)
    }

    #[tokio::test]
    async fn an_upstream_that_stops_reading_times_out_as_request_write() {
        let addr = origin(|mut stream| async move {
            read_request(&mut stream, 0).await;
            std::future::pending::<()>().await;
        })
        .await;
        let body_len = 64 * 1024 * 1024;
        let body = Full::new(Bytes::from(vec![0u8; body_len]));
        let msg = timeout_message(forward(&idle_transport(addr), body_len, body).await);
        assert!(msg.contains("upstream request write"), "{msg}");
    }

    #[tokio::test]
    async fn an_upstream_that_never_answers_times_out_as_response_head() {
        let addr = origin(|mut stream| async move {
            read_request(&mut stream, 5).await;
            std::future::pending::<()>().await;
        })
        .await;
        let body = Full::new(Bytes::from_static(b"hello"));
        let msg = timeout_message(forward(&idle_transport(addr), 5, body).await);
        assert!(msg.contains("upstream response head"), "{msg}");
    }

    #[tokio::test]
    async fn an_upstream_that_stalls_after_its_head_times_out_as_response_body() {
        let addr = origin(|mut stream| async move {
            read_request(&mut stream, 5).await;
            let head = b"HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n5\r\nhello\r\n";
            let _ = stream.write_all(head).await;
            std::future::pending::<()>().await;
        })
        .await;
        let body = Full::new(Bytes::from_static(b"hello"));
        let msg = timeout_message(forward(&idle_transport(addr), 5, body).await);
        assert!(msg.contains("upstream response body"), "{msg}");
    }

    /// An upstream answering a signed PUT with a 64 MiB body: the proxy refuses it once
    /// it passes the buffered-operation bound, holding at most the bound plus one read,
    /// all of it reserved, and releases the reservation.
    #[tokio::test]
    async fn an_oversized_write_response_is_refused_within_the_bound_and_accounted() {
        const BODY: usize = 64 * 1024 * 1024;
        let addr = origin(|mut stream| async move {
            read_request(&mut stream, 5).await;
            let head = format!("HTTP/1.1 200 OK\r\nContent-Length: {}\r\n\r\n", BODY);
            let _ = stream.write_all(head.as_bytes()).await;
            let chunk = vec![b'x'; 1024 * 1024];
            for _ in 0..BODY / chunk.len() {
                if stream.write_all(&chunk).await.is_err() {
                    return;
                }
            }
            std::future::pending::<()>().await;
        })
        .await;
        let ledger = Arc::new(crate::inflight_ledger::InflightLedger::new(1 << 30));
        let mut t = idle_transport(addr);
        t.response_ledger = Some(Arc::clone(&ledger));
        let body = Full::new(Bytes::from_static(b"hello"));
        let result = forward(&t, 5, body).await;
        let held = match &result {
            Ok(r) => format!("a {} response", r.status()),
            Err(e) => e.to_string(),
        };
        let peak = ledger.peak_reserved_bytes();
        eprintln!("oversized write response: peak reserved {peak} bytes; outcome: {held}");
        assert!(
            matches!(&result, Err(ProxyError::HttpError(m)) if m.contains("bound")),
            "the response must be refused at the bound, got {held}"
        );
        let bound = crate::http_proxy::BUFFERED_OPERATION_BOUND;
        assert!(peak > bound / 2, "the buffer was reserved: peak {peak}");
        assert!(
            peak <= bound + 8192,
            "held at most the bound plus one read: {peak}"
        );
        assert_eq!(ledger.reserved_bytes(), 0, "released with the attempt");
    }

    /// The request has been sent when the response arrives, so S3 may have executed the
    /// write: a ledger at its ceiling at that moment must not turn S3's answer into a
    /// shed. The response, larger than the whole ledger, is forwarded whole. The ledger
    /// records it past its ceiling, since it is held in memory, and releases it with the
    /// response.
    #[tokio::test]
    async fn a_write_response_arriving_at_the_ledger_ceiling_is_forwarded() {
        const BODY: usize = 2 * 1024 * 1024;
        let addr = origin(|mut stream| async move {
            read_request(&mut stream, 5).await;
            let body = vec![b'x'; BODY];
            let head = format!("HTTP/1.1 200 OK\r\nContent-Length: {}\r\n\r\n", body.len());
            let _ = stream.write_all(head.as_bytes()).await;
            let _ = stream.write_all(&body).await;
            std::future::pending::<()>().await;
        })
        .await;
        const CEILING: u64 = 1024 * 1024;
        let ledger = Arc::new(crate::inflight_ledger::InflightLedger::new(CEILING));
        let pinned = ledger
            .try_reserve(CEILING)
            .expect("precondition: fill the ledger");
        let mut t = idle_transport(addr);
        t.response_ledger = Some(Arc::clone(&ledger));
        let result = forward(&t, 5, Full::new(Bytes::from_static(b"hello"))).await;
        let response = match result {
            Ok(r) => r,
            Err(e) => panic!("S3's answer must be forwarded, got: {e}"),
        };
        assert_eq!(response.status(), StatusCode::OK);
        assert!(
            ledger.reserved_bytes() >= CEILING + BODY as u64,
            "the response held in memory is on the ledger: {}",
            ledger.reserved_bytes()
        );
        assert!(
            ledger.peak_reserved_bytes() >= CEILING + BODY as u64,
            "and so is the peak: {}",
            ledger.peak_reserved_bytes()
        );
        drop(pinned);
        let bytes = response.into_body().collect().await.unwrap().to_bytes();
        assert_eq!(bytes.len(), BODY);
        assert_eq!(ledger.reserved_bytes(), 0, "released with the response");
    }

    /// A second signed write whose request finishes sending while the first write's
    /// response holds the ledger past its ceiling. S3 has the whole second request, so
    /// its answer is forwarded, not refused as a shed.
    #[tokio::test]
    async fn a_write_sent_while_the_ledger_is_past_its_ceiling_is_answered() {
        use std::sync::atomic::{AtomicBool, Ordering};
        const BODY: usize = 2 * 1024 * 1024;
        let first = origin(|mut stream| async move {
            read_request(&mut stream, 5).await;
            let body = vec![b'x'; BODY];
            let head = format!("HTTP/1.1 200 OK\r\nContent-Length: {}\r\n\r\n", body.len());
            let _ = stream.write_all(head.as_bytes()).await;
            let _ = stream.write_all(&body).await;
            std::future::pending::<()>().await;
        })
        .await;
        let read_in_full = Arc::new(AtomicBool::new(false));
        let seen = Arc::clone(&read_in_full);
        let second = origin(move |mut stream| async move {
            read_request(&mut stream, 5).await;
            seen.store(true, Ordering::SeqCst);
            let _ = stream
                .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n")
                .await;
            std::future::pending::<()>().await;
        })
        .await;
        const CEILING: u64 = 1024 * 1024;
        let ledger = Arc::new(crate::inflight_ledger::InflightLedger::new(CEILING));
        let pinned = ledger
            .try_reserve(CEILING)
            .expect("precondition: fill the ledger");
        let mut t1 = idle_transport(first);
        t1.response_ledger = Some(Arc::clone(&ledger));
        let held = forward(&t1, 5, Full::new(Bytes::from_static(b"hello")))
            .await
            .expect("precondition: the first write's answer is forwarded");
        assert!(
            ledger.reserved_bytes() > CEILING,
            "precondition: the first response holds the ledger past its ceiling: {}",
            ledger.reserved_bytes()
        );
        let rejected_before = ledger.rejected_total();
        let mut t2 = idle_transport(second);
        t2.response_ledger = Some(Arc::clone(&ledger));
        match forward(&t2, 5, Full::new(Bytes::from_static(b"hello"))).await {
            Ok(response) => assert_eq!(response.status(), StatusCode::OK),
            Err(e) => panic!(
                "a write sent in full was refused after sending: {e} (outcome unknown: {})",
                write_outcome_unknown(&e)
            ),
        }
        assert!(
            read_in_full.load(Ordering::SeqCst),
            "precondition: the second origin read the whole request"
        );
        assert_eq!(
            ledger.rejected_total(),
            rejected_before,
            "nothing was refused after the request was sent"
        );
        drop(held);
        drop(pinned);
        assert_eq!(ledger.reserved_bytes(), 0, "released with the responses");
    }

    /// A response within the bound is reserved until the client response is dropped.
    #[tokio::test]
    async fn a_buffered_write_response_holds_its_reservation_until_dropped() {
        let addr = origin(|mut stream| async move {
            read_request(&mut stream, 5).await;
            let _ = stream
                .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 4\r\n\r\nabcd")
                .await;
            std::future::pending::<()>().await;
        })
        .await;
        let ledger = Arc::new(crate::inflight_ledger::InflightLedger::new(1 << 30));
        let mut t = idle_transport(addr);
        t.response_ledger = Some(Arc::clone(&ledger));
        let response = forward(&t, 5, Full::new(Bytes::from_static(b"hello")))
            .await
            .expect("a small response is forwarded");
        assert!(ledger.reserved_bytes() > 0, "held while the response lives");
        let bytes = response.into_body().collect().await.unwrap().to_bytes();
        assert_eq!(&bytes[..], b"abcd");
        assert_eq!(ledger.reserved_bytes(), 0, "released with the response");
    }

    /// Control: an upstream that sends one byte every `IDLE / 2`, for longer than
    /// `2 x IDLE` in all, is never cut off.
    #[tokio::test]
    async fn a_slow_but_steady_upstream_is_not_cut_off() {
        let addr = origin(|mut stream| async move {
            read_request(&mut stream, 5).await;
            let _ = stream
                .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 6\r\n\r\n")
                .await;
            for byte in b"abcdef" {
                tokio::time::sleep(IDLE / 2).await;
                let _ = stream.write_all(&[*byte]).await;
            }
            std::future::pending::<()>().await;
        })
        .await;
        let started = Instant::now();
        let body = Full::new(Bytes::from_static(b"hello"));
        let response = forward(&idle_transport(addr), 5, body)
            .await
            .expect("a steady upstream completes");
        assert!(started.elapsed() > IDLE * 2, "{:?}", started.elapsed());
        assert_eq!(response.status(), StatusCode::OK);
        let bytes = response.into_body().collect().await.unwrap().to_bytes();
        assert_eq!(&bytes[..], b"abcdef");
    }

    /// Control over TLS: an upstream sending one small TLS record every `IDLE / 2`,
    /// for longer than `2 x IDLE` in all, is never cut off.
    #[tokio::test]
    async fn a_slow_but_steady_tls_upstream_is_not_cut_off() {
        let _ = rustls::crypto::ring::default_provider().install_default();
        let cert = rcgen::generate_simple_self_signed(vec!["localhost".to_string()]).unwrap();
        let cert_der = rustls::pki_types::CertificateDer::from(cert.cert.der().to_vec());
        let key_der = rustls::pki_types::PrivateKeyDer::Pkcs8(cert.key_pair.serialize_der().into());
        let server_config = rustls::ServerConfig::builder()
            .with_no_client_auth()
            .with_single_cert(vec![cert_der], key_der)
            .unwrap();
        let acceptor = tokio_rustls::TlsAcceptor::from(Arc::new(server_config));
        let addr = origin(move |stream| async move {
            let Ok(mut tls) = acceptor.accept(stream).await else {
                return;
            };
            let mut seen = Vec::new();
            let mut byte = [0u8; 1];
            while !seen.ends_with(b"\r\n\r\n") {
                if tls.read(&mut byte).await.unwrap_or(0) == 0 {
                    return;
                }
                seen.push(byte[0]);
            }
            let mut body = [0u8; 5];
            let _ = tls.read_exact(&mut body).await;
            let _ = tls
                .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 6\r\n\r\n")
                .await;
            let _ = tls.flush().await;
            for byte in b"abcdef" {
                tokio::time::sleep(IDLE / 2).await;
                let _ = tls.write_all(&[*byte]).await;
                let _ = tls.flush().await;
            }
            std::future::pending::<()>().await;
        })
        .await;
        let cfg = crate::https_connector::build_tls_accept_any_config();
        let tls = Arc::new(TlsConnector::from(Arc::new(cfg)));
        let t = transport(addr, Some(tls), Duration::from_secs(5), IDLE);
        let started = Instant::now();
        let body = Full::new(Bytes::from_static(b"hello"));
        let response = forward(&t, 5, body)
            .await
            .expect("a steady TLS upstream completes");
        assert!(started.elapsed() > IDLE * 2, "{:?}", started.elapsed());
        assert_eq!(response.status(), StatusCode::OK);
        let bytes = response.into_body().collect().await.unwrap().to_bytes();
        assert_eq!(&bytes[..], b"abcdef");
    }

    /// Control: a client that pauses `2 x IDLE` between two body frames is never cut
    /// off, because the timer does not run while the proxy waits on the client.
    #[tokio::test]
    async fn a_client_pausing_between_body_frames_is_not_cut_off() {
        let addr = origin(|mut stream| async move {
            read_request(&mut stream, 6).await;
            let _ = stream
                .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n")
                .await;
            std::future::pending::<()>().await;
        })
        .await;
        let frames = futures::stream::unfold(0u8, |step| async move {
            match step {
                0 => Some((
                    Ok::<_, std::io::Error>(hyper::body::Frame::data(Bytes::from_static(b"abc"))),
                    1,
                )),
                1 => {
                    tokio::time::sleep(IDLE * 2).await;
                    Some((Ok(hyper::body::Frame::data(Bytes::from_static(b"def"))), 2))
                }
                _ => None,
            }
        });
        let body = http_body_util::StreamBody::new(Box::pin(frames));
        let started = Instant::now();
        let response = forward(&idle_transport(addr), 6, body)
            .await
            .expect("a pausing client completes");
        assert!(started.elapsed() >= IDLE * 2, "{:?}", started.elapsed());
        assert_eq!(response.status(), StatusCode::OK);
    }
}

#[cfg(test)]
mod signed_write_health_tests {
    use super::*;
    use crate::connection_pool::{ConnectionPoolManager, IpHealthTracker};
    use std::net::SocketAddr;

    fn transport_to(addr: SocketAddr, health: &UpstreamHealth) -> UpstreamTransport {
        UpstreamTransport {
            ip: addr.ip(),
            port: addr.port(),
            tls: None,
            validated_endpoint: None,
            timeouts: UpstreamTimeouts::default(),
            response_ledger: None,
            health: Some(health.clone()),
        }
    }

    /// A signed write whose connect to its address fails records the failure there,
    /// so three failed writes exclude the address from the host's distributor as
    /// three failed GETs do. A later connect that succeeds clears the record.
    #[tokio::test]
    async fn a_failed_signed_write_connect_counts_against_its_address() {
        let host = "signed-write-health.test";
        // Bound, never listening, no SO_REUSEADDR, and held to the end of the test: the port
        // refuses every connect, and no other test's listener can be given it. A listener
        // dropped to free the port could be re-bound by another test running in parallel,
        // which would accept the connect this test needs refused.
        let held =
            socket2::Socket::new(socket2::Domain::IPV4, socket2::Type::STREAM, None).unwrap();
        held.bind(&"127.0.0.1:0".parse::<SocketAddr>().unwrap().into())
            .unwrap();
        let refused: SocketAddr = held.local_addr().unwrap().as_socket().unwrap();
        let pool = Arc::new(tokio::sync::RwLock::new(
            ConnectionPoolManager::new_with_config(crate::config::ConnectionPoolConfig::default())
                .unwrap(),
        ));
        pool.write()
            .await
            .apply_resolution(host, vec![refused.ip()], None);
        assert_eq!(
            pool.read().await.get_distributed_ip(host),
            Some(refused.ip())
        );
        let health = UpstreamHealth {
            tracker: Arc::new(IpHealthTracker::new(3)),
            pool: Arc::clone(&pool),
            host: host.to_string(),
        };
        let failing = transport_to(refused, &health);
        for _ in 0..3 {
            let opened =
                tokio::time::timeout(Duration::from_secs(30), open_upstream(&failing, host))
                    .await
                    .expect("the connect must give up");
            assert!(opened.is_err(), "nothing listens on {refused}");
        }
        assert!(
            health.tracker.is_unhealthy(&refused.ip()),
            "three failed signed-write connects must mark the address unhealthy"
        );
        let excluded = tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                if pool.read().await.get_distributed_ip(host).is_none() {
                    return;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await;
        assert!(
            excluded.is_ok(),
            "the address must leave the host's distributor"
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let working = transport_to(listener.local_addr().unwrap(), &health);
        let opened = tokio::time::timeout(Duration::from_secs(10), open_upstream(&working, host))
            .await
            .expect("the connect must not hang");
        assert!(opened.is_ok(), "the listener accepts");
        assert!(
            !health.tracker.is_unhealthy(&refused.ip()),
            "a connect that succeeds clears the address's record"
        );
    }
}

#[cfg(test)]
mod write_effect_tests {
    use super::*;

    const INTERNAL: &str = "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n<Error><Code>InternalError</Code><Message>We encountered an internal error.</Message></Error>";

    /// A client response built from an upstream answer, as every signed write's is.
    fn from_s3(status: u16, body: &str) -> Response<BoxBody<Bytes, hyper::Error>> {
        let reservation = crate::inflight_ledger::Reservation::none();
        let (parts, ()) = Response::builder()
            .status(status)
            .body(())
            .unwrap()
            .into_parts();
        BufferedResponse::respond(parts, Bytes::from(body.to_string()), reservation)
    }

    /// A response the proxy built itself.
    fn from_proxy(status: u16) -> Response<BoxBody<Bytes, hyper::Error>> {
        Response::builder()
            .status(status)
            .body(
                Full::new(Bytes::from_static(INTERNAL.as_bytes()))
                    .map_err(|never| match never {})
                    .boxed(),
            )
            .unwrap()
    }

    #[test]
    fn the_error_code_is_read_from_the_body() {
        assert_eq!(
            s3_error_code(INTERNAL.as_bytes()).as_deref(),
            Some("InternalError")
        );
        assert_eq!(
            s3_error_code(b"<Error><Code> SlowDown </Code></Error>").as_deref(),
            Some("SlowDown")
        );
        assert_eq!(s3_error_code(b"upstream failure"), None);
        assert_eq!(s3_error_code(b"<Error><Code></Code></Error>"), None);
        assert_eq!(s3_error_code(b"<Error><Code>InternalError"), None);
        let mut past_the_bound = vec![b' '; S3_ERROR_CODE_SCAN_BOUND];
        past_the_bound.extend_from_slice(INTERNAL.as_bytes());
        assert_eq!(s3_error_code(&past_the_bound), None);
    }

    #[test]
    fn s3s_code_decides_a_writes_effect() {
        let cases = [
            (from_s3(500, INTERNAL), false, WriteEffect::MayHaveApplied),
            (
                from_s3(503, "<Error><Code>SlowDown</Code></Error>"),
                false,
                WriteEffect::NotApplied,
            ),
            (
                from_s3(503, "<Error><Code>ServiceUnavailable</Code></Error>"),
                false,
                WriteEffect::NotApplied,
            ),
            (
                from_s3(500, "upstream failure"),
                false,
                WriteEffect::NotApplied,
            ),
            (from_s3(200, ""), false, WriteEffect::Applied),
            (
                from_s3(403, "<Error><Code>AccessDenied</Code></Error>"),
                false,
                WriteEffect::NotApplied,
            ),
            // Any S3 5xx to a DELETE.
            (
                from_s3(503, "<Error><Code>SlowDown</Code></Error>"),
                true,
                WriteEffect::MayHaveApplied,
            ),
            (
                from_s3(500, "upstream failure"),
                true,
                WriteEffect::MayHaveApplied,
            ),
            (
                from_s3(403, "<Error><Code>AccessDenied</Code></Error>"),
                true,
                WriteEffect::NotApplied,
            ),
        ];
        for (i, (response, delete, expected)) in cases.into_iter().enumerate() {
            assert_eq!(write_effect(&response, delete), expected, "case {i}");
        }
    }

    #[test]
    fn a_5xx_the_proxy_built_is_not_applied_whatever_its_body() {
        for status in [500, 502, 503, 504] {
            for delete in [false, true] {
                assert_eq!(
                    write_effect(&from_proxy(status), delete),
                    WriteEffect::NotApplied,
                    "{status}, delete {delete}"
                );
            }
        }
        let mut unknown = from_proxy(502);
        unknown.extensions_mut().insert(WriteOutcomeUnknown);
        assert_eq!(write_effect(&unknown, false), WriteEffect::Applied);
    }

    #[tokio::test]
    async fn the_rebuilt_response_carries_s3s_body_unchanged() {
        let response = from_s3(500, INTERNAL);
        let body = response.into_body().collect().await.unwrap().to_bytes();
        assert_eq!(body.as_ref(), INTERNAL.as_bytes());
    }
}

#[cfg(test)]
mod pass_through_tests {
    use super::*;
    use tokio::io::AsyncWriteExt;

    #[test]
    fn the_three_operations_pass_through_and_no_other_write_does() {
        let copy = {
            let mut h = hyper::HeaderMap::new();
            h.insert("x-amz-copy-source", "/b/src".parse().unwrap());
            h
        };
        let none = hyper::HeaderMap::new();
        let cases = [
            ("POST", "/b/k?uploadId=u", &none, true),
            ("PUT", "/b/k", &copy, true),
            ("PUT", "/b/k?partNumber=2&uploadId=u", &copy, true),
            ("POST", "/b/k?uploads", &none, false),
            ("POST", "/b?delete", &none, false),
            ("POST", "/b/k?partNumber=2&uploadId=u", &none, false),
            ("PUT", "/b/k", &none, false),
            ("PUT", "/b/k?partNumber=2&uploadId=u", &none, false),
            ("DELETE", "/b/k?uploadId=u", &none, false),
        ];
        for (method, uri, headers, expected) in cases {
            let method: hyper::Method = method.parse().unwrap();
            let uri: hyper::Uri = uri.parse().unwrap();
            assert_eq!(
                response_passes_through(&method, &uri, headers),
                expected,
                "{method} {uri} (copy source: {})",
                headers.contains_key("x-amz-copy-source")
            );
        }
    }

    /// Fed one byte at a time, the decoder passes chunk data on as it arrives and finds
    /// the end only after the zero-size chunk and the blank line that closes the trailers.
    #[test]
    fn the_chunked_decoder_passes_data_on_as_it_arrives() {
        let wire = b"1\r\n \r\n1\r\n\n\r\nb\r\n<Result/>ok\r\n0\r\nx-trailer: t\r\n\r\n";
        let mut decoder = ChunkedDecoder::new();
        let mut raw = Vec::new();
        let mut out = Vec::new();
        let mut seen_before_end = 0;
        for (i, byte) in wire.iter().enumerate() {
            raw.push(*byte);
            decoder.decode(&mut raw, &mut out).unwrap();
            if i + 1 < wire.len() {
                assert!(!decoder.is_done(), "done before the last byte, at {i}");
                seen_before_end = out.len();
            }
        }
        assert!(decoder.is_done());
        assert_eq!(out, b" \n<Result/>ok");
        assert_eq!(
            seen_before_end,
            out.len(),
            "every data byte was passed on before the end"
        );
        assert!(raw.is_empty());
    }

    #[test]
    fn the_chunked_decoder_refuses_what_the_whole_body_decoder_refuses() {
        for wire in [&b"zz\r\nab\r\n"[..], b"2\r\nabXY", b"5;ext=1\r\nhello\r\n"] {
            let mut decoder = ChunkedDecoder::new();
            let mut raw = wire.to_vec();
            let mut out = Vec::new();
            assert!(
                decoder.decode(&mut raw, &mut out).is_err(),
                "{:?} must be refused",
                String::from_utf8_lossy(wire)
            );
            assert!(
                decode_chunked_body(wire).is_err(),
                "the whole-body decoder agrees"
            );
        }
        let mut decoder = ChunkedDecoder::new();
        let mut raw = vec![b'1'; CHUNK_LINE_BOUND + 1];
        assert!(
            decoder.decode(&mut raw, &mut Vec::new()).is_err(),
            "an endless size line"
        );
    }

    /// O5: the copy skips leading whitespace, which passes to the client at once, keeps and
    /// holds back the rest, and accounts it on the ledger until the kept body is dropped.
    #[test]
    fn the_parse_copy_skips_leading_whitespace_and_is_accounted() {
        let ledger = Arc::new(crate::inflight_ledger::InflightLedger::new(1024 * 1024));
        let mut copy = ParseCopy::new(Some(&ledger));
        let mut passed = Vec::new();
        for read in [&b" \n \r\n"[..], b"   ", b"  <Result>a b</Result>", b"\n"] {
            let mut data = read.to_vec();
            copy.push(&mut data);
            passed.extend_from_slice(&data);
        }
        assert_eq!(
            passed, b" \n \r\n     ",
            "only the leading whitespace passes before the end"
        );
        assert_eq!(ledger.reserved_bytes(), 21);
        let kept = copy.finish(true).expect("a kept body");
        assert_eq!(kept.body.as_ref(), b"<Result>a b</Result>\n");
        assert_eq!(ledger.reserved_bytes(), 21);
        drop(kept);
        assert_eq!(ledger.reserved_bytes(), 0);
    }

    /// S3's order for a slow copy: the XML declaration arrives with the head, then one LF every
    /// 15 s, then `\n` and the result. The declaration and every LF pass at once; the copy keeps
    /// and holds back the result from its first byte, and accounts only that.
    #[test]
    fn the_parse_copy_passes_the_xml_declaration_and_its_keep_alive_whitespace() {
        let ledger = Arc::new(crate::inflight_ledger::InflightLedger::new(1024 * 1024));
        let mut copy = ParseCopy::new(Some(&ledger));
        let declaration = &b"<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n"[..];
        let result = &b"<CopyObjectResult><ETag>\"e\"</ETag></CopyObjectResult>"[..];
        let last = [&b"\n"[..], result].concat();
        let mut passed = Vec::new();
        for read in [declaration, b"\n", b"\n", &last[..]] {
            let mut data = read.to_vec();
            copy.push(&mut data);
            passed.extend_from_slice(&data);
        }
        assert_eq!(
            String::from_utf8_lossy(&passed),
            String::from_utf8_lossy(&[declaration, b"\n\n\n"].concat()),
            "the declaration and the four LFs pass before the end"
        );
        assert_eq!(ledger.reserved_bytes(), result.len() as u64);
        let kept = copy.finish(true).expect("a kept body");
        assert_eq!(
            String::from_utf8_lossy(&kept.body),
            String::from_utf8_lossy(result)
        );
    }

    /// A declaration that one read does not hold whole is kept from its `<` and held with the
    /// result, and so is a second declaration: only the first, whole in its read, passes.
    #[test]
    fn the_parse_copy_holds_a_split_or_second_declaration() {
        for (reads, passes, kept) in [
            (
                &[&b"\n<?xm"[..], b"l version=\"1.0\"?>\n", b"\n", b"<R/>"][..],
                &b"\n"[..],
                &b"<?xml version=\"1.0\"?>\n\n<R/>"[..],
            ),
            (
                &[
                    &b"<?xml version=\"1.0\"?>"[..],
                    b"\n<?xml version=\"1.0\"?><R/>",
                ][..],
                &b"<?xml version=\"1.0\"?>\n"[..],
                &b"<?xml version=\"1.0\"?><R/>"[..],
            ),
        ] {
            let mut copy = ParseCopy::new(None);
            let mut passed = Vec::new();
            for read in reads {
                let mut data = read.to_vec();
                copy.push(&mut data);
                passed.extend_from_slice(&data);
            }
            assert_eq!(
                String::from_utf8_lossy(&passed),
                String::from_utf8_lossy(passes),
                "{reads:?}: what passes before the end"
            );
            let body = copy.finish(true).expect("a kept body").body;
            assert_eq!(
                String::from_utf8_lossy(&body),
                String::from_utf8_lossy(kept),
                "{reads:?}: what is kept"
            );
        }
    }

    /// A `<?xml` whose first `?>` comes after a `<` or a `>` is not a declaration: no byte of it
    /// passes, and the copy keeps it whole, `<Error>` included.
    #[test]
    fn the_parse_copy_holds_a_malformed_declaration() {
        for read in [
            &b"<?xml x<Error><Code>InternalError</Code><Message>a?></Message></Error>"[..],
            b"\n<?xml version=\"1.0\"><Error><Message>a?></Message></Error>",
        ] {
            let mut copy = ParseCopy::new(None);
            let mut data = read.to_vec();
            copy.push(&mut data);
            let start = read.iter().take_while(|b| b.is_ascii_whitespace()).count();
            assert_eq!(
                String::from_utf8_lossy(&data),
                String::from_utf8_lossy(&read[..start]),
                "{read:?}: only the leading whitespace passes before the end"
            );
            let body = copy.finish(true).expect("a kept body").body;
            assert_eq!(
                String::from_utf8_lossy(&body),
                String::from_utf8_lossy(&read[start..]),
                "{read:?}: what is kept"
            );
        }
    }
    /// O5: past the bound the copy is dropped and its reservation released; a body that did
    /// not reach its end, or whose copy was dropped, leaves none.
    #[test]
    fn the_parse_copy_over_the_bound_or_cut_short_is_not_kept() {
        let ledger = Arc::new(crate::inflight_ledger::InflightLedger::new(
            64 * 1024 * 1024,
        ));
        let bound = crate::http_proxy::BUFFERED_OPERATION_BOUND as usize;
        let mut copy = ParseCopy::new(Some(&ledger));
        let mut data = vec![b'x'; bound];
        copy.push(&mut data);
        assert!(data.is_empty(), "precondition: everything held");
        assert_eq!(
            ledger.reserved_bytes(),
            bound as u64,
            "precondition: at the bound"
        );
        let mut data = b"y".to_vec();
        copy.push(&mut data);
        assert_eq!(
            data.len(),
            bound + 1,
            "past the bound, the held bytes pass on with the read that crossed it"
        );
        assert_eq!(data.last(), Some(&b'y'));
        assert_eq!(ledger.reserved_bytes(), 0);
        let mut data = b"z".to_vec();
        copy.push(&mut data);
        assert_eq!(data, b"z", "and every later read passes at once");
        assert_eq!(copy.finish(true).err(), Some(NoKeptBody::OverBound));

        let mut copy = ParseCopy::new(Some(&ledger));
        copy.push(&mut b"<Result>".to_vec());
        assert_eq!(copy.finish(false).err(), Some(NoKeptBody::Aborted));
        drop(ParseCopy::new(Some(&ledger)));
        assert_eq!(ledger.reserved_bytes(), 0);
    }

    /// A result document is applied; a `200` carrying an `<Error>` is judged by its code as an
    /// S3 `5xx` is; a body cut short or over the parse bound is an unknown outcome (O8).
    #[test]
    fn a_passed_result_is_judged_by_its_document() {
        let kept = |body: &'static [u8]| PassedResult {
            kept: Ok(KeptBody {
                body: Bytes::from_static(body),
                _reservation: crate::inflight_ledger::Reservation::none(),
            }),
        };
        assert_eq!(
            kept(b"<CopyObjectResult><ETag>e</ETag></CopyObjectResult>").effect(),
            WriteEffect::Applied
        );
        assert_eq!(
            kept(b"<Error><Code>InternalError</Code></Error>").effect(),
            WriteEffect::MayHaveApplied
        );
        assert_eq!(
            kept(b"<Error><Code>SlowDown</Code></Error>").effect(),
            WriteEffect::NotApplied
        );
        for why in [NoKeptBody::Aborted, NoKeptBody::OverBound] {
            assert_eq!(
                PassedResult { kept: Err(why) }.effect(),
                WriteEffect::Applied,
                "{why:?}"
            );
        }
    }

    #[tokio::test]
    async fn the_body_abort_error_is_produced() {
        let error = tokio::time::timeout(Duration::from_secs(5), body_abort_error())
            .await
            .expect("the abort error is produced promptly");
        assert!(error.is_some());
    }

    /// A passed-through body over `upstream`, and the result its hold's work receives.
    fn body_reporting_its_result(
        upstream: tokio::io::DuplexStream,
        raw: &[u8],
        framing: Framing,
    ) -> (PassThroughBody, oneshot::Receiver<Arc<PassedResult>>) {
        let hold = ResultHold::new();
        let (tx, rx) = oneshot::channel();
        hold.register(move |result| async move {
            let _ = tx.send(result);
        });
        let body = PassThroughBody::new(
            Box::new(upstream),
            raw.to_vec(),
            framing,
            ParseCopy::new(None),
            hold,
        );
        (body, rx)
    }

    /// A chunked body over an in-memory upstream: each chunk is a frame as soon as it
    /// arrives, the result goes to the hold at the end, and a cut body ends with an error.
    #[tokio::test]
    async fn a_passed_through_body_streams_and_aborts() {
        let (upstream, mut origin) = tokio::io::duplex(1024);
        let (mut body, rx) =
            body_reporting_its_result(upstream, b"1\r\n", Framing::Chunked(ChunkedDecoder::new()));
        origin.write_all(b" \r\n").await.unwrap();
        let first = body.frame().await.unwrap().unwrap().into_data().unwrap();
        assert_eq!(
            first.as_ref(),
            b" ",
            "the whitespace is a frame before anything follows"
        );
        origin
            .write_all(b"8\r\n<Result>\r\n0\r\n\r\n")
            .await
            .unwrap();
        let second = body.frame().await.unwrap().unwrap().into_data().unwrap();
        assert_eq!(second.as_ref(), b"<Result>");
        assert!(body.frame().await.is_none());
        let result = rx.await.expect("the result");
        assert_eq!(
            result.kept.as_ref().expect("the copy").body.as_ref(),
            b"<Result>"
        );

        let (upstream, mut origin) = tokio::io::duplex(1024);
        let (mut body, rx) =
            body_reporting_its_result(upstream, b"", Framing::Chunked(ChunkedDecoder::new()));
        origin.write_all(b"1\r\n \r\n").await.unwrap();
        assert!(body.frame().await.unwrap().is_ok());
        drop(origin);
        assert!(
            body.frame().await.unwrap().is_err(),
            "a body cut short ends with an error"
        );
        assert!(body.frame().await.is_none());
        let result = rx.await.expect("the result");
        assert_eq!(result.kept.as_ref().err(), Some(&NoKeptBody::Aborted));
    }

    /// A declared length: the result goes to the hold with the last bytes, since hyper may
    /// drop the body without asking for more once the length is met. The leading whitespace
    /// passes at once; the document from its first byte goes on with the end.
    #[tokio::test]
    async fn a_passed_through_body_of_declared_length_ends_its_hold_with_its_last_bytes() {
        let (upstream, mut origin) = tokio::io::duplex(1024);
        let (mut body, rx) = body_reporting_its_result(upstream, b"  <R>", Framing::Length(9));
        assert_eq!(
            body.frame()
                .await
                .unwrap()
                .unwrap()
                .into_data()
                .unwrap()
                .as_ref(),
            b"  "
        );
        origin.write_all(b"</R>").await.unwrap();
        assert_eq!(
            body.frame()
                .await
                .unwrap()
                .unwrap()
                .into_data()
                .unwrap()
                .as_ref(),
            b"<R></R>"
        );
        drop(body);
        let result = rx.await.expect("the result");
        assert_eq!(
            result.kept.as_ref().expect("the copy").body.as_ref(),
            b"<R></R>"
        );
    }

    /// What a body's reader saw, frame by frame.
    #[derive(Debug, PartialEq)]
    enum Seen {
        Data(Vec<u8>),
        Error,
        End,
    }

    /// Consequence (c): the result document and the end of the body wait for the hold's work.
    /// The leading whitespace passes at once. Under a declared length the document is held
    /// with the last bytes; chunked, the document is held with the terminator even when it
    /// arrives in an earlier read (`middle`, sent alone before the end); a cut body ends with
    /// its error and none of the document it held.
    #[tokio::test]
    async fn the_end_of_a_passed_through_body_waits_for_its_result_work() {
        let cases = [
            (
                "declared length",
                Framing::Length(9),
                &b" "[..],
                &b"<Res"[..],
                &b"ult>"[..],
                vec![Seen::Data(b"<Result>".to_vec()), Seen::End],
            ),
            (
                "chunked, the result with its terminator",
                Framing::Chunked(ChunkedDecoder::new()),
                &b"1\r\n \r\n"[..],
                &b""[..],
                &b"8\r\n<Result>\r\n0\r\n\r\n"[..],
                vec![Seen::Data(b"<Result>".to_vec()), Seen::End],
            ),
            (
                "chunked, the result before its terminator",
                Framing::Chunked(ChunkedDecoder::new()),
                &b"1\r\n \r\n"[..],
                &b"8\r\n<Result>\r\n"[..],
                &b"0\r\n\r\n"[..],
                vec![Seen::Data(b"<Result>".to_vec()), Seen::End],
            ),
            (
                "cut short after the result",
                Framing::Chunked(ChunkedDecoder::new()),
                &b"1\r\n \r\n"[..],
                &b"8\r\n<Result>\r\n"[..],
                &b""[..],
                vec![Seen::Error, Seen::End],
            ),
        ];
        for (label, framing, first, middle, rest, held) in cases {
            let (upstream, mut origin) = tokio::io::duplex(1024);
            let hold = ResultHold::new();
            let (started_tx, started_rx) = oneshot::channel();
            let (finish_tx, finish_rx) = oneshot::channel::<()>();
            hold.register(move |result| async move {
                let _ = started_tx.send(result.effect());
                let _ = finish_rx.await;
            });
            let mut body = PassThroughBody::new(
                Box::new(upstream),
                Vec::new(),
                framing,
                ParseCopy::new(None),
                hold,
            );
            let (seen_tx, mut seen_rx) = mpsc::unbounded_channel();
            let reader = tokio::spawn(async move {
                loop {
                    let seen = match body.frame().await {
                        None => Seen::End,
                        Some(Err(_)) => Seen::Error,
                        Some(Ok(frame)) => Seen::Data(frame.into_data().unwrap().to_vec()),
                    };
                    let end = seen == Seen::End;
                    let _ = seen_tx.send(seen);
                    if end {
                        return;
                    }
                }
            });
            origin.write_all(first).await.unwrap();
            assert!(
                matches!(seen_rx.recv().await, Some(Seen::Data(_))),
                "{label}: the leading whitespace passes at once"
            );
            if !middle.is_empty() {
                origin.write_all(middle).await.unwrap();
                tokio::time::sleep(Duration::from_millis(200)).await;
                assert!(
                    seen_rx.try_recv().is_err(),
                    "{label}: the result does not reach the reader before the end of the body"
                );
            }
            if rest.is_empty() {
                drop(origin);
            } else {
                origin.write_all(rest).await.unwrap();
            }
            let effect = tokio::time::timeout(Duration::from_secs(5), started_rx)
                .await
                .expect("the work starts")
                .expect("the work starts");
            assert_eq!(effect, WriteEffect::Applied, "{label}");
            tokio::time::sleep(Duration::from_millis(200)).await;
            assert!(
                seen_rx.try_recv().is_err(),
                "{label}: nothing more reaches the reader while the work runs"
            );
            finish_tx.send(()).unwrap();
            for expected in held {
                let seen = tokio::time::timeout(Duration::from_secs(5), seen_rx.recv())
                    .await
                    .expect("the end follows the work")
                    .expect("the end follows the work");
                assert_eq!(seen, expected, "{label}");
            }
            reader.await.unwrap();
        }
    }

    /// A log capture for the hold's backstop WARN.
    #[derive(Clone)]
    struct LogSink(Arc<std::sync::Mutex<Vec<u8>>>);
    impl std::io::Write for LogSink {
        fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
            self.0
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .extend_from_slice(buf);
            Ok(buf.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }
    impl<'a> tracing_subscriber::fmt::MakeWriter<'a> for LogSink {
        type Writer = LogSink;
        fn make_writer(&'a self) -> Self::Writer {
            self.clone()
        }
    }
    /// Work that outlasts [`result_hold_bound`] does not hold the result longer: after the
    /// bound, the result document and the end go to the client without it, with a WARN. This
    /// is the one way the result reaches the client before its re-stamp.
    // The default current-thread runtime: the body's release is polled on the test thread,
    // where the log capture is installed.
    #[tokio::test]
    async fn a_result_whose_work_outlasts_the_bound_is_released_with_a_warning() {
        let sink = LogSink(Arc::new(std::sync::Mutex::new(Vec::new())));
        let _log = tracing::subscriber::set_default(
            tracing_subscriber::fmt()
                .with_writer(sink.clone())
                .with_max_level(tracing::Level::WARN)
                .without_time()
                .with_ansi(false)
                .finish(),
        );
        let (upstream, mut origin) = tokio::io::duplex(1024);
        let hold = ResultHold::new();
        let (started_tx, mut started_rx) = oneshot::channel();
        hold.register(move |_result| async move {
            let _ = started_tx.send(());
            std::future::pending::<()>().await;
        });
        let mut body = PassThroughBody::new(
            Box::new(upstream),
            Vec::new(),
            Framing::Chunked(ChunkedDecoder::new()),
            ParseCopy::new(None),
            hold,
        );
        origin.write_all(b"1\r\n \r\n").await.unwrap();
        let first = tokio::time::timeout(Duration::from_secs(5), body.frame())
            .await
            .expect("the leading whitespace passes at once")
            .expect("a frame")
            .expect("data")
            .into_data()
            .unwrap();
        assert_eq!(first.as_ref(), b" ");
        let sent = Instant::now();
        origin
            .write_all(b"8\r\n<Result>\r\n0\r\n\r\n")
            .await
            .unwrap();
        let held = tokio::time::timeout(result_hold_bound() * 3, body.frame())
            .await
            .unwrap_or_else(|_| {
                panic!(
                    "the backstop must release the held result within {:?} of the end, \
                     not wait for work that never finishes",
                    result_hold_bound() * 3
                )
            })
            .expect("a frame")
            .expect("data")
            .into_data()
            .unwrap();
        let waited = sent.elapsed();
        assert_eq!(
            held.as_ref(),
            b"<Result>",
            "the result document after the bound"
        );
        assert!(
            waited >= result_hold_bound(),
            "the result is held for the whole bound ({:?}), released after {waited:?}",
            result_hold_bound()
        );
        assert!(
            started_rx.try_recv().is_ok(),
            "precondition: the result's work started, and has not finished"
        );
        assert!(
            tokio::time::timeout(Duration::from_secs(5), body.frame())
                .await
                .expect("the end follows the result")
                .is_none(),
            "the body ends after the result"
        );
        let logged = String::from_utf8_lossy(
            &sink
                .0
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner),
        )
        .into_owned();
        assert!(
            logged.contains("WARN") && logged.contains("go to the client without it"),
            "the release past the bound is logged as a WARN: {logged:?}"
        );
    }
    /// A body dropped before its end (the client went away) runs its hold's work on the
    /// unknown outcome, and work registered after that runs at once.
    #[tokio::test]
    async fn a_passed_through_body_dropped_before_its_end_runs_its_result_work() {
        let (upstream, _origin) = tokio::io::duplex(1024);
        let hold = ResultHold::new();
        let (tx, rx) = oneshot::channel();
        hold.register(move |result| async move {
            let _ = tx.send(result);
        });
        let body = PassThroughBody::new(
            Box::new(upstream),
            Vec::new(),
            Framing::Chunked(ChunkedDecoder::new()),
            ParseCopy::new(None),
            hold.clone(),
        );
        drop(body);
        let result = tokio::time::timeout(Duration::from_secs(5), rx)
            .await
            .expect("the work runs")
            .expect("the work runs");
        assert_eq!(result.kept.as_ref().err(), Some(&NoKeptBody::Aborted));
        assert_eq!(result.effect(), WriteEffect::Applied);
        let (late_tx, late_rx) = oneshot::channel();
        hold.register(move |result| async move {
            let _ = late_tx.send(result.effect());
        });
        assert_eq!(
            tokio::time::timeout(Duration::from_secs(5), late_rx)
                .await
                .expect("late work runs at once")
                .expect("late work runs at once"),
            WriteEffect::Applied
        );
    }
    /// Every framing a `2xx` head can declare, read through [`UpstreamHead::pass_through`]
    /// from a loopback origin that sends the head, pauses, sends the body and closes: the body
    /// handed on is exactly the body the origin sent, the head handed on declares no length
    /// other than that body's, and the result's effect is judged from the whole body.
    #[tokio::test]
    async fn a_passed_through_body_is_the_whole_origin_body_under_every_framing() {
        let error = "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n<Error><Code>SlowDown</Code><Message>Please reduce your request rate.</Message></Error>";
        let result = "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n<CopyObjectResult><ETag>&quot;2222222222222222bbbbbbbbbbbbbbbb&quot;</ETag></CopyObjectResult>";
        let mut cases: Vec<(String, String, String, String, WriteEffect)> = Vec::new();
        for (document, effect) in [
            (error, WriteEffect::NotApplied),
            (result, WriteEffect::Applied),
        ] {
            let body = format!("  {document}");
            let n = body.len();
            let doc = if effect == WriteEffect::Applied {
                "result"
            } else {
                "error"
            };
            for (framing, head, wire) in [
                (
                    "chunked",
                    "HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n\r\n".to_string(),
                    format!("{n:x}\r\n{body}\r\n0\r\n\r\n"),
                ),
                (
                    "length",
                    format!("HTTP/1.1 200 OK\r\nContent-Length: {n}\r\n\r\n"),
                    body.clone(),
                ),
                (
                    "length list",
                    format!("HTTP/1.1 200 OK\r\nContent-Length: {n}, {n}\r\n\r\n"),
                    body.clone(),
                ),
                (
                    "close, HTTP/1.1",
                    "HTTP/1.1 200 OK\r\nConnection: close\r\n\r\n".to_string(),
                    body.clone(),
                ),
                (
                    "close, HTTP/1.0",
                    "HTTP/1.0 200 OK\r\n\r\n".to_string(),
                    body.clone(),
                ),
                (
                    "unparsable length",
                    "HTTP/1.1 200 OK\r\nContent-Length: many\r\n\r\n".to_string(),
                    body.clone(),
                ),
                (
                    "conflicting lengths",
                    format!("HTTP/1.1 200 OK\r\nContent-Length: {n}\r\nContent-Length: 1\r\n\r\n"),
                    body.clone(),
                ),
                (
                    "identity coding, close",
                    "HTTP/1.1 200 OK\r\nTransfer-Encoding: identity\r\nConnection: close\r\n\r\n"
                        .to_string(),
                    body.clone(),
                ),
                (
                    "identity coding, length",
                    format!(
                        "HTTP/1.1 200 OK\r\nTransfer-Encoding: identity\r\nContent-Length: {n}\r\n\r\n"
                    ),
                    body.clone(),
                ),
            ] {
                cases.push((
                    format!("{framing}, {doc}"),
                    head,
                    wire,
                    body.clone(),
                    effect,
                ));
            }
        }
        cases.push((
            "204, no length".to_string(),
            "HTTP/1.1 204 No Content\r\n\r\n".to_string(),
            String::new(),
            String::new(),
            WriteEffect::Applied,
        ));
        let mut wrong = Vec::new();
        for (label, head, wire, expected, effect) in &cases {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap();
            let (head, wire) = (head.clone(), wire.clone());
            tokio::spawn(async move {
                let (mut stream, _) = listener.accept().await.unwrap();
                let _ = stream.write_all(head.as_bytes()).await;
                let _ = stream.flush().await;
                tokio::time::sleep(Duration::from_millis(50)).await;
                let _ = stream.write_all(wire.as_bytes()).await;
                let _ = stream.shutdown().await;
            });
            let mut stream = IdleBoundStream::new(
                UpstreamStream::Plain(TcpStream::connect(addr).await.unwrap()),
                Duration::from_secs(5),
            );
            let mut response = ResponseBuffer::new(1 << 20, None);
            let sent = RequestSent {
                at: Instant::now(),
                body_bytes: 0,
            };
            let start = await_final_head(&mut stream, &sent, &mut response)
                .await
                .unwrap();
            let upstream = UpstreamHead {
                stream,
                response,
                start,
                path_and_query: "/b/k".to_string(),
            };
            let Ok(Ok(passed)) = upstream.pass_through(None) else {
                wrong.push(format!("{label}: the 2xx head was not passed through"));
                continue;
            };
            let lengths: Vec<String> = passed
                .parts
                .headers
                .get_all(hyper::header::CONTENT_LENGTH)
                .iter()
                .map(|v| v.to_str().unwrap_or("?").to_string())
                .collect();
            // hyper chunk-frames a body of unknown length itself, adding `chunked` to any
            // coding the head still names, so the head must name none.
            let codings: Vec<String> = passed
                .parts
                .headers
                .get_all(hyper::header::TRANSFER_ENCODING)
                .iter()
                .map(|v| v.to_str().unwrap_or("?").to_string())
                .collect();
            let hold = passed
                .parts
                .extensions
                .get::<ResultHold>()
                .expect("the head carries its hold")
                .clone();
            let (tx, rx) = oneshot::channel();
            hold.register(move |result| async move {
                let _ = tx.send(result.effect());
            });
            let mut body = passed.into_response().into_body();
            let mut got = Vec::new();
            let mut failed = None;
            loop {
                match tokio::time::timeout(Duration::from_secs(10), body.frame()).await {
                    Err(_) => {
                        failed = Some("no frame within 10 s".to_string());
                        break;
                    }
                    Ok(None) => break,
                    Ok(Some(Err(e))) => {
                        failed = Some(format!("body error: {e}"));
                        break;
                    }
                    Ok(Some(Ok(frame))) => {
                        if let Ok(data) = frame.into_data() {
                            got.extend_from_slice(&data);
                        }
                    }
                }
            }
            drop(body);
            let settled = tokio::time::timeout(Duration::from_secs(10), rx)
                .await
                .ok()
                .and_then(|r| r.ok());
            let declared_ok = lengths.iter().all(|v| *v == expected.len().to_string());
            if failed.is_some()
                || got != expected.as_bytes()
                || settled != Some(*effect)
                || !declared_ok
                || !codings.is_empty()
            {
                wrong.push(format!(
                    "{label}: {} of {} body bytes {:?}, error {:?}, Content-Length {:?}, Transfer-Encoding {:?}, effect {:?} (want {:?})",
                    got.len(),
                    expected.len(),
                    String::from_utf8_lossy(&got),
                    failed,
                    lengths,
                    codings,
                    settled,
                    effect
                ));
            }
        }
        assert!(
            wrong.is_empty(),
            "{} of {} framings were not passed through whole:\n{}",
            wrong.len(),
            cases.len(),
            wrong.join("\n")
        );
    }
    /// The interim response S3 sends to a request carrying `Expect: 100-continue`.
    const CONTINUE: &str = "HTTP/1.1 100 Continue\r\n\r\n";
    /// A loopback origin that sends `head`, pauses, sends `wire` and then closes, or, when
    /// `keep_open`, holds the connection open for 30 s after `wire`.
    async fn origin_sending(head: String, wire: String, keep_open: bool) -> std::net::SocketAddr {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let _ = stream.write_all(head.as_bytes()).await;
            let _ = stream.flush().await;
            tokio::time::sleep(Duration::from_millis(100)).await;
            let _ = stream.write_all(wire.as_bytes()).await;
            let _ = stream.flush().await;
            if keep_open {
                tokio::time::sleep(Duration::from_secs(30)).await;
            }
            let _ = stream.shutdown().await;
        });
        addr
    }
    /// `method`'s response from the origin at `addr`, read through
    /// [`UpstreamHead::into_buffered`] as the buffered write path reads it.
    async fn buffered_from(
        addr: std::net::SocketAddr,
        method: &hyper::Method,
    ) -> Result<BufferedResponse> {
        let mut stream = IdleBoundStream::new(
            UpstreamStream::Plain(TcpStream::connect(addr).await.unwrap()),
            Duration::from_secs(5),
        );
        let mut response = ResponseBuffer::new(1 << 20, None);
        let sent = RequestSent {
            at: Instant::now(),
            body_bytes: 0,
        };
        let start = await_final_head(&mut stream, &sent, &mut response)
            .await
            .unwrap();
        UpstreamHead {
            stream,
            response,
            start,
            path_and_query: "/b/k".to_string(),
        }
        .into_buffered(method)
        .await
    }
    /// The buffered write path reads a response with no `Content-Length` and no chunked coding
    /// to the close (RFC 9112 § 6.3 item 8), and matches the chunked coding whatever its case
    /// (§ 7), so an S3 error whose body arrives after its head is judged from its body: an
    /// `InternalError` is [`WriteEffect::MayHaveApplied`], not an empty `NotApplied`. Each
    /// framing is read the same way after a `100 Continue`.
    #[tokio::test]
    async fn a_buffered_write_response_is_read_whole_under_every_framing() {
        let internal = "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n<Error><Code>InternalError</Code><Message>We encountered an internal error. Please try again.</Message></Error>";
        let slow = "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n<Error><Code>SlowDown</Code><Message>Please reduce your request rate.</Message></Error>";
        let mut wrong = Vec::new();
        let mut cases = 0;
        for (document, effect) in [
            (internal, WriteEffect::MayHaveApplied),
            (slow, WriteEffect::NotApplied),
        ] {
            let n = document.len();
            for (framing, head, wire) in [
                (
                    "close, HTTP/1.1",
                    "HTTP/1.1 500 Internal Server Error\r\nConnection: close\r\n\r\n".to_string(),
                    document.to_string(),
                ),
                (
                    "close, HTTP/1.0",
                    "HTTP/1.0 500 Internal Server Error\r\n\r\n".to_string(),
                    document.to_string(),
                ),
                (
                    "unparsable length, close",
                    "HTTP/1.1 500 Internal Server Error\r\nContent-Length: many\r\n\r\n"
                        .to_string(),
                    document.to_string(),
                ),
                (
                    "Chunked, capitalised",
                    "HTTP/1.1 500 Internal Server Error\r\nTransfer-Encoding: Chunked\r\n\r\n"
                        .to_string(),
                    format!("{n:x}\r\n{document}\r\n0\r\n\r\n"),
                ),
                (
                    "length",
                    format!("HTTP/1.1 500 Internal Server Error\r\nContent-Length: {n}\r\n\r\n"),
                    document.to_string(),
                ),
            ] {
                for prelude in ["", CONTINUE] {
                    cases += 1;
                    let addr =
                        origin_sending(format!("{prelude}{head}"), wire.clone(), false).await;
                    let label = if prelude.is_empty() {
                        format!("{framing}, {effect:?}")
                    } else {
                        format!("{framing} after 100 Continue, {effect:?}")
                    };
                    let buffered = match tokio::time::timeout(
                        Duration::from_secs(10),
                        buffered_from(addr, &hyper::Method::PUT),
                    )
                    .await
                    {
                        Ok(Ok(buffered)) => buffered,
                        other => {
                            wrong.push(format!(
                                "{label}: no response ({:?})",
                                other.map(|r| r.err())
                            ));
                            continue;
                        }
                    };
                    let response = buffered.into_response();
                    let got_effect = write_effect(&response, false);
                    let body = response.into_body().collect().await.unwrap().to_bytes();
                    if body.as_ref() != document.as_bytes() || got_effect != effect {
                        wrong.push(format!(
                            "{label}: body {:?} ({} of {n} bytes), effect {got_effect:?}",
                            String::from_utf8_lossy(&body),
                            body.len()
                        ));
                    }
                }
            }
        }
        // A response that cannot carry a body is complete at its head, even on a connection
        // the origin keeps open.
        for (label, method, head) in [
            ("204", hyper::Method::PUT, "HTTP/1.1 204 No Content\r\n\r\n"),
            (
                "304",
                hyper::Method::PUT,
                "HTTP/1.1 304 Not Modified\r\n\r\n",
            ),
            ("HEAD", hyper::Method::HEAD, "HTTP/1.1 200 OK\r\n\r\n"),
        ] {
            cases += 1;
            let addr = origin_sending(head.to_string(), String::new(), true).await;
            match tokio::time::timeout(Duration::from_secs(3), buffered_from(addr, &method)).await {
                Ok(Ok(buffered)) if buffered.body.is_empty() => {}
                Ok(Ok(buffered)) => {
                    wrong.push(format!("{label}: body {:?}", buffered.body));
                }
                Ok(Err(e)) => wrong.push(format!("{label}: {e}")),
                Err(_) => wrong.push(format!("{label}: waited past 3 s for a bodiless response")),
            }
        }
        assert!(
            wrong.is_empty(),
            "{} of {cases} buffered responses were not read whole:\n{}",
            wrong.len(),
            wrong.join("\n")
        );
    }

    /// How the buffered write path reads a write's response: as a status and the effect it has
    /// on the cache, or as an error that leaves the write's outcome unknown.
    #[derive(Debug, PartialEq)]
    enum Read {
        Response(StatusCode, WriteEffect),
        OutcomeUnknown,
    }

    /// How the buffered write path reads a PUT answered with `head`, a pause, then `wire` and a
    /// close.
    async fn read_as(head: &str, wire: &str) -> std::result::Result<Read, String> {
        let addr = origin_sending(head.to_string(), wire.to_string(), false).await;
        match tokio::time::timeout(
            Duration::from_secs(10),
            buffered_from(addr, &hyper::Method::PUT),
        )
        .await
        {
            Err(_) => Err("no response within 10 s".to_string()),
            Ok(Ok(buffered)) => {
                let status = buffered.parts.status;
                let response = buffered.into_response();
                Ok(Read::Response(status, write_effect(&response, false)))
            }
            Ok(Err(e)) if write_outcome_unknown(&e) => Ok(Read::OutcomeUnknown),
            Ok(Err(e)) => Err(format!("an error not marked outcome-unknown: {e}")),
        }
    }

    /// The cases of `cases` that `read_as` does not read as their expected [`Read`].
    async fn misread(cases: Vec<(String, &str, &str, Read)>) -> Vec<String> {
        let mut wrong = Vec::new();
        for (label, head, wire, want) in cases {
            match read_as(head, wire).await {
                Ok(got) if got == want => {}
                got => wrong.push(format!("{label}: read {got:?}, want {want:?}")),
            }
        }
        wrong
    }

    /// A `100 Continue` before a write's final response is never the response. An unframed
    /// final response read to the close is judged as it would be without it, and a close
    /// before the final head is complete leaves the outcome unknown, as the same close does
    /// with no `100 Continue`.
    #[tokio::test]
    async fn a_100_continue_before_the_final_response_is_never_the_response() {
        let cases = vec![
            (
                "unframed 200 read to the close".to_string(),
                CONTINUE,
                "HTTP/1.1 200 OK\r\nETag: \"v2\"\r\nConnection: close\r\n\r\n",
                Read::Response(StatusCode::OK, WriteEffect::Applied),
            ),
            (
                "close before a final head".to_string(),
                CONTINUE,
                "",
                Read::OutcomeUnknown,
            ),
            (
                "close mid final head".to_string(),
                CONTINUE,
                "HTTP/1.1 200 OK\r\nETag: \"v2\"\r\n",
                Read::OutcomeUnknown,
            ),
        ];
        let n = cases.len();
        let wrong = misread(cases).await;
        assert!(
            wrong.is_empty(),
            "{} of {n} responses after a 100 Continue were misread:\n{}",
            wrong.len(),
            wrong.join("\n")
        );
    }

    /// With no `100 Continue`, a close before any response head keeps the error it has always
    /// had, word for word.
    #[tokio::test]
    async fn a_close_before_any_response_head_keeps_its_error() {
        let addr = origin_sending(String::new(), String::new(), false).await;
        let read = tokio::time::timeout(
            Duration::from_secs(10),
            buffered_from(addr, &hyper::Method::PUT),
        )
        .await
        .expect("no answer within 10 s");
        match read {
            Err(ProxyError::HttpError(message)) => assert_eq!(
                message,
                "request sent, outcome unknown: Invalid HTTP response: no header end found"
            ),
            Err(e) => panic!("a close before any head gave {e:?}"),
            Ok(buffered) => panic!(
                "a close before any head was read as a {} response",
                buffered.parts.status
            ),
        }
    }

    /// A write's response that the origin closes before its body is complete was cut short, so
    /// the write's outcome is unknown, with or without a `100 Continue` first: a body shorter
    /// than its `Content-Length`, or a chunked body with no zero-size chunk.
    #[tokio::test]
    async fn a_write_response_closed_before_its_body_ends_leaves_the_outcome_unknown() {
        let mut cases = Vec::new();
        for prelude in ["", CONTINUE] {
            let after = if prelude.is_empty() {
                ""
            } else {
                " after 100 Continue"
            };
            for (framing, head, wire) in [
                (
                    "Content-Length 10, 3 bytes",
                    "HTTP/1.1 200 OK\r\nETag: \"v2\"\r\nContent-Length: 10\r\n\r\n",
                    "abc",
                ),
                (
                    "chunked, no zero-size chunk",
                    "HTTP/1.1 200 OK\r\nETag: \"v2\"\r\nTransfer-Encoding: chunked\r\n\r\n",
                    "3\r\nabc\r\n",
                ),
            ] {
                cases.push((format!("{framing}{after}"), prelude, head, wire));
            }
        }
        let n = cases.len();
        let mut wrong = Vec::new();
        for (label, prelude, head, wire) in cases {
            match read_as(&format!("{prelude}{head}"), wire).await {
                Ok(Read::OutcomeUnknown) => {}
                got => wrong.push(format!("{label}: read {got:?}, want OutcomeUnknown")),
            }
        }
        assert!(
            wrong.is_empty(),
            "{} of {n} responses cut short by a close were not outcome-unknown:\n{}",
            wrong.len(),
            wrong.join("\n")
        );
    }
}
