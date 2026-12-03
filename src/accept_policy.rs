//! Accept-error policy shared by every listener.
//!
//! An accept loop must never end on an accept error, must not spin when the error is resource
//! exhaustion, and must not write one log line per failed accept. This module owns the
//! classification (`accept_error_backoff`), the pause (`ACCEPT_ERROR_BACKOFF`) and the
//! rate-limited logger (`AcceptErrorLog`) so the health, metrics, dashboard, HTTP, TCP
//! passthrough and TLS listeners all behave the same way.
//!
//! It also owns the data-plane listeners' connection limits (`ConnectionLimiter`): a cap on
//! open connections, a cap per source address and the header-read timeout, shared by the HTTP
//! listener, the HTTPS passthrough and the TLS listener.

use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::net::{IpAddr, SocketAddr};
use std::pin::Pin;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};
use std::time::{Duration, Instant};
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tracing::{debug, warn};

/// At most one accept-error `warn!` per listener per this interval; the line carries how many
/// errors were suppressed since the previous one.
const ACCEPT_ERROR_LOG_INTERVAL: Duration = Duration::from_secs(60);

/// Pause after an accept error that is not about one connection.
///
/// An accept that fails for lack of descriptors or memory (EMFILE, ENFILE, ENOBUFS, ENOMEM)
/// leaves the pending connection in the backlog, so the next `accept` fails at once and an
/// unpaused loop spins a core. 100 ms caps that at ten attempts a second and delays recovery by
/// at most 100 ms once a descriptor frees.
const ACCEPT_ERROR_BACKOFF: Duration = Duration::from_millis(100);

/// How long to wait before the next accept after `e`. `None` means retry immediately.
///
/// Errors about the one connection being accepted (the peer aborted or reset it before accept
/// returned, a protocol error on it, or an interrupted call) retry at once: the next connection
/// is unaffected. Everything else, resource exhaustion included, backs off. No accept error is
/// treated as fatal: the listener keeps its port for as long as the process runs.
pub(crate) fn accept_error_backoff(e: &std::io::Error) -> Option<Duration> {
    use std::io::ErrorKind;
    match e.kind() {
        ErrorKind::ConnectionAborted | ErrorKind::ConnectionReset | ErrorKind::Interrupted => {
            return None
        }
        _ => {}
    }
    #[cfg(unix)]
    if e.raw_os_error() == Some(libc::EPROTO) {
        return None;
    }
    Some(ACCEPT_ERROR_BACKOFF)
}

/// Per-listener rate limiter for accept-error log lines.
#[derive(Debug, Default)]
pub struct AcceptErrorLog {
    last_logged: Option<Instant>,
    suppressed: u64,
}

impl AcceptErrorLog {
    pub fn new() -> Self {
        Self::default()
    }

    /// Record one accept error at `now`. Returns `Some(suppressed)` when this error should be
    /// logged, where `suppressed` is how many errors were swallowed since the previous line, and
    /// `None` when it falls inside `ACCEPT_ERROR_LOG_INTERVAL` of the previous line.
    pub fn record(&mut self, now: Instant) -> Option<u64> {
        if self
            .last_logged
            .is_none_or(|t| now.duration_since(t) >= ACCEPT_ERROR_LOG_INTERVAL)
        {
            self.last_logged = Some(now);
            Some(std::mem::take(&mut self.suppressed))
        } else {
            self.suppressed += 1;
            None
        }
    }

    /// Log `e` for `listener_name` (rate-limited) and apply the backoff it calls for. Call this
    /// from an accept loop's error arm, then continue the loop.
    pub async fn on_accept_error(&mut self, listener_name: &str, e: &std::io::Error) {
        let backoff = accept_error_backoff(e);
        if let Some(suppressed) = self.record(Instant::now()) {
            warn!(
                listener = listener_name,
                error = %e,
                suppressed_since_last_log = suppressed,
                backoff_ms = backoff.map_or(0, |d| d.as_millis() as u64),
                "Accept failed; the listener keeps running"
            );
        }
        if let Some(delay) = backoff {
            tokio::time::sleep(delay).await;
        }
    }
}

/// Why a data-plane listener closed a connection without serving it. Each reason has its own
/// counter in `/metrics` `connection_limits` and its own one-WARN-a-minute log line.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ConnectionRefusal {
    /// `server.max_connections` connections were already open on the data-plane listeners.
    ConnectionCap = 0,
    /// `server.max_connections_per_source_ip` connections from the peer's address were open.
    PerSourceCap = 1,
    /// The connection's first request head did not arrive in full within
    /// `server.header_read_timeout`, or it sent nothing in that time. On the TLS listener this
    /// includes a handshake that did not complete within it.
    HeaderReadTimeout = 2,
}

impl ConnectionRefusal {
    fn name(self) -> &'static str {
        match self {
            Self::ConnectionCap => "connection_cap",
            Self::PerSourceCap => "per_source_cap",
            Self::HeaderReadTimeout => "header_read_timeout",
        }
    }

    fn setting(self) -> &'static str {
        match self {
            Self::ConnectionCap => "server.max_connections",
            Self::PerSourceCap => "server.max_connections_per_source_ip",
            Self::HeaderReadTimeout => "server.header_read_timeout",
        }
    }
}

/// The `connection_limits` section of `/metrics`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ConnectionLimitMetrics {
    /// Connections open now on the HTTP listener, the HTTPS passthrough and the TLS listener.
    pub open_connections: u64,
    /// `server.max_connections`; 0 means no cap.
    pub max_connections: u64,
    /// `server.max_connections_per_source_ip`; 0 means no cap.
    pub max_connections_per_source_ip: u64,
    /// Connections closed at accept because `max_connections` connections were open.
    pub refused_connection_cap_total: u64,
    /// Connections closed at accept because the source address had its cap open.
    pub refused_per_source_cap_total: u64,
    /// Connections closed by `header_read_timeout` before their first request head arrived.
    pub header_read_timeouts_total: u64,
}

/// The connection caps and header-read timeout shared by the data-plane listeners.
///
/// One instance per process, built from the `server` config by `HttpProxy::new` and handed to
/// the HTTPS passthrough and the TLS listener, so `max_connections` counts the three listeners
/// together. A listener calls [`Self::try_acquire`] for each accepted connection before it reads
/// a byte, and closes a refused connection without a response.
#[derive(Debug)]
pub struct ConnectionLimiter {
    max_connections: usize,
    max_per_source: usize,
    header_read_timeout: Option<Duration>,
    open: AtomicUsize,
    /// Open connections per source address, touched only when `max_per_source` is non-zero.
    per_source: Mutex<HashMap<IpAddr, usize>>,
    refusals: [AtomicU64; 3],
    logs: Mutex<[AcceptErrorLog; 3]>,
}

impl ConnectionLimiter {
    /// `0` for either cap, or a zero timeout, turns that limit off.
    pub fn new(
        max_connections: usize,
        max_per_source: usize,
        header_read_timeout: Duration,
    ) -> Self {
        Self {
            max_connections,
            max_per_source,
            header_read_timeout: (!header_read_timeout.is_zero()).then_some(header_read_timeout),
            open: AtomicUsize::new(0),
            per_source: Mutex::new(HashMap::new()),
            refusals: Default::default(),
            logs: Mutex::new(Default::default()),
        }
    }

    /// The limits `server.max_connections`, `server.max_connections_per_source_ip` and
    /// `server.header_read_timeout` configure.
    pub fn from_config(server: &crate::config::ServerConfig) -> Self {
        Self::new(
            server.max_connections,
            server.max_connections_per_source_ip,
            server.header_read_timeout,
        )
    }

    /// No cap and no timeout, for a listener built without the process's shared limiter.
    pub fn unlimited() -> Self {
        Self::new(0, 0, Duration::ZERO)
    }

    /// `None` when `server.header_read_timeout` is zero.
    pub fn header_read_timeout(&self) -> Option<Duration> {
        self.header_read_timeout
    }

    /// Take a place for a connection from `peer`, or say which cap refuses it. The place is
    /// held until the returned permit drops.
    pub fn try_acquire(
        self: &Arc<Self>,
        peer: IpAddr,
    ) -> std::result::Result<ConnectionPermit, ConnectionRefusal> {
        let open = self.open.fetch_add(1, Ordering::AcqRel);
        if self.max_connections > 0 && open >= self.max_connections {
            self.open.fetch_sub(1, Ordering::AcqRel);
            return Err(ConnectionRefusal::ConnectionCap);
        }
        let source = if self.max_per_source > 0 {
            // The listeners bind `[::]`, so an IPv4 client arrives as `::ffff:a.b.c.d`.
            let source = peer.to_canonical();
            let mut per_source = self.per_source.lock().unwrap_or_else(|e| e.into_inner());
            let count = per_source.entry(source).or_insert(0);
            if *count >= self.max_per_source {
                drop(per_source);
                self.open.fetch_sub(1, Ordering::AcqRel);
                return Err(ConnectionRefusal::PerSourceCap);
            }
            *count += 1;
            Some(source)
        } else {
            None
        };
        Ok(ConnectionPermit {
            limiter: Arc::clone(self),
            source,
        })
    }

    /// Count a connection closed for `reason`, and log it at most once a minute per reason
    /// with how many were not logged since the previous line.
    pub fn record_refusal(&self, reason: ConnectionRefusal, peer: SocketAddr) {
        self.refusals[reason as usize].fetch_add(1, Ordering::Relaxed);
        let logged = self.logs.lock().unwrap_or_else(|e| e.into_inner())[reason as usize]
            .record(Instant::now());
        if let Some(suppressed) = logged {
            warn!(
                reason = reason.name(),
                setting = reason.setting(),
                peer = %peer,
                suppressed_since_last_log = suppressed,
                "Connection closed by a listener limit"
            );
        }
    }

    /// Account for a connection that `header_read_timeout` closed (hyper's `serve_connection`
    /// returned an error with `is_timeout()`) after `requests_started` requests.
    ///
    /// Before its first request the connection is a refusal: it sent nothing, or a head too
    /// slowly. After one it is an idle keep-alive connection, or a slow later head, closed as
    /// S3 closes idle connections; that is logged at debug and not counted.
    pub fn on_header_read_timeout(&self, requests_started: u64, peer: SocketAddr) {
        if requests_started == 0 {
            self.record_refusal(ConnectionRefusal::HeaderReadTimeout, peer);
        } else {
            debug!(
                peer = %peer,
                requests = requests_started,
                "Keep-alive connection closed: no request head within server.header_read_timeout"
            );
        }
    }

    /// The figures `/metrics` publishes under `connection_limits`.
    pub fn metrics(&self) -> ConnectionLimitMetrics {
        let refused =
            |reason: ConnectionRefusal| self.refusals[reason as usize].load(Ordering::Relaxed);
        ConnectionLimitMetrics {
            open_connections: self.open.load(Ordering::Relaxed) as u64,
            max_connections: self.max_connections as u64,
            max_connections_per_source_ip: self.max_per_source as u64,
            refused_connection_cap_total: refused(ConnectionRefusal::ConnectionCap),
            refused_per_source_cap_total: refused(ConnectionRefusal::PerSourceCap),
            header_read_timeouts_total: refused(ConnectionRefusal::HeaderReadTimeout),
        }
    }
}

/// One open connection's place under a [`ConnectionLimiter`], released on drop.
#[derive(Debug)]
pub struct ConnectionPermit {
    limiter: Arc<ConnectionLimiter>,
    source: Option<IpAddr>,
}

impl ConnectionPermit {
    /// The limiter this permit was taken from.
    pub fn limiter(&self) -> &Arc<ConnectionLimiter> {
        &self.limiter
    }
}

impl Drop for ConnectionPermit {
    fn drop(&mut self) {
        if let Some(source) = self.source {
            let mut per_source = self
                .limiter
                .per_source
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            if let Some(count) = per_source.get_mut(&source) {
                *count = count.saturating_sub(1);
                if *count == 0 {
                    per_source.remove(&source);
                }
            }
        }
        self.limiter.open.fetch_sub(1, Ordering::AcqRel);
    }
}

/// A connection's socket carrying its [`ConnectionPermit`], so the place lasts as long as the
/// socket does. On the TLS listener a CONNECT request upgrades the connection: hyper's
/// connection future then completes while the tunnel keeps the socket.
pub struct PermitIo<T> {
    inner: T,
    _permit: ConnectionPermit,
}

impl<T> PermitIo<T> {
    pub fn new(inner: T, permit: ConnectionPermit) -> Self {
        Self {
            inner,
            _permit: permit,
        }
    }
}

impl<T: AsyncRead + Unpin> AsyncRead for PermitIo<T> {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<std::io::Result<()>> {
        Pin::new(&mut self.get_mut().inner).poll_read(cx, buf)
    }
}

impl<T: AsyncWrite + Unpin> AsyncWrite for PermitIo<T> {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<std::io::Result<usize>> {
        Pin::new(&mut self.get_mut().inner).poll_write(cx, buf)
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        Pin::new(&mut self.get_mut().inner).poll_flush(cx)
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        Pin::new(&mut self.get_mut().inner).poll_shutdown(cx)
    }

    fn poll_write_vectored(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &[std::io::IoSlice<'_>],
    ) -> Poll<std::io::Result<usize>> {
        Pin::new(&mut self.get_mut().inner).poll_write_vectored(cx, bufs)
    }

    fn is_write_vectored(&self) -> bool {
        self.inner.is_write_vectored()
    }
}

/// An HTTP/1 server builder with the header-read timeout applied. hyper's own 30 s default
/// has no effect without a timer (`hyper` 1.8 `common/time.rs`, `Time::check`), which is how
/// every listener ran before `server.header_read_timeout` existed.
pub(crate) fn http1_builder(
    header_read_timeout: Option<Duration>,
) -> hyper::server::conn::http1::Builder {
    let mut builder = hyper::server::conn::http1::Builder::new();
    if let Some(timeout) = header_read_timeout {
        builder
            .timer(hyper_util::rt::TokioTimer::new())
            .header_read_timeout(timeout);
    }
    builder
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The cap refuses the connection past it, counts nothing for the ones it admits, and a
    /// dropped permit frees its place.
    #[test]
    fn the_connection_cap_refuses_past_the_cap_and_a_dropped_permit_frees_a_place() {
        let limiter = Arc::new(ConnectionLimiter::new(2, 0, Duration::ZERO));
        let peer: IpAddr = "192.0.2.1".parse().unwrap();
        let first = limiter.try_acquire(peer).expect("first is under the cap");
        let _second = limiter.try_acquire(peer).expect("second is at the cap");
        assert_eq!(
            limiter.try_acquire(peer).err(),
            Some(ConnectionRefusal::ConnectionCap)
        );
        assert_eq!(limiter.metrics().open_connections, 2);
        drop(first);
        assert_eq!(limiter.metrics().open_connections, 1);
        let _third = limiter
            .try_acquire(peer)
            .expect("a dropped permit frees its place");
    }

    /// The per-source cap counts each address on its own, folds an IPv4-mapped IPv6 peer onto
    /// its IPv4 address, and forgets an address once its last connection closes.
    #[test]
    fn the_per_source_cap_counts_each_address_and_folds_ipv4_mapped_peers() {
        let limiter = Arc::new(ConnectionLimiter::new(0, 1, Duration::ZERO));
        let v4: IpAddr = "192.0.2.1".parse().unwrap();
        let mapped: IpAddr = "::ffff:192.0.2.1".parse().unwrap();
        let other: IpAddr = "192.0.2.2".parse().unwrap();
        let held = limiter.try_acquire(v4).expect("first from the address");
        assert_eq!(
            limiter.try_acquire(mapped).err(),
            Some(ConnectionRefusal::PerSourceCap),
            "the mapped form is the same source"
        );
        let _other = limiter
            .try_acquire(other)
            .expect("another address has its own cap");
        drop(held);
        assert!(limiter.per_source.lock().unwrap().get(&v4).is_none());
        let _again = limiter.try_acquire(mapped).expect("the place was freed");
        assert_eq!(limiter.metrics().open_connections, 2);
    }

    /// Zero caps and a zero timeout refuse nothing and set no timeout.
    #[test]
    fn zero_turns_each_limit_off() {
        let limiter = Arc::new(ConnectionLimiter::new(0, 0, Duration::ZERO));
        let peer: IpAddr = "192.0.2.1".parse().unwrap();
        let held: Vec<_> = (0..10_000)
            .map(|_| limiter.try_acquire(peer).expect("no cap"))
            .collect();
        assert_eq!(held.len(), 10_000);
        assert_eq!(limiter.header_read_timeout(), None);
    }

    /// A refusal is counted under its own reason.
    #[test]
    fn each_refusal_is_counted_under_its_reason() {
        let limiter = ConnectionLimiter::new(1, 1, Duration::from_secs(60));
        let peer: SocketAddr = "192.0.2.1:1".parse().unwrap();
        limiter.record_refusal(ConnectionRefusal::ConnectionCap, peer);
        limiter.record_refusal(ConnectionRefusal::PerSourceCap, peer);
        limiter.record_refusal(ConnectionRefusal::PerSourceCap, peer);
        limiter.record_refusal(ConnectionRefusal::HeaderReadTimeout, peer);
        let m = limiter.metrics();
        assert_eq!(m.refused_connection_cap_total, 1);
        assert_eq!(m.refused_per_source_cap_total, 2);
        assert_eq!(m.header_read_timeouts_total, 1);
        limiter.on_header_read_timeout(1, peer);
        assert_eq!(
            limiter.metrics().header_read_timeouts_total,
            1,
            "a keep-alive close after a request is not a refusal"
        );
        limiter.on_header_read_timeout(0, peer);
        assert_eq!(limiter.metrics().header_read_timeouts_total, 2);
    }

    /// Resource exhaustion backs off; an error about one connection retries at once.
    #[test]
    fn accept_errors_back_off_only_when_not_per_connection() {
        for errno in [libc::EMFILE, libc::ENFILE, libc::ENOBUFS, libc::ENOMEM] {
            assert_eq!(
                accept_error_backoff(&std::io::Error::from_raw_os_error(errno)),
                Some(ACCEPT_ERROR_BACKOFF),
                "errno {} must back off",
                errno
            );
        }
        for errno in [
            libc::ECONNABORTED,
            libc::ECONNRESET,
            libc::EINTR,
            libc::EPROTO,
        ] {
            assert_eq!(
                accept_error_backoff(&std::io::Error::from_raw_os_error(errno)),
                None,
                "errno {} concerns one connection and must retry at once",
                errno
            );
        }
    }

    /// One line per interval: the first error logs, errors inside the interval are counted, and
    /// the first error after it logs again carrying that count.
    #[test]
    fn accept_error_log_is_rate_limited_to_one_line_per_interval() {
        let mut log = AcceptErrorLog::new();
        let t0 = Instant::now();
        assert_eq!(log.record(t0), Some(0), "the first error must log");
        for i in 1..=5u64 {
            assert_eq!(
                log.record(t0 + Duration::from_secs(i)),
                None,
                "error {} inside the interval must be suppressed",
                i
            );
        }
        assert_eq!(
            log.record(t0 + ACCEPT_ERROR_LOG_INTERVAL - Duration::from_millis(1)),
            None,
            "an error just inside the interval must be suppressed"
        );
        assert_eq!(
            log.record(t0 + ACCEPT_ERROR_LOG_INTERVAL),
            Some(6),
            "the first error at the interval must log with the suppressed count"
        );
        assert_eq!(
            log.record(t0 + ACCEPT_ERROR_LOG_INTERVAL + Duration::from_secs(1)),
            None,
            "the interval restarts from the line just logged"
        );
    }
}
