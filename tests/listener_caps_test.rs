//! The data-plane listener limits: `server.max_connections`,
//! `server.max_connections_per_source_ip` and `server.header_read_timeout`.
//!
//! Each test starts the HTTP listener, the HTTPS passthrough and the TLS listener the way `main`
//! does, all three sharing the HTTP proxy's `ConnectionLimiter`, on loopback ports. Requests carry
//! a `Host` the proxy rejects with `400` before any upstream work, so nothing leaves the host.
//!
//! Red sides (each run against this file with the named lever applied to `src/`, which is what
//! the listeners did before the limits existed):
//! * lever A, the connection cap's refusal removed: the connection-cap test reds.
//! * lever B, the per-source refusal removed: the per-source test reds.
//! * lever C, no timer on the HTTP builder: the slow-head and idle keep-alive tests red.
//! * lever D, no timeout on the TLS handshake: the unfinished-handshake test reds.
//!
//! The fleet-shaped and NLB-shaped tests are the controls: 1,200 concurrent connections, more
//! than the 1,000 default request permits, are never refused at the default limits.

use rcgen::generate_simple_self_signed;
use s3_proxy::accept_policy::{ConnectionLimitMetrics, ConnectionLimiter};
use s3_proxy::config::{Config, TlsConfig};
use s3_proxy::http_proxy::HttpProxy;
use s3_proxy::https_proxy::HttpsProxy;
use s3_proxy::shutdown::ShutdownSignal;
use s3_proxy::tls_proxy_listener::TlsProxyListener;
use std::net::{Ipv4Addr, SocketAddr};
use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tempfile::TempDir;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::{TcpSocket, TcpStream};
use tokio::sync::broadcast;

/// Rejected with `400` by the `Host` check (a stray `]`), before any upstream work.
const BAD_HOST_REQUEST: &[u8] = b"GET /bucket/key HTTP/1.1\r\nHost: a]b\r\n\r\n";

struct Proxy {
    http: SocketAddr,
    passthrough: SocketAddr,
    tls: SocketAddr,
    limiter: Arc<ConnectionLimiter>,
    _shutdown: broadcast::Sender<()>,
    _dir: TempDir,
}

fn write_cert_pem(dir: &Path) -> (String, String) {
    let generated = generate_simple_self_signed(vec!["localhost".to_string()])
        .expect("rcgen failed to generate a self-signed cert");
    let cert_path = dir.join("cert.pem");
    let key_path = dir.join("key.pem");
    std::fs::write(&cert_path, generated.cert.pem()).expect("write cert pem");
    std::fs::write(&key_path, generated.key_pair.serialize_pem()).expect("write key pem");
    (
        cert_path.display().to_string(),
        key_path.display().to_string(),
    )
}

/// Start the three data-plane listeners with `edit` applied to a default config, and wait until
/// each accepts and nothing is held open.
async fn start(edit: impl FnOnce(&mut Config)) -> Proxy {
    let _ = rustls::crypto::ring::default_provider().install_default();
    let dir = TempDir::new().expect("tempdir");
    let (cert_path, key_path) = write_cert_pem(dir.path());
    let mut config = Config::default();
    config.cache.cache_dir = dir.path().join("cache");
    config.cache.download_coordination.enabled = false;
    config.cache.ram_cache_enabled = false;
    config.server.tls = Some(TlsConfig {
        enabled: true,
        tls_proxy_port: 0,
        cert_path: cert_path.clone(),
        key_path: key_path.clone(),
        connect_allowlist: None,
        tunnel_refused_addresses: Vec::new(),
    });
    edit(&mut config);
    let config = Arc::new(config);

    // Three distinct free ports: hold all three probes before releasing any.
    let probes: Vec<std::net::TcpListener> = (0..3)
        .map(|_| std::net::TcpListener::bind("127.0.0.1:0").expect("probe bind"))
        .collect();
    let addrs: Vec<SocketAddr> = probes.iter().map(|p| p.local_addr().unwrap()).collect();
    drop(probes);
    let (http, passthrough, tls) = (addrs[0], addrs[1], addrs[2]);

    let http_proxy = HttpProxy::new(http, Arc::clone(&config)).expect("HttpProxy::new");
    let limiter = http_proxy.get_connection_limiter();
    let https_proxy = HttpsProxy::new(passthrough, Arc::clone(&config))
        .with_connection_limiter(Arc::clone(&limiter));
    let tls_listener = TlsProxyListener::new(
        tls,
        &cert_path,
        &key_path,
        http_proxy.get_config(),
        http_proxy.get_cache_manager(),
        http_proxy.get_s3_client(),
        http_proxy.get_range_handler(),
        http_proxy.get_request_semaphore(),
        http_proxy.get_active_connections(),
        None,
        None,
        http_proxy.get_inflight_tracker(),
        None,
    )
    .expect("TlsProxyListener::new")
    .with_connection_limiter(Arc::clone(&limiter));

    let (shutdown, _) = broadcast::channel::<()>(1);
    let signal = ShutdownSignal::new(shutdown.subscribe());
    tokio::spawn(async move {
        let _ = http_proxy.start(signal).await;
    });
    let signal = ShutdownSignal::new(shutdown.subscribe());
    tokio::spawn(async move {
        let _ = https_proxy.start(signal).await;
    });
    let signal = ShutdownSignal::new(shutdown.subscribe());
    tokio::spawn(async move {
        let _ = tls_listener.start(signal).await;
    });

    let proxy = Proxy {
        http,
        passthrough,
        tls,
        limiter,
        _shutdown: shutdown,
        _dir: dir,
    };
    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        if let Ok(mut stream) = TcpStream::connect(proxy.http).await {
            if let Ok(Ok(status)) =
                tokio::time::timeout(Duration::from_secs(5), request_status(&mut stream)).await
            {
                if status.starts_with("HTTP/1.1 400") {
                    break;
                }
            }
        }
        assert!(Instant::now() < deadline, "the HTTP listener never served");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    for addr in [proxy.passthrough, proxy.tls] {
        while TcpStream::connect(addr).await.is_err() {
            assert!(Instant::now() < deadline, "{addr} never accepted");
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }
    wait_open(&proxy.limiter, 0).await;
    proxy
}

async fn connect_from(source: Ipv4Addr, addr: SocketAddr) -> TcpStream {
    let socket = TcpSocket::new_v4().expect("socket");
    socket
        .bind(SocketAddr::from((source, 0)))
        .expect("bind the source address");
    socket.connect(addr).await.expect("connect")
}

/// `true` when the proxy closed the connection (EOF or reset) within `within` without sending
/// anything, `false` while it is still open.
async fn closed_within<S: AsyncRead + Unpin>(stream: &mut S, within: Duration) -> bool {
    let mut buf = [0u8; 1024];
    match tokio::time::timeout(within, stream.read(&mut buf)).await {
        Ok(Ok(0)) | Ok(Err(_)) => true,
        Ok(Ok(n)) => panic!(
            "expected the connection to close with no response, got {:?}",
            String::from_utf8_lossy(&buf[..n])
        ),
        Err(_) => false,
    }
}

/// Send `BAD_HOST_REQUEST` and return the response's status line once its body has arrived.
async fn request_status<S: AsyncRead + AsyncWrite + Unpin>(
    stream: &mut S,
) -> std::io::Result<String> {
    stream.write_all(BAD_HOST_REQUEST).await?;
    stream.flush().await?;
    let mut buf = Vec::new();
    let mut chunk = [0u8; 4096];
    loop {
        let n = stream.read(&mut chunk).await?;
        if n == 0 {
            return Err(std::io::Error::other(format!(
                "closed after {:?}",
                String::from_utf8_lossy(&buf)
            )));
        }
        buf.extend_from_slice(&chunk[..n]);
        let text = String::from_utf8_lossy(&buf).to_string();
        if let Some(head_end) = text.find("\r\n\r\n") {
            let length = text[..head_end]
                .lines()
                .find_map(|l| {
                    let (k, v) = l.split_once(':')?;
                    k.trim()
                        .eq_ignore_ascii_case("content-length")
                        .then(|| v.trim().parse::<usize>().ok())?
                })
                .unwrap_or(0);
            if buf.len() >= head_end + 4 + length {
                return Ok(text.lines().next().unwrap_or_default().to_string());
            }
        }
    }
}

async fn served<S: AsyncRead + AsyncWrite + Unpin>(stream: &mut S) -> String {
    tokio::time::timeout(Duration::from_secs(5), request_status(stream))
        .await
        .expect("no response within 5 s")
        .expect("the request failed")
}

async fn wait_open(limiter: &ConnectionLimiter, open: u64) {
    let deadline = Instant::now() + Duration::from_secs(10);
    while limiter.metrics().open_connections != open {
        assert!(
            Instant::now() < deadline,
            "open_connections never reached {open}: {:?}",
            limiter.metrics()
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

/// The counters are bumped just after the connection is dropped, so wait for them.
async fn wait_metrics(
    limiter: &ConnectionLimiter,
    done: impl Fn(&ConnectionLimitMetrics) -> bool,
) -> ConnectionLimitMetrics {
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        let m = limiter.metrics();
        if done(&m) || Instant::now() >= deadline {
            return m;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

/// Past `max_connections`, counted over all three listeners together, a connection on each
/// listener is closed at accept with no response; a freed place admits the next connection.
#[tokio::test]
async fn a_connection_past_max_connections_is_closed_at_accept_on_each_listener() {
    let proxy = start(|c| c.server.max_connections = 2).await;
    let mut held_http = TcpStream::connect(proxy.http).await.unwrap();
    let held_passthrough = TcpStream::connect(proxy.passthrough).await.unwrap();
    wait_open(&proxy.limiter, 2).await;

    let mut still_open = Vec::new();
    for (name, addr) in [
        ("HTTP", proxy.http),
        ("TLS", proxy.tls),
        ("passthrough", proxy.passthrough),
    ] {
        let mut extra = TcpStream::connect(addr).await.unwrap();
        if !closed_within(&mut extra, Duration::from_secs(2)).await {
            still_open.push(name);
        }
    }
    assert!(
        still_open.is_empty(),
        "a third connection with max_connections 2 was still open after 2 s on {still_open:?}; {:?}",
        proxy.limiter.metrics()
    );
    let m = wait_metrics(&proxy.limiter, |m| m.refused_connection_cap_total == 3).await;
    assert_eq!(m.refused_connection_cap_total, 3, "{m:?}");
    assert_eq!(m.refused_per_source_cap_total, 0, "{m:?}");

    assert!(served(&mut held_http).await.starts_with("HTTP/1.1 400"));
    drop(held_http);
    wait_open(&proxy.limiter, 1).await;
    let mut next = TcpStream::connect(proxy.http).await.unwrap();
    assert!(
        served(&mut next).await.starts_with("HTTP/1.1 400"),
        "a connection after a place freed must be served"
    );
    drop(held_passthrough);
}

/// `max_connections_per_source_ip` refuses the address at its cap on each listener and admits
/// another address.
#[tokio::test]
async fn the_per_source_cap_refuses_only_the_address_at_its_cap() {
    let proxy = start(|c| c.server.max_connections_per_source_ip = 2).await;
    let one = Ipv4Addr::new(127, 0, 0, 1);
    let _held_a = connect_from(one, proxy.http).await;
    let _held_b = connect_from(one, proxy.http).await;
    wait_open(&proxy.limiter, 2).await;

    let mut still_open = Vec::new();
    for (name, addr) in [
        ("HTTP", proxy.http),
        ("TLS", proxy.tls),
        ("passthrough", proxy.passthrough),
    ] {
        let mut extra = connect_from(one, addr).await;
        if !closed_within(&mut extra, Duration::from_secs(2)).await {
            still_open.push(name);
        }
    }
    assert!(
        still_open.is_empty(),
        "a third connection from 127.0.0.1 with max_connections_per_source_ip 2 was still \
         open after 2 s on {still_open:?}; {:?}",
        proxy.limiter.metrics()
    );
    let mut other = connect_from(Ipv4Addr::new(127, 0, 0, 2), proxy.http).await;
    assert!(
        served(&mut other).await.starts_with("HTTP/1.1 400"),
        "another source address has its own cap"
    );
    let m = wait_metrics(&proxy.limiter, |m| m.refused_per_source_cap_total == 3).await;
    assert_eq!(m.refused_per_source_cap_total, 3, "{m:?}");
    assert_eq!(m.refused_connection_cap_total, 0, "{m:?}");
}

/// A request head trickled one header line every 250 ms is closed at `header_read_timeout`
/// with no response, and so is a connection that sends nothing. Both are counted.
#[tokio::test]
async fn a_request_head_slower_than_header_read_timeout_is_closed_without_a_response() {
    let proxy = start(|c| c.server.header_read_timeout = Duration::from_secs(1)).await;
    let mut slow = TcpStream::connect(proxy.http).await.unwrap();
    let started = Instant::now();
    slow.write_all(b"GET /bucket/key HTTP/1.1\r\n")
        .await
        .unwrap();
    let mut closed = false;
    while started.elapsed() < Duration::from_secs(5) {
        if slow.write_all(b"X-Slow: 1\r\n").await.is_err()
            || closed_within(&mut slow, Duration::from_millis(250)).await
        {
            closed = true;
            break;
        }
    }
    assert!(
        closed,
        "a head sent one line every 250 ms was still open after 5 s with header_read_timeout 1s"
    );
    assert!(
        started.elapsed() >= Duration::from_millis(900),
        "closed after {:?}, before the timeout",
        started.elapsed()
    );

    let mut silent = TcpStream::connect(proxy.http).await.unwrap();
    assert!(
        closed_within(&mut silent, Duration::from_secs(5)).await,
        "a connection that sent nothing was still open after 5 s with header_read_timeout 1s"
    );
    let m = wait_metrics(&proxy.limiter, |m| m.header_read_timeouts_total == 2).await;
    assert_eq!(m.header_read_timeouts_total, 2, "{m:?}");
}

/// A TLS client that never finishes its handshake is closed at `header_read_timeout`; a client
/// that does is served.
#[tokio::test]
async fn an_unfinished_tls_handshake_is_closed_at_header_read_timeout() {
    let proxy = start(|c| c.server.header_read_timeout = Duration::from_secs(1)).await;
    let mut silent = TcpStream::connect(proxy.tls).await.unwrap();
    assert!(
        closed_within(&mut silent, Duration::from_secs(5)).await,
        "a TLS connection that sent no ClientHello was still open after 5 s with \
         header_read_timeout 1s"
    );
    let m = wait_metrics(&proxy.limiter, |m| m.header_read_timeouts_total == 1).await;
    assert_eq!(m.header_read_timeouts_total, 1, "{m:?}");

    let connector = tokio_rustls::TlsConnector::from(Arc::new(
        s3_proxy::https_connector::build_tls_accept_any_config(),
    ));
    let name = rustls::pki_types::ServerName::try_from("localhost").unwrap();
    let tcp = TcpStream::connect(proxy.tls).await.unwrap();
    let mut tls = connector.connect(name, tcp).await.expect("handshake");
    assert!(served(&mut tls).await.starts_with("HTTP/1.1 400"));
}

/// An idle keep-alive connection is closed at `header_read_timeout`, as S3 closes its own idle
/// connections, without counting as a refusal; the client's next connection is served.
#[tokio::test]
async fn an_idle_keepalive_connection_is_closed_at_header_read_timeout_and_the_next_is_served() {
    let proxy = start(|c| c.server.header_read_timeout = Duration::from_secs(2)).await;
    let mut conn = TcpStream::connect(proxy.http).await.unwrap();
    assert!(served(&mut conn).await.starts_with("HTTP/1.1 400"));
    assert!(
        !closed_within(&mut conn, Duration::from_secs(1)).await,
        "the connection must stay open for keep-alive after its response"
    );
    assert!(
        closed_within(&mut conn, Duration::from_secs(4)).await,
        "an idle keep-alive connection was still open 5 s after its response with \
         header_read_timeout 2s"
    );
    let mut next = TcpStream::connect(proxy.http).await.unwrap();
    assert!(served(&mut next).await.starts_with("HTTP/1.1 400"));
    assert_eq!(
        proxy.limiter.metrics().header_read_timeouts_total,
        0,
        "an idle keep-alive close is not a refusal"
    );
}

/// Open `per_source` keep-alive connections from each of `sources`, one request each, and hold
/// them all; then nothing may have been refused.
async fn hold_and_serve(proxy: &Proxy, sources: &[Ipv4Addr], per_source: usize) {
    let mut held = Vec::with_capacity(sources.len() * per_source);
    for i in 0..per_source {
        for source in sources {
            let mut conn = connect_from(*source, proxy.http).await;
            let status = served(&mut conn).await;
            assert!(
                status.starts_with("HTTP/1.1 400"),
                "connection {i} from {source}: {status}; {:?}",
                proxy.limiter.metrics()
            );
            held.push(conn);
        }
    }
    let total = (sources.len() * per_source) as u64;
    wait_open(&proxy.limiter, total).await;
    let m = proxy.limiter.metrics();
    assert_eq!(m.refused_connection_cap_total, 0, "{m:?}");
    assert_eq!(m.refused_per_source_cap_total, 0, "{m:?}");
    assert_eq!(m.header_read_timeouts_total, 0, "{m:?}");
}

/// 1,200 concurrent keep-alive connections, more than the 1,000 default request permits, from
/// four client addresses: none refused at the default limits.
#[tokio::test]
async fn fleet_shaped_load_within_the_default_caps_is_never_refused() {
    let proxy = start(|_| {}).await;
    assert_eq!(proxy.limiter.metrics().max_connections, 10_000);
    let sources: Vec<Ipv4Addr> = (1..=4).map(|i| Ipv4Addr::new(127, 0, 0, i)).collect();
    hold_and_serve(&proxy, &sources, 300).await;
}

/// The same 1,200 connections all from one address, as behind a load balancer that does not
/// preserve client addresses: none refused with the per-source cap at its default of 2500.
#[tokio::test]
async fn nlb_shaped_load_from_one_address_is_not_refused_at_the_default_per_source_cap() {
    let proxy = start(|_| {}).await;
    assert_eq!(proxy.limiter.metrics().max_connections_per_source_ip, 2_500);
    hold_and_serve(&proxy, &[Ipv4Addr::new(127, 0, 0, 1)], 1_200).await;
}
