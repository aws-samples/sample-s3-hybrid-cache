//! A GET whose origin sends a `100 Continue` before its final response is answered by the
//! final response. The read path's HTTP client consumes interim (1xx) responses itself; this
//! pins that, since no other test sends one.
use std::collections::HashMap;
use std::time::Duration;

use hyper::{Method, StatusCode};
use s3_proxy::config::{Config, UpstreamOverrideConfig, UpstreamScheme};
use s3_proxy::s3_client::{build_s3_request_context, S3Client, S3ResponseBody};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

#[tokio::test]
async fn a_get_answered_100_continue_then_200_is_served_the_200() {
    let _ = rustls::crypto::ring::default_provider().install_default();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let origin = tokio::spawn(async move {
        let (mut stream, _) = listener.accept().await.unwrap();
        let mut request = Vec::new();
        let mut buf = [0u8; 4096];
        while !request.windows(4).any(|w| w == b"\r\n\r\n") {
            let n = stream.read(&mut buf).await.unwrap();
            if n == 0 {
                return;
            }
            request.extend_from_slice(&buf[..n]);
        }
        let _ = stream
            .write_all(
                b"HTTP/1.1 100 Continue\r\n\r\nHTTP/1.1 200 OK\r\nETag: \"g\"\r\nContent-Length: 5\r\n\r\nhello",
            )
            .await;
        let _ = stream.flush().await;
        tokio::time::sleep(Duration::from_secs(5)).await;
    });

    let host = format!("127.0.0.1:{}", addr.port());
    let mut config = Config::default();
    config.connection_pool.upstream_overrides.insert(
        host.clone(),
        UpstreamOverrideConfig {
            scheme: UpstreamScheme::Http,
            validate_tls: true,
        },
    );
    let client = S3Client::new(&config.connection_pool, None).expect("s3 client");
    // The context's host is the name to resolve; the port comes from the `Host` header.
    let mut headers = HashMap::new();
    headers.insert("host".to_string(), host);
    let context = build_s3_request_context(
        Method::GET,
        "/b/k".parse().unwrap(),
        headers,
        None,
        "127.0.0.1".to_string(),
    );
    let response = tokio::time::timeout(Duration::from_secs(10), client.forward_request(context))
        .await
        .expect("no answer within 10 s")
        .expect("the GET reaches the origin");
    let body = match response.body {
        Some(S3ResponseBody::Buffered(bytes)) => bytes,
        Some(streaming) => tokio::time::timeout(
            Duration::from_secs(10),
            streaming.into_bytes(Duration::from_secs(5)),
        )
        .await
        .expect("no body within 10 s")
        .expect("the body reads whole"),
        None => bytes::Bytes::new(),
    };
    assert_eq!(
        (response.status, body.as_ref()),
        (StatusCode::OK, &b"hello"[..]),
        "a GET answered 100 Continue then 200"
    );
    origin.abort();
}
