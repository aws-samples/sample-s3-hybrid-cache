//! A revalidation the proxy builds, where it supplied the `If-None-Match` or `If-Modified-Since`
//! for its cached entry, carries the marked Referer `<proxy referer> revalidation`. Every other
//! request carries the plain value: a client's own conditional request passed through, and a
//! miss. An S3 server access log query can then tell a revalidation S3 answered `304`, one that
//! returned data, and a miss apart, and a query on the `Hybrid Cache for Amazon S3/` prefix still
//! matches all three.
//!
//! The marked arms are in `revalidation_referer_test` (mainline whole object and range, and the
//! write-expired HEAD) and the coalescing waiters' lib tests. This file holds the unmarked arms.
#[path = "common/proxy_rig.rs"]
mod proxy_rig;
use hyper::StatusCode;
use proxy_rig::{etag_of, Rig, RigOptions};
use std::time::Duration;
/// The Referer the rig's proxy adds, as `server.add_referer_header` builds one.
const REFERER: &str = "Hybrid Cache for Amazon S3/3.0.8 (revalidation-mark-test-host)";
/// A client's own validator, which names no version the origin holds.
const CLIENT_ETAG: &str = "\"client-own-etag\"";
/// Expired entries, read again with the client's own `If-None-Match` (whole object and range),
/// and a cold read (a miss). Each request the origin receives carries the plain Referer.
///
/// Red side (lever: the mark applied to every request in `maybe_add_referer`): every arm
/// reaches the origin with the marked value.
#[tokio::test]
async fn a_client_conditional_and_a_miss_carry_the_plain_referer() {
    let rig = Rig::new(RigOptions {
        get_ttl: Duration::from_secs(1),
        referer: Some(REFERER.to_string()),
        ..Default::default()
    })
    .await;
    rig.mock.set_honour_if_none_match(true);
    let whole = "/bucket/mark-client-whole.bin";
    let range = "/bucket/mark-client-range.bin";
    let miss = "/bucket/mark-miss.bin";
    rig.seed_object(whole, 4096).await;
    rig.mock.put(range, 4096);
    rig.seed_range(range, 0, 1023).await;
    let miss_data = rig.mock.put(miss, 4096);
    tokio::time::sleep(Duration::from_millis(1600)).await;
    let mut wrong = Vec::new();
    for (arm, path, extra) in [
        (
            "client conditional, whole object",
            whole,
            vec![("if-none-match", CLIENT_ETAG.to_string())],
        ),
        (
            "client conditional, range",
            range,
            vec![
                ("if-none-match", CLIENT_ETAG.to_string()),
                ("range", "bytes=0-1023".to_string()),
            ],
        ),
    ] {
        let before = rig.mock.conditional_referers(path).len();
        let (status, _) = rig.get(path, &extra).await;
        assert!(
            status.is_success(),
            "{arm}: the read (the origin holds another ETag than the client's), got {status}"
        );
        let seen = rig.mock.conditional_referers(path)[before..].to_vec();
        let clients: Vec<Option<String>> = seen
            .iter()
            .filter(|(inm, _)| inm.as_deref() == Some(CLIENT_ETAG))
            .map(|(_, referer)| referer.clone())
            .collect();
        assert!(
            !clients.is_empty(),
            "PRECONDITION ({arm}): the client's If-None-Match must reach the origin; requests \
             seen (If-None-Match, Referer): {seen:?} (the cached ETag is {})",
            etag_of(path)
        );
        if clients.iter().any(|r| r.as_deref() != Some(REFERER)) {
            wrong.push(format!("{arm}: Referer of each request {clients:?}"));
        }
    }
    let (status, body) = rig.get(miss, &[]).await;
    assert_eq!(status, StatusCode::OK, "the miss");
    assert_eq!(body, miss_data, "the miss's bytes");
    let seen = rig.mock.conditional_referers(miss);
    assert!(
        !seen.is_empty(),
        "PRECONDITION: the miss reached the origin"
    );
    if seen.iter().any(|(_, r)| r.as_deref() != Some(REFERER)) {
        wrong.push(format!("miss: (If-None-Match, Referer) {seen:?}"));
    }
    assert!(
        wrong.is_empty(),
        "A REQUEST THE PROXY DID NOT REVALIDATE REACHED THE ORIGIN WITHOUT THE PLAIN REFERER \
         (want {REFERER:?}):\n{}",
        wrong.join("\n")
    );
}
