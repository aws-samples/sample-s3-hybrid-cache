//! With `server.add_referer_header` on (the default), every conditional request the proxy sends
//! to revalidate a cached entry carries the proxy's Referer, as every other request it forwards
//! does. An S3 server access log query that groups requests by Referer then counts the
//! revalidations as traffic through the proxy. Releases before 3.0.8 sent them without it. The
//! same holds for the `If-Match` refetch of a cached range whose data file is missing.
//!
//! A revalidation where the proxy supplied the validator carries the marked value
//! (`<referer> revalidation`). The refetch is not a revalidation and carries the plain value;
//! `revalidation_referer_mark_test` holds the other unmarked arms.
//!
//! The coalescing waiters' revalidations are lib tests
//! (`download_coordination_validated_serve_unit_test`), because those entry points are
//! `pub(crate)`.
#[path = "common/proxy_rig.rs"]
mod proxy_rig;
use bytes::Bytes;
use hyper::StatusCode;
use proxy_rig::{Rig, RigOptions, AUTH, INTERNAL_ERROR};
/// The Referer the rig's proxy adds, as `server.add_referer_header` builds one.
const REFERER: &str = "Hybrid Cache for Amazon S3/3.0.8 (revalidation-test-host)";
/// [`REFERER`] with the revalidation mark, on a revalidation whose validator the proxy supplied.
const MARKED: &str = "Hybrid Cache for Amazon S3/3.0.8 (revalidation-test-host) revalidation";
use std::time::Duration;
/// A rig whose ranges are stale a second after they are cached, so the next read revalidates.
async fn expiring_rig() -> Rig {
    let rig = Rig::new(RigOptions {
        get_ttl: Duration::from_secs(1),
        referer: Some(REFERER.to_string()),
        ..Default::default()
    })
    .await;
    rig.mock.set_honour_if_none_match(true);
    rig
}
/// The requests for `path` that carried `If-None-Match` (the revalidations), and whether each
/// carried a Referer. Fails the test with `arm` named when there was no revalidation.
fn revalidations(rig: &Rig, path: &str, arm: &str) -> Vec<Option<String>> {
    let seen = rig.mock.conditional_referers(path);
    let revalidations: Vec<Option<String>> = seen
        .iter()
        .filter(|(inm, _)| inm.is_some())
        .map(|(_, referer)| referer.clone())
        .collect();
    assert!(
        !revalidations.is_empty(),
        "PRECONDITION ({arm}): the read must revalidate with If-None-Match; requests seen \
         (If-None-Match, Referer): {seen:?}"
    );
    revalidations
}
/// The mainline revalidation of a whole object (`handle_get_head_request`) and of a range
/// (`handle_range_request`), each read again after its `get_ttl`. (`revalidate_cached_part`
/// already added the Referer.)
///
/// Red side: both revalidations were built from the client's headers and sent with no
/// Referer; then (3.0.8, before the mark) with the plain value.
#[tokio::test]
async fn expired_reads_revalidate_with_the_proxy_referer() {
    let rig = expiring_rig().await;
    let whole = "/bucket/referer-whole.bin";
    let range = "/bucket/referer-range.bin";
    rig.seed_object(whole, 4096).await;
    rig.mock.put(range, 4096);
    rig.seed_range(range, 0, 1023).await;
    tokio::time::sleep(Duration::from_millis(1600)).await;
    let (status, _) = rig.get(whole, &[]).await;
    assert_eq!(status, StatusCode::OK, "the whole-object read");
    let (status, _) = rig
        .get(range, &[("range", "bytes=0-1023".to_string())])
        .await;
    assert_eq!(status, StatusCode::PARTIAL_CONTENT, "the range read");
    let mut wrong = Vec::new();
    for (arm, path) in [("whole object", whole), ("range", range)] {
        let referers = revalidations(&rig, path, arm);
        if referers.iter().any(|r| r.as_deref() != Some(MARKED)) {
            wrong.push(format!("{arm}: Referer of each revalidation {referers:?}"));
        }
    }
    assert!(
        wrong.is_empty(),
        "A REVALIDATION REACHED THE ORIGIN WITHOUT THE PROXY'S MARKED REFERER (want {MARKED:?}):\n{}",
        wrong.join("\n")
    );
}
/// A HEAD of an entry a write S3 answered `500 InternalError` expired asks S3 with the cached
/// ETag first (`revalidate_write_expired_head`).
///
/// Red side: that request was built from the client's headers and sent with no Referer.
#[tokio::test]
async fn a_write_expired_head_revalidates_with_the_proxy_referer() {
    let rig = Rig::new(RigOptions {
        referer: Some(REFERER.to_string()),
        ..Default::default()
    })
    .await;
    rig.mock.set_honour_if_none_match(true);
    let path = "/bucket/referer-head.bin";
    rig.seed_object(path, 4096).await;
    rig.mock.set_write_reply(Some((500, INTERNAL_ERROR)));
    let (status, _) = rig
        .send_body(
            "PUT",
            path,
            &[("authorization", AUTH.to_string())],
            Bytes::from_static(b"replacement"),
        )
        .await;
    assert_eq!(
        status,
        StatusCode::INTERNAL_SERVER_ERROR,
        "the PUT S3 answers 500"
    );
    let (status, _) = rig
        .send("HEAD", path, &[("authorization", AUTH.to_string())])
        .await;
    assert_eq!(status, StatusCode::OK, "the HEAD");
    let referers = revalidations(&rig, path, "write-expired HEAD");
    assert!(
        referers.iter().all(|r| r.as_deref() == Some(MARKED)),
        "THE WRITE-EXPIRED HEAD'S REVALIDATION REACHED THE ORIGIN WITHOUT THE PROXY'S MARKED \
         REFERER (want {MARKED:?}): {referers:?}"
    );
}

/// Remove the data file of `raw_path`'s cached `start..=end`, leaving the `.meta` that lists it.
async fn remove_range_file(rig: &Rig, raw_path: &str, start: u64, end: u64) {
    let bin = rig
        .disk
        .read()
        .await
        .get_new_range_file_path(&Rig::cache_key(raw_path), start, end);
    std::fs::remove_file(&bin)
        .unwrap_or_else(|e| panic!("PRECONDITION: remove {}: {e}", bin.display()));
}

/// A cached range whose `.bin` is gone while the `.meta` still lists it is refetched from S3
/// with a proxy-pinned `If-Match` (`get_cached_range_data`): the single-extent recovery refetch
/// when the one cached extent is gone, and the merge fallback's complete fetch
/// (`RangeHandler::fallback_to_complete_s3_fetch`) when one of two cached extents is gone.
///
/// Red side: both refetches were built from the client's headers and sent with no Referer.
#[tokio::test]
async fn a_refetch_of_a_missing_range_file_carries_the_proxy_referer() {
    let rig = Rig::new(RigOptions {
        referer: Some(REFERER.to_string()),
        ..Default::default()
    })
    .await;
    let single = "/bucket/referer-refetch-single.bin";
    let merged = "/bucket/referer-refetch-merged.bin";
    let single_data = rig.mock.put(single, 4096);
    rig.seed_range(single, 0, 1023).await;
    let merged_data = rig.mock.put(merged, 4096);
    rig.seed_range(merged, 0, 1023).await;
    rig.seed_range(merged, 1024, 2047).await;
    remove_range_file(&rig, single, 0, 1023).await;
    remove_range_file(&rig, merged, 1024, 2047).await;
    let mut wrong = Vec::new();
    for (arm, path, data, end) in [
        ("single extent", single, &single_data, 1023usize),
        ("merge fallback", merged, &merged_data, 2047usize),
    ] {
        let before = rig.mock.conditional_referers(path).len();
        let (status, body) = rig.get(path, &[("range", format!("bytes=0-{end}"))]).await;
        assert_eq!(status, StatusCode::PARTIAL_CONTENT, "{arm}: the range read");
        assert_eq!(body, data.slice(..=end), "{arm}: the bytes served");
        let refetches: Vec<Option<String>> = rig.mock.conditional_referers(path)[before..]
            .iter()
            .map(|(_, referer)| referer.clone())
            .collect();
        assert!(
            !refetches.is_empty(),
            "PRECONDITION ({arm}): the read must refetch the missing range from the origin"
        );
        if refetches.iter().any(|r| r.as_deref() != Some(REFERER)) {
            wrong.push(format!("{arm}: Referer of each refetch {refetches:?}"));
        }
    }
    assert!(
        wrong.is_empty(),
        "A MISSING RANGE FILE'S REFETCH REACHED THE ORIGIN WITHOUT THE PROXY'S REFERER:\n{}",
        wrong.join("\n")
    );
}
