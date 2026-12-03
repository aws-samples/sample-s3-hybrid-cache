//! A cached `?partNumber=` part read again after its `get_ttl` is revalidated with one request
//! carrying the cached ETag (`revalidate_cached_part`). The proxy supplied that validator, so the
//! request carries the marked Referer `<proxy referer> revalidation`, as the whole-object and
//! range revalidations in `revalidation_referer_test` do.
#[path = "common/proxy_rig.rs"]
mod proxy_rig;
use hyper::StatusCode;
use proxy_rig::{etag_of, Rig, RigOptions};
use std::time::Duration;
/// The Referer the rig's proxy adds, as `server.add_referer_header` builds one.
const REFERER: &str = "Hybrid Cache for Amazon S3/3.0.8 (part-revalidation-test-host)";
/// [`REFERER`] with the revalidation mark.
const MARKED: &str = "Hybrid Cache for Amazon S3/3.0.8 (part-revalidation-test-host) revalidation";
/// Two parts of 4 KiB each, as the rig's origin splits an object.
const LEN: usize = 8192;
/// The object is cached, part 1 is read (forwarded, so its layout is recorded), its `get_ttl`
/// passes, and it is read again: the origin receives one request with the cached ETag as
/// `If-None-Match`, and that request carries the marked value.
///
/// Red side (lever: `revalidate_cached_part` adds the plain Referer): the revalidation carries
/// the unmarked value.
#[tokio::test]
async fn an_expired_part_revalidates_with_the_marked_referer() {
    let rig = Rig::new(RigOptions {
        get_ttl: Duration::from_secs(3),
        referer: Some(REFERER.to_string()),
        ..Default::default()
    })
    .await;
    let path = "/bucket/part-revalidation-mark.bin";
    let data = rig.seed_object(path, LEN).await;
    let part_uri = format!("{path}?partNumber=1");
    let (status, part) = rig.get(&part_uri, &[]).await;
    assert_eq!(
        (status, part.as_ref()),
        (StatusCode::PARTIAL_CONTENT, &data[..LEN / 2]),
        "the first part GET (forwarded, so part 1's layout is recorded)"
    );
    rig.wait_entry(path, "part 1's layout is recorded", |m| {
        m.is_some_and(|m| {
            m.object_metadata.part_ranges.contains_key(&1)
                && m.object_metadata.part_layout_marked.contains(&1)
        })
    })
    .await;
    tokio::time::sleep(Duration::from_millis(3600)).await;
    rig.mock.set_honour_if_none_match(true);
    let before = rig.mock.conditional_referers(path).len();
    let (status, part) = rig.get(&part_uri, &[]).await;
    assert_eq!(
        (status, part.as_ref()),
        (StatusCode::PARTIAL_CONTENT, &data[..LEN / 2]),
        "the part GET after the get_ttl (answered 304, so the cached part is served)"
    );
    let seen = rig.mock.conditional_referers(path)[before..].to_vec();
    let revalidations: Vec<Option<String>> = seen
        .iter()
        .filter(|(inm, _)| inm.as_deref() == Some(etag_of(path).as_str()))
        .map(|(_, referer)| referer.clone())
        .collect();
    assert!(
        !revalidations.is_empty(),
        "PRECONDITION: the expired part must be revalidated with the cached ETag ({}); requests \
         seen (If-None-Match, Referer): {seen:?}",
        etag_of(path)
    );
    assert!(
        revalidations.iter().all(|r| r.as_deref() == Some(MARKED)),
        "THE PART REVALIDATION REACHED THE ORIGIN WITHOUT THE PROXY'S MARKED REFERER (want \
         {MARKED:?}): Referer of each revalidation {revalidations:?}"
    );
}
