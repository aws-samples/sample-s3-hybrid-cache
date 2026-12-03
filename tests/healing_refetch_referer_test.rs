//! A cached-range GET the proxy cannot serve within the buffered-operation bound is refetched
//! from S3 through the streamed cache-miss path, which heals the cache (the healing refetch).
//! With `server.add_referer_header` on, that refetch carries the proxy's plain Referer, as every
//! other request the proxy sends to S3 does. It is not a revalidation, so it is not marked.
#[path = "common/proxy_rig.rs"]
mod proxy_rig;
use hyper::StatusCode;
use proxy_rig::{Rig, RigOptions};
/// The Referer the rig's proxy adds, as `server.add_referer_header` builds one.
const REFERER: &str = "Hybrid Cache for Amazon S3/3.0.8 (healing-refetch-test-host)";
const MIB: u64 = 1024 * 1024;
/// One cached 9 MiB extent, over the 8 MiB bound, whose data file is gone while the `.meta`
/// still lists it. A 1 MiB read inside it is served by streaming a slice of the extent; the
/// stream cannot open, and an extent over the bound is not loaded whole, so the read is
/// refetched through `forward_over_buffered_bound`'s healing path.
///
/// Red side: `forward_over_buffered_bound` passed the client's headers to the streamed
/// cache-miss path, which adds no Referer, so the refetch reached the origin with none.
#[tokio::test]
async fn the_healing_refetch_carries_the_proxy_referer() {
    let rig = Rig::new(RigOptions {
        referer: Some(REFERER.to_string()),
        ..Default::default()
    })
    .await;
    let path = "/bucket/healing-refetch-referer.bin";
    let extent_end = 9 * MIB - 1;
    let data = rig.mock.put(path, (10 * MIB) as usize);
    rig.seed_range(path, 0, extent_end).await;
    let bin = rig
        .disk
        .read()
        .await
        .get_new_range_file_path(&Rig::cache_key(path), 0, extent_end);
    std::fs::remove_file(&bin)
        .unwrap_or_else(|e| panic!("PRECONDITION: remove {}: {e}", bin.display()));
    let before = rig.mock.conditional_referers(path).len();
    let end = MIB - 1;
    let (status, body) = rig.get(path, &[("range", format!("bytes=0-{end}"))]).await;
    assert_eq!(
        status,
        StatusCode::PARTIAL_CONTENT,
        "the read inside the extent"
    );
    assert!(
        body == data.slice(..=end as usize),
        "the bytes served inside the extent ({} bytes)",
        body.len()
    );
    let seen = rig.mock.conditional_referers(path)[before..].to_vec();
    assert!(
        !seen.is_empty(),
        "PRECONDITION: the read must be refetched from the origin"
    );
    let referers: Vec<Option<String>> = seen.into_iter().map(|(_, r)| r).collect();
    assert!(
        referers.iter().all(|r| r.as_deref() == Some(REFERER)),
        "A HEALING REFETCH REACHED THE ORIGIN WITHOUT THE PROXY'S REFERER (want {REFERER:?}): \
         Referer of each request {referers:?}"
    );
}
