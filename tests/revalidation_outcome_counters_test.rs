//! `cache.ttl_revalidations_304_total` and `cache.ttl_revalidations_200_total` split the
//! mainline revalidations `cache.ttl_revalidations_total` counts by S3's answer: `304`, or the
//! object's data (`200` for a whole object, `206` for a range). Each moves on its own outcome
//! and not on the other.
#[path = "common/proxy_rig.rs"]
mod proxy_rig;
use hyper::StatusCode;
use proxy_rig::{Rig, RigOptions};
use std::sync::Arc;
use std::time::Duration;
/// `(ttl_revalidations_total, ttl_revalidations_304_total, ttl_revalidations_200_total)` once
/// the total reaches `total` (the counters are recorded on a spawned task), or as they stand
/// after five seconds.
async fn counters(rig: &Rig, total: u64) -> (u64, u64, u64) {
    let until = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        let metrics = rig.metrics.read().await.collect_metrics().await;
        let c = metrics.cache.expect("cache metrics");
        let read = (
            c.ttl_revalidations_total,
            c.ttl_revalidations_304_total,
            c.ttl_revalidations_200_total,
        );
        if (read.0 >= total && read.1 + read.2 >= total) || tokio::time::Instant::now() > until {
            return read;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}
/// Two expired entries (a whole object and a range) revalidated while unchanged, then two
/// revalidated after the origin's version changed.
///
/// Red side (lever: both counters' increments removed): `(2, 0, 0)` where `(2, 2, 0)` was
/// expected.
#[tokio::test]
async fn each_revalidation_outcome_moves_its_own_counter() {
    let rig = Rig::new(RigOptions {
        get_ttl: Duration::from_secs(1),
        ..Default::default()
    })
    .await;
    rig.mock.set_honour_if_none_match(true);
    // The rig's metrics manager reports the cache section once it has the cache manager.
    rig.metrics
        .write()
        .await
        .set_cache_manager(Arc::clone(&rig.cache_manager));
    let whole_304 = "/bucket/outcome-whole-304.bin";
    let range_304 = "/bucket/outcome-range-304.bin";
    let whole_200 = "/bucket/outcome-whole-200.bin";
    let range_200 = "/bucket/outcome-range-200.bin";
    rig.seed_object(whole_304, 4096).await;
    rig.seed_object(whole_200, 4096).await;
    for path in [range_304, range_200] {
        rig.mock.put(path, 4096);
        rig.seed_range(path, 0, 1023).await;
    }
    tokio::time::sleep(Duration::from_millis(1600)).await;
    let range = [("range", "bytes=0-1023".to_string())];
    let (status, _) = rig.get(whole_304, &[]).await;
    assert_eq!(status, StatusCode::OK, "the unchanged whole object");
    let (status, _) = rig.get(range_304, &range).await;
    assert_eq!(status, StatusCode::PARTIAL_CONTENT, "the unchanged range");
    assert_eq!(
        counters(&rig, 2).await,
        (2, 2, 0),
        "after two revalidations S3 answered 304: (total, 304, 200)"
    );
    rig.mock.set_etag("\"outcome-v2\"");
    let (status, _) = rig.get(whole_200, &[]).await;
    assert_eq!(status, StatusCode::OK, "the changed whole object");
    let (status, _) = rig.get(range_200, &range).await;
    assert_eq!(status, StatusCode::PARTIAL_CONTENT, "the changed range");
    assert_eq!(
        counters(&rig, 4).await,
        (4, 2, 2),
        "after two more S3 answered with data: (total, 304, 200)"
    );
}
