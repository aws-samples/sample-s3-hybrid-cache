//! What a cached HEAD and the cache-savings counters report. Each test names its red side.
#[path = "common/proxy_rig.rs"]
mod proxy_rig;
use bytes::Bytes;
use hyper::StatusCode;
use proxy_rig::{Rig, RigOptions, AUTH};
use std::sync::Arc;
use std::time::Duration;
/// `x-cache` of the response, when it has one.
fn x_cache(headers: &hyper::HeaderMap) -> Option<&str> {
    headers.get("x-cache").and_then(|v| v.to_str().ok())
}
/// A signed HEAD of `path`, repeated until the proxy answers it from its cache; returns that
/// answer's headers.
async fn head_until_hit(rig: &Rig, path: &str) -> hyper::HeaderMap {
    for _ in 0..60 {
        let (status, headers, _) = rig
            .send_to_host(
                &rig.mock_host,
                "HEAD",
                path,
                &[("authorization", AUTH.to_string())],
                Bytes::new(),
            )
            .await;
        assert_eq!(status, StatusCode::OK, "HEAD {path}");
        if x_cache(&headers) == Some("HIT") {
            return headers;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    panic!("PRECONDITION: HEAD {path} was never answered from the cache");
}
/// A cached HEAD does not replay the request ids of the request that filled the entry: they
/// name that one S3 request, and the GET store drops them for the same reason.
///
/// Red side (lever: the two ids removed from `head_hit_response`'s skip list): the HEAD hit
/// carries `x-amz-request-id: FILLER-REQUEST-ID` and `x-amz-id-2: FILLER-ID-2`. The
/// precondition shows the fixture reaches the guard: the HEAD that fills the entry (a miss)
/// does carry them, since the proxy passes S3's own answer through.
#[tokio::test]
async fn a_cached_head_does_not_replay_the_fillers_request_ids() {
    let rig = Rig::new(RigOptions::default()).await;
    rig.mock.set_request_ids(true);
    let path = "/bucket/head-request-ids.bin";
    rig.mock.put(path, 4096);
    let (status, filler, _) = rig
        .send_to_host(
            &rig.mock_host,
            "HEAD",
            path,
            &[("authorization", AUTH.to_string())],
            Bytes::new(),
        )
        .await;
    assert_eq!(status, StatusCode::OK, "the filling HEAD");
    assert_eq!(
        filler.get("x-amz-request-id").and_then(|v| v.to_str().ok()),
        Some("FILLER-REQUEST-ID"),
        "PRECONDITION: the filling HEAD (a miss) carries S3's own request id"
    );
    let hit = head_until_hit(&rig, path).await;
    let replayed: Vec<&str> = ["x-amz-request-id", "x-amz-id-2"]
        .into_iter()
        .filter(|name| hit.contains_key(*name))
        .collect();
    assert!(
        replayed.is_empty(),
        "A CACHED HEAD REPLAYED THE FILLING REQUEST'S IDS: {replayed:?} in {hit:?}"
    );
}
/// A HEAD hit adds nothing to `bytes_served_from_cache`: it sends no body. A GET hit of the
/// same size does, which shows the counter is the one the HEAD would move.
///
/// Red side (lever: `bytes` passed unchanged for a HEAD at the `update_statistics` call): the
/// HEAD hit moves the counter by 65536.
#[tokio::test]
async fn a_head_hit_does_not_move_bytes_served_from_cache() {
    let rig = Rig::new(RigOptions::default()).await;
    let len: usize = 64 * 1024;
    let head_path = "/bucket/head-bytes.bin";
    let get_path = "/bucket/get-bytes.bin";
    rig.mock.put(head_path, len);
    head_until_hit(&rig, head_path).await;
    let before = rig.cache_manager.get_statistics();
    let hit = head_until_hit(&rig, head_path).await;
    assert_eq!(
        hit.get("content-length").and_then(|v| v.to_str().ok()),
        Some("65536"),
        "PRECONDITION: the HEAD hit reports the object's size"
    );
    let after = rig.cache_manager.get_statistics();
    assert_eq!(
        after.head_hits,
        before.head_hits + 1,
        "PRECONDITION: the second HEAD was counted as a hit"
    );
    assert_eq!(
        after.bytes_served_from_cache, before.bytes_served_from_cache,
        "A HEAD HIT MOVED bytes_served_from_cache"
    );
    rig.seed_object(get_path, len).await;
    let before = rig.cache_manager.get_statistics();
    let (status, body) = rig.get(get_path, &[]).await;
    assert_eq!((status, body.len()), (StatusCode::OK, len), "the GET hit");
    let after = rig.cache_manager.get_statistics();
    assert_eq!(
        after.bytes_served_from_cache,
        before.bytes_served_from_cache + len as u64,
        "CONTROL: a GET hit moves bytes_served_from_cache by the body it sent"
    );
}
/// `(ttl_revalidations_total, ttl_revalidations_304_total, ttl_revalidations_200_total)`.
async fn counters(rig: &Rig) -> (u64, u64, u64) {
    let metrics = rig.metrics.read().await.collect_metrics().await;
    let c = metrics.cache.expect("cache metrics");
    (
        c.ttl_revalidations_total,
        c.ttl_revalidations_304_total,
        c.ttl_revalidations_200_total,
    )
}
/// A HEAD of an entry a write S3 answered `500` expired revalidates it with the cached ETag
/// (`revalidate_write_expired_head`), and S3's `304` is counted in `ttl_revalidations_*`.
///
/// Red side (lever: the two `metrics_manager` calls in that function removed): the counters
/// stay `(0, 0, 0)` where `(1, 1, 0)` is expected. The counters are `(0, 0, 0)` before the
/// HEAD, so nothing else (the seeding GET, the failed PUT) moves them.
#[tokio::test]
async fn a_write_expired_head_revalidation_is_counted() {
    let rig = Rig::new(RigOptions::default()).await;
    rig.mock.set_honour_if_none_match(true);
    rig.metrics
        .write()
        .await
        .set_cache_manager(Arc::clone(&rig.cache_manager));
    let path = "/bucket/counted-write-expired-head.bin";
    rig.seed_object(path, 4096).await;
    rig.mock
        .set_write_reply(Some((500, proxy_rig::INTERNAL_ERROR)));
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
        "the PUT S3 fails"
    );
    assert_eq!(counters(&rig).await, (0, 0, 0), "before the HEAD");
    let (status, _) = rig
        .send("HEAD", path, &[("authorization", AUTH.to_string())])
        .await;
    assert_eq!(status, StatusCode::OK, "the HEAD");
    assert_eq!(
        rig.mock.if_none_match(path).last().cloned().flatten(),
        Some(proxy_rig::etag_of(path)),
        "PRECONDITION: the HEAD revalidated with the cached ETag"
    );
    assert_eq!(
        counters(&rig).await,
        (1, 1, 0),
        "after one write-expired HEAD revalidation S3 answered 304: (total, 304, 200)"
    );
}
/// A cached `?partNumber=` part read after its `get_ttl` is revalidated
/// (`revalidate_cached_part`), and S3's `304` is counted in `ttl_revalidations_*`.
///
/// Red side (lever: the two `metrics_manager` calls in that function removed): the counters
/// stay `(0, 0, 0)` where `(1, 1, 0)` is expected. The first part GET (forwarded, not a
/// revalidation) leaves them at `(0, 0, 0)`.
#[tokio::test]
async fn a_part_revalidation_is_counted() {
    let rig = Rig::new(RigOptions {
        get_ttl: Duration::from_secs(3),
        ..Default::default()
    })
    .await;
    rig.metrics
        .write()
        .await
        .set_cache_manager(Arc::clone(&rig.cache_manager));
    let path = "/bucket/counted-part-revalidation.bin";
    let len = 8192usize;
    let data = rig.seed_object(path, len).await;
    let part_uri = format!("{path}?partNumber=1");
    let (status, part) = rig.get(&part_uri, &[]).await;
    assert_eq!(
        (status, part.as_ref()),
        (StatusCode::PARTIAL_CONTENT, &data[..len / 2]),
        "the first part GET"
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
    assert_eq!(counters(&rig).await, (0, 0, 0), "before the revalidation");
    let (status, part) = rig.get(&part_uri, &[]).await;
    assert_eq!(
        (status, part.as_ref()),
        (StatusCode::PARTIAL_CONTENT, &data[..len / 2]),
        "the part GET after the get_ttl (answered 304)"
    );
    assert_eq!(
        counters(&rig).await,
        (1, 1, 0),
        "after one part revalidation S3 answered 304: (total, 304, 200)"
    );
}
/// A GET is counted in `bucket_traffic` under its bucket, wired through the call site
/// (`bucket_traffic_target`). The virtual-hosted, root-level-key and `//bkt/k` spellings are
/// checked on the helper in `http_proxy`'s unit tests (`bucket_traffic_target_tests`): a
/// virtual-hosted `Host` is an `amazonaws.com` name, which this rig's origin cannot be.
///
/// Red side (lever: the call site splits `uri.path()` again): this path-style GET still passes,
/// which is why the helper's unit test carries the red side for the other spellings.
#[tokio::test]
async fn a_path_style_get_is_counted_under_its_bucket() {
    let rig = Rig::new(RigOptions::default()).await;
    let path = "/bucket/traffic-bucket.bin";
    rig.seed_object(path, 4096).await;
    let (status, _) = rig.get(path, &[]).await;
    assert_eq!(status, StatusCode::OK, "the GET hit");
    let metrics = rig.metrics.read().await.collect_metrics().await;
    let counted = metrics.bucket_traffic.get("bucket").cloned();
    assert_eq!(
        counted.map(|c| c.get_requests),
        Some(2),
        "the seeding GET and the GET hit, both under `bucket`: {:?}",
        metrics.bucket_traffic.keys().collect::<Vec<_>>()
    );
}
