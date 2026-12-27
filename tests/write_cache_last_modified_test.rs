//! End-to-end coverage for the write cache last modified feature.
//!
//! Spec: Requirements R1-R9, R11. GitHub issue #19, reported by James Connor
//! (@megakid), who also implemented a working fix on a 2.8.0 base
//! ([`e8a47a5`](https://github.com/kingstonsporting/sample-s3-hybrid-cache/commit/e8a47a565f5b416dde4fda39f9e65fbcd1330c44)).
//!
//! # The defect
//!
//! `PutObject` and `CompleteMultipartUpload` never return `Last-Modified`, so a
//! write-through cache entry stores an empty `object_metadata.last_modified`.
//! The first GET after the write is a cache HIT, so it never reaches S3 and the
//! field is never learned — the proxy holds no AWS credentials and cannot
//! originate a request to go and fetch it. The fix: treat such an entry as
//! requiring revalidation, inject `If-None-Match` (never `If-Modified-Since`,
//! since there is no cached value to send), and backfill the learned
//! `Last-Modified` from a `304`'s response headers.
//!
//! # Harness
//!
//! Reuses `common::expired_fixture`'s direct-.meta-write approach — driving a
//! cold PUT through the real write-through path would work too, but writing the
//! `.meta` directly is what lets `SeedSpec::write_cached_no_last_modified` set
//! `is_write_cached: true` with a stored-fresh, live-fresh TTL, which is exactly
//! the point: this spec's trigger must fire even when EVERY existing freshness
//! mechanism says the entry is fresh.

#[path = "common/common.rs"]
mod common;

use std::collections::HashMap;

use bytes::Bytes;
use hyper::StatusCode;

use common::expired_fixture::{
    body_of, conditional_requests, not_modified_with_last_modified, proxy_get, test_config,
    Fixture, SeedSpec,
};
use common::{StubResponse, StubS3Client};
use s3_proxy::origin_identity::OriginVerdict;

const OBJECT_SIZE: u64 = 4096;

fn old_bytes(len: usize) -> Vec<u8> {
    vec![b'A'; len]
}

// =====================================================================
// R1 — the trigger fires even under generous TTLs
// =====================================================================

/// R1.1/R1.3/R1.4: a write-cached entry with no effective `Last-Modified` must
/// revalidate on GET even though it is Stored_Fresh and Live_Fresh by every
/// existing mechanism. This is what distinguishes the new trigger from ordinary
/// TTL-driven expiry — a `get_ttl` set to `zero_ttl()` here would not
/// distinguish the two, so this test deliberately does NOT use it; the fixture's
/// own `created_age: 5s` plus a real (non-zero) `get_ttl` from `test_config` is
/// what proves the trigger is independent of live-TTL expiry.
///
/// Requirements: 1.1, 1.3, 1.4, 11.3, 11.6.
#[tokio::test]
async fn write_cached_entry_revalidates_despite_fresh_ttl() {
    let config = test_config(OBJECT_SIZE);
    let fixture = Fixture::new(config).await;
    let cache_key = "bucket/write-cached-fresh-ttl.bin";
    let (start, end) = (0u64, OBJECT_SIZE - 1);
    let len = OBJECT_SIZE as usize;

    let etag = fixture.seed(
        cache_key,
        &SeedSpec::write_cached_no_last_modified(vec![(start, end)], OBJECT_SIZE, "\"wc-v1\""),
    );
    fixture.assert_covers(cache_key, start, end);
    fixture.invalidate_metadata_cache(cache_key).await;

    let meta = fixture.read_meta(cache_key).expect(".meta must exist");
    assert!(
        meta.object_metadata.is_write_cached,
        "fixture: entry must be write-cached, or the new trigger's is_write_cached \
         conjunct never engages and this test measures nothing"
    );
    assert!(
        meta.object_metadata.last_modified.is_empty(),
        "fixture: entry must have no stored Last-Modified"
    );
    assert!(
        meta.expires_at > std::time::SystemTime::now(),
        "fixture: entry must be Stored_Fresh — expires_at in the future"
    );

    // A generous non-zero get_ttl: ordinary Live_Expired cannot explain a
    // revalidation here on a 5-second-old entry.
    let generous_ttl = s3_proxy::bucket_settings::ResolvedSettings {
        get_ttl: std::time::Duration::from_secs(86400),
        ..s3_proxy::bucket_settings::ResolvedSettings::default()
    };

    let stub = StubS3Client::new()
        .with_response_for_etag(
            etag.clone(),
            not_modified_with_last_modified(&etag, "Wed, 09 Sep 2026 16:51:54 GMT"),
        )
        .with_default(
            StubResponse::with_status(StatusCode::PARTIAL_CONTENT)
                .with_body(Bytes::from(old_bytes(len)))
                .with_header(
                    "content-range",
                    format!("bytes {}-{}/{}", start, end, OBJECT_SIZE),
                )
                .with_header("etag", "\"wc-v2\""),
        );

    let response = fixture
        .range_get(
            cache_key,
            &format!("bytes={}-{}", start, end),
            HashMap::new(),
            &generous_ttl,
            fixture.production_current_etag(cache_key),
            stub.clone().into_trait_object(),
        )
        .await;

    let body = body_of(response).await;
    let captured = stub.captured();
    let conditionals = conditional_requests(&captured);

    assert!(
        !conditionals.is_empty(),
        "R1.1/R1.3: a write-cached entry with no effective Last-Modified must \
         revalidate despite a fresh TTL by every existing mechanism. Captured \
         requests: {:#?}",
        captured
    );
    assert_eq!(
        conditionals[0].if_none_match(),
        Some(etag.as_str()),
        "the conditional must carry the cached ETag"
    );
    assert_eq!(
        conditionals[0].if_modified_since(),
        None,
        "R2.1: with no cached Last-Modified, only If-None-Match may be injected"
    );
    assert_eq!(
        body,
        old_bytes(len),
        "R2.2/R3.4: after 304 the cached bytes must be served"
    );
}

/// A write-cached entry past `put_ttl` and past `get_ttl`, with no `Last-Modified` (what real
/// S3's PUT leaves), is revalidated on its next read and its cached bytes are served on a `304`.
/// An expired staged object is judged like an expired read entry: never read as absent and
/// refetched, never served without asking the origin.
///
/// This guards the revalidate-and-serve outcome on the mainline range route. That route reads the
/// `.meta` through `CacheManager::get_metadata_cached` and hands it to `find_cached_ranges` as a
/// preloaded document, so it never calls `DiskCacheManager::get_metadata`: a filter in that
/// function cannot change this test's verdict. The request-path readers that do call it are
/// `try_widened_range_request` and `find_page_overlap`.
#[tokio::test]
async fn an_expired_write_cached_entry_revalidates_and_serves_on_a_304() {
    let config = test_config(OBJECT_SIZE);
    let fixture = Fixture::new(config).await;
    let cache_key = "bucket/write-cached-expired.bin";
    let (start, end) = (0u64, OBJECT_SIZE - 1);
    let len = OBJECT_SIZE as usize;
    let spec = SeedSpec {
        stored_expiry: common::expired_fixture::StoredExpiry::Expired,
        // `write_cache_expires_at` is the write plus one day, so two days ago is past it.
        created_age: std::time::Duration::from_secs(2 * 86_400),
        ..SeedSpec::write_cached_no_last_modified(vec![(start, end)], OBJECT_SIZE, "\"wc-x1\"")
    };
    let etag = fixture.seed(cache_key, &spec);
    fixture.invalidate_metadata_cache(cache_key).await;
    let meta = fixture.read_meta(cache_key).expect(".meta must exist");
    let now = std::time::SystemTime::now();
    assert!(
        meta.object_metadata.is_write_cached
            && meta.object_metadata.last_modified.is_empty()
            && meta.expires_at < now
            && meta
                .object_metadata
                .write_cache_expires_at
                .is_some_and(|at| at < now),
        "fixture: a write-cached entry with no Last-Modified, past its stored expiry and its \
         write-cache expiry"
    );
    let ttl = s3_proxy::bucket_settings::ResolvedSettings {
        get_ttl: std::time::Duration::from_secs(86400),
        ..s3_proxy::bucket_settings::ResolvedSettings::default()
    };
    let stub = StubS3Client::new()
        .with_response_for_etag(
            etag.clone(),
            not_modified_with_last_modified(&etag, "Wed, 09 Sep 2026 16:51:54 GMT"),
        )
        .with_default(
            StubResponse::with_status(StatusCode::PARTIAL_CONTENT)
                .with_body(Bytes::from(vec![b'B'; len]))
                .with_header(
                    "content-range",
                    format!("bytes {}-{}/{}", start, end, OBJECT_SIZE),
                )
                .with_header("etag", "\"wc-x2\""),
        );
    let response = fixture
        .range_get(
            cache_key,
            &format!("bytes={}-{}", start, end),
            HashMap::new(),
            &ttl,
            fixture.production_current_etag(cache_key),
            stub.clone().into_trait_object(),
        )
        .await;
    let body = body_of(response).await;
    let captured = stub.captured();
    let conditionals = conditional_requests(&captured);
    assert!(
        !conditionals.is_empty() && conditionals[0].if_none_match() == Some(etag.as_str()),
        "AN EXPIRED WRITE-CACHED ENTRY WAS NOT REVALIDATED: its next read must send a conditional \
         carrying the cached ETag. Captured requests: {:#?}",
        captured
    );
    assert_eq!(
        body,
        old_bytes(len),
        "after the 304 the cached bytes must be served"
    );
}

/// A write-cached entry WITH a `Last-Modified` (an S3-compatible origin that returns one on a
/// PUT; Amazon S3's PUT returns none) past `put_ttl` and well within `get_ttl` is revalidated on
/// its next read, served on the `304`, and graduated, so the read after it is served from cache
/// with no request to the origin.
///
/// # RED SIDE
///
/// Before 3.1.1 the read's graduation call moved the entry to `get_ttl` first, so it was served
/// with no request to the origin until `get_ttl` from its PUT. Vacuity: the entry is past
/// `put_ttl` (`write_cache_expires_at` is a day after a write two days old), its stored expiry
/// and live age are fresh against a seven-day `get_ttl`, and it carries a `Last-Modified`, so no
/// other trigger can force the revalidation.
#[tokio::test]
async fn a_write_cached_entry_with_last_modified_past_put_ttl_revalidates_then_graduates() {
    let config = test_config(OBJECT_SIZE);
    let fixture = Fixture::new(config).await;
    let cache_key = "bucket/write-cached-lm-past-put-ttl.bin";
    let (start, end) = (0u64, OBJECT_SIZE - 1);
    let len = OBJECT_SIZE as usize;
    let spec = SeedSpec {
        last_modified: "Wed, 09 Sep 2026 16:51:54 GMT".to_string(),
        created_age: std::time::Duration::from_secs(2 * 86_400),
        ..SeedSpec::write_cached_no_last_modified(vec![(start, end)], OBJECT_SIZE, "\"wc-lm1\"")
    };
    let etag = fixture.seed(cache_key, &spec);
    fixture.invalidate_metadata_cache(cache_key).await;
    let meta = fixture.read_meta(cache_key).expect(".meta must exist");
    let now = std::time::SystemTime::now();
    assert!(
        meta.object_metadata.is_write_cached
            && !meta.object_metadata.last_modified.is_empty()
            && meta.expires_at > now
            && meta
                .object_metadata
                .write_cache_expires_at
                .is_some_and(|at| at < now),
        "fixture: a write-cached entry with a Last-Modified, stored-fresh, past put_ttl"
    );
    let ttl = s3_proxy::bucket_settings::ResolvedSettings {
        get_ttl: std::time::Duration::from_secs(7 * 86_400),
        ..s3_proxy::bucket_settings::ResolvedSettings::default()
    };
    let stub = StubS3Client::new()
        .with_response_for_etag(
            etag.clone(),
            not_modified_with_last_modified(&etag, "Wed, 09 Sep 2026 16:51:54 GMT"),
        )
        .with_default(
            StubResponse::with_status(StatusCode::PARTIAL_CONTENT)
                .with_body(Bytes::from(vec![b'B'; len]))
                .with_header(
                    "content-range",
                    format!("bytes {}-{}/{}", start, end, OBJECT_SIZE),
                )
                .with_header("etag", "\"wc-lm2\""),
        );
    let range = format!("bytes={}-{}", start, end);
    let read = || {
        fixture.range_get(
            cache_key,
            &range,
            HashMap::new(),
            &ttl,
            fixture.production_current_etag(cache_key),
            stub.clone().into_trait_object(),
        )
    };
    let first = body_of(read().await).await;
    let captured = stub.captured();
    let conditionals = conditional_requests(&captured);
    assert!(
        conditionals.len() == 1 && conditionals[0].if_none_match() == Some(etag.as_str()),
        "A STAGED ENTRY PAST PUT_TTL WAS SERVED WITHOUT ASKING THE ORIGIN: its next read must \
         send one conditional carrying the cached ETag. Captured requests: {:#?}",
        captured
    );
    assert_eq!(
        first,
        old_bytes(len),
        "after the 304 the cached bytes are served"
    );
    assert!(
        !fixture
            .read_meta(cache_key)
            .expect(".meta must exist")
            .object_metadata
            .is_write_cached,
        "the 304 graduates the entry"
    );
    fixture.invalidate_metadata_cache(cache_key).await;
    let second = body_of(read().await).await;
    assert_eq!(
        stub.captured().len(),
        captured.len(),
        "the read after the 304 is served from cache with no request to the origin: {:#?}",
        stub.captured()
    );
    assert_eq!(second, old_bytes(len));
}

/// A staged entry with a `Last-Modified` (an S3-compatible origin's PUT) past `put_ttl`, for the
/// two `304` arm tests below: stored-fresh, live-fresh against a seven-day `get_ttl`.
fn staged_past_put_ttl(fixture: &Fixture, cache_key: &str, etag: &str) -> String {
    let spec = SeedSpec {
        last_modified: "Wed, 09 Sep 2026 16:51:54 GMT".to_string(),
        created_age: std::time::Duration::from_secs(2 * 86_400),
        ..SeedSpec::write_cached_no_last_modified(vec![(0, OBJECT_SIZE - 1)], OBJECT_SIZE, etag)
    };
    let etag = fixture.seed(cache_key, &spec);
    let meta = fixture.read_meta(cache_key).expect(".meta must exist");
    let now = std::time::SystemTime::now();
    assert!(
        meta.object_metadata.is_write_cached
            && !meta.object_metadata.last_modified.is_empty()
            && meta.expires_at > now
            && meta
                .object_metadata
                .write_cache_expires_at
                .is_some_and(|at| at < now),
        "fixture: a write-cached entry with a Last-Modified, stored-fresh, past put_ttl"
    );
    etag
}
fn is_write_cached(fixture: &Fixture, cache_key: &str) -> bool {
    fixture
        .read_meta(cache_key)
        .expect(".meta must exist")
        .object_metadata
        .is_write_cached
}
fn seven_day_get_ttl() -> std::sync::Arc<s3_proxy::config::Config> {
    let mut config = (*test_config(OBJECT_SIZE)).clone();
    config.cache.get_ttl = std::time::Duration::from_secs(7 * 86_400);
    std::sync::Arc::new(config)
}

/// The full-object `304` arm graduates the staged entry it confirmed: a GET with no `Range` of a
/// staged entry past `put_ttl` is revalidated once, served on the `304` and moved out of the
/// write cache, and the next GET is served from cache with no request to the origin.
///
/// # RED SIDE
///
/// Without the arm's graduation call, the GET's own graduation call, which runs before the
/// freshness check, defers for an entry past `put_ttl`, so the entry stays staged after the
/// `304`. Vacuity: the entry is past `put_ttl` and fresh by every other rule, so the `304` arm is
/// what the GET reaches, and the assertion reads `is_write_cached`, the flag graduation clears.
#[tokio::test]
async fn the_full_object_304_graduates_a_staged_entry_past_put_ttl() {
    let fixture = Fixture::new(seven_day_get_ttl()).await;
    let cache_key = "bucket/staged-full-object-304.bin";
    let etag = staged_past_put_ttl(&fixture, cache_key, "\"wc-fo1\"");
    fixture.invalidate_metadata_cache(cache_key).await;
    let stub = StubS3Client::new()
        .with_response_for_etag(
            etag.clone(),
            not_modified_with_last_modified(&etag, "Wed, 09 Sep 2026 16:51:54 GMT"),
        )
        .with_default(
            StubResponse::with_status(StatusCode::OK)
                .with_body(Bytes::from(vec![b'B'; OBJECT_SIZE as usize]))
                .with_header("etag", "\"wc-fo2\""),
        );
    let server = fixture.spawn_proxy(stub.clone().into_trait_object()).await;
    let path = format!("/{}", cache_key);
    let (status, _, body) = proxy_get(server.addr, &path, &[]).await;
    let captured = stub.captured();
    let conditionals = conditional_requests(&captured);
    assert_eq!(status, StatusCode::OK);
    assert!(
        captured.len() == 1
            && conditionals.len() == 1
            && conditionals[0].if_none_match() == Some(etag.as_str()),
        "the GET must send one conditional carrying the cached ETag: {:#?}",
        captured
    );
    assert_eq!(
        body,
        old_bytes(OBJECT_SIZE as usize),
        "the 304 serves the cached bytes"
    );
    assert!(
        !is_write_cached(&fixture, cache_key),
        "THE FULL-OBJECT 304 LEFT THE STAGED ENTRY IN THE WRITE CACHE"
    );
    let (status, _, body) = proxy_get(server.addr, &path, &[]).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body, old_bytes(OBJECT_SIZE as usize));
    assert_eq!(
        stub.captured().len(),
        1,
        "the GET after the 304 is served from cache: {:#?}",
        stub.captured()
    );
}

/// The part `304` arm graduates the staged entry it confirmed. The first `?partNumber=1` GET of
/// a staged entry past `put_ttl` goes to the origin and records part 1's layout; the second
/// revalidates the part with one conditional, is served on the `304` and moves the entry out of
/// the write cache; the third is served from cache with no request to the origin.
///
/// # RED SIDE
///
/// Without the arm's graduation call the entry stays staged after the `304`, as on the
/// full-object arm. Vacuity: the entry is past `put_ttl` and fresh by every other rule, it is
/// still staged after the first part GET, and the assertion reads `is_write_cached`.
#[tokio::test]
async fn the_part_304_graduates_a_staged_entry_past_put_ttl() {
    let fixture = Fixture::new(seven_day_get_ttl()).await;
    let cache_key = "bucket/staged-part-304.bin";
    let part_len = OBJECT_SIZE / 2;
    let etag = staged_past_put_ttl(&fixture, cache_key, "\"wc-pn1\"");
    fixture.invalidate_metadata_cache(cache_key).await;
    let stub = StubS3Client::new()
        .with_response_for_etag(
            etag.clone(),
            not_modified_with_last_modified(&etag, "Wed, 09 Sep 2026 16:51:54 GMT"),
        )
        .with_default(
            StubResponse::with_status(StatusCode::PARTIAL_CONTENT)
                .with_body(Bytes::from(old_bytes(part_len as usize)))
                .with_header(
                    "content-range",
                    format!("bytes 0-{}/{}", part_len - 1, OBJECT_SIZE),
                )
                .with_header("etag", etag.clone())
                .with_header("last-modified", "Wed, 09 Sep 2026 16:51:54 GMT")
                .with_header("x-amz-mp-parts-count", "2"),
        );
    let server = fixture.spawn_proxy(stub.clone().into_trait_object()).await;
    let path = format!("/{}?partNumber=1", cache_key);

    let (status, _, body) = proxy_get(server.addr, &path, &[]).await;
    assert_eq!(status, StatusCode::PARTIAL_CONTENT);
    assert_eq!(body.len(), part_len as usize);
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
    while fixture
        .read_meta(cache_key)
        .is_none_or(|m| m.object_metadata.part_ranges.get(&1) != Some(&(0, part_len - 1)))
    {
        assert!(
            std::time::Instant::now() < deadline,
            "fixture: the first part GET recorded no layout for part 1"
        );
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
    assert!(
        is_write_cached(&fixture, cache_key),
        "fixture: the entry is still staged after the first part GET"
    );

    let (status, _, body) = proxy_get(server.addr, &path, &[]).await;
    let captured = stub.captured();
    let conditionals = conditional_requests(&captured);
    assert_eq!(status, StatusCode::PARTIAL_CONTENT);
    assert_eq!(body.len(), part_len as usize);
    assert!(
        captured.len() == 2
            && conditionals.len() == 1
            && conditionals[0].if_none_match() == Some(etag.as_str()),
        "the second part GET must revalidate with one conditional carrying the cached ETag: \
         {:#?}",
        captured
    );
    assert!(
        !is_write_cached(&fixture, cache_key),
        "THE PART 304 LEFT THE STAGED ENTRY IN THE WRITE CACHE"
    );

    let (status, _, body) = proxy_get(server.addr, &path, &[]).await;
    assert_eq!(status, StatusCode::PARTIAL_CONTENT);
    assert_eq!(body.len(), part_len as usize);
    assert_eq!(
        stub.captured().len(),
        2,
        "the part GET after the 304 is served from cache: {:#?}",
        stub.captured()
    );
}

/// A `?partNumber=1` GET of an expired document whose cached listing holds part 1 stores no
/// copy of the part and records the part's layout. The next part GET revalidates the entry with
/// one conditional request instead of refetching the part, and after the origin's `304` the
/// part GET after that is served from cache with no request to the origin.
///
/// Pins today's behaviour for the part-store skip over an expired document: the entry
/// revalidates, it does not refetch the part on every read.
#[tokio::test]
async fn an_expired_document_holding_part_one_revalidates_and_then_serves_the_part() {
    let config = test_config(OBJECT_SIZE);
    let fixture = Fixture::new(config).await;
    let cache_key = "bucket/expired-part-one.bin";
    let part_len = OBJECT_SIZE / 2;
    let etag = fixture.seed(
        cache_key,
        &SeedSpec::expired(vec![(0, OBJECT_SIZE - 1)], OBJECT_SIZE, "\"pn-x1\""),
    );
    fixture.invalidate_metadata_cache(cache_key).await;
    let meta = fixture.read_meta(cache_key).expect(".meta must exist");
    assert!(
        meta.expires_at < std::time::SystemTime::now()
            && meta.object_metadata.part_ranges.is_empty(),
        "fixture: an expired document listing the whole object, with no part layout"
    );
    let stub = StubS3Client::new()
        .with_response_for_etag(
            etag.clone(),
            not_modified_with_last_modified(&etag, "Wed, 01 Jan 2025 00:00:00 GMT"),
        )
        .with_default(
            StubResponse::with_status(StatusCode::PARTIAL_CONTENT)
                .with_body(Bytes::from(old_bytes(part_len as usize)))
                .with_header(
                    "content-range",
                    format!("bytes 0-{}/{}", part_len - 1, OBJECT_SIZE),
                )
                .with_header("etag", etag.clone())
                .with_header("last-modified", "Wed, 01 Jan 2025 00:00:00 GMT")
                .with_header("x-amz-mp-parts-count", "2"),
        );
    let server = fixture.spawn_proxy(stub.clone().into_trait_object()).await;
    let path = format!("/{}?partNumber=1", cache_key);

    let (status, _, body) = proxy_get(server.addr, &path, &[]).await;
    assert_eq!(status, StatusCode::PARTIAL_CONTENT);
    assert_eq!(body.len(), part_len as usize);
    assert_eq!(
        stub.captured().len(),
        1,
        "the first part GET goes to the origin"
    );
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
    loop {
        let recorded = fixture
            .read_meta(cache_key)
            .is_some_and(|m| m.object_metadata.part_ranges.get(&1) == Some(&(0, part_len - 1)));
        if recorded {
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "the first part GET recorded no layout for part 1: {:?}",
            fixture
                .read_meta(cache_key)
                .map(|m| m.object_metadata.part_ranges)
        );
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
    let ranges: Vec<(u64, u64)> = fixture
        .read_meta(cache_key)
        .expect(".meta must exist")
        .ranges
        .iter()
        .map(|r| (r.start, r.end))
        .collect();
    assert_eq!(
        ranges,
        vec![(0, OBJECT_SIZE - 1)],
        "the part inside the cached listing is not stored as a second copy"
    );

    let (status, _, body) = proxy_get(server.addr, &path, &[]).await;
    let captured = stub.captured();
    let conditionals = conditional_requests(&captured);
    assert_eq!(status, StatusCode::PARTIAL_CONTENT);
    assert_eq!(body.len(), part_len as usize);
    assert!(
        captured.len() == 2
            && conditionals.len() == 1
            && conditionals[0].if_none_match() == Some(etag.as_str()),
        "the second part GET must revalidate with one conditional carrying the cached ETag: \
         {:#?}",
        captured
    );

    let (status, _, body) = proxy_get(server.addr, &path, &[]).await;
    assert_eq!(status, StatusCode::PARTIAL_CONTENT);
    assert_eq!(body.len(), part_len as usize);
    assert_eq!(
        stub.captured().len(),
        2,
        "after the origin's 304 the third part GET is served from cache: {:#?}",
        stub.captured()
    );
}

/// R1.4 (negative control): a READ-cache entry with no effective Last-Modified —
/// legitimately possible from an older release — must retain its EXISTING TTL
/// behaviour and must NOT be forced to revalidate by this new trigger. Uses
/// `SeedSpec::expired`, which sets `is_write_cached: false` and a real
/// Last-Modified — swapped here for an empty one to isolate exactly the R1.4
/// conjunct.
///
/// Requirements: 1.4.
#[tokio::test]
async fn read_cached_entry_with_no_last_modified_is_not_forced_to_revalidate() {
    let config = test_config(OBJECT_SIZE);
    let fixture = Fixture::new(config).await;
    let cache_key = "bucket/read-cached-no-lm-fresh.bin";
    let (start, end) = (0u64, OBJECT_SIZE - 1);

    // Stored-fresh, live-fresh, is_write_cached: false, empty last_modified —
    // constructed directly since no existing SeedSpec constructor combines
    // exactly this. Mirrors write_cached_no_last_modified but for the
    // read-cache case.
    let spec = SeedSpec {
        extents: vec![(start, end)],
        etag: "\"rc-v1\"".to_string(),
        last_modified: String::new(),
        content_length: OBJECT_SIZE,
        stored_expiry: common::expired_fixture::StoredExpiry::Fresh,
        created_age: std::time::Duration::from_secs(5),
        is_write_cached: Some(false),
    };
    fixture.seed(cache_key, &spec);
    fixture.invalidate_metadata_cache(cache_key).await;

    let meta = fixture.read_meta(cache_key).expect(".meta must exist");
    assert!(
        !meta.object_metadata.is_write_cached,
        "fixture: entry must NOT be write-cached, or this test measures R1.1 \
         rather than the R1.4 negative case"
    );

    let generous_ttl = s3_proxy::bucket_settings::ResolvedSettings {
        get_ttl: std::time::Duration::from_secs(86400),
        ..s3_proxy::bucket_settings::ResolvedSettings::default()
    };

    // Every response is a full 200 with fresh bytes; if a conditional is
    // (incorrectly) sent it would return 304 and this stub would have nothing to
    // distinguish it from — but the point is a conditional must not be sent at
    // all, so no with_response_for_etag stub is registered.
    let stub = StubS3Client::new().with_default(
        StubResponse::with_status(StatusCode::PARTIAL_CONTENT)
            .with_body(Bytes::from(vec![b'B'; OBJECT_SIZE as usize]))
            .with_header(
                "content-range",
                format!("bytes {}-{}/{}", start, end, OBJECT_SIZE),
            )
            .with_header("etag", "\"rc-v1\""),
    );

    let response = fixture
        .range_get(
            cache_key,
            &format!("bytes={}-{}", start, end),
            HashMap::new(),
            &generous_ttl,
            fixture.production_current_etag(cache_key),
            stub.clone().into_trait_object(),
        )
        .await;
    let _ = body_of(response).await;

    let captured = stub.captured();
    assert!(
        conditional_requests(&captured).is_empty(),
        "R1.4: a non-write-cached entry with no Last-Modified must retain its \
         existing TTL-only behaviour (Stored_Fresh, Live_Fresh here) and must NOT \
         be revalidated on this ground. A conditional here means the new trigger \
         fired on a read-cache entry it must not touch. Captured: {:#?}",
        captured
    );
}

// =====================================================================
// R3/R4 — the 304 backfill transaction
// =====================================================================

/// R3.1/R3.3: a `304` carrying `Last-Modified` must backfill the field and serve
/// the response with the learned header — a client must not need a second
/// request to see it.
///
/// Requirements: 3.1, 3.3.
#[tokio::test]
async fn successful_304_backfills_last_modified_and_serves_immediately() {
    let config = test_config(OBJECT_SIZE);
    let fixture = Fixture::new(config).await;
    let cache_key = "bucket/write-cached-backfill.bin";
    let (start, end) = (0u64, OBJECT_SIZE - 1);
    let len = OBJECT_SIZE as usize;
    let learned_lm = "Wed, 09 Sep 2026 10:28:17 GMT";

    let etag = fixture.seed(
        cache_key,
        &SeedSpec::write_cached_no_last_modified(vec![(start, end)], OBJECT_SIZE, "\"bf-v1\""),
    );
    fixture.invalidate_metadata_cache(cache_key).await;

    let stub = StubS3Client::new().with_response_for_etag(
        etag.clone(),
        not_modified_with_last_modified(&etag, learned_lm),
    );

    let generous_ttl = s3_proxy::bucket_settings::ResolvedSettings {
        get_ttl: std::time::Duration::from_secs(86400),
        ..s3_proxy::bucket_settings::ResolvedSettings::default()
    };

    let response = fixture
        .range_get(
            cache_key,
            &format!("bytes={}-{}", start, end),
            HashMap::new(),
            &generous_ttl,
            fixture.production_current_etag(cache_key),
            stub.clone().into_trait_object(),
        )
        .await;
    let body = body_of(response).await;
    assert_eq!(body, old_bytes(len), "cached bytes must still be served");

    // The persisted .meta must now carry the learned value.
    let meta = fixture
        .read_meta(cache_key)
        .expect(".meta must exist after backfill");
    assert_eq!(
        meta.object_metadata.effective_last_modified(),
        Some(learned_lm),
        "R3.1: the learned Last-Modified must be persisted into the entry"
    );

    // R6.4: graduation must have run in the same operation.
    assert!(
        !meta.object_metadata.is_write_cached,
        "R6.4: once Last-Modified is learned, the entry must graduate in the \
         same operation rather than being left staged for a later GET"
    );
}

/// R4.1/R4.2: a `304` that omits `Last-Modified` must degrade safely — persist
/// nothing, WARN, and **fall through to forwarding the client's original
/// request** — and must NOT retry in a loop on a single request.
///
/// The forward is the whole point, and is what R4.3's termination property rests
/// on: the forward returns a full body, re-caches through the read-cache path,
/// and `is_write_cached` goes false, so R1.4's conjunct makes the trigger
/// unreachable for that entry thereafter. Serving the cached bytes here instead
/// would leave the entry byte-for-byte unchanged, so the trigger would fire
/// again on the very next read — forever — and the header would never be
/// delivered. That is precisely the "innocent-looking simplification" R4.3 warns
/// converts a one-off cost into an unbounded one.
///
/// Requirements: 4.1, 4.2.
#[tokio::test]
async fn undurable_304_persists_nothing_and_forwards_the_original_request() {
    let config = test_config(OBJECT_SIZE);
    let fixture = Fixture::new(config).await;
    let cache_key = "bucket/write-cached-undurable.bin";
    let (start, end) = (0u64, OBJECT_SIZE - 1);
    let len = OBJECT_SIZE as usize;

    let etag = fixture.seed(
        cache_key,
        &SeedSpec::write_cached_no_last_modified(
            vec![(start, end)],
            OBJECT_SIZE,
            "\"undurable-v1\"",
        ),
    );
    fixture.invalidate_metadata_cache(cache_key).await;

    // The ORIGIN never returns Last-Modified on its 304 — the R4 case, using the
    // distinct-from-not_modified_with_last_modified helper per R11.5.
    //
    // The default arm is what the R4.1 forward lands on, and it deliberately
    // serves a DISTINCT fill byte from the seeded cache contents. That is the
    // discriminator: identical bytes could not tell "forwarded and served from
    // S3" apart from "served the cached copy", which is the exact substitution
    // this test exists to detect.
    let forwarded_bytes = vec![b'B'; len];
    let stub = StubS3Client::new()
        .with_response_for_etag(etag.clone(), common::expired_fixture::not_modified(&etag))
        .with_default(
            StubResponse::with_status(StatusCode::PARTIAL_CONTENT)
                .with_body(Bytes::from(forwarded_bytes.clone()))
                .with_header(
                    "content-range",
                    format!("bytes {}-{}/{}", start, end, OBJECT_SIZE),
                )
                .with_header("etag", &etag),
        );

    let generous_ttl = s3_proxy::bucket_settings::ResolvedSettings {
        get_ttl: std::time::Duration::from_secs(86400),
        ..s3_proxy::bucket_settings::ResolvedSettings::default()
    };

    let response = fixture
        .range_get(
            cache_key,
            &format!("bytes={}-{}", start, end),
            HashMap::new(),
            &generous_ttl,
            fixture.production_current_etag(cache_key),
            stub.clone().into_trait_object(),
        )
        .await;
    let body = body_of(response).await;
    assert_eq!(
        body, forwarded_bytes,
        "R4.1: the response must come from the FORWARDED original request, not \
         from the cached copy. Receiving the seeded bytes here means the 304's \
         missing header was absorbed and the request was served from cache, \
         leaving the entry unhealed and the trigger armed forever."
    );

    // The conditional was attempted, and an unconditional request followed it in
    // the SAME call. Asserting only that a conditional happened would pass
    // against an implementation that absorbs the 304 and serves from cache.
    let captured = stub.captured();
    let conditional_count = conditional_requests(&captured).len();
    assert!(
        conditional_count >= 1,
        "fixture: the revalidation must have been attempted at all"
    );
    assert!(
        captured.len() > conditional_count,
        "R4.1: an UNCONDITIONAL request must follow the 304 in the same call — \
         {} captured request(s), {} of them conditional, so no forward was made",
        captured.len(),
        conditional_count
    );

    // R4.2: the unhealed 304 invalidates the stale write-cached entry and
    // forwards, so the entry re-caches through the read-cache path. The
    // observable post-condition is that it is NO LONGER write-cached — satisfied
    // both by the entry being absent (invalidated, its range re-cache not yet
    // materialised in this harness) and by a re-cached `.meta` carrying
    // `is_write_cached: false`. What must never hold is a surviving write-cached
    // entry, because that keeps R1.4's conjunct armed and turns R4.3's one-off
    // cost into a per-read one. The sibling
    // `..._costs_one_extra_fetch_per_entry_once...` test pins the behavioural
    // consequence (no second conditional on the next read); this asserts the
    // stored state behind it.
    match fixture.read_meta(cache_key) {
        Some(meta) => {
            assert!(
                !meta.object_metadata.is_write_cached,
                "R4.2: after the R4.1 forward the entry must not be write-cached; \
                 a surviving write-cached flag keeps the trigger armed forever"
            );
            assert!(
                meta.object_metadata.effective_last_modified().is_none(),
                "R3.4/R4.1: the origin never supplied a Last-Modified, so none \
                 must be fabricated onto a re-cached entry either"
            );
        }
        None => {
            // Invalidated and not yet re-materialised — the write-cached entry
            // is gone, which is the property under test.
        }
    }
}

/// R11.4/R4.3: an origin that never returns `Last-Modified` on a `304` costs one
/// extra full-body fetch **per entry, once** — never a per-read penalty. The
/// first read revalidates, gets an undurable `304`, forwards (R4.1), and the
/// re-cache through the read-cache path clears `is_write_cached`; from then on
/// R1.4's conjunct makes the trigger unreachable for that entry.
///
/// R4.3 names this test specifically, and says why it exists: the property
/// depends on R1.4's conjunct, and "an innocent-looking simplification of the
/// trigger would silently convert a one-off cost into an unbounded one". So the
/// second pass asserting **no new conditional** is the load-bearing half. A test
/// that asserted a conditional on every pass would pin the unbounded cost as if
/// it were the contract, and would go green against exactly the defect R4.3
/// warns about.
///
/// Requirements: 4.3, 11.4.
#[tokio::test]
async fn undurable_304_costs_one_extra_fetch_per_entry_once_not_per_read_forever() {
    let config = test_config(OBJECT_SIZE);
    let fixture = Fixture::new(config).await;
    let cache_key = "bucket/write-cached-undurable-repeat.bin";
    let (start, end) = (0u64, OBJECT_SIZE - 1);
    let len = OBJECT_SIZE as usize;

    let etag = fixture.seed(
        cache_key,
        &SeedSpec::write_cached_no_last_modified(vec![(start, end)], OBJECT_SIZE, "\"repeat-v1\""),
    );
    fixture.invalidate_metadata_cache(cache_key).await;

    let stub = StubS3Client::new()
        .with_response_for_etag(etag.clone(), common::expired_fixture::not_modified(&etag))
        .with_default(
            StubResponse::with_status(StatusCode::PARTIAL_CONTENT)
                .with_body(Bytes::from(vec![b'B'; len]))
                .with_header(
                    "content-range",
                    format!("bytes {}-{}/{}", start, end, OBJECT_SIZE),
                )
                .with_header("etag", &etag),
        );

    let generous_ttl = s3_proxy::bucket_settings::ResolvedSettings {
        get_ttl: std::time::Duration::from_secs(86400),
        ..s3_proxy::bucket_settings::ResolvedSettings::default()
    };

    // Pass 1: the trigger fires, the 304 is undurable, the request is forwarded.
    fixture.invalidate_metadata_cache(cache_key).await;
    let response = fixture
        .range_get(
            cache_key,
            &format!("bytes={}-{}", start, end),
            HashMap::new(),
            &generous_ttl,
            fixture.production_current_etag(cache_key),
            stub.clone().into_trait_object(),
        )
        .await;
    let _ = body_of(response).await;

    let after_first = conditional_requests(&stub.captured()).len();
    assert!(
        after_first >= 1,
        "pass 1: the first read of an entry with no known Last-Modified must \
         attempt revalidation — that is R1.1's trigger"
    );

    // Pass 2: the entry has been re-cached as a read-cache entry, so R1.4's
    // conjunct no longer holds and NO further conditional may be issued.
    fixture.invalidate_metadata_cache(cache_key).await;
    let response = fixture
        .range_get(
            cache_key,
            &format!("bytes={}-{}", start, end),
            HashMap::new(),
            &generous_ttl,
            fixture.production_current_etag(cache_key),
            stub.clone().into_trait_object(),
        )
        .await;
    let _ = body_of(response).await;

    let after_second = conditional_requests(&stub.captured()).len();
    assert_eq!(
        after_second,
        after_first,
        "R4.3: the cost must be one extra fetch PER ENTRY, once. The second read \
         issued {} further conditional(s) ({} -> {}), which means the entry is \
         still write-cached and every future read of it will pay a round trip \
         forever — the unbounded cost R4.3 exists to forbid.",
        after_second - after_first,
        after_first,
        after_second
    );
}

// =====================================================================
// R8 — signature safety
// =====================================================================

/// R8.1/R8.2: when the client sent its own `If-None-Match`, the proxy must NOT
/// inject a second validator, and the resulting `304` (from the client's own
/// precondition) must still backfill under R3 — the backfill is driven by the
/// response's headers, not by which party supplied the validator.
///
/// Requirements: 8.1, 8.2, 3.1.
#[tokio::test]
async fn client_supplied_conditional_still_backfills_on_304() {
    let config = test_config(OBJECT_SIZE);
    let fixture = Fixture::new(config).await;
    let cache_key = "bucket/write-cached-client-conditional.bin";
    let (start, end) = (0u64, OBJECT_SIZE - 1);
    let len = OBJECT_SIZE as usize;
    let learned_lm = "Wed, 09 Sep 2026 13:30:50 GMT";

    let etag = fixture.seed(
        cache_key,
        &SeedSpec::write_cached_no_last_modified(
            vec![(start, end)],
            OBJECT_SIZE,
            "\"client-cond-v1\"",
        ),
    );
    fixture.invalidate_metadata_cache(cache_key).await;

    let mut client_headers = HashMap::new();
    client_headers.insert("if-none-match".to_string(), etag.clone());

    let stub = StubS3Client::new().with_response_for_etag(
        etag.clone(),
        not_modified_with_last_modified(&etag, learned_lm),
    );

    let generous_ttl = s3_proxy::bucket_settings::ResolvedSettings {
        get_ttl: std::time::Duration::from_secs(86400),
        ..s3_proxy::bucket_settings::ResolvedSettings::default()
    };

    let response = fixture
        .range_get(
            cache_key,
            &format!("bytes={}-{}", start, end),
            client_headers,
            &generous_ttl,
            fixture.production_current_etag(cache_key),
            stub.clone().into_trait_object(),
        )
        .await;
    let body = body_of(response).await;
    assert_eq!(body, old_bytes(len));

    let meta = fixture.read_meta(cache_key).expect(".meta must exist");
    assert_eq!(
        meta.object_metadata.effective_last_modified(),
        Some(learned_lm),
        "R3.1/R8.1: a 304 produced by the CLIENT's own precondition must still \
         backfill — the backfill is driven by the response, not by who supplied \
         the validator"
    );
}

/// R5.1/R5.2 on the part-scoped (`?partNumber=N`) read path.
///
/// # Why this needs its own test rather than inheriting the GET coverage above
///
/// Every other test in this file exercises a path that reaches
/// `check_object_expiration`, where this spec's trigger predicate lives.
/// `CacheManager::lookup_part` **never calls it** — its only freshness input is
/// `find_cached_ranges(..., RangeLookupPurpose::FreshServe)`, so a predicate change
/// there provably does nothing here. That makes this a genuinely separate site, not a
/// second route to the same guard, and it is reachable by a real client: the Rust
/// transfer manager's DEFAULT download path issues `GET ?partNumber=1` to learn the
/// stored part size when checksum validation is on, and the Java/PHP transfer managers
/// expose part-based multipart download directly.
///
/// # Three-way, so it cannot pass for the wrong reason
///
/// A single "returns None" assertion would also pass if the guard were unconditional,
/// or if the fixture simply had no cached part to find. The controls separate those:
///
/// - **subject** — write-cached, no `Last-Modified` → MISS, so the caller forwards.
/// - **control A** — write-cached, `Last-Modified` PRESENT → HIT. Proves the fixture
///   registers a findable part and that the guard is not firing on every write-cached
///   entry.
/// - **control B** — READ-cached, no `Last-Modified` → HIT. Pins the `is_write_cached`
///   conjunct. Without it the guard would fire here too, which
///   `read_cached_entry_with_no_last_modified_is_not_forced_to_revalidate` forbids for
///   the GET path and which would silently stop serving legitimately-empty entries
///   written by an older release.
///
/// Spec: write-cache-last-modified. Requirements: 1.2, 1.4, 5.1, 5.2
#[tokio::test]
async fn part_scoped_read_of_write_cached_entry_with_no_last_modified_reports_a_miss() {
    let (start, end) = (0u64, 1023u64);

    // Registers part 1 over the cached extent so the ONLY thing between the lookup and a
    // serve is the guard under test — the same technique
    // `part_scoped_lookup_remains_fresh_only_for_expired_entries` uses for stored expiry.
    async fn lookup_part_1(fixture: &Fixture, cache_key: &str, spec: &SeedSpec) -> bool {
        fixture.seed(cache_key, spec);
        let meta_path = fixture.meta_path(cache_key);
        let mut metadata = fixture.read_meta(cache_key).expect(".meta");
        metadata.object_metadata.parts_count = Some(1);
        metadata.object_metadata.part_layout_verified = true;
        metadata.object_metadata.part_ranges.insert(1, (0, 1023));
        metadata.object_metadata.part_layout_marked.insert(1);
        std::fs::write(
            &meta_path,
            serde_json::to_string_pretty(&metadata).expect("serialize"),
        )
        .expect("write .meta");
        fixture.invalidate_metadata_cache(cache_key).await;

        fixture
            .cache_manager
            // `Matches` — this test's subject is the write-cache `Last-Modified` guard, so it
            // must reach that guard rather than being declined by the origin one.
            .lookup_part(cache_key, 1, OriginVerdict::Matches)
            .await
            .expect("lookup_part must not error")
            .is_some()
    }

    let fixture = Fixture::new(test_config(OBJECT_SIZE)).await;

    // Subject: write-cached, no Last-Modified.
    let subject =
        SeedSpec::write_cached_no_last_modified(vec![(start, end)], OBJECT_SIZE, "\"part-no-lm\"");
    assert!(
        !lookup_part_1(&fixture, "bucket/part-write-cached-no-lm.bin", &subject).await,
        "R5.1/R5.2: a part-scoped read of a write-cached entry with no effective \
         Last-Modified must report a MISS so the caller forwards to S3 and the entry \
         re-caches clean. Serving it would return 206 with no Last-Modified — the \
         issue-19 symptom — and this path never reaches check_object_expiration, so \
         nothing else on it would catch that."
    );

    // Control A: write-cached, Last-Modified present.
    let mut with_lm = SeedSpec::write_cached_no_last_modified(
        vec![(start, end)],
        OBJECT_SIZE,
        "\"part-with-lm\"",
    );
    with_lm.last_modified = "Wed, 01 Jan 2025 00:00:00 GMT".to_string();
    assert!(
        lookup_part_1(&fixture, "bucket/part-write-cached-with-lm.bin", &with_lm).await,
        "CONTROL A: a write-cached entry that DOES have a Last-Modified must still be \
         served. If this fails the guard is unconditional, or the fixture never \
         registered a findable part — either way the subject assertion above proves \
         nothing."
    );

    // Control B: read-cached, no Last-Modified. Pins the is_write_cached conjunct.
    let mut read_cached = SeedSpec::write_cached_no_last_modified(
        vec![(start, end)],
        OBJECT_SIZE,
        "\"part-read-cached\"",
    );
    read_cached.is_write_cached = Some(false);
    assert!(
        lookup_part_1(&fixture, "bucket/part-read-cached-no-lm.bin", &read_cached).await,
        "CONTROL B: a READ-cached entry with an empty Last-Modified must still be \
         served — the guard is gated on is_write_cached, matching \
         check_object_expiration. Dropping that conjunct would stop serving \
         legitimately-empty entries written by an older release, which \
         read_cached_entry_with_no_last_modified_is_not_forced_to_revalidate forbids \
         on the GET path."
    );
}
