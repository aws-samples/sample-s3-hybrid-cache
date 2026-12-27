//! A read on the filling proxy that straddles its own fill's fold: the read finds no `.meta`,
//! the consolidator then renames the `.meta` in and drops this instance's fill-visibility entry
//! (`JournalConsolidator::write_metadata_to_disk`, then `note_folded`), and only then does the
//! read consult the entry. Each test plants the fold at one read site through
//! `fold_straddle_seam` (R6).
//!
//! Vacuity traps. An adjacent value: the GET tests assert the stub's captured request count and
//! the bytes the client receives, never a log line, a tracker counter or a function's verdict.
//! The metadata-lookup test asserts the document the lookup returns, because a whole-object GET
//! re-reads the volume after it and absorbs that site's straddle (its GET form passed with the
//! site unfixed). A fixture that never reaches the guard: the hook records that it ran, that the
//! `.meta` was absent when it started and present after its cycle, and each test asserts that,
//! plus that the tracker no longer holds the key. A fold that landed before the site's first
//! `.meta` read, or after its tracker lookup, fails those assertions.
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use bytes::Bytes;
use hyper::StatusCode;

use super::common::expired_fixture::{
    proxy_get_with_auth, signed_authorization_without_range, test_config_full_object_checks,
    Fixture, ProxyServer,
};
use super::common::{StubResponse, StubS3Client};
use crate::fill_visibility_tracker::fold_straddle_seam::{self, Site};

const OBJECT_SIZE: usize = 1024 * 1024;
const BUCKET: &str = "test-bucket";
const ETAG: &str = "\"fold-straddle-v1\"";

/// What the planted fold saw.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
struct Planted {
    ran: bool,
    meta_before: bool,
    cycle_ok: bool,
    meta_after: bool,
}

const LANDED: Planted = Planted {
    ran: true,
    meta_before: false,
    cycle_ok: true,
    meta_after: true,
};

/// One object filled by one GET through a proxy, with its fill journal-pending and tracked.
struct Filled {
    fixture: Fixture,
    server: ProxyServer,
    stub: StubS3Client,
    key: String,
    data: Vec<u8>,
}

/// Fill `object` with one streamed GET miss and wait until its tracker entry is in place, with
/// no `.meta` yet. The shared stub streams its body, as `S3Client` does, so the fill commits
/// through the journal and writes no `.meta` until a fold.
async fn filled(object: &str) -> Filled {
    let fixture = Fixture::new(test_config_full_object_checks(OBJECT_SIZE as u64)).await;
    let key = format!("{BUCKET}/{object}");
    let data: Vec<u8> = (0..OBJECT_SIZE).map(|i| (i % 251) as u8).collect();
    let stub = StubS3Client::new().with_default(
        StubResponse::with_status(StatusCode::OK)
            .with_body(Bytes::from(data.clone()))
            .with_header("etag", ETAG)
            .with_header("last-modified", "Wed, 01 Jan 2025 00:00:00 GMT")
            .with_header("content-type", "application/octet-stream"),
    );
    let server = fixture.spawn_proxy(stub.clone().into_trait_object()).await;
    let auth = signed_authorization_without_range();
    let (s1, _h1, b1) = proxy_get_with_auth(server.addr, &format!("/{key}"), &auth, &[]).await;
    assert_eq!((s1, b1.len()), (StatusCode::OK, OBJECT_SIZE), "fill GET");
    // The streamed fill records its entry after its journal append, in a spawned task: wait on
    // the entry itself, bounded so a build without it fails here.
    let tracker = fixture.cache_manager.fill_visibility_tracker();
    let start = Instant::now();
    while !tracker.holds(&key) && start.elapsed() < Duration::from_secs(5) {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert!(tracker.holds(&key), "fixture: the fill's tracker entry");
    assert!(
        !fixture.meta_path(&key).exists(),
        "fixture: no fold before the read under test"
    );
    Filled {
        fixture,
        server,
        stub,
        key,
        data,
    }
}

/// Arm a consolidation cycle at `site` for the next read of `f`'s key.
async fn plant(site: Site, f: &Filled) -> Arc<Mutex<Planted>> {
    let consolidator = f
        .fixture
        .cache_manager
        .get_journal_consolidator()
        .await
        .expect("shared-storage consolidator present");
    let planted = Arc::new(Mutex::new(Planted::default()));
    let (record, meta_path) = (Arc::clone(&planted), f.fixture.meta_path(&f.key));
    fold_straddle_seam::arm(
        site,
        &f.key,
        Box::new(move || {
            Box::pin(async move {
                let meta_before = meta_path.exists();
                let cycle = tokio::time::timeout(
                    Duration::from_secs(30),
                    consolidator.run_consolidation_cycle(),
                )
                .await;
                *record.lock().unwrap() = Planted {
                    ran: true,
                    meta_before,
                    cycle_ok: matches!(cycle, Ok(Ok(_))),
                    meta_after: meta_path.exists(),
                };
            })
        }),
    );
    planted
}

/// Assert the planted fold landed inside `site`'s window and dropped the tracker entry.
fn assert_landed(site: Site, f: &Filled, planted: &Arc<Mutex<Planted>>) {
    assert_eq!(
        *planted.lock().unwrap(),
        LANDED,
        "fixture: the fold must land inside {site:?}'s window"
    );
    assert!(
        !f.fixture
            .cache_manager
            .fill_visibility_tracker()
            .holds(&f.key),
        "fixture: the fold dropped the fill's tracker entry"
    );
}

/// Plant a fold at `site` for the repeat GET, send it, and assert it was served from the cache.
async fn repeat_across_fold(site: Site, object: &str) {
    let f = filled(object).await;
    let upstream_before = f.stub.captured().len();
    let planted = plant(site, &f).await;
    let auth = signed_authorization_without_range();
    let (s2, h2, b2) = proxy_get_with_auth(f.server.addr, &format!("/{}", f.key), &auth, &[]).await;
    let reached_s3 = f.stub.captured().len() - upstream_before;
    assert_eq!(s2, StatusCode::OK, "repeat GET status");
    assert!(b2[..] == f.data[..], "repeat GET bytes");
    assert_landed(site, &f, &planted);
    assert_eq!(
        reached_s3,
        0,
        "the repeat GET of a committed fill whose fold landed inside {site:?} must be served from \
         the cache, not fetched from S3 (x-cache {:?})",
        h2.get("x-cache")
    );
}

/// The full-object path's freshness verdict (`check_object_expiration_with_document`).
#[tokio::test]
async fn a_fold_inside_the_expiration_check_leaves_the_repeat_a_hit() {
    repeat_across_fold(Site::ExpirationCheck, "fold-straddle/expiration.bin").await;
}

/// The full-object serve's head (`get_metadata_from_disk_unnoted`).
#[tokio::test]
async fn a_fold_inside_the_serves_head_read_leaves_the_repeat_a_hit() {
    repeat_across_fold(
        Site::MetadataFromDisk,
        "fold-straddle/metadata-from-disk.bin",
    )
    .await;
}

/// The GET's metadata lookup (`metadata_cached_unjudged_unnoted`, through `get_metadata_cached`,
/// which every GET path reads its document from): a fold inside it still finds the folded
/// document, never "no document".
#[tokio::test]
async fn a_fold_inside_the_metadata_lookup_still_finds_the_document() {
    let f = filled("fold-straddle/metadata-cached.bin").await;
    let planted = plant(Site::MetadataCached, &f).await;
    let found = f
        .fixture
        .cache_manager
        .get_metadata_cached(&f.key)
        .await
        .expect("lookup");
    assert_landed(Site::MetadataCached, &f, &planted);
    let found = found.expect("a fold inside the lookup must leave it finding the folded .meta");
    assert_eq!(found.object_metadata.etag, ETAG, "the fill's version");
    assert!(
        !found.ranges.is_empty(),
        "the folded .meta lists the fill's range"
    );
}
