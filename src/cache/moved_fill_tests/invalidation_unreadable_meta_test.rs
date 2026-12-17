//! A stamping invalidation (after a PUT or DELETE S3 acknowledged) whose `.meta` read under the
//! key's slot lock fails with an error other than not-found removes nothing. It must still not
//! leave the old version servable: the invalidation fails, the key goes to the stamp retry, and
//! this proxy forwards the key's GET to S3 until the retry's stamp lands.
use std::time::Duration;

use hyper::StatusCode;

use super::common::expired_fixture::{
    assert_all_new, assert_all_old, proxy_get_with_auth, signed_authorization_without_range,
    test_config_full_object_checks, Fixture, SeedSpec, StoredExpiry, NEW_FILL,
};
use super::common::{StubResponse, StubS3Client};

const LEN: u64 = 4096;
const ETAG_V1: &str = "\"unreadable-meta-v1\"";
const ETAG_V2: &str = "\"unreadable-meta-v2\"";

#[tokio::test(flavor = "multi_thread")]
async fn a_stamping_invalidation_whose_locked_meta_read_fails_goes_to_the_stamp_retry() {
    let fixture = Fixture::new(test_config_full_object_checks(LEN)).await;
    let key = "bucket/unreadable-meta-invalidation.bin";
    let path = format!("/{}", key);
    let mut spec = SeedSpec::expired(vec![(0, LEN - 1)], LEN, ETAG_V1);
    spec.stored_expiry = StoredExpiry::Fresh;
    spec.created_age = Duration::from_secs(1);
    fixture.seed(key, &spec);
    fixture.invalidate_metadata_cache(key).await;
    // S3 holds v2, the write the invalidation follows.
    let stub = StubS3Client::new().with_default(
        StubResponse::ok(vec![NEW_FILL; LEN as usize])
            .with_header("etag", ETAG_V2)
            .with_header("last-modified", "Thu, 02 Jan 2025 00:00:00 GMT"),
    );
    let server = fixture.spawn_proxy(stub.clone().into_trait_object()).await;
    let auth = signed_authorization_without_range();

    let (status, _h, body) = proxy_get_with_auth(server.addr, &path, &auth, &[]).await;
    assert_eq!(
        status,
        StatusCode::OK,
        "PRECONDITION: the first GET's status"
    );
    assert_all_old(&body, LEN as usize, "PRECONDITION: v1 is served from cache");
    assert!(
        stub.captured().is_empty(),
        "PRECONDITION: the first GET reached S3, so the entry is not served from cache: {:#?}",
        stub.captured()
    );

    // Hold the stamp retry before its first attempt, so the key stays pending while the GET runs.
    let gate = crate::cache::write_stamp_retry_gate::arm(key);
    crate::cache::invalidation_meta_read_failure::fail_next(key);
    let result = fixture
        .cache_manager
        .invalidate_acknowledged_write(key, "PUT")
        .await;
    assert!(
        crate::cache::invalidation_meta_read_failure::fired(key),
        "PRECONDITION: the invalidation never read the .meta under the slot lock"
    );
    assert!(
        fixture.meta_path(key).exists(),
        "PRECONDITION: v1's .meta is still on the volume after the failed read"
    );

    let (status, _h, body) = proxy_get_with_auth(server.addr, &path, &auth, &[]).await;
    assert_all_new(
        &body,
        LEN as usize,
        "OLD VERSION SERVED AFTER AN ACKNOWLEDGED WRITE (the invalidation's locked .meta read \
         failed, and it returned Ok)",
    );
    assert_eq!(status, StatusCode::OK, "the GET after the write");
    assert_eq!(
        stub.captured().len(),
        1,
        "the GET after the write did not go to S3 exactly once: {:#?}",
        stub.captured()
    );
    assert!(
        result.is_err(),
        "the invalidation returned Ok although it removed nothing"
    );
    assert!(
        fixture.cache_manager.write_stamp_pending_for_tests(key),
        "the key is not pending a stamp"
    );

    // Release the retry: its stamp lands and removes v1's entry.
    gate.resume.notify_one();
    gate.stamped.notified().await;
    assert!(
        !fixture.meta_path(key).exists(),
        "the stamp retry landed without removing v1's .meta"
    );
}
