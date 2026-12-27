//! A read whose origin answer names another version than the cached one, or says the object is
//! gone or shorter, acts on it when the answer's headers arrive, whatever then happens to its
//! fill. Each test caches version 1, changes the object at the origin, sends a read whose fill
//! ends before the publish gate (or reaches it), and then reads the range version 1 cached: it
//! must go to the origin and get the origin's bytes, not version 1's.
//!
//! Vacuity traps. An adjacent value: a test that checked only whether an entry exists would pass
//! with version 1's bytes still served, so each asserts which version's bytes the later read gets
//! and whether it reached the origin. A fixture that never reaches the guard: a fill that reaches
//! the publish gate, a cached entry with the same ETag, or a key with nothing cached passes on
//! the code before this change, so the early-end fixtures each make the fill end before the gate
//! (an answer that does not fit the request, a body cut short, a 404 or 416), and each seeds
//! version 1 through the proxy first.
#[path = "common/proxy_rig.rs"]
mod proxy_rig;

use std::time::Duration;

use bytes::Bytes;
use hyper::StatusCode;
use proxy_rig::{Rig, RigOptions, AUTH, STEP, UPLOAD_ID};

/// Version 1's `Last-Modified` (the origin's default).
const LM_V1: &str = proxy_rig::DEFAULT_LAST_MODIFIED;
const LM_LATER: &str = "Thu, 02 Jan 2025 00:00:00 GMT";
const LM_EARLIER: &str = "Tue, 31 Dec 2024 00:00:00 GMT";
/// A signature whose signed headers include `Range`, so the proxy may not change the range.
const RANGE_SIGNED_AUTH: &str = "AWS4-HMAC-SHA256 Credential=AKIAIOSFODNN7EXAMPLE/20260101/us-east-1/s3/aws4_request, SignedHeaders=host;range;x-amz-date, Signature=0000"; // gitleaks:allow

fn filled(len: usize, byte: u8) -> Bytes {
    Bytes::from(vec![byte; len])
}

async fn ranged(rig: &Rig, path: &str, spec: &str) -> (StatusCode, Bytes) {
    rig.get(path, &[("range", spec.to_string())]).await
}

/// Cache bytes 0..=99 of a 1,000-byte version 1 through the proxy, then replace the object at
/// the origin with `v2`, ETag `"v2"` and `Last-Modified` `lm`. Returns version 1.
async fn cached_then_replaced(rig: &Rig, path: &str, v2: Bytes, lm: &str) -> Bytes {
    let v1 = rig.mock.put(path, 1000);
    let seeded = rig.seed_range(path, 0, 99).await;
    assert_eq!(seeded, v1.slice(0..100), "fixture: version 1 cached");
    rig.mock.put_bytes(path, v2);
    rig.mock.set_etag("\"v2\"");
    rig.mock.set_last_modified(lm);
    v1
}

/// Read the range version 1 cached: whether the origin was asked, the status and the body.
async fn read_cached_range(rig: &Rig, path: &str) -> (bool, StatusCode, Bytes) {
    let before = rig.mock.hits(path);
    let (status, body) = ranged(rig, path, "bytes=0-99").await;
    (rig.mock.hits(path) > before, status, body)
}

/// A suffix read whose bytes are not cached, after the object grew: the proxy resolves the
/// suffix against the cached length and S3 against the new one, so S3's `206` does not fit and
/// is forwarded uncached, before any gate.
async fn unfit_suffix_then_cached_range(lm: &str) {
    let rig = Rig::new(RigOptions::default()).await;
    let path = "/bucket/fx-unfit-suffix";
    let v2 = filled(2000, 0xB2);
    cached_then_replaced(&rig, path, v2.clone(), lm).await;
    let (status, body) = ranged(&rig, path, "bytes=-100").await;
    assert_eq!(
        (status, body),
        (StatusCode::PARTIAL_CONTENT, v2.slice(1900..2000)),
        "fixture: the client gets S3's own answer for the suffix"
    );
    let (asked, status, body) = read_cached_range(&rig, path).await;
    assert_eq!(
        (asked, status, body),
        (true, StatusCode::PARTIAL_CONTENT, v2.slice(0..100)),
        "Last-Modified {lm}: after S3 named version 2, the cached range of version 1 is asked of \
         the origin and the client gets version 2's bytes"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_unfit_suffix_naming_a_later_version_removes_the_cached_one() {
    unfit_suffix_then_cached_range(LM_LATER).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_unfit_suffix_naming_an_earlier_version_keeps_neither() {
    unfit_suffix_then_cached_range(LM_EARLIER).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_unfit_suffix_naming_another_version_with_an_equal_last_modified_keeps_neither() {
    unfit_suffix_then_cached_range(LM_V1).await;
}

/// A fill that reaches the gate with a later `Last-Modified` publishes the new version: the
/// later read of its range is a hit with version 2's bytes, and version 1's range is gone.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_fill_of_a_later_version_that_reaches_the_gate_is_published() {
    let rig = Rig::new(RigOptions::default()).await;
    let path = "/bucket/fx-later-published";
    let v2 = filled(1000, 0xC3);
    cached_then_replaced(&rig, path, v2.clone(), LM_LATER).await;
    let (status, body) = ranged(&rig, path, "bytes=100-199").await;
    assert_eq!(
        (status, body),
        (StatusCode::PARTIAL_CONTENT, v2.slice(100..200)),
        "fixture"
    );
    rig.wait_listed(path, 100, 199).await;
    let before = rig.mock.hits(path);
    let (status, body) = ranged(&rig, path, "bytes=100-199").await;
    let hit = rig.mock.hits(path) == before;
    assert_eq!(
        (hit, status, body),
        (true, StatusCode::PARTIAL_CONTENT, v2.slice(100..200)),
        "version 2's range is served from the cache"
    );
    let (asked, _, body) = read_cached_range(&rig, path).await;
    assert_eq!(
        (asked, body),
        (true, v2.slice(0..100)),
        "version 1's range is gone"
    );
}

/// A ranged fill whose body stops before half of it arrived (the origin breaks the body, as a
/// client that stops reading does to the tee): the fill ends before the gate.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_ranged_fill_cut_short_still_removes_the_cached_version() {
    let rig = Rig::new(RigOptions::default()).await;
    let path = "/bucket/fx-cut-range";
    let v2 = filled(1000, 0xD4);
    cached_then_replaced(&rig, path, v2.clone(), LM_LATER).await;
    rig.mock.set_cut_partial_get(Some(10));
    let (status, _) = rig
        .send_lossy(
            "GET",
            path,
            &[
                ("authorization", AUTH.to_string()),
                ("range", "bytes=100-199".to_string()),
            ],
        )
        .await;
    rig.mock.set_cut_partial_get(None);
    assert_eq!(status, StatusCode::PARTIAL_CONTENT, "fixture");
    let (asked, _, body) = read_cached_range(&rig, path).await;
    assert_eq!((asked, body), (true, v2.slice(0..100)));
}

/// A range read whose `Range` is signed takes the signed path, and an unfit answer there is
/// forwarded uncached.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_signed_range_naming_another_version_removes_the_cached_one() {
    let rig = Rig::new(RigOptions::default()).await;
    let path = "/bucket/fx-signed-range";
    let v2 = filled(2000, 0xE5);
    cached_then_replaced(&rig, path, v2.clone(), LM_EARLIER).await;
    let (status, body) = rig
        .send(
            "GET",
            path,
            &[
                ("authorization", RANGE_SIGNED_AUTH.to_string()),
                ("range", "bytes=-100".to_string()),
            ],
        )
        .await;
    assert_eq!(
        (status, body),
        (StatusCode::PARTIAL_CONTENT, v2.slice(1900..2000)),
        "fixture"
    );
    let (asked, _, body) = read_cached_range(&rig, path).await;
    assert_eq!((asked, body), (true, v2.slice(0..100)));
}

/// A part GET whose body is cut short: the part store needs the exact length, so the fill ends
/// before the gate.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_part_get_cut_short_still_removes_the_cached_version() {
    let rig = Rig::new(RigOptions::default()).await;
    let path = "/bucket/fx-cut-part";
    let v2 = filled(1000, 0x57);
    cached_then_replaced(&rig, path, v2.clone(), LM_LATER).await;
    rig.mock.set_cut_partial_get(Some(10));
    let (status, _) = rig
        .send_lossy(
            "GET",
            &format!("{path}?partNumber=1"),
            &[("authorization", AUTH.to_string())],
        )
        .await;
    rig.mock.set_cut_partial_get(None);
    assert_eq!(status, StatusCode::PARTIAL_CONTENT, "fixture");
    let (asked, _, body) = read_cached_range(&rig, path).await;
    assert_eq!((asked, body), (true, v2.slice(0..100)));
}

/// A zero-length answer is never stored. The key holds version 1's HEAD-only document, so a GET
/// with no `Range` takes the full-object fill; afterwards a HEAD must ask the origin.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_zero_length_answer_naming_another_version_removes_the_cached_one() {
    let rig = Rig::new(RigOptions::default()).await;
    let path = "/bucket/fx-zero-length";
    let auth = [("authorization", AUTH.to_string())];
    rig.mock.put(path, 1000);
    let (status, _) = rig.send("HEAD", path, &auth).await;
    assert_eq!(status, StatusCode::OK, "fixture: HEAD of version 1");
    rig.wait_entry(path, "version 1's HEAD document", |m| m.is_some())
        .await;
    let before = rig.mock.hits(path);
    let (status, _) = rig.send("HEAD", path, &auth).await;
    assert_eq!(
        (status, rig.mock.hits(path)),
        (StatusCode::OK, before),
        "fixture: version 1's HEAD is served from the cache"
    );
    rig.mock.put_bytes(path, Bytes::new());
    rig.mock.set_etag("\"v2\"");
    rig.mock.set_last_modified(LM_LATER);
    let (status, body) = rig.get(path, &[]).await;
    assert_eq!((status, body.len()), (StatusCode::OK, 0), "fixture");
    let before = rig.mock.hits(path);
    let (status, _) = rig.send("HEAD", path, &auth).await;
    assert_eq!(
        (status, rig.mock.hits(path) > before),
        (StatusCode::OK, true),
        "after S3 named version 2, a HEAD asks the origin"
    );
}

/// A `404` to a read of an uncached range removes the cached entry.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_404_to_a_miss_removes_the_cached_entry() {
    let rig = Rig::new(RigOptions::default()).await;
    let path = "/bucket/fx-404";
    rig.mock.put(path, 1000);
    rig.seed_range(path, 0, 99).await;
    rig.mock.remove(path);
    let (status, _) = ranged(&rig, path, "bytes=100-199").await;
    assert_eq!(status, StatusCode::NOT_FOUND, "fixture");
    let (asked, status, _) = read_cached_range(&rig, path).await;
    assert_eq!((asked, status), (true, StatusCode::NOT_FOUND));
}

/// A `416` to a range that starts inside the cached version's length shows the object is now
/// shorter: the cached version is removed. Control: a `416` to a range past the cached length
/// too keeps the entry.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_416_inside_the_cached_length_removes_the_cached_version() {
    let rig = Rig::new(RigOptions::default()).await;
    let path = "/bucket/fx-416";
    let v2 = filled(10, 0x16);
    cached_then_replaced(&rig, path, v2.clone(), LM_LATER).await;
    let (status, _) = ranged(&rig, path, "bytes=512-599").await;
    assert_eq!(status, StatusCode::RANGE_NOT_SATISFIABLE, "fixture");
    let (asked, status, body) = read_cached_range(&rig, path).await;
    assert_eq!(
        (asked, status, body),
        (true, StatusCode::PARTIAL_CONTENT, v2.clone())
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_416_past_the_cached_length_keeps_the_entry() {
    let rig = Rig::new(RigOptions::default()).await;
    let path = "/bucket/fx-416-control";
    let v1 = cached_then_replaced(&rig, path, filled(10, 0x16), LM_LATER).await;
    let (status, _) = ranged(&rig, path, "bytes=2000-2099").await;
    assert_eq!(status, StatusCode::RANGE_NOT_SATISFIABLE, "fixture");
    let (asked, _, body) = read_cached_range(&rig, path).await;
    assert_eq!((asked, body), (false, v1.slice(0..100)));
}

/// A part answer with no `Content-Range` is served and not stored, so a later GET of the whole
/// object is not served the part's bytes as the object.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_part_answer_without_content_range_is_not_stored() {
    let rig = Rig::new(RigOptions::default()).await;
    let path = "/bucket/fx-part-no-content-range";
    let whole = rig.mock.put(path, 1000);
    rig.mock.set_part_without_content_range(true);
    let (status, body) = rig.get(&format!("{path}?partNumber=1"), &[]).await;
    assert_eq!(
        (status, body),
        (StatusCode::PARTIAL_CONTENT, whole.slice(0..500)),
        "fixture"
    );
    // The store, when there is one, lands within a second; none must.
    let until = tokio::time::Instant::now() + Duration::from_secs(3);
    while tokio::time::Instant::now() < until && rig.entry(path).await.is_none() {
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    rig.mock.set_part_without_content_range(false);
    let (status, body) = rig.get(path, &[]).await;
    assert_eq!(
        (status, body.len(), body == whole),
        (StatusCode::OK, 1000, true),
        "a GET of the whole object gets the whole object"
    );
}

/// Before a write through the proxy: the bucket's origin claim and the first PUT capacity
/// snapshot, as `HttpProxy` startup takes it, so the write is cached.
async fn warm_up_writes(rig: &Rig, path: &str) {
    let bound = Duration::from_secs(30);
    assert_ne!(
        rig.cache_manager
            .origin_verdict_within(&path[1..], &rig.mock_host, bound)
            .await,
        s3_proxy::origin_identity::OriginVerdict::Unresolved,
        "fixture: the origin claim settles"
    );
    rig.cache_manager.start_put_usage_refresher().await;
    let deadline = std::time::Instant::now() + bound;
    while rig.cache_manager.put_capacity_usage().await.is_none() {
        assert!(
            std::time::Instant::now() < deadline,
            "fixture: no PUT snapshot"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

/// An object PUT through the proxy is cached with no `Last-Modified`. Two `GET ?partNumber=1`
/// then reach the origin once: the first part answer records the object's `Last-Modified`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_part_read_of_a_put_entry_fetches_once() {
    let rig = Rig::new(RigOptions::default()).await;
    let path = "/bucket/fx-put-part";
    warm_up_writes(&rig, path).await;
    let data = proxy_rig::object_bytes(1000);
    rig.mock.put_bytes(path, data.clone());
    rig.mock.set_write_reply(Some((200, "")));
    let etag = proxy_rig::etag_of(path);
    rig.mock.set_write_etag(Some(&etag));
    let (status, _) = rig
        .send_body(
            "PUT",
            path,
            &[("authorization", AUTH.to_string())],
            data.clone(),
        )
        .await;
    rig.mock.set_write_reply(None);
    assert_eq!(status, StatusCode::OK, "fixture: PUT");
    rig.wait_entry(path, "the PUT's staged entry", |m| {
        m.is_some_and(|m| m.object_metadata.is_write_cached && !m.ranges.is_empty())
    })
    .await;
    let before = rig.mock.hits(path);
    for _ in 0..2 {
        let (status, body) = rig.get(&format!("{path}?partNumber=1"), &[]).await;
        assert_eq!(
            (status, body),
            (StatusCode::PARTIAL_CONTENT, data.slice(0..500))
        );
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
    assert_eq!(
        rig.mock.hits(path) - before,
        1,
        "origin GETs for two part-1 reads of a PUT entry"
    );
}

const COMPLETE_BODY: &str = "<CompleteMultipartUpload><Part><PartNumber>1</PartNumber>\
                             <ETag>\"part-etag-1\"</ETag></Part></CompleteMultipartUpload>";
const MPU_ETAG: &str = "\"3858f62230ac3c915f300c664312c11f-1\"";

fn complete_result(path: &str) -> String {
    format!(
        "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n<CompleteMultipartUploadResult>\
         <Location>http://x{path}</Location><Bucket>bucket</Bucket><Key>{}</Key>\
         <ETag>{MPU_ETAG}</ETag></CompleteMultipartUploadResult>",
        path.trim_start_matches("/bucket/")
    )
}

/// UploadPart and Complete through the proxy, after a Create.
/// Waits for the multipart object's entry. Returns the part's bytes.
async fn multipart_through_proxy(
    rig: &Rig,
    path: &str,
    complete_last_modified: Option<&str>,
) -> Bytes {
    let auth = [("authorization", AUTH.to_string())];
    let part = filled(1000, 0x4D);
    let (status, _) = rig
        .send_body(
            "PUT",
            &format!("{path}?partNumber=1&uploadId={UPLOAD_ID}"),
            &auth,
            part.clone(),
        )
        .await;
    assert_eq!(status, StatusCode::OK, "fixture: UploadPart");
    let dir = s3_proxy::signed_put_handler::mpu_upload_dir(rig.dir.path(), UPLOAD_ID);
    let until = tokio::time::Instant::now() + STEP;
    while !(dir.join("part1.json").exists() && dir.join("part1.bin").exists()) {
        assert!(
            tokio::time::Instant::now() < until,
            "fixture: part 1 staged"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let result = complete_result(path);
    rig.mock.set_write_reply(Some((200, &result)));
    rig.mock.set_write_last_modified(complete_last_modified);
    let (status, _) = rig
        .send_body(
            "POST",
            &format!("{path}?uploadId={UPLOAD_ID}"),
            &auth,
            Bytes::from_static(COMPLETE_BODY.as_bytes()),
        )
        .await;
    rig.mock.set_write_reply(None);
    rig.mock.set_write_last_modified(None);
    assert_eq!(status, StatusCode::OK, "fixture: Complete");
    rig.wait_entry(path, "the multipart object's entry", |m| {
        m.is_some_and(|m| m.object_metadata.etag == MPU_ETAG)
    })
    .await;
    part
}

/// Amazon S3 answers `200` to a CompleteMultipartUpload whose Create came before a newer PUT and
/// keeps the PUT current. The proxy publishes the multipart object as the key's entry, with no
/// `Last-Modified`, so the next GET asks the origin and is answered with the PUT's bytes.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_complete_after_a_newer_put_is_not_served_without_asking_s3() {
    let rig = Rig::new(RigOptions::default()).await;
    let path = "/bucket/fx-complete-after-put";
    warm_up_writes(&rig, path).await;
    let auth = [("authorization", AUTH.to_string())];
    rig.mock.set_stage_uploads(true);
    let (status, _) = rig.send("POST", &format!("{path}?uploads"), &auth).await;
    assert_eq!(status, StatusCode::OK, "fixture: Create");
    let put = filled(1000, 0x50);
    rig.mock.set_write_reply(Some((200, "")));
    rig.mock.set_write_etag(Some("\"put-etag\""));
    let (status, _) = rig.send_body("PUT", path, &auth, put.clone()).await;
    rig.mock.set_write_etag(None);
    assert_eq!(status, StatusCode::OK, "fixture: PUT");
    // S3 keeps the PUT current.
    rig.mock.put_bytes(path, put.clone());
    rig.mock.set_etag("\"put-etag\"");
    multipart_through_proxy(&rig, path, None).await;
    let entry = rig.entry(path).await.expect("fixture: entry");
    assert!(
        entry.object_metadata.effective_last_modified().is_none(),
        "fixture: the multipart entry carries no Last-Modified"
    );
    let before = rig.mock.hits(path);
    let (status, body) = rig.get(path, &[]).await;
    assert_eq!(
        (status, rig.mock.hits(path) > before, body == put),
        (StatusCode::OK, true, true),
        "(status, asked the origin, the PUT's bytes)"
    );
}

/// An origin that sends `Last-Modified` on CompleteMultipartUpload must not make the entry
/// servable on its own authority: the next GET asks the origin.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_complete_answer_last_modified_is_not_stored() {
    let rig = Rig::new(RigOptions::default()).await;
    let path = "/bucket/fx-complete-last-modified";
    warm_up_writes(&rig, path).await;
    let auth = [("authorization", AUTH.to_string())];
    rig.mock.set_stage_uploads(true);
    let (status, _) = rig.send("POST", &format!("{path}?uploads"), &auth).await;
    assert_eq!(status, StatusCode::OK, "fixture: Create");
    let part = multipart_through_proxy(&rig, path, Some(LM_LATER)).await;
    rig.mock.put_bytes(path, part.clone());
    rig.mock.set_etag(MPU_ETAG);
    let before = rig.mock.hits(path);
    let (status, body) = rig.get(path, &[]).await;
    assert_eq!(
        (status, rig.mock.hits(path) > before, body == part),
        (StatusCode::OK, true, true),
        "(status, asked the origin, the object's bytes)"
    );
}
