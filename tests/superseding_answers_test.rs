//! An S3 answer that proves the cached version superseded removes the whole cached object on
//! every read path, and one that proves nothing removes nothing (c-state D182).
//!
//! The superseding answers are a `412` to a single strong `If-Match` naming the cached ETag, a
//! `200` or `206` naming another ETag, and a `404`. Each test overwrites (or removes) the object
//! outside the proxy, sends the read whose S3 answer is the one under test, and then asserts
//! what the volume holds and what a later GET of another cached extent and a later HEAD receive:
//! the new version or a fetch from S3, never the old copy.
//!
//! Vacuity traps, for every test here. An adjacent value: the assertions read the `.meta` on the
//! volume, the bytes and `ETag` a later GET and HEAD receive and whether they reached the
//! origin, never a log line or a counter. A fixture that never reaches the guard: each cell
//! asserts the trigger's status (the `412`, `200`/`206` or `404` the origin sent), that the HEAD
//! entry was cached before (a second HEAD did not reach the origin), and, for the coalescing
//! waiters, that the waiter waited and then took the validated waiter's arm (the coalescing
//! counters moved).
#[path = "common/proxy_rig.rs"]
mod proxy_rig;

use std::time::Duration;

use bytes::Bytes;
use hyper::StatusCode;
use proxy_rig::{etag_of, Rig, RigOptions, AUTH};

const LEN: usize = 4096;
/// [`AUTH`] with `range` among the signed headers.
const AUTH_RANGE: &str = "AWS4-HMAC-SHA256 Credential=AKIAIOSFODNN7EXAMPLE/20260101/us-east-1/s3/aws4_request, SignedHeaders=host;range;x-amz-date, Signature=0000"; // gitleaks:allow
const V2_ETAG: &str = "\"v2\"";

#[derive(Clone, Copy, Debug, PartialEq)]
enum Kind {
    /// A range GET of a range cached among others.
    Range,
    /// A GET with no `Range` of an object cached as two ranges.
    Whole,
    /// A `?partNumber=1` GET of an object cached as its two parts.
    Part,
    /// A HEAD past `head_ttl`, of an object whose ranges are within `get_ttl`.
    Head,
}

#[derive(Clone, Copy, Debug, PartialEq)]
enum Answer {
    /// The trigger carries `If-Match` with the cached ETag, and S3 answers `412`.
    NotVersion,
    /// The trigger carries no `If-Match`, and S3 answers with another ETag.
    OtherEtag,
    /// The object is deleted, and S3 answers `404`.
    Gone,
}

#[derive(Clone, Copy, Debug)]
struct Cell {
    kind: Kind,
    answer: Answer,
    coordination: bool,
    evaluate: bool,
    signed: bool,
}

/// What a cell observed.
#[derive(Debug, PartialEq)]
struct Seen {
    /// The trigger's status.
    trigger: u16,
    /// A `.meta` naming the old version, with ranges listed, once the trigger returned.
    old_meta: bool,
    /// A later GET of another cached extent: (status, received the old bytes).
    other_get: (u16, bool),
    /// A later HEAD: (status, `ETag`).
    head: (u16, Option<String>),
}

fn auth(signed: bool) -> String {
    if signed { AUTH_RANGE } else { AUTH }.to_string()
}

async fn head(rig: &Rig, path: &str) -> (u16, Option<String>) {
    let (status, headers, _) = rig
        .send_to_host(
            &rig.mock_host,
            "HEAD",
            path,
            &[("authorization", AUTH.to_string())],
            Bytes::new(),
        )
        .await;
    (
        status.as_u16(),
        headers
            .get("etag")
            .and_then(|v| v.to_str().ok())
            .map(str::to_string),
    )
}

/// HEAD `path` until a HEAD is answered without reaching the origin: its HEAD entry is cached.
async fn cache_head(rig: &Rig, path: &str) -> bool {
    for _ in 0..40 {
        head(rig, path).await;
        let before = rig.mock.hits(path);
        head(rig, path).await;
        if rig.mock.hits(path) == before {
            return true;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    false
}

/// Cache `path` as `kind` needs it, with its HEAD entry.
async fn seed(rig: &Rig, path: &str, kind: Kind) -> bool {
    match kind {
        Kind::Range | Kind::Head => {
            rig.seed_range(path, 0, 1023).await;
            rig.seed_range(path, 2048, 3071).await;
        }
        Kind::Whole => {
            rig.seed_range(path, 0, 2047).await;
            rig.seed_range(path, 2048, 4095).await;
        }
        Kind::Part => {
            for n in [1, 2] {
                let (status, _) = rig.get(&format!("{path}?partNumber={n}"), &[]).await;
                assert_eq!(
                    status,
                    StatusCode::PARTIAL_CONTENT,
                    "seeding part {n} of {path}"
                );
            }
            rig.wait_meta(path).await;
        }
    }
    cache_head(rig, path).await
}

/// The trigger: method, path and query, headers.
fn trigger(
    path: &str,
    cell: Cell,
    v1_etag: &str,
) -> (&'static str, String, Vec<(&'static str, String)>) {
    let mut headers = vec![(
        "authorization",
        auth(cell.signed && cell.kind == Kind::Range),
    )];
    if cell.answer == Answer::NotVersion {
        headers.push(("if-match", v1_etag.to_string()));
    }
    match cell.kind {
        Kind::Range => {
            headers.push(("range", "bytes=0-1023".to_string()));
            ("GET", path.to_string(), headers)
        }
        Kind::Whole => ("GET", path.to_string(), headers),
        Kind::Part => ("GET", format!("{path}?partNumber=1"), headers),
        Kind::Head => ("HEAD", path.to_string(), headers),
    }
}

/// A later GET of another cached extent: (status, received the old bytes).
async fn other_get(rig: &Rig, path: &str, kind: Kind, v1: &Bytes) -> (u16, bool) {
    // Part 2 of the rig's two-part object is its second half.
    let (status, body, old) = match kind {
        Kind::Part => {
            let (s, b) = rig.get(&format!("{path}?partNumber=2"), &[]).await;
            (s, b, v1.slice(LEN / 2..LEN))
        }
        _ => {
            let (s, b) = rig
                .get(path, &[("range", "bytes=2048-3071".to_string())])
                .await;
            (s, b, v1.slice(2048..3072))
        }
    };
    (status.as_u16(), !body.is_empty() && body == old)
}

fn overwrite(rig: &Rig, path: &str, answer: Answer) {
    if answer == Answer::Gone {
        rig.mock.remove(path);
    } else {
        rig.mock.put_bytes(path, Bytes::from(vec![0x5a_u8; LEN]));
        rig.mock.set_etag(V2_ETAG);
    }
}

async fn old_meta(rig: &Rig, path: &str, v1_etag: &str) -> bool {
    rig.entry(path)
        .await
        .is_some_and(|m| m.object_metadata.etag == v1_etag && !m.ranges.is_empty())
}

fn options(cell: Cell) -> RigOptions {
    let (get_ttl, head_ttl) = if cell.kind == Kind::Head {
        (Duration::from_secs(3600), Duration::from_secs(1))
    } else {
        (Duration::from_secs(1), Duration::from_secs(3600))
    };
    RigOptions {
        get_ttl,
        head_ttl,
        download_coordination: cell.coordination,
        evaluate_conditions_from_cache: cell.evaluate,
        ..RigOptions::default()
    }
}

fn label(cell: Cell) -> String {
    format!(
        "{:?}-{:?}-coord{}-eval{}-signed{}",
        cell.kind, cell.answer, cell.coordination, cell.evaluate, cell.signed
    )
    .to_lowercase()
}

fn expected(answer: Answer) -> Seen {
    match answer {
        Answer::NotVersion => Seen {
            trigger: 412,
            old_meta: false,
            other_get: (206, false),
            head: (200, Some(V2_ETAG.to_string())),
        },
        Answer::OtherEtag => Seen {
            trigger: 0,
            old_meta: false,
            other_get: (206, false),
            head: (200, Some(V2_ETAG.to_string())),
        },
        Answer::Gone => Seen {
            trigger: 404,
            old_meta: false,
            other_get: (404, false),
            head: (404, None),
        },
    }
}

/// One expired-entry recheck cell, after an overwrite outside the proxy.
async fn expired_cell(cell: Cell) -> (String, Seen) {
    let rig = Rig::new(options(cell)).await;
    rig.mock.set_honour_if_match(true);
    rig.mock.set_honour_if_none_match(true);
    let path = format!("/bucket/sa-{}", label(cell));
    let v1 = rig.mock.put(&path, LEN);
    let v1_etag = etag_of(&path);
    let head_cached = seed(&rig, &path, cell.kind).await;
    assert!(head_cached, "fixture: the HEAD entry of {path} was cached");
    tokio::time::sleep(Duration::from_millis(1300)).await;
    overwrite(&rig, &path, cell.answer);
    let (method, target, headers) = trigger(&path, cell, &v1_etag);
    let (status, _) = rig.send(method, &target, &headers).await;
    let seen_old_meta = old_meta(&rig, &path, &v1_etag).await;
    let other = other_get(&rig, &path, cell.kind, &v1).await;
    let later_head = head(&rig, &path).await;
    let trigger_status = match cell.answer {
        // A 200 or 206 naming the new version, whichever the request asked for.
        Answer::OtherEtag if status.is_success() => 0,
        _ => status.as_u16(),
    };
    (
        label(cell),
        Seen {
            trigger: trigger_status,
            old_meta: seen_old_meta,
            other_get: other,
            head: later_head,
        },
    )
}

fn cells(kind: Kind, coordination: &[bool]) -> Vec<Cell> {
    let mut out = Vec::new();
    for answer in [Answer::NotVersion, Answer::OtherEtag, Answer::Gone] {
        for &c in coordination {
            for evaluate in [true, false] {
                let signs: &[bool] = if kind == Kind::Range {
                    &[false, true]
                } else {
                    &[false]
                };
                for &signed in signs {
                    out.push(Cell {
                        kind,
                        answer,
                        coordination: c,
                        evaluate,
                        signed,
                    });
                }
            }
        }
    }
    out
}

async fn run_expired(kind: Kind) {
    let cells = cells(kind, &[false, true]);
    let mut seen = Vec::new();
    for cell in &cells {
        seen.push(expired_cell(*cell).await);
    }
    let want: Vec<(String, Seen)> = cells
        .iter()
        .map(|c| (label(*c), expected(c.answer)))
        .collect();
    assert_eq!(
        seen, want,
        "(cell, (trigger status with 0 for a 2xx naming the new version, a .meta naming the old \
         version with ranges listed after the trigger, a later GET of another cached extent as \
         (status, received the old bytes), a later HEAD as (status, ETag))): an answer that \
         proves the cached version superseded must remove the whole object"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_expired_range_recheck_that_proves_the_copy_superseded_removes_the_whole_object() {
    run_expired(Kind::Range).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_expired_whole_object_recheck_that_proves_the_copy_superseded_removes_the_whole_object()
{
    run_expired(Kind::Whole).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_expired_part_recheck_that_proves_the_copy_superseded_removes_the_whole_object() {
    run_expired(Kind::Part).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_head_past_head_ttl_whose_answer_proves_the_copy_superseded_removes_the_whole_object() {
    run_expired(Kind::Head).await;
}

/// One coalesced-waiter cell: two identical reads of an expired entry with download
/// coordination on. The first one's revalidation is held at the origin and answered `304` for the
/// old version; the second waits on it, the object changes, and the second's own revalidation
/// (the validated waiter: `serve_from_cache_validated` or `serve_range_from_cache_validated`)
/// gets the answer under test. A part read is coalesced only when it misses, and in this rig a
/// part waiter never took the validated waiter's arms, so `serve_cached_part_validated` is not
/// covered here.
async fn waiter_cell(cell: Cell) -> (String, Seen, (bool, bool)) {
    let rig = Rig::new(options(cell)).await;
    rig.mock.set_honour_if_match(true);
    rig.mock.set_honour_if_none_match(true);
    let path = format!("/bucket/sw-{}", label(cell));
    let v1 = rig.mock.put(&path, LEN);
    let v1_etag = etag_of(&path);
    assert!(
        seed(&rig, &path, cell.kind).await,
        "fixture: the HEAD entry of {path} was cached"
    );
    tokio::time::sleep(Duration::from_millis(1300)).await;
    let coalescing = |m: s3_proxy::metrics::SystemMetrics| {
        m.coalescing
            .map(|c| {
                (
                    c.waits_total,
                    c.waiter_conditional_200 + c.waiter_conditional_4xx,
                )
            })
            .unwrap_or_default()
    };
    let before = coalescing(rig.metrics.read().await.collect_metrics().await);
    let gate = rig.mock.hold_next(&path);
    let (method, target, headers) = trigger(&path, cell, &v1_etag);
    let rig = std::sync::Arc::new(rig);
    let first = {
        let (rig, target, headers) = (std::sync::Arc::clone(&rig), target.clone(), headers.clone());
        tokio::spawn(async move { rig.send(method, &target, &headers).await })
    };
    let held = tokio::time::timeout(Duration::from_secs(10), gate.reached.notified())
        .await
        .is_ok();
    let second = {
        let (rig, target, headers) = (std::sync::Arc::clone(&rig), target.clone(), headers.clone());
        tokio::spawn(async move { rig.send(method, &target, &headers).await })
    };
    let mut waited = false;
    for _ in 0..200 {
        if coalescing(rig.metrics.read().await.collect_metrics().await).0 > before.0 {
            waited = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    overwrite(&rig, &path, cell.answer);
    gate.resume.notify_one();
    let _ = first.await;
    let (status, _) = second.await.expect("the waiter's request");
    let took_waiter_arm = coalescing(rig.metrics.read().await.collect_metrics().await).1 > before.1;
    let seen_old_meta = old_meta(&rig, &path, &v1_etag).await;
    let other = other_get(&rig, &path, cell.kind, &v1).await;
    let later_head = head(&rig, &path).await;
    let trigger_status = match cell.answer {
        Answer::OtherEtag if status.is_success() => 0,
        _ => status.as_u16(),
    };
    (
        label(cell),
        Seen {
            trigger: trigger_status,
            old_meta: seen_old_meta,
            other_get: other,
            head: later_head,
        },
        (held && waited, took_waiter_arm),
    )
}

async fn run_waiters(kind: Kind) {
    // With `evaluate_conditions_from_cache: false` a request carrying `If-Match` is forwarded,
    // never coalesced, so the `412` cells run under the default setting only.
    let cells: Vec<Cell> = cells(kind, &[true])
        .into_iter()
        .filter(|c| c.evaluate || c.answer != Answer::NotVersion)
        .collect();
    let mut seen = Vec::new();
    let mut fixture = Vec::new();
    for cell in &cells {
        let (label, s, reached) = waiter_cell(*cell).await;
        fixture.push((label.clone(), reached));
        seen.push((label, s));
    }
    assert_eq!(
        fixture,
        cells
            .iter()
            .map(|c| (label(*c), (true, true)))
            .collect::<Vec<_>>(),
        "fixture: (cell, (the first read was held at the origin and the second waited on it, the \
         waiter took the validated waiter's 2xx or 4xx arm))"
    );
    let want: Vec<(String, Seen)> = cells
        .iter()
        .map(|c| (label(*c), expected(c.answer)))
        .collect();
    assert_eq!(
        seen, want,
        "(cell, (the waiter's status with 0 for a 2xx naming the new version, a .meta naming the \
         old version after it, a later GET of another cached extent as (status, received the old \
         bytes), a later HEAD as (status, ETag)))"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_coalesced_range_waiter_whose_answer_proves_the_copy_superseded_removes_the_whole_object()
{
    run_waiters(Kind::Range).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_coalesced_whole_object_waiter_whose_answer_proves_the_copy_superseded_removes_the_whole_object(
) {
    run_waiters(Kind::Whole).await;
}

/// Within TTL: cache `bytes=0-9` of version one and its HEAD, overwrite the object
/// outside the proxy, then GET the uncached `bytes=20-29` with `If-Match` naming version one. S3
/// answers `412`, and that proves the cached version superseded: a later HEAD and a GET of
/// `bytes=0-9` receive version two.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_412_to_an_if_match_naming_the_cached_etag_within_ttl_removes_the_whole_object() {
    let mut seen = Vec::new();
    for evaluate in [true, false] {
        for signed in [false, true] {
            let rig = Rig::new(RigOptions {
                evaluate_conditions_from_cache: evaluate,
                ..RigOptions::default()
            })
            .await;
            rig.mock.set_honour_if_match(true);
            let path = format!("/bucket/pf-eval{evaluate}-signed{signed}");
            let v1 = rig.mock.put(&path, LEN);
            let v1_etag = etag_of(&path);
            rig.seed_range(&path, 0, 9).await;
            let head_cached = cache_head(&rig, &path).await;
            overwrite(&rig, &path, Answer::OtherEtag);
            let (status, _) = rig
                .send(
                    "GET",
                    &path,
                    &[
                        ("authorization", auth(signed)),
                        ("range", "bytes=20-29".to_string()),
                        ("if-match", v1_etag.clone()),
                    ],
                )
                .await;
            let seen_old_meta = old_meta(&rig, &path, &v1_etag).await;
            let later_head = head(&rig, &path).await;
            let (get_status, body) = rig.get(&path, &[("range", "bytes=0-9".to_string())]).await;
            seen.push((
                format!("eval{evaluate}-signed{signed}"),
                head_cached,
                status.as_u16(),
                seen_old_meta,
                later_head,
                get_status.as_u16(),
                body == v1.slice(0..10),
            ));
        }
    }
    let want: Vec<_> = [true, false]
        .iter()
        .flat_map(|e| [false, true].map(|s| (*e, s)))
        .map(|(e, s)| {
            (
                format!("eval{e}-signed{s}"),
                true,
                412,
                false,
                (200, Some(V2_ETAG.to_string())),
                206,
                false,
            )
        })
        .collect();
    assert_eq!(
        seen, want,
        "(cell, the HEAD entry was cached, the If-Match GET's status, a .meta naming version one \
         after it, a later HEAD as (status, ETag), a later GET of bytes=0-9 as status and whether \
         it received version one)"
    );
}

/// Controls that keep the copy: a `412` that proves nothing about the cached version, within
/// TTL, to an `If-Match` that is another ETag, a weak tag, a two-member list or `*` (the last
/// two answered `412` by the origin whatever it holds, as an origin comparing the header as one
/// string would); and an expired-entry recheck answered `500`, `503 SlowDown` or `403`. The
/// object is not changed. Afterwards the `.meta` still lists every cached range, and a HEAD is
/// answered from the cache without reaching the origin.
///
/// The `weak`, `list` and `star` cells test the outcome, not `single_strong_if_match`'s guards.
/// Without those guards the copy is still kept, because `strip_etag_quotes` leaves `W/"v1"`,
/// `"v1", "another"` and `*` unequal to the cached ETag, so no lever on a guard turns them red.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_answer_that_proves_nothing_removes_nothing() {
    let mut seen = Vec::new();
    for (tag, if_match, forced) in [
        ("other-etag", "\"not-the-etag\"", false),
        ("weak", "", false),
        ("list", "", true),
        ("star", "*", true),
    ] {
        let rig = Rig::new(RigOptions::default()).await;
        rig.mock.set_honour_if_match(true);
        let path = format!("/bucket/keep-{tag}");
        rig.mock.put(&path, LEN);
        let v1_etag = etag_of(&path);
        rig.seed_range(&path, 0, 9).await;
        let head_cached = cache_head(&rig, &path).await;
        let value = match tag {
            "weak" => format!("W/{v1_etag}"),
            "list" => format!("{v1_etag}, \"another\""),
            _ => if_match.to_string(),
        };
        if forced {
            rig.mock.set_get_reply(Some((
                412,
                "<Error><Code>PreconditionFailed</Code></Error>",
            )));
        }
        let (status, _) = rig
            .get(
                &path,
                &[("range", "bytes=20-29".to_string()), ("if-match", value)],
            )
            .await;
        rig.mock.set_get_reply(None);
        let kept = old_meta(&rig, &path, &v1_etag).await;
        let hits = rig.mock.hits(&path);
        let later_head = head(&rig, &path).await;
        seen.push((
            tag.to_string(),
            head_cached,
            status.as_u16(),
            kept,
            later_head.1 == Some(v1_etag.clone()),
            rig.mock.hits(&path) == hits,
        ));
    }
    for (tag, reply, body) in [
        ("500", 500, proxy_rig::INTERNAL_ERROR),
        ("503", 503, proxy_rig::SLOW_DOWN),
        ("403", 403, "<Error><Code>AccessDenied</Code></Error>"),
    ] {
        let rig = Rig::new(RigOptions {
            get_ttl: Duration::from_secs(1),
            ..RigOptions::default()
        })
        .await;
        let path = format!("/bucket/keep-recheck-{tag}");
        rig.mock.put(&path, LEN);
        let v1_etag = etag_of(&path);
        rig.seed_range(&path, 0, 1023).await;
        rig.seed_range(&path, 2048, 3071).await;
        let head_cached = cache_head(&rig, &path).await;
        tokio::time::sleep(Duration::from_millis(1300)).await;
        rig.mock.set_get_reply(Some((reply, body)));
        let (status, _) = rig
            .get(&path, &[("range", "bytes=0-1023".to_string())])
            .await;
        rig.mock.set_get_reply(None);
        let kept = rig
            .entry(&path)
            .await
            .is_some_and(|m| m.object_metadata.etag == v1_etag && m.ranges.len() == 2);
        let hits = rig.mock.hits(&path);
        let later_head = head(&rig, &path).await;
        seen.push((
            format!("recheck-{tag}"),
            head_cached,
            status.as_u16(),
            kept,
            later_head.1 == Some(v1_etag.clone()),
            rig.mock.hits(&path) == hits,
        ));
    }
    let want: Vec<_> = [
        ("other-etag", 412),
        ("weak", 412),
        ("list", 412),
        ("star", 412),
        ("recheck-500", 500),
        ("recheck-503", 503),
        ("recheck-403", 403),
    ]
    .iter()
    .map(|(tag, status)| (tag.to_string(), true, *status, true, true, true))
    .collect();
    assert_eq!(
        seen, want,
        "(control, the HEAD entry was cached, the trigger's status, the .meta still names the \
         cached version with every range listed, a later HEAD got the cached ETag, without \
         reaching the origin): an answer that proves nothing must remove nothing"
    );
}
