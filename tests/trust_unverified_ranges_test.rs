//! `cache.trust_unverified_ranges` (release 3.0.1 R13.2, R13.6, R15.4). A range listing with
//! no file identity (every 2.x writer's, and what a 2.8 consolidator leaves) is refused by
//! default; with the override on it is served again, as 3.0.0 served it. The override never
//! switches off 3.0.0's stored-error-reply check, and a streamed hit from an over-long file
//! still never completes. The override is a process-global, so this file has its own target.
#[path = "common/common.rs"]
mod common;

use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use http_body_util::{BodyExt, Full};
use hyper::{Method, Request, StatusCode};

use common::expired_fixture::{
    signed_authorization_without_range, Fixture, SeedSpec, StoredExpiry,
};
use common::{StubResponse, StubS3Client};
use s3_proxy::cache_types::{ObjectMetadata, RangeSpec, UploadState};
use s3_proxy::compression::CompressionAlgorithm;
use s3_proxy::config::Config;
use s3_proxy::journal_manager::{JournalEntry, JournalManager, JournalOperation};

const MIB: u64 = 1024 * 1024;
const OBJECT_LEN: u64 = 16 * MIB;
const ETAG: &str = "\"d665d665d665d665d665d665d665d665\"";
const LAST_MODIFIED: &str = "Wed, 21 Oct 2015 07:28:00 GMT";
/// Below the over-long case's response, above the error-body case's.
const STREAM_AT: u64 = 65_536;
/// Every listing here starts above 0, so the offset-0 rule does not refuse it.
const OFF: u64 = 4 * MIB;
const TEST_BOUND: Duration = Duration::from_secs(90);
/// The body S3 returns to a ranged GET whose signature no longer matches (abbreviated).
const S3_ERROR_BODY: &str = r#"<?xml version="1.0" encoding="UTF-8"?> <Error><Code>SignatureDoesNotMatch</Code><Message>The request signature we calculated does not match the signature you provided. Check your key and signing method.</Message><StringToSign>xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx</StringToSign></Error>"#;

fn object_byte(i: u64) -> u8 {
    (i % 251) as u8
}

fn object_bytes(start: u64, end_excl: u64) -> Vec<u8> {
    (start..end_excl).map(object_byte).collect()
}

/// The confounds off, as in `streamed_damage_never_completes_test`, with the override on.
fn config() -> Arc<Config> {
    let mut config = Config::default();
    config.cache.download_coordination.enabled = false;
    config.cache.full_object_check_threshold = 1;
    config.cache.disk_streaming_threshold = STREAM_AT;
    config.cache.get_ttl = Duration::from_secs(3600);
    config.cache.trust_unverified_ranges = true;
    Arc::new(config)
}

/// Apply the override as `HttpProxy::new` does; the fixture serves `handle_request` directly.
fn apply_override(config: &Config) {
    s3_proxy::disk_cache::set_trust_unverified_ranges(config.cache.trust_unverified_ranges);
}

/// Lay down `data` at `start` as a single listed range with a file and no file identity, the
/// shape a 2.x writer left on the volume (a 3.x writer records an identity, so production no
/// longer produces this state; a listing written before an upgrade still persists).
fn lay_down_identity_less_range(fixture: &Fixture, key: &str, start: u64, data: &[u8]) {
    let end = start + data.len() as u64 - 1;
    fixture.seed(
        key,
        &SeedSpec {
            extents: vec![(start, end)],
            etag: ETAG.to_string(),
            last_modified: LAST_MODIFIED.to_string(),
            content_length: OBJECT_LEN,
            stored_expiry: StoredExpiry::Fresh,
            created_age: Duration::ZERO,
            is_write_cached: Some(false),
        },
    );
    std::fs::write(fixture.bin_path(key, start, end), data).expect("fixture: write the .bin");
}
/// An identity-less listing in the key's `.meta`, as a 2.x writer (or a 2.8 consolidator)
/// leaves it.
async fn identity_less_listing(fixture: &Fixture, key: &str, start: u64, data: &[u8]) {
    lay_down_identity_less_range(fixture, key, start, data);
    let path = fixture.meta_path(key);
    let mut doc: serde_json::Value =
        serde_json::from_str(&std::fs::read_to_string(&path).expect("the .meta")).unwrap();
    let ranges = doc["ranges"].as_array_mut().expect("ranges");
    assert_eq!(ranges.len(), 1, "fixture: one listing");
    ranges[0].as_object_mut().unwrap().remove("file_identity");
    std::fs::write(&path, serde_json::to_vec(&doc).unwrap()).unwrap();
    fixture.invalidate_metadata_cache(key).await;
    let meta = fixture.read_meta(key).expect("the key is listed");
    assert!(
        meta.ranges.len() == 1
            && meta.ranges[0].start == start
            && meta.ranges[0].file_identity.is_none(),
        "fixture: one identity-less listing at {}",
        start
    );
}
fn listed_bin(fixture: &Fixture, key: &str) -> std::path::PathBuf {
    let meta = fixture.read_meta(key).expect("the key is listed");
    fixture
        .cache_manager
        .get_cache_dir()
        .join("ranges")
        .join(&meta.ranges[0].file_path)
}

/// S3's answer to a forwarded `bytes=start-end`: the object's bytes.
fn origin(start: u64, end: u64) -> StubS3Client {
    StubS3Client::new().with_default(
        StubResponse::with_status(StatusCode::PARTIAL_CONTENT)
            .with_body(Bytes::from(object_bytes(start, end + 1)))
            .with_header("etag", ETAG)
            .with_header("last-modified", LAST_MODIFIED)
            .with_header("content-length", (end - start + 1).to_string())
            .with_header(
                "content-range",
                format!("bytes {}-{}/{}", start, end, OBJECT_LEN),
            ),
    )
}

#[derive(Debug)]
struct Served {
    status: StatusCode,
    body: Vec<u8>,
    /// The body ended with an error, or the request failed outright.
    broken: bool,
}

/// GET `key` with `range` through the loopback proxy, on a fresh connection.
async fn get(addr: SocketAddr, key: &str, start: u64, end: u64) -> Served {
    use hyper_util::client::legacy::Client;
    use hyper_util::rt::TokioExecutor;
    let client = Client::builder(TokioExecutor::new()).build_http::<Full<Bytes>>();
    let req = Request::builder()
        .method(Method::GET)
        .uri(format!("http://{}/{}", addr, key))
        .header("authorization", signed_authorization_without_range())
        .header("range", format!("bytes={}-{}", start, end))
        .body(Full::new(Bytes::new()))
        .unwrap();
    let resp = match tokio::time::timeout(Duration::from_secs(20), client.request(req))
        .await
        .expect("the request must not hang")
    {
        Ok(resp) => resp,
        Err(_) => {
            return Served {
                status: StatusCode::BAD_GATEWAY,
                body: Vec::new(),
                broken: true,
            }
        }
    };
    let status = resp.status();
    let mut body = resp.into_body();
    let mut bytes = Vec::new();
    let mut broken = false;
    loop {
        match tokio::time::timeout(Duration::from_secs(20), body.frame()).await {
            Err(_) => panic!("the response body must not hang"),
            Ok(None) => break,
            Ok(Some(Err(_))) => {
                broken = true;
                break;
            }
            Ok(Some(Ok(frame))) => {
                if let Ok(data) = frame.into_data() {
                    bytes.extend_from_slice(&data);
                }
            }
        }
    }
    Served {
        status,
        body: bytes,
        broken,
    }
}

fn gets(stub: &StubS3Client) -> usize {
    stub.captured()
        .iter()
        .filter(|r| r.method == Method::GET)
        .count()
}

/// R13.6: with the override on, a 2.8-shaped listing (no file identity, the right bytes) is
/// served from the cache again, as 3.0.0 served it. The default refuses it (the lib cases in
/// `http_proxy.rs`).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_identity_less_listing_is_served_with_the_override_on() {
    tokio::time::timeout(TEST_BOUND, async {
        let config = config();
        apply_override(&config);
        let key = "test-bucket/override-served.bin";
        let fixture = Fixture::new(config).await;
        identity_less_listing(&fixture, key, OFF, &object_bytes(OFF, OFF + MIB)).await;
        let (a, b) = (OFF + 100, OFF + 199);
        let stub = Arc::new(origin(a, b));
        let server = fixture.spawn_proxy(stub.clone()).await;
        let served = get(server.addr, key, a, b).await;
        assert_eq!(served.status, StatusCode::PARTIAL_CONTENT);
        assert_eq!(served.body, object_bytes(a, b + 1));
        assert_eq!(
            gets(&stub),
            0,
            "R13.2: WITH THE OVERRIDE ON, AN IDENTITY-LESS LISTING WAS NOT SERVED FROM THE CACHE"
        );
    })
    .await
    .expect("the case must finish inside its bound");
}

/// A journal `Add` as a 2.x writer left it: the range fill's `.bin` at the path the consolidator
/// checks for it, the `Add` with no file identity and no version witness, and the object's
/// metadata carried on the entry. Returns nothing; the `Add` is appended to the key's journal.
async fn journal_a_2x_add(fixture: &Fixture, key: &str, start: u64, data: &[u8]) {
    journal_a_2x_add_of(fixture, key, start, data, ETAG).await;
}
/// [`journal_a_2x_add`] for the version `etag`.
async fn journal_a_2x_add_of(fixture: &Fixture, key: &str, start: u64, data: &[u8], etag: &str) {
    let end = start + data.len() as u64 - 1;
    let ranges_dir = fixture.cache_manager.get_cache_dir().join("ranges");
    let bin =
        s3_proxy::disk_cache::get_sharded_path(&ranges_dir, key, &format!("_{start}-{end}.bin"))
            .expect("the sharded path");
    std::fs::create_dir_all(bin.parent().unwrap()).unwrap();
    std::fs::write(&bin, data).expect("fixture: write the .bin");
    let relative = bin
        .strip_prefix(&ranges_dir)
        .unwrap()
        .to_string_lossy()
        .into_owned();
    let now = std::time::SystemTime::now();
    let entry = JournalEntry {
        timestamp: now,
        instance_id: "peer-2x".to_string(),
        cache_key: key.to_string(),
        range_spec: RangeSpec {
            start,
            end,
            file_path: relative.clone(),
            compression_algorithm: CompressionAlgorithm::None,
            compressed_size: data.len() as u64,
            uncompressed_size: data.len() as u64,
            created_at: now,
            last_accessed: now,
            access_count: 1,
            staged: None,
            unservable: false,
            file_identity: None,
        },
        operation: JournalOperation::Add,
        range_file_path: relative,
        metadata_version: 1,
        new_ttl_secs: None,
        object_ttl_secs: Some(3600),
        access_increment: None,
        object_metadata: Some(ObjectMetadata {
            etag: etag.to_string(),
            content_length: OBJECT_LEN,
            last_modified: LAST_MODIFIED.to_string(),
            upload_state: UploadState::Complete,
            cumulative_size: OBJECT_LEN,
            ..Default::default()
        }),
        fill_witness: None,
    };
    JournalManager::new(
        fixture.cache_manager.get_cache_dir().to_path_buf(),
        "peer-2x".to_string(),
    )
    .append_range_entry(key, entry)
    .await
    .expect("append the journal Add");
}

/// What the fold listed for `key`: `(start, end, has_identity)` per range, or `None` with no `.meta`.
fn listed(fixture: &Fixture, key: &str) -> Option<Vec<(u64, u64, bool)>> {
    fixture.read_meta(key).map(|m| {
        m.ranges
            .iter()
            .map(|r| (r.start, r.end, r.file_identity.is_some()))
            .collect()
    })
}

/// With the override on, a journal `Add` with no file identity, written as a 2.x proxy wrote it,
/// is folded into a new `.meta`, as 3.0.0 folded it. Red side: the fold's predicate
/// (`entry_lists_unverified_range`) without its override check.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_identity_less_journal_add_is_folded_with_the_override_on() {
    tokio::time::timeout(TEST_BOUND, async {
        let config = config();
        apply_override(&config);
        let key = "test-bucket/override-fold.bin";
        let fixture = Fixture::new(config).await;
        journal_a_2x_add(&fixture, key, OFF, &object_bytes(OFF, OFF + MIB)).await;
        let result = fixture
            .cache_manager
            .get_journal_consolidator()
            .await
            .expect("journal consolidator must be configured")
            .consolidate_object(key)
            .await
            .expect("consolidation");
        assert_eq!(
            (result.entries_processed, result.entries_consolidated),
            (1, 1),
            "R13.2: WITH THE OVERRIDE ON, AN IDENTITY-LESS JOURNAL ADD WAS NOT FOLDED"
        );
        fixture.invalidate_metadata_cache(key).await;
        assert_eq!(
            listed(&fixture, key),
            Some(vec![(OFF, OFF + MIB - 1, false)]),
            "R13.2: WITH THE OVERRIDE ON, THE FOLD DID NOT LIST THE IDENTITY-LESS RANGE"
        );
    })
    .await
    .expect("the case must finish inside its bound");
}

/// The same fold into a key that already has a `.meta`: the new range is listed beside the old.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_identity_less_journal_add_is_folded_into_an_existing_meta_with_the_override_on() {
    tokio::time::timeout(TEST_BOUND, async {
        let config = config();
        apply_override(&config);
        let key = "test-bucket/override-fold-existing.bin";
        let fixture = Fixture::new(config).await;
        let first = object_bytes(2 * OFF, 2 * OFF + MIB);
        identity_less_listing(&fixture, key, 2 * OFF, &first).await;
        journal_a_2x_add(&fixture, key, OFF, &object_bytes(OFF, OFF + MIB)).await;
        let result = fixture
            .cache_manager
            .get_journal_consolidator()
            .await
            .expect("journal consolidator must be configured")
            .consolidate_object(key)
            .await
            .expect("consolidation");
        assert_eq!(
            (result.entries_processed, result.entries_consolidated),
            (1, 1),
            "R13.2: WITH THE OVERRIDE ON, AN IDENTITY-LESS JOURNAL ADD WAS NOT FOLDED"
        );
        fixture.invalidate_metadata_cache(key).await;
        let mut got = listed(&fixture, key).expect("the .meta");
        got.sort();
        assert_eq!(
            got,
            vec![
                (OFF, OFF + MIB - 1, false),
                (2 * OFF, 2 * OFF + MIB - 1, false)
            ],
            "R13.2: WITH THE OVERRIDE ON, THE FOLD DID NOT LIST THE IDENTITY-LESS RANGE"
        );
    })
    .await
    .expect("the case must finish inside its bound");
}

/// With the override on, a streamed hit (a slice
/// above `disk_streaming_threshold`) of an identity-less listing is served from the cache. The
/// streaming serve re-reads the `.meta` for its extents (`reread_extent_spec`). Red side: that
/// re-read without the override check.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_identity_less_listing_is_streamed_with_the_override_on() {
    tokio::time::timeout(TEST_BOUND, async {
        let config = config();
        apply_override(&config);
        let key = "test-bucket/override-streamed.bin";
        let fixture = Fixture::new(config).await;
        identity_less_listing(&fixture, key, OFF, &object_bytes(OFF, OFF + MIB)).await;
        let (a, b) = (OFF + 1000, OFF + 1000 + 200_000 - 1);
        let stub = Arc::new(origin(a, b));
        let server = fixture.spawn_proxy(stub.clone()).await;
        let served = get(server.addr, key, a, b).await;
        assert_eq!(served.status, StatusCode::PARTIAL_CONTENT);
        assert!(!served.broken, "the streamed hit must complete");
        assert_eq!(served.body, object_bytes(a, b + 1));
        assert_eq!(
            gets(&stub),
            0,
            "R13.2: WITH THE OVERRIDE ON, A STREAMED HIT OF AN IDENTITY-LESS LISTING WAS NOT \
             SERVED FROM THE CACHE"
        );
    })
    .await
    .expect("the case must finish inside its bound");
}

/// R13.2: an identity-less listing whose bytes are an S3 XML error reply is refused with the
/// override on (3.0.0's stored-error-reply check), and the client gets the object's bytes.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_xml_error_body_under_an_identity_less_listing_is_refused_with_the_override_on() {
    tokio::time::timeout(TEST_BOUND, async {
        let config = config();
        apply_override(&config);
        let key = "test-bucket/override-error-body.bin";
        let fixture = Fixture::new(config).await;
        identity_less_listing(&fixture, key, OFF, S3_ERROR_BODY.as_bytes()).await;
        let (a, b) = (OFF + 10, OFF + 109);
        let stub = Arc::new(origin(a, b));
        let server = fixture.spawn_proxy(stub.clone()).await;
        let served = get(server.addr, key, a, b).await;
        assert!(
            !served.body.windows(7).any(|w| w == b"<Error>")
                && !served.body.windows(6).any(|w| w == b"<Code>"),
            "R13.2: THE STORED ERROR REPLY WAS SERVED WITH THE OVERRIDE ON ({} bytes, status {})",
            served.body.len(),
            served.status
        );
        assert_eq!(served.status, StatusCode::PARTIAL_CONTENT);
        assert_eq!(served.body, object_bytes(a, b + 1));
        assert!(gets(&stub) >= 1, "the refused range is fetched from S3");
    })
    .await
    .expect("the case must finish inside its bound");
}

/// R15.4: with the override on, a streamed hit from a file that holds more bytes than its
/// identity-less listing names never completes from that file. The file is uncompressed, so
/// the stream refuses it before its first byte (its length is not the listing's) and the client
/// gets S3's bytes.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn an_over_long_file_under_an_identity_less_listing_is_never_served() {
    tokio::time::timeout(TEST_BOUND, async {
        let config = config();
        apply_override(&config);
        let key = "test-bucket/override-over-long.bin";
        let fixture = Fixture::new(config).await;
        identity_less_listing(&fixture, key, OFF, &object_bytes(OFF, OFF + MIB)).await;
        let path = listed_bin(&fixture, key);
        let file = std::fs::read(&path).unwrap();
        let mut longer = file.clone();
        longer.extend_from_slice(&file);
        std::fs::write(&path, &longer).unwrap();
        let (a, b) = (OFF, OFF + MIB - 1);
        let stub = Arc::new(origin(a, b));
        let server = fixture.spawn_proxy(stub.clone()).await;
        let served = get(server.addr, key, a, b).await;
        let len = MIB as usize;
        assert_eq!(served.status, StatusCode::PARTIAL_CONTENT);
        let from_s3 = gets(&stub);
        assert!(
            from_s3 >= 1 && !served.broken && served.body == object_bytes(a, b + 1),
            "R15.4: AN OVER-LONG FILE WAS STREAMED RATHER THAN REFUSED BEFORE ITS FIRST BYTE \
             ({} of {} bytes, broken {}, S3 GETs {})",
            served.body.len(),
            len,
            served.broken,
            from_s3
        );
    })
    .await
    .expect("the case must finish inside its bound");
}

/// With the override on, a range a release before 2.3.0 cached with
/// compression off is listed `None` with no file identity. A 2.x refill of the extent renamed an
/// LZ4 frame over its file, and no consolidator lists an extent already listed, so the listing
/// stays `None` over the frame. A streamed slice of it (`serve_range_slice_streaming`) is refused
/// before any byte: the client gets S3's bytes, and no identity-less listing is left. Red side:
/// the stream without its length check, which sends the frame's bytes from the slice's offset.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_none_listing_over_an_lz4_frame_is_not_streamed_with_the_override_on() {
    tokio::time::timeout(TEST_BOUND, async {
        let config = config();
        apply_override(&config);
        let key = "test-bucket/override-none-over-frame.bin";
        let fixture = Fixture::new(config).await;
        let data = object_bytes(OFF, OFF + MIB);
        identity_less_listing(&fixture, key, OFF, &data).await;
        // At the path every writer since before 2.3.0 uses, which the heal resolves.
        let bin = list_at_sharded_path(&fixture, key).await;
        let frame =
            s3_proxy::compression::CompressionHandler::encode_store_mode_frame(&data).unwrap();
        assert_ne!(
            frame.len(),
            data.len(),
            "fixture: the frame is not the data's length"
        );
        std::fs::write(&bin, &frame).unwrap();
        let (a, b) = (OFF + 1000, OFF + 1000 + 200_000 - 1);
        let stub = Arc::new(origin(a, b));
        let server = fixture.spawn_proxy(stub.clone()).await;
        let served = get(server.addr, key, a, b).await;
        let frame_slice = &frame[1000..1000 + 200_000];
        assert!(
            served.body.is_empty() || served.body[..] != frame_slice[..served.body.len()],
            "THE FRAME'S BYTES WERE SERVED AS THE OBJECT'S ({} bytes, status {}, broken {}, \
             S3 GETs {})",
            served.body.len(),
            served.status,
            served.broken,
            gets(&stub)
        );
        assert_eq!(served.status, StatusCode::PARTIAL_CONTENT);
        assert!(!served.broken, "the response completes");
        assert_eq!(served.body, object_bytes(a, b + 1), "S3's bytes");
        assert!(gets(&stub) >= 1, "the refused range is fetched from S3");
        fixture.invalidate_metadata_cache(key).await;
        let after = listed(&fixture, key).unwrap_or_default();
        assert!(
            after.iter().all(|&(_, _, has_identity)| has_identity),
            "THE `None` LISTING OVER THE FRAME WAS NOT HEALED: {:?}",
            after
        );
    })
    .await
    .expect("the case must finish inside its bound");
}
/// The control for `a_none_listing_over_an_lz4_frame_is_not_streamed_with_the_override_on`: the
/// same listing over the raw bytes it names is streamed from the cache, with no S3 request.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_none_listing_over_its_raw_bytes_is_streamed_with_the_override_on() {
    tokio::time::timeout(TEST_BOUND, async {
        let config = config();
        apply_override(&config);
        let key = "test-bucket/override-none-raw.bin";
        let fixture = Fixture::new(config).await;
        let data = object_bytes(OFF, OFF + MIB);
        identity_less_listing(&fixture, key, OFF, &data).await;
        assert_eq!(
            std::fs::metadata(listed_bin(&fixture, key)).unwrap().len(),
            MIB,
            "fixture: the raw file is the listing's length"
        );
        let (a, b) = (OFF + 1000, OFF + 1000 + 200_000 - 1);
        let stub = Arc::new(origin(a, b));
        let server = fixture.spawn_proxy(stub.clone()).await;
        let served = get(server.addr, key, a, b).await;
        assert_eq!(served.status, StatusCode::PARTIAL_CONTENT);
        assert!(!served.broken, "the streamed hit must complete");
        assert_eq!(served.body, object_bytes(a, b + 1));
        assert_eq!(
            gets(&stub),
            0,
            "A VALID RAW `None` RANGE WAS NOT SERVED FROM THE CACHE"
        );
        assert_eq!(
            listed(&fixture, key),
            Some(vec![(OFF, OFF + MIB - 1, false)]),
            "the valid raw range stays listed"
        );
    })
    .await
    .expect("the case must finish inside its bound");
}
/// Identity-less listings of `extents` in one `.meta`, each over the object's bytes at the sharded
/// path the heal resolves, as [`identity_less_listing`] and [`list_at_sharded_path`] leave one.
/// Returns each extent's `.bin`, in `extents` order.
async fn identity_less_listings_at_sharded_paths(
    fixture: &Fixture,
    key: &str,
    extents: &[(u64, u64)],
) -> Vec<std::path::PathBuf> {
    fixture.seed(
        key,
        &SeedSpec {
            extents: extents.to_vec(),
            etag: ETAG.to_string(),
            last_modified: LAST_MODIFIED.to_string(),
            content_length: OBJECT_LEN,
            stored_expiry: StoredExpiry::Fresh,
            created_age: Duration::ZERO,
            is_write_cached: Some(false),
        },
    );
    let ranges_dir = fixture.cache_manager.get_cache_dir().join("ranges");
    let path = fixture.meta_path(key);
    let mut doc: serde_json::Value =
        serde_json::from_str(&std::fs::read_to_string(&path).expect("the .meta")).unwrap();
    let mut bins = Vec::new();
    for listing in doc["ranges"].as_array_mut().expect("ranges") {
        let listing = listing.as_object_mut().unwrap();
        listing.remove("file_identity");
        let (start, end) = (
            listing["start"].as_u64().unwrap(),
            listing["end"].as_u64().unwrap(),
        );
        let from = ranges_dir.join(listing["file_path"].as_str().unwrap());
        let to = s3_proxy::disk_cache::get_sharded_path(
            &ranges_dir,
            key,
            &format!("_{start}-{end}.bin"),
        )
        .expect("the sharded path");
        std::fs::create_dir_all(to.parent().unwrap()).unwrap();
        std::fs::remove_file(&from).expect("fixture: remove the seeded .bin");
        std::fs::write(&to, object_bytes(start, end + 1)).expect("fixture: write the .bin");
        listing.insert(
            "file_path".to_string(),
            serde_json::Value::String(
                to.strip_prefix(&ranges_dir)
                    .unwrap()
                    .to_string_lossy()
                    .into_owned(),
            ),
        );
        bins.push((start, to));
    }
    std::fs::write(&path, serde_json::to_vec(&doc).unwrap()).unwrap();
    fixture.invalidate_metadata_cache(key).await;
    let want: Vec<(u64, u64, bool)> = extents.iter().map(|&(s, e)| (s, e, false)).collect();
    let mut got = listed(fixture, key).unwrap_or_default();
    got.sort_unstable();
    assert_eq!(got, want, "fixture: identity-less listings of every extent");
    bins.sort_unstable();
    bins.into_iter().map(|(_, bin)| bin).collect()
}

/// Two adjacent extents whose union a request over `BUFFERED_OPERATION_BOUND` (8 MiB) spans, so
/// the request is served by `serve_range_chained_streaming`, and the request's range.
fn chained_layout() -> ((u64, u64), (u64, u64), (u64, u64)) {
    let first = (OFF, OFF + 9 * MIB - 1);
    let second = (OFF + 9 * MIB, OFF + 10 * MIB - 1);
    (first, second, (OFF + 1000, second.0 + 200_000 - 1))
}

/// A chained serve opens each extent after the first only once its head
/// is sent, so a `None` listing over an LZ4 frame there is refused before the head, as the first
/// extent's stream refuses it: the client gets S3's bytes, never a body cut short of its
/// `Content-Length`, and the extent is healed. Red side: the chained serve without its pre-head
/// length check, which sends the first extent's bytes and then ends the body short.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_none_listing_over_an_lz4_frame_after_the_first_chained_extent_is_refused_before_the_head(
) {
    tokio::time::timeout(TEST_BOUND, async {
        let config = config();
        apply_override(&config);
        let key = "test-bucket/override-none-over-frame-chained.bin";
        let fixture = Fixture::new(config).await;
        let (first, second, (a, b)) = chained_layout();
        let bins = identity_less_listings_at_sharded_paths(&fixture, key, &[first, second]).await;
        let data = object_bytes(second.0, second.1 + 1);
        let frame =
            s3_proxy::compression::CompressionHandler::encode_store_mode_frame(&data).unwrap();
        assert_ne!(
            frame.len(),
            data.len(),
            "fixture: the frame is not the data's length"
        );
        std::fs::write(&bins[1], &frame).unwrap();
        let stub = Arc::new(origin(a, b));
        let server = fixture.spawn_proxy(stub.clone()).await;
        let served = get(server.addr, key, a, b).await;
        let from_s3 = gets(&stub);
        assert!(
            served.status == StatusCode::PARTIAL_CONTENT
                && !served.broken
                && served.body == object_bytes(a, b + 1)
                && from_s3 >= 1,
            "A CHAINED SERVE DID NOT ANSWER A `None` EXTENT OVER A FRAME FROM S3 BEFORE ITS \
             HEAD ({} of {} bytes, status {}, broken {}, S3 GETs {})",
            served.body.len(),
            b - a + 1,
            served.status,
            served.broken,
            from_s3
        );
        fixture.invalidate_metadata_cache(key).await;
        let after = listed(&fixture, key).unwrap_or_default();
        assert!(
            !after.contains(&(second.0, second.1, false)),
            "THE `None` LISTING OVER THE FRAME WAS NOT HEALED: {:?}",
            after
        );
    })
    .await
    .expect("the case must finish inside its bound");
}
/// The control for
/// `a_none_listing_over_an_lz4_frame_after_the_first_chained_extent_is_refused_before_the_head`:
/// the same listings over the raw bytes they name are chained from the cache, with no S3 request.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_chained_serve_of_none_listings_over_their_raw_bytes_is_served_with_the_override_on() {
    tokio::time::timeout(TEST_BOUND, async {
        let config = config();
        apply_override(&config);
        let key = "test-bucket/override-none-raw-chained.bin";
        let fixture = Fixture::new(config).await;
        let (first, second, (a, b)) = chained_layout();
        identity_less_listings_at_sharded_paths(&fixture, key, &[first, second]).await;
        let stub = Arc::new(origin(a, b));
        let server = fixture.spawn_proxy(stub.clone()).await;
        let served = get(server.addr, key, a, b).await;
        assert_eq!(served.status, StatusCode::PARTIAL_CONTENT);
        assert!(!served.broken, "the chained hit must complete");
        assert_eq!(served.body, object_bytes(a, b + 1));
        assert_eq!(
            gets(&stub),
            0,
            "VALID RAW `None` EXTENTS WERE NOT CHAINED FROM THE CACHE"
        );
    })
    .await
    .expect("the case must finish inside its bound");
}
/// A store-mode frame of a prefix of `data` exactly `data.len()` bytes long, starting with the
/// LZ4 frame magic: the shape of a frame a 2.x refill with compression on can write over a raw
/// range of that length. The prefix leaves out the frame's overhead (15 bytes plus 4 per 64 KiB
/// block), found by encoding.
fn frame_of_its_own_length(data: &[u8]) -> Vec<u8> {
    let encode = |m: usize| {
        s3_proxy::compression::CompressionHandler::encode_store_mode_frame(&data[..m]).unwrap()
    };
    let mut prefix = data.len() - 19;
    let mut frame = encode(prefix);
    for _ in 0..8 {
        if frame.len() == data.len() {
            break;
        }
        prefix = data.len() - (frame.len() - prefix);
        frame = encode(prefix);
    }
    assert!(
        frame.len() == data.len() && frame.starts_with(&LZ4_FRAME_MAGIC) && frame != data,
        "fixture: a frame of exactly the listed length, starting with the magic"
    );
    frame
}
const LZ4_FRAME_MAGIC: [u8; 4] = [0x04, 0x22, 0x4D, 0x18];
/// Release 3.1.1: with the override on, a `None` listing with no file identity over an LZ4 frame
/// of exactly its listed length passes the length check, and is refused because its file starts
/// as a frame: on a streamed slice (`serve_range_slice_streaming`) and on the whole extent (the
/// exact-extent streamed hit). The client gets S3's bytes, and no identity-less listing is left.
/// Red side: the stream without its magic test, which sends the frame's bytes. Vacuity traps:
/// an adjacent value (the raw control, `a_none_listing_over_its_raw_bytes_is_streamed_with_the_override_on`,
/// which is served from the cache); a fixture that never reaches the guard (a frame of another
/// length, refused by the length check, or a listing with an identity or at byte 0, refused
/// upstream; the fixture asserts the frame's length and the listing's shape).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_none_listing_over_a_frame_of_its_own_length_is_not_streamed_with_the_override_on() {
    tokio::time::timeout(TEST_BOUND, async {
        let mut failures = Vec::new();
        for (shape, (a, b)) in [
            ("slice", (OFF + 1000, OFF + 1000 + 200_000 - 1)),
            ("whole", (OFF, OFF + MIB - 1)),
        ] {
            let config = config();
            apply_override(&config);
            let key = format!("test-bucket/override-none-over-own-length-frame-{shape}.bin");
            let fixture = Fixture::new(config).await;
            let data = object_bytes(OFF, OFF + MIB);
            identity_less_listing(&fixture, &key, OFF, &data).await;
            let bin = list_at_sharded_path(&fixture, &key).await;
            let frame = frame_of_its_own_length(&data);
            std::fs::write(&bin, &frame).unwrap();
            let stub = Arc::new(origin(a, b));
            let server = fixture.spawn_proxy(stub.clone()).await;
            let served = get(server.addr, &key, a, b).await;
            let from_s3 = gets(&stub);
            fixture.invalidate_metadata_cache(&key).await;
            let after = listed(&fixture, &key).unwrap_or_default();
            let at = (a - OFF) as usize;
            let frame_bytes = !served.body.is_empty()
                && frame.get(at..at + served.body.len()) == Some(&served.body[..]);
            if !(served.status == StatusCode::PARTIAL_CONTENT
                && !served.broken
                && served.body == object_bytes(a, b + 1)
                && from_s3 >= 1
                && after.iter().all(|&(_, _, has_identity)| has_identity))
            {
                failures.push(format!(
                    "{shape}: A `None` LISTING OVER A FRAME OF ITS OWN LENGTH WAS NOT ANSWERED FROM \
                     S3 ({} bytes, the frame's: {frame_bytes}, status {}, broken {}, S3 GETs \
                     {from_s3}, listed after {:?})",
                    served.body.len(),
                    served.status,
                    served.broken,
                    after
                ));
            }
        }
        assert!(failures.is_empty(), "{}", failures.join("\n"));
    })
    .await
    .expect("the case must finish inside its bound");
}
/// Release 3.1.1: a chained serve's later extent listed `None` with no file identity over an LZ4
/// frame of exactly its listed length is refused before the head, as the first extent's stream
/// refuses it: the client gets S3's bytes, never the frame's or a body cut short, and the extent
/// is healed. Red side: the chained serve's pre-head check without its magic test, which sends
/// the frame's bytes as the second extent's. Vacuity traps: an adjacent value (the raw control,
/// `a_chained_serve_of_none_listings_over_their_raw_bytes_is_served_with_the_override_on`); a
/// fixture that never reaches the guard (a request small enough to be buffered or served by one
/// slice stream; the request is over `BUFFERED_OPERATION_BOUND` and spans both extents).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_none_listing_over_a_frame_of_its_own_length_after_the_first_chained_extent_is_refused_before_the_head(
) {
    tokio::time::timeout(TEST_BOUND, async {
        let config = config();
        apply_override(&config);
        let key = "test-bucket/override-none-over-own-length-frame-chained.bin";
        let fixture = Fixture::new(config).await;
        let (first, second, (a, b)) = chained_layout();
        let bins = identity_less_listings_at_sharded_paths(&fixture, key, &[first, second]).await;
        let frame = frame_of_its_own_length(&object_bytes(second.0, second.1 + 1));
        std::fs::write(&bins[1], &frame).unwrap();
        let stub = Arc::new(origin(a, b));
        let server = fixture.spawn_proxy(stub.clone()).await;
        let served = get(server.addr, key, a, b).await;
        let from_s3 = gets(&stub);
        let split = (second.0 - a) as usize;
        let frame_bytes = served.body.len() > split
            && frame.get(..served.body.len() - split) == Some(&served.body[split..]);
        assert!(
            served.status == StatusCode::PARTIAL_CONTENT
                && !served.broken
                && served.body == object_bytes(a, b + 1)
                && from_s3 >= 1,
            "A CHAINED SERVE DID NOT ANSWER A `None` EXTENT OVER A FRAME OF ITS OWN LENGTH FROM S3 \
             ({} of {} bytes, the frame's after the first extent: {frame_bytes}, status {}, \
             broken {}, S3 GETs {})",
            served.body.len(),
            b - a + 1,
            served.status,
            served.broken,
            from_s3
        );
        fixture.invalidate_metadata_cache(key).await;
        let after = listed(&fixture, key).unwrap_or_default();
        assert!(
            !after.contains(&(second.0, second.1, false)),
            "THE `None` LISTING OVER THE FRAME WAS NOT HEALED: {:?}",
            after
        );
    })
    .await
    .expect("the case must finish inside its bound");
}
/// What the magic test costs a raw range whose own bytes start as an LZ4 frame, such as a whole
/// `.lz4` object: with the override on, its `None` listing with no file identity is refused once,
/// S3 answers the read, and the refill is listed with an identity, so the next read is served
/// from the cache. One S3 GET in all. Vacuity traps: an adjacent value (a raw range that does not
/// start with the magic, the other control, served with no S3 GET); a fixture that never reaches
/// the guard (a listing with an identity, or bytes that do not start with the magic; the fixture
/// asserts both, and that the file is the listed length).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_raw_none_range_that_starts_as_a_frame_is_refused_once_then_served_from_the_cache_with_the_override_on(
) {
    tokio::time::timeout(TEST_BOUND, async {
        let config = config();
        apply_override(&config);
        let key = "test-bucket/override-none-raw-magic.bin";
        let fixture = Fixture::new(config).await;
        let mut data = object_bytes(OFF, OFF + MIB);
        data[..4].copy_from_slice(&LZ4_FRAME_MAGIC);
        identity_less_listing(&fixture, key, OFF, &data).await;
        let bin = list_at_sharded_path(&fixture, key).await;
        assert_eq!(
            std::fs::read(&bin).unwrap(),
            data,
            "fixture: the raw bytes, starting with the magic, at the listed length"
        );
        let (a, b) = (OFF, OFF + MIB - 1);
        let stub = Arc::new(
            StubS3Client::new().with_default(
                StubResponse::with_status(StatusCode::PARTIAL_CONTENT)
                    .with_body(Bytes::from(data.clone()))
                    .with_header("etag", ETAG)
                    .with_header("last-modified", LAST_MODIFIED)
                    .with_header("content-length", MIB.to_string())
                    .with_header("content-range", format!("bytes {}-{}/{}", a, b, OBJECT_LEN)),
            ),
        );
        let server = fixture.spawn_proxy(stub.clone()).await;
        let first = get(server.addr, key, a, b).await;
        let after_first = gets(&stub);
        // The refill's journal entry is folded once it is written.
        let consolidator = fixture
            .cache_manager
            .get_journal_consolidator()
            .await
            .expect("journal consolidator must be configured");
        let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
        let relisted = loop {
            let _ = consolidator.consolidate_object(key).await;
            fixture.invalidate_metadata_cache(key).await;
            let now = listed(&fixture, key);
            if now == Some(vec![(a, b, true)]) || tokio::time::Instant::now() >= deadline {
                break now;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        };
        let second = get(server.addr, key, a, b).await;
        let after_second = gets(&stub);
        assert_eq!(
            (
                first.status,
                first.broken,
                first.body == data,
                after_first,
                relisted,
                second.status,
                second.broken,
                second.body == data,
                after_second
            ),
            (
                StatusCode::PARTIAL_CONTENT,
                false,
                true,
                1,
                Some(vec![(a, b, true)]),
                StatusCode::PARTIAL_CONTENT,
                false,
                true,
                1
            ),
            "A RAW RANGE STARTING AS A FRAME WAS NOT REFUSED ONCE AND THEN SERVED FROM THE CACHE: \
             (first read's status, broken, the object's bytes, S3 GETs after it, the listing \
             after the refill, second read's status, broken, the object's bytes, S3 GETs after it)"
        );
    })
    .await
    .expect("the case must finish inside its bound");
}
/// Another version's bytes for one listed extent: what a fill of that version renamed over the
/// version-independent `.bin` path.
fn other_version_bytes() -> Vec<u8> {
    vec![0xA5; MIB as usize]
}

/// Move the key's one listing to the sharded path production writers use, which is where the
/// consolidator unlinks an extent's file (it resolves the path from the key and the extent).
/// Returns the new path.
async fn list_at_sharded_path(fixture: &Fixture, key: &str) -> std::path::PathBuf {
    let ranges_dir = fixture.cache_manager.get_cache_dir().join("ranges");
    let path = fixture.meta_path(key);
    let mut doc: serde_json::Value =
        serde_json::from_str(&std::fs::read_to_string(&path).expect("the .meta")).unwrap();
    let listing = &doc["ranges"][0];
    let (start, end) = (
        listing["start"].as_u64().unwrap(),
        listing["end"].as_u64().unwrap(),
    );
    let from = ranges_dir.join(listing["file_path"].as_str().unwrap());
    let to =
        s3_proxy::disk_cache::get_sharded_path(&ranges_dir, key, &format!("_{start}-{end}.bin"))
            .expect("the sharded path");
    std::fs::create_dir_all(to.parent().unwrap()).unwrap();
    std::fs::rename(&from, &to).expect("fixture: move the .bin");
    doc["ranges"][0]["file_path"] = serde_json::Value::String(
        to.strip_prefix(&ranges_dir)
            .unwrap()
            .to_string_lossy()
            .into_owned(),
    );
    std::fs::write(&path, serde_json::to_vec(&doc).unwrap()).unwrap();
    fixture.invalidate_metadata_cache(key).await;
    to
}

/// Mark the key's one listing unservable in its `.meta`, as a fold leaves an extent whose file
/// may hold another version's bytes and could not be unlinked.
async fn mark_listing_unservable(fixture: &Fixture, key: &str) {
    let path = fixture.meta_path(key);
    let mut doc: serde_json::Value =
        serde_json::from_str(&std::fs::read_to_string(&path).expect("the .meta")).unwrap();
    doc["ranges"][0]["unservable"] = serde_json::Value::Bool(true);
    std::fs::write(&path, serde_json::to_vec(&doc).unwrap()).unwrap();
    fixture.invalidate_metadata_cache(key).await;
    assert!(
        fixture.read_meta(key).expect("the key is listed").ranges[0].unservable,
        "fixture: the listing is marked unservable"
    );
}

/// With the override on, a listing marked unservable over another version's file is not
/// replaced by a newer journal `Add` with no file identity (a 2.x writer's, for this version,
/// whose file the other version has since overwritten). Replaced, the listing would be served
/// unverified: the other version's bytes under this document's headers. The fold keeps the
/// mark and unlinks the file, so the read goes to S3. Red side: `resolve_conflicts` without
/// its unservable check. The control at the default is in `marked_listing_fold_test`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_marked_listing_is_not_replaced_by_an_identity_less_add_with_the_override_on() {
    tokio::time::timeout(TEST_BOUND, async {
        let config = config();
        apply_override(&config);
        let key = "test-bucket/override-marked-listing.bin";
        let fixture = Fixture::new(config).await;
        identity_less_listing(&fixture, key, OFF, &other_version_bytes()).await;
        list_at_sharded_path(&fixture, key).await;
        mark_listing_unservable(&fixture, key).await;
        journal_a_2x_add(&fixture, key, OFF, &other_version_bytes()).await;
        fixture
            .cache_manager
            .get_journal_consolidator()
            .await
            .expect("journal consolidator must be configured")
            .consolidate_object(key)
            .await
            .expect("consolidation");
        fixture.invalidate_metadata_cache(key).await;

        let (a, b) = (OFF + 100, OFF + 199);
        let stub = Arc::new(origin(a, b));
        let server = fixture.spawn_proxy(stub.clone()).await;
        let served = get(server.addr, key, a, b).await;
        assert_eq!(served.status, StatusCode::PARTIAL_CONTENT);
        assert!(
            served.body == object_bytes(a, b + 1),
            "WITH THE OVERRIDE ON, THE FOLD REPLACED A MARKED LISTING WITH AN IDENTITY-LESS ADD \
             AND THE READ SERVED ITS FILE: other version's bytes={}, S3 GETs={}, listing after \
             the fold={:?}",
            served.body == other_version_bytes()[..100],
            gets(&stub),
            listed(&fixture, key)
        );
    })
    .await
    .expect("the case must finish inside its bound");
}

/// With the override on, an extent the fold had to keep listed because it could not unlink a
/// fill of another version stays refused after its `unservable` key is lost (a damaged
/// document) and its expiry moved forward. The mark records an identity no file has, so the
/// identity check refuses the listing whatever the override says. Red side: `mark_unservable`
/// without the identity.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_listing_the_fold_marked_stays_refused_without_its_unservable_key_with_the_override_on() {
    use std::os::unix::fs::PermissionsExt;
    tokio::time::timeout(TEST_BOUND, async {
        let config = config();
        apply_override(&config);
        let key = "test-bucket/override-marked-key-lost.bin";
        let fixture = Fixture::new(config).await;
        identity_less_listing(&fixture, key, OFF, &object_bytes(OFF, OFF + MIB)).await;
        let bin = list_at_sharded_path(&fixture, key).await;
        journal_a_2x_add_of(
            &fixture,
            key,
            OFF,
            &other_version_bytes(),
            "\"0ther0ther0ther0ther0ther0ther00\"",
        )
        .await;
        // The fold retires the other version's fill; a read-only directory fails the unlink.
        let dir = bin.parent().unwrap().to_path_buf();
        std::fs::set_permissions(&dir, std::fs::Permissions::from_mode(0o555)).unwrap();
        let folded = fixture
            .cache_manager
            .get_journal_consolidator()
            .await
            .expect("journal consolidator must be configured")
            .consolidate_object(key)
            .await;
        std::fs::set_permissions(&dir, std::fs::Permissions::from_mode(0o755)).unwrap();
        folded.expect("consolidation");
        assert!(
            bin.exists(),
            "fixture: the read-only directory kept the .bin"
        );
        let mut meta = fixture.read_meta(key).expect("fixture: the .meta stays");
        assert!(
            meta.ranges.len() == 1 && meta.ranges[0].unservable,
            "fixture: the fold kept the extent listed and marked unservable: {:?}",
            listed(&fixture, key)
        );

        // The document loses the key, and its expiry moves forward (as a TTL refresh moves it).
        meta.ranges[0].unservable = false;
        meta.expires_at = std::time::SystemTime::now() + Duration::from_secs(3600);
        std::fs::write(fixture.meta_path(key), serde_json::to_vec(&meta).unwrap()).unwrap();
        fixture.invalidate_metadata_cache(key).await;

        let (a, b) = (OFF + 100, OFF + 199);
        let stub = Arc::new(origin(a, b));
        let server = fixture.spawn_proxy(stub.clone()).await;
        let served = get(server.addr, key, a, b).await;
        assert_eq!(served.status, StatusCode::PARTIAL_CONTENT);
        assert!(
            served.body == object_bytes(a, b + 1),
            "WITH THE OVERRIDE ON, A LISTING THE FOLD MARKED WAS SERVED ONCE ITS UNSERVABLE KEY \
             WAS LOST: other version's bytes={}, S3 GETs={}, recorded identity={:?}",
            served.body == other_version_bytes()[..100],
            gets(&stub),
            meta.ranges[0].file_identity
        );
    })
    .await
    .expect("the case must finish inside its bound");
}
