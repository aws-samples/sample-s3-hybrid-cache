//! A flush window's coalesced cache-hit records leave a `.meta` as the records one by one would.
//!
//! `CacheHitUpdateBuffer` folds a window's `AccessUpdate` records for one stored range into one
//! carrying the summed increment and the latest timestamp. The test applies the coalesced line through the real
//! buffer and consolidator on one cache directory, applies the same records as separate
//! ordinary journal lines on another, and compares the two `.meta` documents.
#[path = "common/common.rs"]
mod common;
use std::time::{Duration, SystemTime};

use common::expired_fixture::{test_config, Fixture, SeedSpec};
use s3_proxy::cache_types::RangeSpec;
use s3_proxy::compression::CompressionAlgorithm;
use s3_proxy::journal_manager::{JournalEntry, JournalManager, JournalOperation};

const KEY: &str = "hit-record-bucket/object";
const ETAG: &str = "\"fedcba9876543210fedcba9876543210\"";
const LEN: u64 = 1024;

async fn seeded() -> Fixture {
    let fixture = Fixture::new(test_config(LEN)).await;
    fixture.seed(
        KEY,
        &SeedSpec::stored_fresh_live_expired(vec![(0, LEN - 1)], LEN, ETAG),
    );
    fixture
}

/// A cache-hit journal line as `CacheHitUpdateBuffer` writes one.
fn hit_line(
    operation: JournalOperation,
    range: (u64, u64),
    timestamp: SystemTime,
    access_increment: Option<u64>,
) -> JournalEntry {
    JournalEntry {
        timestamp,
        instance_id: "one-by-one".to_string(),
        cache_key: KEY.to_string(),
        range_spec: RangeSpec {
            start: range.0,
            end: range.1,
            file_path: String::new(),
            compression_algorithm: CompressionAlgorithm::Lz4,
            compressed_size: 0,
            uncompressed_size: 0,
            created_at: timestamp,
            last_accessed: timestamp,
            access_count: 0,
            staged: None,
            unservable: false,
            file_identity: None,
        },
        operation,
        range_file_path: String::new(),
        metadata_version: 0,
        new_ttl_secs: None,
        object_ttl_secs: None,
        access_increment,
        object_metadata: None,
        fill_witness: None,
    }
}

async fn append_one_by_one(fixture: &Fixture, lines: Vec<JournalEntry>) {
    let journal = JournalManager::new(
        fixture.cache_manager.get_cache_dir().to_path_buf(),
        "one-by-one".to_string(),
    );
    for line in lines {
        journal.append_range_entry(KEY, line).await.unwrap();
    }
}

/// Consolidate `KEY` and return the wall-clock window the apply ran in.
async fn apply(fixture: &Fixture) -> (SystemTime, SystemTime) {
    let started = SystemTime::now();
    common::consolidate(&fixture.cache_manager, KEY)
        .await
        .unwrap();
    (started, SystemTime::now())
}

/// N hits on one stored range in one flush give its `access_count` the same rise and its
/// `last_accessed` the latest hit, coalesced or one by one. The one-by-one lines carry the
/// hit times the test read just before each `record_access_update`; the coalesced line carries
/// the buffer's own clock read at the latest hit, so it is bounded by those reads.
///
/// Red side: a buffer that keeps a range's first timestamp, or does not sum the increments.
#[tokio::test]
async fn coalesced_access_updates_give_the_one_by_one_count_and_last_access() {
    const N: u64 = 60;
    let range = (0, LEN - 1);

    let coalesced = seeded().await;
    let start_count = coalesced.read_meta(KEY).expect(".meta").ranges[0].access_count;
    let buffer = coalesced
        .cache_manager
        .get_cache_hit_update_buffer()
        .await
        .expect("fixture: the cache-hit update buffer must be configured");
    let mut hit_times = Vec::new();
    for i in 0..N {
        if i == 1 {
            // So the first hit's time and the latest's differ.
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        hit_times.push(SystemTime::now());
        buffer
            .record_access_update(KEY, range.0, range.1, 1)
            .await
            .unwrap();
    }
    let after_hits = SystemTime::now();
    let flushed = buffer.force_flush().await.unwrap();
    assert_eq!(
        (flushed.entries_flushed, flushed.lines_written),
        (N, 1),
        "fixture precondition: {N} hits on one stored range flush as one line"
    );
    apply(&coalesced).await;
    let c = coalesced.read_meta(KEY).expect(".meta").ranges[0].clone();

    let separate = seeded().await;
    let lines = hit_times
        .iter()
        .map(|t| hit_line(JournalOperation::AccessUpdate, range, *t, Some(1)))
        .collect();
    append_one_by_one(&separate, lines).await;
    apply(&separate).await;
    let s = separate.read_meta(KEY).expect(".meta").ranges[0].clone();

    let latest = *hit_times.last().unwrap();
    assert_eq!(
        (c.access_count, s.access_count),
        (start_count + N, start_count + N),
        "access_count after {N} hits from {start_count}: coalesced {}, one by one {}",
        c.access_count,
        s.access_count
    );
    assert_eq!(
        s.last_accessed, latest,
        "one by one: last_accessed must be the latest hit's time"
    );
    assert!(
        c.last_accessed >= latest && c.last_accessed <= after_hits,
        "coalesced: last_accessed {:?} must be the latest hit's time, between {latest:?} and \
         {after_hits:?}; the first hit was at {:?}",
        c.last_accessed,
        hit_times[0]
    );
}
