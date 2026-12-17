//! A peer's overwrite is served from the cache volume as the peer's version.
//!
//! Instance A caches version A of an object and reads it, so A's metadata cache holds version
//! A. Instance B then overwrites the same key with a same-length version B on the shared cache
//! volume. A GET on A must serve one version: the bytes the cache volume holds and the ETag of
//! the shared `.meta` that lists them. The range read goes through
//! `CacheManager::load_range_data`, the loader every buffered serve path uses
//! (`get_cached_range_data` from the full-object and buffered range serves, the merge, and the
//! single-extent Page load), and the lookup through `RangeHandler::find_cached_ranges` with A's
//! metadata cache warm on version A, as a GET on A finds it.
use super::support::StoreRangeExt as _;
use std::sync::Arc;
use std::time::Duration;

use crate::cache::{CacheEvictionAlgorithm, CacheManager, Range};
use crate::cache_types::ObjectMetadata;
use crate::config::Config;
use crate::disk_cache::DiskCacheManager;
use crate::range_handler::RangeHandler;
use tempfile::TempDir;

const KEY: &str = "test-bucket/cross-instance-object";
const RANGE_START: u64 = 0;
const RANGE_END: u64 = 1023;
const LEN: u64 = RANGE_END - RANGE_START + 1;
const ETAG_A: &str = "\"version-a-etag\"";
const ETAG_B: &str = "\"version-b-etag\"";

/// Version A and version B are the SAME LENGTH deliberately: a size-preserving overwrite keeps
/// the range's bounds, the common case for a re-uploaded file.
fn version_a_bytes() -> Vec<u8> {
    (0..LEN).map(|i| (i % 251) as u8).collect()
}

fn version_b_bytes() -> Vec<u8> {
    (0..LEN).map(|i| ((i % 251) as u8) ^ 0xFF).collect()
}

fn object_metadata(etag: &str) -> ObjectMetadata {
    ObjectMetadata {
        etag: etag.to_string(),
        last_modified: "Mon, 31 Aug 2026 00:00:00 GMT".to_string(),
        content_length: LEN,
        content_type: Some("application/octet-stream".to_string()),
        ..ObjectMetadata::default()
    }
}

/// Build one proxy instance's cache stack over `dir`. Two instances built over the same
/// `dir` share the disk cache and have separate metadata caches, which is the real fleet
/// topology.
async fn make_instance(
    dir: &std::path::Path,
) -> (
    Arc<CacheManager>,
    Arc<tokio::sync::RwLock<DiskCacheManager>>,
    Arc<RangeHandler>,
) {
    let config = Config::default();

    let cache_manager = Arc::new(CacheManager::new_with_shared_storage(
        dir.to_path_buf(),
        config.cache.max_cache_size,
        CacheEvictionAlgorithm::TinyLFU,
        1024,
        config.compression.enabled,
        config.cache.get_ttl,
        config.cache.head_ttl,
        config.cache.put_ttl,
        config.cache.actively_remove_cached_data,
        config.cache.shared_storage.clone(),
        config.cache.write_cache_percent,
        config.cache.write_cache_enabled,
        config.cache.incomplete_upload_ttl,
        config.cache.metadata_cache.clone(),
        config.cache.eviction_trigger_percent,
        config.cache.eviction_target_percent,
        config.cache.read_cache_enabled,
        config.cache.bucket_settings_staleness_threshold,
        config.cache.compression_batch_size,
        config.cache.evaluate_conditions_from_cache,
        Duration::from_secs(10),
        Duration::from_secs(5),
    ));

    let disk_cache_manager = Arc::new(tokio::sync::RwLock::new(
        cache_manager.create_configured_disk_cache_manager(),
    ));
    cache_manager.initialize().await.expect("cache init");
    disk_cache_manager
        .write()
        .await
        .initialize()
        .await
        .expect("disk cache init");

    let range_handler = Arc::new(RangeHandler::new(
        cache_manager.clone(),
        disk_cache_manager.clone(),
    ));

    (cache_manager, disk_cache_manager, range_handler)
}

/// Remove every `.journal` file under the cache dir. See the call site for why this is
/// required and why it does not weaken the test.
fn remove_journals(root: &std::path::Path) {
    fn walk(dir: &std::path::Path) {
        if let Ok(entries) = std::fs::read_dir(dir) {
            for e in entries.flatten() {
                let p = e.path();
                if p.is_dir() {
                    walk(&p);
                } else if p.to_string_lossy().contains(".journal") {
                    let _ = std::fs::remove_file(&p);
                }
            }
        }
    }
    walk(root);
}

/// Dump the shared-volume state so a fixture problem is distinguishable from the defect.
async fn dump_state(label: &str, cm: &Arc<CacheManager>, root: &std::path::Path) {
    let etag = match cm.get_metadata_from_disk(KEY).await {
        Ok(Some(m)) => format!(
            "etag={} content_length={} ranges={}",
            m.object_metadata.etag,
            m.object_metadata.content_length,
            m.ranges.len()
        ),
        Ok(None) => "<no .meta>".to_string(),
        Err(e) => format!("<error {e}>"),
    };
    let mut journals = Vec::new();
    let mut bins = Vec::new();
    let mut metas = Vec::new();
    fn walk(
        dir: &std::path::Path,
        journals: &mut Vec<String>,
        bins: &mut Vec<String>,
        metas: &mut Vec<String>,
    ) {
        if let Ok(entries) = std::fs::read_dir(dir) {
            for e in entries.flatten() {
                let p = e.path();
                if p.is_dir() {
                    walk(&p, journals, bins, metas);
                } else {
                    let size = std::fs::metadata(&p).map(|m| m.len()).unwrap_or(0);
                    let name = p
                        .file_name()
                        .unwrap_or_default()
                        .to_string_lossy()
                        .into_owned();
                    match p.extension().and_then(|s| s.to_str()) {
                        Some("journal") => journals.push(format!("{name}({size}B)")),
                        Some("bin") => bins.push(format!("{name}({size}B)")),
                        Some("meta") => metas.push(format!("{name}({size}B)")),
                        _ => {}
                    }
                }
            }
        }
    }
    walk(root, &mut journals, &mut bins, &mut metas);
    println!(
        "STATE [{label}]: {etag}\n           journals={journals:?}\n           metas={metas:?}\n           bins={bins:?}"
    );
}

/// Force this instance's journal entries into the consolidated `.meta` on the shared
/// volume, standing in for the background `JournalConsolidator`'s periodic pass.
async fn consolidate(cm: &Arc<CacheManager>) {
    let consolidator = cm
        .get_journal_consolidator()
        .await
        .expect("journal consolidator must be configured in shared-storage mode");
    consolidator
        .consolidate_object(KEY)
        .await
        .expect("consolidation should succeed");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_peer_overwrite_is_served_from_disk_as_the_peers_version() {
    let tmp = TempDir::new().expect("tempdir");
    let (cm_a, _disk_a, rh_a) = make_instance(tmp.path()).await;
    let (cm_b, _disk_b, rh_b) = make_instance(tmp.path()).await;
    let body_a = version_a_bytes();
    let body_b = version_b_bytes();
    assert_eq!(body_a.len(), body_b.len(), "fixture: same-length versions");
    assert_ne!(body_a, body_b, "fixture: the versions differ in content");
    rh_a.get_cache_manager()
        .create_configured_disk_cache_manager()
        .store_range(
            KEY,
            RANGE_START,
            RANGE_END,
            &body_a,
            object_metadata(ETAG_A),
            Duration::from_secs(3600),
            false,
        )
        .await
        .expect("A seeds version A");
    consolidate(&cm_a).await;
    // Two managers in one process share a journal file; see the sibling fixtures. A's entry
    // is folded into the `.meta` by now, so removing the journal reproduces the fleet's state.
    remove_journals(tmp.path());
    // A reads version A, which leaves version A in A's metadata cache.
    let warm = cm_a
        .get_metadata_cached(KEY)
        .await
        .expect("A reads its .meta")
        .expect("A's .meta exists");
    assert_eq!(
        warm.object_metadata.etag, ETAG_A,
        "fixture: A holds version A"
    );
    let warm_range = Range {
        start: RANGE_START,
        end: RANGE_END,
        data: Vec::new(),
        etag: ETAG_A.to_string(),
        last_modified: String::new(),
        compression_algorithm: crate::compression::CompressionAlgorithm::None,
    };
    let served_a = cm_a
        .load_range_data(KEY, &warm_range, &rh_a)
        .await
        .expect("A serves version A");
    assert_eq!(
        served_a.as_ref(),
        body_a.as_slice(),
        "fixture: A serves version A first"
    );
    // B overwrites the key on the shared volume, as a write-through PUT does.
    cm_b.invalidate_cache_hierarchy(KEY)
        .await
        .expect("B invalidates the superseded entry");
    rh_b.get_cache_manager()
        .create_configured_disk_cache_manager()
        .store_range(
            KEY,
            RANGE_START,
            RANGE_END,
            &body_b,
            object_metadata(ETAG_B),
            Duration::from_secs(3600),
            false,
        )
        .await
        .expect("B writes version B");
    consolidate(&cm_b).await;
    dump_state("after B consolidate", &cm_a, tmp.path()).await;
    let shared = cm_a
        .get_metadata_from_disk(KEY)
        .await
        .expect("A reads the shared .meta")
        .expect("the shared .meta exists");
    assert_eq!(
        shared.object_metadata.etag, ETAG_B,
        "fixture: the shared .meta names version B"
    );
    // A GET on A: the lookup through A's range handler, then the bytes for what it found.
    // A's metadata cache still holds version A (inside `refresh_interval`), and a GET on A
    // hands that copy to the lookup as its preloaded document.
    let preloaded = cm_a
        .get_metadata_cached(KEY)
        .await
        .expect("A's metadata read");
    let overlap = rh_a
        .find_cached_ranges(
            KEY,
            &crate::range_handler::RangeSpec {
                start: RANGE_START,
                end: RANGE_END,
            },
            None,
            preloaded.as_ref(),
            crate::cache_types::RangeLookupPurpose::FreshServe,
        )
        .await
        .expect("A looks the range up");
    let mut served = Vec::new();
    for range in &overlap.cached_ranges {
        if let Ok(bytes) = cm_a.load_range_data(KEY, range, &rh_a).await {
            served.push((range.etag.clone(), bytes));
        }
    }
    for (etag, bytes) in &served {
        let version = if bytes.as_ref() == body_a.as_slice() {
            "A"
        } else if bytes.as_ref() == body_b.as_slice() {
            "B"
        } else {
            "neither"
        };
        assert!(
            etag == ETAG_B && version == "B",
            "WRONG BYTES: after B's overwrite, A served version {version}'s bytes under ETag \
             {etag}; the shared .meta names {ETAG_B}"
        );
    }
    // What a full-object serve on A reads: the range the shared `.meta` lists, at its ETag.
    let shared_range = Range {
        start: RANGE_START,
        end: RANGE_END,
        data: Vec::new(),
        etag: ETAG_B.to_string(),
        last_modified: String::new(),
        compression_algorithm: crate::compression::CompressionAlgorithm::None,
    };
    let served_b = cm_a
        .load_range_data(KEY, &shared_range, &rh_a)
        .await
        .expect("A serves the range the shared .meta lists");
    assert_eq!(
        served_b.as_ref(),
        body_b.as_slice(),
        "A must serve version B's bytes once the shared .meta names version B"
    );
}
