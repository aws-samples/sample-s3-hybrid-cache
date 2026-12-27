//! A read, HEAD store or fold of one cache key never takes the document stored for another key
//! that shares its `.meta` path.
//!
//! The pair: `S` is a root object key of exactly 64 lowercase hex characters, so its file name
//! is itself; `L` is longer than 200 bytes after encoding, so its file name is the hex of its
//! BLAKE3 hash. `S` is that hex and the two keys' BLAKE3 shard prefixes are equal, so both keys
//! derive `metadata/bkt/f1/fe2/<S>.meta` and every `ranges/bkt/f1/fe2/<S>_<a>-<b>.bin`.
//!
//! Each test seeds one key, asserts the shared path first (the fixture reaches the guard only if
//! the paths are equal), then reads, HEAD-stores or folds the other key through the function
//! production calls. The control in each is the seeded key's own read, which must still find its
//! document: a check that refused every document would pass the cross-key assertion alone.
//! Vacuity traps named per test: an adjacent value (a document keyed with the requesting key is
//! the fix's answer as well as absence, so the assertion accepts either and rejects only the
//! other key's document), and a fixture that never reaches the guard (the path precondition and
//! the control).
use super::support::{StoreRangeExt as _, StoreResponseExt as _};
use crate::cache::CacheManager;
use crate::cache_types::{CacheMetadata, NewCacheMetadata, ObjectMetadata};
use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, SystemTime};
use tempfile::TempDir;

/// The root key whose name is the BLAKE3 hex of [`long_object_key`].
const SHORT: &str = "f1fe2921d178efa3af52cfa67c4043187fc7b6969d5d227579f8b7e33a30e706";
const LAST_MODIFIED: &str = "Wed, 21 Oct 2015 07:28:00 GMT";
const LATER_LAST_MODIFIED: &str = "Thu, 22 Oct 2015 07:28:00 GMT";
const TTL: Duration = Duration::from_secs(3600);

fn long_object_key() -> String {
    format!("{}2175954", "a".repeat(201))
}

fn short_key() -> String {
    format!("bkt/{}", SHORT)
}

fn long_key() -> String {
    format!("bkt/{}", long_object_key())
}

fn legacy_metadata(etag: &str, last_modified: &str, content_length: u64) -> CacheMetadata {
    CacheMetadata {
        etag: etag.to_string(),
        last_modified: last_modified.to_string(),
        content_length,
        part_number: None,
        cache_control: None,
        access_count: 0,
        last_accessed: std::time::SystemTime::now(),
    }
}

fn headers(etag: &str, last_modified: &str, content_length: u64) -> HashMap<String, String> {
    let mut h = HashMap::new();
    if !etag.is_empty() {
        h.insert("etag".to_string(), etag.to_string());
    }
    h.insert("last-modified".to_string(), last_modified.to_string());
    h.insert("content-length".to_string(), content_length.to_string());
    h.insert(
        "content-type".to_string(),
        "application/octet-stream".to_string(),
    );
    h
}

struct Fixture {
    _dir: TempDir,
    cache: Arc<CacheManager>,
    disk: crate::disk_cache::DiskCacheManager,
}

async fn fixture() -> Fixture {
    let dir = TempDir::new().unwrap();
    let cache = Arc::new(CacheManager::new_with_defaults(dir.path().to_path_buf()));
    let disk = cache.create_configured_disk_cache_manager();
    cache.initialize().await.unwrap();
    disk.initialize().await.unwrap();
    // The fixture reaches the guard only if the two keys really share one `.meta` and one
    // range file name.
    assert_eq!(
        disk.get_new_metadata_file_path(&short_key()),
        disk.get_new_metadata_file_path(&long_key()),
        "PRECONDITION: the pair must share a .meta path"
    );
    assert_eq!(
        disk.get_new_range_file_path(&short_key(), 0, 99),
        disk.get_new_range_file_path(&long_key(), 0, 99),
        "PRECONDITION: the pair must share a range file path"
    );
    Fixture {
        _dir: dir,
        cache,
        disk,
    }
}

impl Fixture {
    /// Cache `key` as a whole object of `body` under `etag`.
    async fn seed_full(&self, key: &str, body: &[u8], etag: &str) {
        self.cache
            .store_response_with_headers(
                key,
                body,
                headers(etag, LAST_MODIFIED, body.len() as u64),
                legacy_metadata(etag, LAST_MODIFIED, body.len() as u64),
            )
            .await
            .expect("seed the whole object");
    }

    /// Cache `start..=end` of a `total`-byte object as a range fill, folded at once.
    async fn seed_range(&mut self, key: &str, start: u64, end: u64, etag: &str, total: u64) {
        let data: Vec<u8> = (start..=end).map(|i| (i % 251) as u8).collect();
        let object_metadata = ObjectMetadata::new_with_headers(
            etag.to_string(),
            LAST_MODIFIED.to_string(),
            total,
            None,
            HashMap::new(),
        );
        self.disk
            .store_range(key, start, end, &data, object_metadata, TTL, false)
            .await
            .expect("seed the range");
        super::common::consolidate(&self.cache, key)
            .await
            .expect("fold the seeded range");
    }

    /// The document at the pair's shared `.meta` path, whichever key it was stored for.
    fn shared_document(&self) -> Option<NewCacheMetadata> {
        let path = self.disk.get_new_metadata_file_path(&short_key());
        std::fs::read_to_string(path)
            .ok()
            .and_then(|text| serde_json::from_str(&text).ok())
    }
}

/// A read of `asked` returned nothing, or a document stored for `asked`.
fn assert_not_foreign(asked: &str, got: Option<&NewCacheMetadata>, site: &str) {
    if let Some(doc) = got {
        assert_eq!(
            doc.cache_key, asked,
            "{site}: a read of {asked} returned the document stored for {} (ETag {}, length {})",
            doc.cache_key, doc.object_metadata.etag, doc.object_metadata.content_length
        );
    }
}

/// Seed `seeded` as a whole object, then read `asked` through `DiskCacheManager::get_metadata`.
async fn disk_get_metadata_case(seeded: String, asked: String) {
    let f = fixture().await;
    f.seed_full(&seeded, b"seeded-object-bytes", "\"seeded\"")
        .await;
    // Control: the seeded key's own read still finds its document.
    let own = f.disk.get_metadata(&seeded).await.unwrap();
    assert_eq!(
        own.as_ref().map(|d| d.cache_key.as_str()),
        Some(seeded.as_str()),
        "CONTROL: the seeded key must still read its own document"
    );
    let got = f.disk.get_metadata(&asked).await.unwrap();
    assert_not_foreign(&asked, got.as_ref(), "DiskCacheManager::get_metadata");
    // The other key's document is left in place, not deleted because of the mismatch.
    assert_eq!(
        f.shared_document().map(|d| d.cache_key),
        Some(seeded),
        "the seeded key's document must be left in place"
    );
}

#[tokio::test]
async fn disk_get_metadata_of_the_long_key_never_returns_the_short_keys_document() {
    disk_get_metadata_case(short_key(), long_key()).await;
}

#[tokio::test]
async fn disk_get_metadata_of_the_short_key_never_returns_the_long_keys_document() {
    disk_get_metadata_case(long_key(), short_key()).await;
}

/// Seed `seeded`, then read `asked` through the `CacheManager` loaders (`read_metadata_file`,
/// which `lookup_part_inner` reads through, `get_metadata_from_disk` and
/// `get_metadata_cached`).
async fn cache_manager_reads_case(seeded: String, asked: String) {
    let f = fixture().await;
    f.seed_full(&seeded, b"seeded-object-bytes", "\"seeded\"")
        .await;
    let own = f.cache.read_metadata_file(&seeded).await.unwrap();
    assert_eq!(
        own.as_ref().map(|d| d.cache_key.as_str()),
        Some(seeded.as_str()),
        "CONTROL: the seeded key must still read its own document"
    );
    let got = f.cache.read_metadata_file(&asked).await.unwrap();
    assert_not_foreign(&asked, got.as_ref(), "CacheManager::read_metadata_file");
    let got = f.cache.get_metadata_from_disk(&asked).await.unwrap();
    assert_not_foreign(&asked, got.as_ref(), "CacheManager::get_metadata_from_disk");
    let got = f.cache.get_metadata_cached(&asked).await.unwrap();
    assert_not_foreign(&asked, got.as_ref(), "CacheManager::get_metadata_cached");
}

#[tokio::test]
async fn cache_manager_reads_of_the_long_key_never_return_the_short_keys_document() {
    cache_manager_reads_case(short_key(), long_key()).await;
}

#[tokio::test]
async fn cache_manager_reads_of_the_short_key_never_return_the_long_keys_document() {
    cache_manager_reads_case(long_key(), short_key()).await;
}

/// Seed `seeded`, then judge `asked` through `check_object_expiration_with_document`.
async fn expiration_check_case(seeded: String, asked: String) {
    let f = fixture().await;
    f.seed_full(&seeded, b"seeded-object-bytes", "\"seeded\"")
        .await;
    let own = f
        .disk
        .check_object_expiration_with_document(&seeded, TTL)
        .await
        .unwrap();
    assert_eq!(
        own.document.as_ref().map(|d| d.cache_key.clone()),
        Some(seeded),
        "CONTROL: the seeded key's expiration check must find its own document"
    );
    let got = f
        .disk
        .check_object_expiration_with_document(&asked, TTL)
        .await
        .unwrap();
    assert_not_foreign(
        &asked,
        got.document.as_ref(),
        "DiskCacheManager::check_object_expiration_with_document",
    );
    assert!(
        !matches!(
            got.verdict,
            crate::cache_types::ObjectExpirationResult::Fresh
        ),
        "the other key's document must not make this key fresh: {:?}",
        got.verdict
    );
}

#[tokio::test]
async fn expiration_check_of_the_long_key_never_judges_the_short_keys_document() {
    expiration_check_case(short_key(), long_key()).await;
}

#[tokio::test]
async fn expiration_check_of_the_short_key_never_judges_the_long_keys_document() {
    expiration_check_case(long_key(), short_key()).await;
}

/// Store a HEAD for `seeded`, then look up `asked`'s HEAD.
async fn head_lookup_case(seeded: String, asked: String) {
    let f = fixture().await;
    let witness = f.cache.capture_fill_witness(&seeded).await;
    f.cache
        .store_head_cache_entry_unified_witnessed(
            &seeded,
            headers("\"seeded\"", LAST_MODIFIED, 4096),
            legacy_metadata("\"seeded\"", LAST_MODIFIED, 4096),
            witness,
        )
        .await
        .unwrap();
    let own = f
        .cache
        .get_head_cache_entry_unified(&seeded, TTL)
        .await
        .unwrap();
    assert!(
        own.is_some(),
        "CONTROL: the seeded key's HEAD must be a hit"
    );
    let got = f
        .cache
        .get_head_cache_entry_unified(&asked, TTL)
        .await
        .unwrap();
    assert!(
        got.is_none(),
        "a HEAD of {} was answered from the document stored for {}: {:?}",
        asked,
        seeded,
        got.map(|e| (e.metadata.etag, e.metadata.content_length))
    );
}

#[tokio::test]
async fn head_lookup_of_the_long_key_never_answers_from_the_short_keys_document() {
    head_lookup_case(short_key(), long_key()).await;
}

#[tokio::test]
async fn head_lookup_of_the_short_key_never_answers_from_the_long_keys_document() {
    head_lookup_case(long_key(), short_key()).await;
}

/// Seed the short key as a whole object under `seeded_etag`, then store a HEAD of the long key
/// and read what the shared `.meta` holds.
async fn head_store_case(
    seeded_etag: &str,
    head_etag: &str,
    head_last_modified: &str,
    head_len: u64,
) {
    let f = fixture().await;
    f.seed_full(&short_key(), b"seeded-object-bytes", seeded_etag)
        .await;
    let before = f.shared_document().expect("PRECONDITION: the seeded .meta");
    assert_eq!(before.cache_key, short_key());
    assert!(
        !before.ranges.is_empty(),
        "PRECONDITION: the seeded document lists its bytes"
    );
    let witness = f.cache.capture_fill_witness(&long_key()).await;
    f.cache
        .store_head_cache_entry_unified_witnessed(
            &long_key(),
            headers(head_etag, head_last_modified, head_len),
            legacy_metadata(head_etag, head_last_modified, head_len),
            witness,
        )
        .await
        .unwrap();
    if let Some(doc) = f.shared_document().filter(|d| d.cache_key == short_key()) {
        assert_eq!(
            (
                doc.object_metadata.etag.as_str(),
                doc.object_metadata.content_length
            ),
            (seeded_etag, before.object_metadata.content_length),
            "a HEAD of {} merged its headers into the document stored for {} \
             (seeded ETag {:?})",
            long_key(),
            short_key(),
            seeded_etag
        );
    }
}

#[tokio::test]
async fn head_store_of_one_key_never_merges_into_the_other_keys_document() {
    // The ETags differ and the HEAD's Last-Modified is later, so it is not taken for an older
    // version.
    head_store_case("\"seeded\"", "\"asked\"", LATER_LAST_MODIFIED, 777).await;
}

#[tokio::test]
async fn head_store_never_merges_into_another_keys_document_that_has_no_etag() {
    // The seeded document carries no ETag (an origin that sends none) and the HEAD names an
    // equal length, so the merge's change test sees no change.
    head_store_case("", "\"asked\"", LAST_MODIFIED, 19).await;
}

/// Fold a range of `seeded`, then a range of `folded` under the same `etag`, and read the
/// shared `.meta`. Equal ETags are two objects of equal content on Amazon S3; an empty ETag is
/// an origin that sends none. The other-version partition passes both.
async fn consolidation_case(etag: &str, seeded: String, folded: String) {
    let mut f = fixture().await;
    f.seed_range(&seeded, 0, 99, etag, 1000).await;
    let before = f.shared_document().expect("PRECONDITION: the seeded .meta");
    assert_eq!(before.cache_key, seeded);
    assert!(
        before.ranges.iter().any(|r| r.start == 0 && r.end == 99),
        "PRECONDITION: the seeded document lists 0-99"
    );
    f.seed_range(&folded, 200, 299, etag, 1000).await;
    let after = f.shared_document().expect("a .meta at the shared path");
    if after.cache_key == seeded {
        assert!(
            !after.ranges.iter().any(|r| r.start == 200 && r.end == 299),
            "{folded}'s fill of 200-299 was folded onto the document stored for \
             {seeded} (ETag {etag:?}); its readers would get {folded}'s bytes"
        );
    } else {
        assert_eq!(after.cache_key, folded);
        assert!(
            !after.ranges.iter().any(|r| r.start == 0 && r.end == 99),
            "{seeded}'s range 0-99 was carried into {folded}'s document (ETag {etag:?})"
        );
    }
}

#[tokio::test]
async fn consolidation_never_folds_the_long_keys_fill_onto_the_short_keys_document() {
    consolidation_case("\"same-content\"", short_key(), long_key()).await;
}

#[tokio::test]
async fn consolidation_never_folds_the_short_keys_fill_onto_the_long_keys_document() {
    consolidation_case("\"same-content\"", long_key(), short_key()).await;
}

#[tokio::test]
async fn consolidation_without_etags_never_folds_the_long_keys_fill_onto_the_short_keys_document() {
    consolidation_case("", short_key(), long_key()).await;
}

#[tokio::test]
async fn consolidation_without_etags_never_folds_the_short_keys_fill_onto_the_long_keys_document() {
    consolidation_case("", long_key(), short_key()).await;
}

/// Seed `seeded`, then ask which version `asked`'s `.meta` publishes now through
/// `CacheManager::published_etag_now`, the origin-answer step's unlocked re-read. The answer
/// step compares that ETag with S3's, so another key's ETag here would judge `asked` by it.
async fn published_etag_case(seeded: String, asked: String) {
    let f = fixture().await;
    f.seed_full(&seeded, b"seeded-object-bytes", "\"seeded\"")
        .await;
    assert_eq!(
        f.cache.published_etag_now(&seeded).await,
        Ok(Some("\"seeded\"".to_string())),
        "CONTROL: the seeded key's own document must name its version"
    );
    let got = f.cache.published_etag_now(&asked).await;
    assert_eq!(
        got,
        Ok(None),
        "CacheManager::published_etag_now: {asked}'s path named the version of the document \
         stored for {seeded}"
    );
}

#[tokio::test]
async fn published_etag_of_the_long_key_never_names_the_short_keys_version() {
    published_etag_case(short_key(), long_key()).await;
}

#[tokio::test]
async fn published_etag_of_the_short_key_never_names_the_long_keys_version() {
    published_etag_case(long_key(), short_key()).await;
}

/// Seed `seeded`, then publish-check a fill of `asked` under another ETag through
/// `CacheManager::remove_other_cached_version_locked`. Another key's document is no version of
/// `asked`: nothing is removed, and the seeded document stays.
async fn remove_other_version_case(seeded: String, asked: String) {
    let f = fixture().await;
    f.seed_full(&seeded, b"seeded-object-bytes", "\"seeded\"")
        .await;
    let lock = f
        .cache
        .metadata_lock_manager()
        .acquire_lock(&asked)
        .await
        .unwrap();
    let removed = f
        .cache
        .remove_other_cached_version_locked(&asked, "\"asked\"", &lock)
        .await;
    crate::metadata_lock_manager::release_off_worker(lock).await;
    assert_eq!(
        removed, None,
        "CacheManager::remove_other_cached_version_locked: a fill of {asked} took the document \
         stored for {seeded} for another version of {asked} and removed it"
    );
    assert_eq!(
        f.shared_document().map(|d| d.cache_key),
        Some(seeded.clone()),
        "the seeded key's document must be left in place"
    );
    // Control: a fill of the seeded key itself under another ETag finds its own document to be
    // another version, so the read reaches the comparison the guard sits in front of.
    let lock = f
        .cache
        .metadata_lock_manager()
        .acquire_lock(&seeded)
        .await
        .unwrap();
    let own = f
        .cache
        .remove_other_cached_version_locked(&seeded, "\"asked\"", &lock)
        .await;
    crate::metadata_lock_manager::release_off_worker(lock).await;
    assert!(
        own.is_some(),
        "CONTROL: a fill of the seeded key under another ETag must find its document another \
         version"
    );
}

#[tokio::test]
async fn a_fill_of_the_long_key_never_removes_the_short_keys_document_as_another_version() {
    remove_other_version_case(short_key(), long_key()).await;
}

#[tokio::test]
async fn a_fill_of_the_short_key_never_removes_the_long_keys_document_as_another_version() {
    remove_other_version_case(long_key(), short_key()).await;
}

/// Seed `seeded` (a read-path object, so not staged), then assess a write-ledger candidate of
/// `asked` through `write_ledger::assess_staged_candidate`. Another key's document is no
/// document of `asked`'s: `MetadataAbsent`, never the seeded document's `Graduated`.
async fn staged_candidate_case(seeded: String, asked: String) {
    use crate::write_ledger::{assess_staged_candidate, StagedCandidate, StagedCandidateVerdict};
    let f = fixture().await;
    f.seed_full(&seeded, b"seeded-object-bytes", "\"seeded\"")
        .await;
    let candidate = |key: &str| StagedCandidate {
        cache_key: key.to_string(),
        oldest_entry_at: SystemTime::now(),
        newest_entry_at: SystemTime::now(),
        estimated_bytes: 0,
        identities: Vec::new(),
    };
    let own = assess_staged_candidate(f._dir.path(), &candidate(&seeded)).await;
    assert_eq!(
        own.verdict,
        StagedCandidateVerdict::Graduated,
        "CONTROL: the seeded key's candidate must be judged against its own document"
    );
    let got = assess_staged_candidate(f._dir.path(), &candidate(&asked)).await;
    assert_eq!(
        got.verdict,
        StagedCandidateVerdict::MetadataAbsent,
        "write_ledger::assess_staged_candidate: {asked}'s candidate was judged against the \
         document stored for {seeded}"
    );
}

#[tokio::test]
async fn a_staged_candidate_of_the_long_key_is_never_judged_by_the_short_keys_document() {
    staged_candidate_case(short_key(), long_key()).await;
}

#[tokio::test]
async fn a_staged_candidate_of_the_short_key_is_never_judged_by_the_long_keys_document() {
    staged_candidate_case(long_key(), short_key()).await;
}
