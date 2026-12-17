//! A range listing marked `unservable` stays unservable through a fold, and through damage to its
//! own key, when `cache.trust_unverified_ranges` is on.
//!
//! With the override on, an identity-less listing is served as 3.0.0 served every listing, so the
//! `unservable` mark is the only thing keeping an extent whose bytes may belong to another object
//! version out of a response. Two ways to lose it are reachable on 3.0.7:
//!
//! - `resolve_conflicts` replaces any listing at an extent with a newer journal `Add` for the
//!   same extent, before `apply_journal_entries` can apply its rule that a marked listing is not
//!   replaced. An `Add` with no file identity is what a 2.x writer journals.
//! - a flip in the `"unservable"` key of the `.meta` reads as the key absent, which is `false`.
//!   The sweep in `src/cache_types.rs` shows that is harmless at the default setting, where the
//!   identity check refuses the extent anyway; with the override on, nothing else does.
//!
//! The override is process-global (`set_trust_unverified_ranges`); the gate runs every test in
//! its own process, so it reaches no other test. Each fold here is followed by the journal cleanup
//! the production consolidation cycle runs in the same pass, so a folded `Add` does not stay in
//! the journal and reach a lookup through the journal fallback.
#[path = "common/common.rs"]
mod common;

use std::collections::HashMap;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, SystemTime};

use common::expired_fixture::{Fixture, SeedSpec, StoredExpiry};
use s3_proxy::cache_types::{ObjectMetadata, RangeLookupPurpose, RangeSpec, UploadState};
use s3_proxy::compression::CompressionAlgorithm;
use s3_proxy::config::Config;
use s3_proxy::journal_manager::{JournalEntry, JournalManager, JournalOperation};

const MIB: u64 = 1024 * 1024;
const OBJECT_LEN: u64 = 16 * MIB;
const ETAG: &str = "\"c0c0c0c0c0c0c0c0c0c0c0c0c0c0c0c0\"";
const OTHER_ETAG: &str = "\"d1d1d1d1d1d1d1d1d1d1d1d1d1d1d1d1\"";
const LAST_MODIFIED: &str = "Wed, 21 Oct 2015 07:28:00 GMT";
/// Above 0, so the offset-0 rule does not refuse the listing for another reason.
const OFF: u64 = 4 * MIB;
const END: u64 = OFF + MIB - 1;
const TEST_BOUND: Duration = Duration::from_secs(90);

fn config() -> Arc<Config> {
    let mut config = Config::default();
    config.cache.download_coordination.enabled = false;
    config.cache.get_ttl = Duration::from_secs(3600);
    config.cache.trust_unverified_ranges = true;
    s3_proxy::disk_cache::set_trust_unverified_ranges(true);
    Arc::new(config)
}

/// A directory made read-only so no file in it can be unlinked, restored on drop. The
/// consolidator's unlink of a `.bin` then fails with `EACCES`, the failure that makes it keep an
/// extent listed and mark it.
struct UnlinkDenied(PathBuf);

impl UnlinkDenied {
    fn new(dir: &Path) -> Self {
        std::fs::set_permissions(dir, std::fs::Permissions::from_mode(0o555)).expect("chmod");
        let probe = dir.join(".unlink-probe");
        if std::fs::File::create(&probe).is_ok() {
            let _ = std::fs::set_permissions(dir, std::fs::Permissions::from_mode(0o755));
            let _ = std::fs::remove_file(&probe);
            panic!(
                "FIXTURE CANNOT DENY AN UNLINK: a file was created in a 0555 directory, so this \
                 process ignores directory permissions (running as root?). The verdict of the \
                 test would be UNKNOWN."
            );
        }
        Self(dir.to_path_buf())
    }
}

impl Drop for UnlinkDenied {
    fn drop(&mut self) {
        let _ = std::fs::set_permissions(&self.0, std::fs::Permissions::from_mode(0o755));
    }
}

/// An identity-less listing at `OFF..=END` in a fresh key's `.meta`, as a 2.x writer leaves it,
/// optionally already marked `unservable`. Returns the listing's `file_path`.
async fn seed_listing(fixture: &Fixture, key: &str, marked: bool, created_age: Duration) -> String {
    fixture.seed(
        key,
        &SeedSpec {
            extents: vec![(OFF, END)],
            etag: ETAG.to_string(),
            last_modified: LAST_MODIFIED.to_string(),
            content_length: OBJECT_LEN,
            stored_expiry: StoredExpiry::Fresh,
            created_age,
            is_write_cached: Some(false),
        },
    );
    // The consolidator finds a fill's file at the sharded path the key names, so the seeded `.bin`
    // moves there and the listing names it, as a fill written by the proxy does.
    let ranges_dir = fixture.cache_manager.get_cache_dir().join("ranges");
    let sharded =
        s3_proxy::disk_cache::get_sharded_path(&ranges_dir, key, &format!("_{OFF}-{END}.bin"))
            .expect("the sharded path");
    std::fs::create_dir_all(sharded.parent().expect("parent")).expect("mkdir");
    std::fs::rename(fixture.bin_path(key, OFF, END), &sharded).expect("move the .bin");
    let relative = sharded
        .strip_prefix(&ranges_dir)
        .expect("under ranges/")
        .to_string_lossy()
        .into_owned();
    edit_listing(fixture, key, |range| {
        range.insert("file_path".to_string(), serde_json::json!(relative));
        range.remove("file_identity");
        if marked {
            range.insert("unservable".to_string(), serde_json::json!(true));
        }
    })
    .await;
    fixture
        .read_meta(key)
        .expect("the key is listed")
        .ranges
        .first()
        .expect("one listing")
        .file_path
        .clone()
}

/// Rewrite the first listing of `key`'s `.meta` as JSON, and drop the metadata cache.
async fn edit_listing(
    fixture: &Fixture,
    key: &str,
    edit: impl FnOnce(&mut serde_json::Map<String, serde_json::Value>),
) {
    let path = fixture.meta_path(key);
    let mut doc: serde_json::Value =
        serde_json::from_str(&std::fs::read_to_string(&path).expect("the .meta")).unwrap();
    edit(
        doc["ranges"][0]
            .as_object_mut()
            .expect("the first listing is an object"),
    );
    std::fs::write(&path, serde_json::to_vec(&doc).unwrap()).unwrap();
    fixture.invalidate_metadata_cache(key).await;
}

/// A journal `Add` for the listing's extent, newer than it, as a 2.x writer journals one: no file
/// identity and no version witness. It names the listing's own `.bin`.
async fn journal_an_identity_less_add(fixture: &Fixture, key: &str, file_path: &str, etag: &str) {
    let now = SystemTime::now();
    let size = std::fs::metadata(
        fixture
            .cache_manager
            .get_cache_dir()
            .join("ranges")
            .join(file_path),
    )
    .expect("the listing's .bin")
    .len();
    let entry = JournalEntry {
        timestamp: now,
        instance_id: "peer-2x".to_string(),
        cache_key: key.to_string(),
        range_spec: RangeSpec {
            start: OFF,
            end: END,
            file_path: file_path.to_string(),
            compression_algorithm: CompressionAlgorithm::None,
            compressed_size: size,
            uncompressed_size: size,
            created_at: now,
            last_accessed: now,
            access_count: 1,
            staged: None,
            unservable: false,
            file_identity: None,
        },
        operation: JournalOperation::Add,
        range_file_path: file_path.to_string(),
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

/// One fold of `key`, then the removal of the folded entries from the journal, as the production
/// consolidation cycle does in the same pass (`consolidate_object` removes nothing itself).
async fn consolidate(fixture: &Fixture, key: &str) {
    let consolidator = fixture
        .cache_manager
        .get_journal_consolidator()
        .await
        .expect("journal consolidator must be configured");
    let result = consolidator
        .consolidate_object(key)
        .await
        .expect("consolidation");
    assert!(result.success, "consolidation failed: {result:?}");
    assert_eq!(
        result.consolidated_entries.len(),
        result.entries_processed,
        "FIXTURE: the fold left a processed journal line out of its consolidated entries, so the \
         cleanup below would leave it in the journal: {result:?}"
    );
    consolidator
        .cleanup_consolidated_entries(&result.consolidated_entries, &HashMap::new())
        .await
        .expect("remove the folded entries from the journal");
    fixture.invalidate_metadata_cache(key).await;
}

/// The extents of `key` a read would serve: those the range lookup returns for `purpose` and
/// whose file `load_range_data` then reads (it refuses a file whose identity does not match).
async fn servable_extents(
    fixture: &Fixture,
    key: &str,
    purpose: RangeLookupPurpose,
) -> Vec<(u64, u64)> {
    let disk = fixture.disk_cache_manager.read().await;
    let found = disk
        .find_cached_ranges(key, OFF, END, None, purpose)
        .await
        .expect("lookup");
    let mut served = Vec::new();
    for range in &found.ranges {
        if disk.load_range_data(range).await.is_ok() {
            served.push((range.start, range.end));
        }
    }
    served
}

fn listing_is_marked(fixture: &Fixture, key: &str) -> Option<bool> {
    fixture.read_meta(key).and_then(|m| {
        m.ranges
            .iter()
            .find(|r| r.start == OFF)
            .map(|r| r.unservable)
    })
}

/// Control: with the override on, an identity-less listing that is not marked is served, so
/// `servable_extents` can see a servable extent and the tests below do not pass vacuously.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn control_an_unmarked_identity_less_listing_is_served_with_the_override_on() {
    tokio::time::timeout(TEST_BOUND, async {
        let fixture = Fixture::new(config()).await;
        let key = "test-bucket/unservable-control.bin";
        seed_listing(&fixture, key, false, Duration::from_secs(10)).await;
        assert_eq!(
            servable_extents(&fixture, key, RangeLookupPurpose::FreshServe).await,
            vec![(OFF, END)],
            "CONTROL: the identity-less listing is not served with the override on, so the \
             read predicate cannot see a servable extent"
        );
        let marked = seed_listing(
            &fixture,
            "test-bucket/unservable-control-marked.bin",
            true,
            Duration::from_secs(10),
        )
        .await;
        assert!(!marked.is_empty());
        assert_eq!(
            servable_extents(
                &fixture,
                "test-bucket/unservable-control-marked.bin",
                RangeLookupPurpose::FreshServe
            )
            .await,
            Vec::<(u64, u64)>::new(),
            "CONTROL: a listing marked unservable is served"
        );
    })
    .await
    .expect("the case must finish inside its bound");
}

/// Path C: a listing marked `unservable`, with no file identity, and a newer same-version journal
/// `Add` for the extent that also records no identity. The fold must keep the mark, and a read of
/// the extent must miss. The `.bin` directory is read-only so the consolidator cannot unlink the
/// file and unlist the extent, which would end the case for another reason.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_marked_listing_is_not_replaced_by_a_newer_identity_less_add() {
    tokio::time::timeout(TEST_BOUND, async {
        let fixture = Fixture::new(config()).await;
        let key = "test-bucket/unservable-resolve.bin";
        let file_path = seed_listing(&fixture, key, true, Duration::from_secs(10)).await;
        journal_an_identity_less_add(&fixture, key, &file_path, ETAG).await;
        let bin_dir = fixture
            .cache_manager
            .get_cache_dir()
            .join("ranges")
            .join(&file_path)
            .parent()
            .expect("the .bin's directory")
            .to_path_buf();
        let denied = UnlinkDenied::new(&bin_dir);
        consolidate(&fixture, key).await;
        drop(denied);
        let marked = listing_is_marked(&fixture, key);
        assert_eq!(
            marked,
            Some(true),
            "THE FOLD REPLACED A LISTING MARKED unservable WITH A NEWER IDENTITY-LESS Add: \
             listing still marked = {marked:?}"
        );
        let served = servable_extents(&fixture, key, RangeLookupPurpose::FreshServe).await;
        assert!(
            served.is_empty(),
            "WITH cache.trust_unverified_ranges ON, A READ OF AN EXTENT LISTED unservable WAS \
             SERVED: extents a read serves = {served:?}"
        );
    })
    .await
    .expect("the case must finish inside its bound");
}

/// A flip in the `"unservable"` key, with the override on: a fold marks an identity-less listing `unservable`
/// when another version's fill arrives and the unlink fails (the real marking site). A bit flip
/// in the `"unservable"` key then reads as the key absent. A read of the extent must still miss.
/// At the default setting it does, through the identity check; with the override on nothing
/// refuses a listing that records no identity, so the mark must travel with an identity no file
/// can match.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_marked_extent_still_misses_when_its_unservable_key_is_lost() {
    tokio::time::timeout(TEST_BOUND, async {
        let fixture = Fixture::new(config()).await;
        let key = "test-bucket/unservable-flip.bin";
        let file_path = seed_listing(&fixture, key, false, Duration::from_secs(10)).await;
        journal_an_identity_less_add(&fixture, key, &file_path, OTHER_ETAG).await;
        let bin_dir = fixture
            .cache_manager
            .get_cache_dir()
            .join("ranges")
            .join(&file_path)
            .parent()
            .expect("the .bin's directory")
            .to_path_buf();
        let denied = UnlinkDenied::new(&bin_dir);
        consolidate(&fixture, key).await;
        drop(denied);
        assert_eq!(
            listing_is_marked(&fixture, key),
            Some(true),
            "PRECONDITION: the fold of another version's fill, with the unlink denied, marks the \
             listing unservable"
        );
        // The flip: the document as it reads when the key's name is damaged.
        edit_listing(&fixture, key, |range| {
            range.remove("unservable");
        })
        .await;
        assert_eq!(
            listing_is_marked(&fixture, key),
            Some(false),
            "PRECONDITION: the key reads as absent"
        );
        // The document was expired by the fold; a revalidation candidate still names the extent.
        let served = servable_extents(&fixture, key, RangeLookupPurpose::RevalidationCandidate).await;
        assert!(
            served.is_empty(),
            "A MARKED EXTENT WHOSE unservable KEY WAS LOST IS READ WITH cache.trust_unverified_ranges \
             ON: extents a read serves = {served:?}"
        );
    })
    .await
    .expect("the case must finish inside its bound");
}
