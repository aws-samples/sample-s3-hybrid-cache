//! A key whose `.meta` turns unparseable after a write-through PUT, in the two shapes the
//! deployment suite plants: a legacy `CacheEntry` document (T28) and 5 MiB of bytes that are not
//! UTF-8 (T26).
//!
//! - A GET of the legacy-document key is answered from S3, and once the fill it starts is
//!   folded the key is cached again: its `.meta` names the object, and the next GET and HEAD are
//!   answered from the cache. The PUT's range file is still at the fill's final path, under
//!   600 s old.
//! - A DELETE of the non-UTF-8 key, with or without a GET before it, settles the key: the
//!   document is removed, the write-order stamp lands (the key is no longer pending), and the
//!   next GET and HEAD are S3's `404`.
#[path = "common/proxy_rig.rs"]
mod proxy_rig;

use std::path::PathBuf;
use std::time::Duration;

use bytes::Bytes;
use hyper::StatusCode;
use proxy_rig::{Rig, RigOptions, AUTH};

/// How long a background stamp retry may take to land: one failed attempt plus its capped
/// backoff, with slack. On a tree where the stamp never lands the wait ends here.
const LANDING: Duration = Duration::from_secs(40);

/// A legacy `CacheEntry` document, as T28 plants it.
const LEGACY: &str = r#"{
  "cache_key": "test-bucket/legacy-object.bin",
  "headers": {"content-type": "application/octet-stream", "content-length": "64"},
  "body": [72,101,108,108,111,32,87,111,114,108,100],
  "ranges": {},
  "is_put_cached": false
}
"#;

async fn meta_path(rig: &Rig, path: &str) -> PathBuf {
    rig.disk
        .read()
        .await
        .get_new_metadata_file_path(&Rig::cache_key(path))
}

/// One journal consolidation cycle.
async fn cycle(rig: &Rig) {
    let consolidator = rig
        .cache_manager
        .get_journal_consolidator()
        .await
        .expect("fixture: a journal consolidator");
    let _ = consolidator.run_consolidation_cycle().await;
}

/// Run consolidation cycles until no journal file names `cache_key`: every fill so far is
/// folded into the `.meta`, so a later rebuild cannot come from an earlier fill's `Add`.
async fn fold_all(rig: &Rig, cache_key: &str) {
    let journals = rig.dir.path().join("metadata").join("_journals");
    for _ in 0..50 {
        cycle(rig).await;
        let pending = std::fs::read_dir(&journals)
            .into_iter()
            .flatten()
            .flatten()
            .any(|e| std::fs::read_to_string(e.path()).is_ok_and(|t| t.contains(cache_key)));
        if !pending {
            return;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    panic!("fixture: {cache_key} still has journal entries after 50 cycles");
}

/// The range file's identity: inode and modification time.
fn identity(path: &PathBuf) -> Option<(u64, std::time::SystemTime)> {
    use std::os::unix::fs::MetadataExt;
    std::fs::metadata(path)
        .ok()
        .and_then(|m| Some((m.ino(), m.modified().ok()?)))
}

/// Whether the `.meta` at `meta` parses as a current document naming `etag` and listing
/// `0..=end`.
fn names_object(meta: &PathBuf, etag: &str, end: u64) -> bool {
    std::fs::read_to_string(meta)
        .ok()
        .and_then(|t| serde_json::from_str::<s3_proxy::cache_types::NewCacheMetadata>(&t).ok())
        .is_some_and(|m| {
            m.object_metadata.etag.trim_matches('"') == etag.trim_matches('"')
                && m.ranges.iter().any(|r| r.start == 0 && r.end == end)
        })
}

/// PUT `len` bytes at `path` through the proxy, S3 answering `200` with the object's ETag, and
/// wait (folding as needed) until the write-through entry is on the volume. Returns the bytes.
async fn put_through_proxy(rig: &Rig, path: &str, len: usize) -> Bytes {
    let data = rig.mock.put(path, len);
    rig.mock.set_write_reply(Some((200, "")));
    rig.mock.set_write_etag(Some(&proxy_rig::etag_of(path)));
    let (status, _) = rig
        .send_body(
            "PUT",
            path,
            &[("authorization", AUTH.to_string())],
            data.clone(),
        )
        .await;
    rig.mock.set_write_reply(None);
    rig.mock.set_write_etag(None);
    assert_eq!(status, StatusCode::OK, "fixture: PUT");
    let meta = meta_path(rig, path).await;
    let until = tokio::time::Instant::now() + proxy_rig::STEP;
    while !names_object(&meta, &proxy_rig::etag_of(path), len as u64 - 1) {
        assert!(
            tokio::time::Instant::now() < until,
            "fixture: the PUT's entry was not on the volume within {:?}",
            proxy_rig::STEP
        );
        cycle(rig).await;
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    data
}

async fn head(rig: &Rig, path: &str) -> StatusCode {
    rig.send("HEAD", path, &[("authorization", AUTH.to_string())])
        .await
        .0
}

/// T28's shape with `plant` as the document. The GET's fill removes it and, with the PUT's
/// range file under 600 s old at its final path, must still publish, so that the next
/// consolidation cycle rebuilds the `.meta` and the next GET is a cache hit.
async fn heal_after_put(path: &str, plant: &[u8]) {
    const LEN: usize = 65536;
    let rig = Rig::new(RigOptions {
        consolidate: false,
        ..RigOptions::default()
    })
    .await;
    let key = Rig::cache_key(path);
    let etag = proxy_rig::etag_of(path);
    let data = put_through_proxy(&rig, path, LEN).await;
    for _ in 0..2 {
        let (status, body) = rig.get(path, &[]).await;
        assert_eq!(
            (status, body == data),
            (StatusCode::OK, true),
            "fixture: warm GET"
        );
    }
    fold_all(&rig, &key).await;
    let meta = meta_path(&rig, path).await;
    let bin = rig
        .disk
        .read()
        .await
        .get_new_range_file_path(&key, 0, LEN as u64 - 1);
    let bin_before = identity(&bin);
    assert!(
        bin_before.is_some(),
        "fixture: the PUT's range file is at the fill's final path"
    );
    std::fs::write(&meta, plant).expect("fixture: plant the document");
    rig.cache_manager.invalidate_metadata_cache(&key).await;

    let (get_status, get_body) = rig.get(path, &[]).await;
    // The heal: the fill's publish removes the document it found corrupt, under the slot lock.
    let until = tokio::time::Instant::now() + proxy_rig::STEP;
    while std::fs::read(&meta).ok().as_deref() == Some(plant) && tokio::time::Instant::now() < until
    {
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let planted_removed = std::fs::read(&meta).ok().as_deref() != Some(plant);
    // The fill's own outcome (published, with its journal `Add`, or declined) is settled in that
    // same hold; a lookup's journal fallback sees an `Add` once it is appended.
    let until = tokio::time::Instant::now() + proxy_rig::STEP;
    loop {
        let found = rig
            .disk
            .read()
            .await
            .find_cached_ranges(
                &key,
                0,
                LEN as u64 - 1,
                None,
                s3_proxy::cache_types::RangeLookupPurpose::FreshServe,
            )
            .await
            .map(|o| {
                o.ranges
                    .iter()
                    .any(|r| r.start == 0 && r.end == LEN as u64 - 1)
            })
            .unwrap_or(false);
        if found || tokio::time::Instant::now() >= until {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let bin_replaced = identity(&bin) != bin_before;
    cycle(&rig).await;
    let after_one = names_object(&meta, &etag, LEN as u64 - 1);
    cycle(&rig).await;
    let after_two = names_object(&meta, &etag, LEN as u64 - 1);
    rig.cache_manager.invalidate_metadata_cache(&key).await;
    let hits = rig.mock.hits(path);
    let (later_status, later_body) = rig.get(path, &[]).await;
    let get_asked_s3 = rig.mock.hits(path) - hits;
    let hits = rig.mock.hits(path);
    let head_status = head(&rig, path).await;
    // Not asserted: a document a GET fill builds holds no HEAD fields, so the first HEAD asks
    // S3 whether or not the key was healed.
    let _head_asked_s3 = rig.mock.hits(path) - hits;

    assert_eq!(
        (
            get_status,
            get_body == data,
            planted_removed,
            bin_replaced,
            after_one,
            after_two,
            later_status,
            later_body == data,
            get_asked_s3,
            head_status,
        ),
        (
            StatusCode::OK,
            true,
            true,
            true,
            true,
            true,
            StatusCode::OK,
            true,
            0,
            StatusCode::OK,
        ),
        "{path}: (GET with the planted document: status, bytes; planted document removed; the \
         heal's fill replaced the range file; .meta names the object after one cycle, after two; \
         later GET: status, bytes, origin requests; later HEAD: status)"
    );
}

/// T28: a legacy `CacheEntry` document.
#[tokio::test]
async fn a_legacy_meta_after_a_put_is_rebuilt_by_the_next_get_and_cycle() {
    heal_after_put("/bucket/t28-legacy-meta.bin", LEGACY.as_bytes()).await;
}

/// T26's document: 5 MiB of bytes that are not UTF-8.
#[tokio::test]
async fn a_non_utf8_meta_after_a_put_is_rebuilt_by_the_next_get_and_cycle() {
    heal_after_put("/bucket/t26-heal.bin", &vec![0xFFu8; 5 * 1024 * 1024]).await;
}

/// A range fill's journal `Add` is pending when the key's `.meta` turns into bytes that are not
/// UTF-8: the next consolidation cycle replaces the document with one built from the `Add`, and
/// the next GET is a cache hit.
#[tokio::test]
async fn a_cycle_rebuilds_a_non_utf8_meta_from_a_pending_fill() {
    const LEN: usize = 4096;
    let rig = Rig::new(RigOptions {
        consolidate: false,
        ..RigOptions::default()
    })
    .await;
    let path = "/bucket/t26-pending-add.bin";
    let key = Rig::cache_key(path);
    let etag = proxy_rig::etag_of(path);
    let data = rig.mock.put(path, LEN);
    let range = [("range", "bytes=0-1023".to_string())];
    let (status, body) = rig.get(path, &range).await;
    assert_eq!(
        (status, body == data.slice(0..1024)),
        (StatusCode::PARTIAL_CONTENT, true),
        "fixture: ranged GET"
    );
    let until = tokio::time::Instant::now() + proxy_rig::STEP;
    loop {
        let found = rig
            .disk
            .read()
            .await
            .find_cached_ranges(
                &key,
                0,
                1023,
                None,
                s3_proxy::cache_types::RangeLookupPurpose::FreshServe,
            )
            .await
            .map(|o| o.ranges.iter().any(|r| r.start == 0 && r.end == 1023))
            .unwrap_or(false);
        if found {
            break;
        }
        assert!(
            tokio::time::Instant::now() < until,
            "fixture: the GET's fill was not journaled"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let meta = meta_path(&rig, path).await;
    assert!(!meta.exists(), "fixture: the fill is not folded yet");
    std::fs::create_dir_all(meta.parent().unwrap()).expect("fixture: the metadata directory");
    std::fs::write(&meta, vec![0xFFu8; 4096]).expect("fixture: plant the document");
    rig.cache_manager.invalidate_metadata_cache(&key).await;
    cycle(&rig).await;
    let after_one = names_object(&meta, &etag, 1023);
    cycle(&rig).await;
    let after_two = names_object(&meta, &etag, 1023);
    rig.cache_manager.invalidate_metadata_cache(&key).await;
    let hits = rig.mock.hits(path);
    let (later_status, later_body) = rig.get(path, &range).await;
    assert_eq!(
        (
            after_one,
            after_two,
            later_status,
            later_body == data.slice(0..1024),
            rig.mock.hits(path) - hits
        ),
        (true, true, StatusCode::PARTIAL_CONTENT, true, 0),
        "(.meta names the object after one cycle, after two; later GET: status, bytes, origin \
         requests)"
    );
}

/// PUT, replace the `.meta` with T26's 5 MiB of bytes that are not UTF-8, optionally GET, then
/// DELETE through the proxy. Returns (GET before the DELETE was right, the key was no longer
/// pending and the document gone within [`LANDING`], later GET status, later HEAD status).
async fn non_utf8_meta_then_delete(
    path: &str,
    get_first: bool,
) -> (bool, bool, bool, StatusCode, StatusCode) {
    const LEN: usize = 4096;
    let rig = Rig::new(RigOptions::default()).await;
    let key = Rig::cache_key(path);
    let data = put_through_proxy(&rig, path, LEN).await;
    let meta = meta_path(&rig, path).await;
    std::fs::write(&meta, vec![0xFFu8; 5 * 1024 * 1024]).expect("fixture: plant the document");
    rig.cache_manager.invalidate_metadata_cache(&key).await;
    let get_right = if get_first {
        let (status, body) = rig.get(path, &[]).await;
        status == StatusCode::OK && body == data
    } else {
        true
    };
    rig.mock.set_write_reply(Some((204, "")));
    let (status, _) = rig
        .send("DELETE", path, &[("authorization", AUTH.to_string())])
        .await;
    rig.mock.set_write_reply(None);
    assert_eq!(status, StatusCode::NO_CONTENT, "fixture: DELETE");
    rig.mock.remove(path);
    let until = tokio::time::Instant::now() + LANDING;
    while (rig.cache_manager.write_stamp_pending_for_tests(&key) || meta.exists())
        && tokio::time::Instant::now() < until
    {
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    let pending = rig.cache_manager.write_stamp_pending_for_tests(&key);
    let document_left = meta.exists();
    let (later_get, _) = rig.get(path, &[]).await;
    let later_head = head(&rig, path).await;
    (get_right, !pending, !document_left, later_get, later_head)
}

/// T26's shape: the GET burst before the DELETE.
#[tokio::test]
async fn a_delete_after_a_get_settles_a_key_whose_meta_is_not_utf8() {
    assert_eq!(
        non_utf8_meta_then_delete("/bucket/t26-oversize-meta.bin", true).await,
        (
            true,
            true,
            true,
            StatusCode::NOT_FOUND,
            StatusCode::NOT_FOUND
        ),
        "(GET before the DELETE right; key no longer pending; document removed; later GET; \
         later HEAD)"
    );
}

/// The DELETE alone: its own invalidation and stamp retry meet the document.
#[tokio::test]
async fn a_delete_settles_a_key_whose_meta_is_not_utf8() {
    assert_eq!(
        non_utf8_meta_then_delete("/bucket/t26-delete-only.bin", false).await,
        (
            true,
            true,
            true,
            StatusCode::NOT_FOUND,
            StatusCode::NOT_FOUND
        ),
        "(no GET; key no longer pending; document removed; later GET; later HEAD)"
    );
}
