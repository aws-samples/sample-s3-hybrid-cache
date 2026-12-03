//! Property: no cache key, bucket, uploadId or range can name a path outside the cache root.
//!
//! The bucket and object key come from the client's request, and the uploadId from S3 via the
//! client. Every `.meta`, `.bin` and multipart directory path is built from them by
//! `DiskCacheManager::get_new_metadata_file_path`, `DiskCacheManager::get_new_range_file_path`
//! and `mpu_upload_dir`. For arbitrary inputs, including `..`, `/`, `\`, NUL, control characters
//! and keys far past the 200-byte hashing threshold, each path must stay under its subtree of the
//! cache root after lexical normalisation, and its file name must fit one directory entry.
//! `parse_cache_key` must reject a key or split it so that `bucket/object` re-forms the key.
use quickcheck::{Arbitrary, Gen, QuickCheck, TestResult};
use s3_proxy::disk_cache::{parse_cache_key, DiskCacheManager};
use s3_proxy::signed_put_handler::mpu_upload_dir;
use std::path::{Component, Path, PathBuf};

/// The longest file name one directory entry can hold on Linux (`NAME_MAX`).
const NAME_MAX: usize = 255;

/// Fragments chosen to reach the cases a uniform random string almost never contains.
const FRAGMENTS: &[&str] = &[
    "..", ".", "/", "//", "\\", "\0", "\n", "\r", "\t", "\u{7f}", "\u{1}", "%", "%2F", "%2e%2e",
    ":", ":range:", ":part:", "a", "bucket", "key.txt", " ", "~", "*", "?", "\"", "<", ">", "|",
    "é", "日本", "\u{202e}", "\u{feff}", "-", "_",
];

/// A string assembled from [`FRAGMENTS`] and arbitrary characters, sometimes very long.
#[derive(Clone, Debug)]
struct HostileString(String);

impl Arbitrary for HostileString {
    fn arbitrary(g: &mut Gen) -> Self {
        let mut s = String::new();
        let pieces = usize::arbitrary(g) % 12;
        for _ in 0..pieces {
            if bool::arbitrary(g) {
                s.push_str(g.choose(FRAGMENTS).expect("fragments"));
            } else {
                s.push(char::arbitrary(g));
            }
        }
        if u8::arbitrary(g) % 8 == 0 {
            let repeat = 1 + usize::arbitrary(g) % 400;
            s = s.repeat(repeat.max(1));
        }
        HostileString(s)
    }
    fn shrink(&self) -> Box<dyn Iterator<Item = Self>> {
        Box::new(self.0.shrink().map(HostileString))
    }
}

/// Resolve `.` and `..` without touching the filesystem; `None` if `..` climbs above the start.
fn normalise(path: &Path) -> Option<PathBuf> {
    let mut out: Vec<Component> = Vec::new();
    for component in path.components() {
        match component {
            Component::CurDir => {}
            Component::ParentDir => match out.last() {
                Some(Component::Normal(_)) => {
                    out.pop();
                }
                _ => return None,
            },
            other => out.push(other),
        }
    }
    Some(out.iter().collect())
}

/// `path` lies strictly inside `root` after normalisation, and its file name fits `NAME_MAX`.
fn check_under(root: &Path, path: &Path, what: &str) -> Result<(), String> {
    let normalised = normalise(path).ok_or_else(|| format!("{what} {path:?} climbs above /"))?;
    if !normalised.starts_with(root) || normalised == root {
        return Err(format!(
            "{what} {path:?} normalises to {normalised:?}, outside {root:?}"
        ));
    }
    let name = path
        .file_name()
        .ok_or_else(|| format!("{what} {path:?} has no file name"))?;
    if name.len() > NAME_MAX {
        return Err(format!(
            "{what} {path:?} has a {}-byte file name, over NAME_MAX {NAME_MAX}",
            name.len()
        ));
    }
    Ok(())
}

/// For a cache key `parse_cache_key` accepts, the path also stays under its own bucket's
/// directory (`{tree}/{bucket}/`), not only under the subtree. A path that climbs out of the
/// bucket into a sibling, such as `metadata/_journals/`, is still under `metadata/`.
fn check_in_bucket(
    tree_root: &Path,
    cache_key: &str,
    path: &Path,
    what: &str,
) -> Result<(), String> {
    if let Ok((bucket, _)) = parse_cache_key(cache_key) {
        check_under(&tree_root.join(bucket), path, what)?;
    }
    Ok(())
}

fn cache_root() -> PathBuf {
    PathBuf::from("/srv/cache-root")
}

fn manager() -> DiskCacheManager {
    DiskCacheManager::new(cache_root(), false, 0, true, 1024 * 1024)
}

/// The cache key forms the request path produces: `bucket/key`, `/bucket/key`, with a range or
/// part suffix, and keys with no bucket separator at all.
fn cache_keys(bucket: &str, key: &str, leading_slash: bool, suffix: u8) -> Vec<String> {
    let base = if leading_slash {
        format!("/{bucket}/{key}")
    } else {
        format!("{bucket}/{key}")
    };
    let mut keys = vec![base.clone(), format!("{bucket}{key}")];
    match suffix % 3 {
        0 => keys.push(format!("{base}:range:0-1023")),
        1 => keys.push(format!("{base}:part:7")),
        _ => {}
    }
    keys
}

fn paths_stay_under_the_cache_root(
    bucket: HostileString,
    key: HostileString,
    upload_id: HostileString,
    start: u64,
    end: u64,
    leading_slash: bool,
    suffix: u8,
) -> TestResult {
    let manager = manager();
    let root = cache_root();
    for cache_key in cache_keys(&bucket.0, &key.0, leading_slash, suffix) {
        let meta = manager.get_new_metadata_file_path(&cache_key);
        if let Err(e) = check_under(&root.join("metadata"), &meta, "metadata path").and_then(|()| {
            check_in_bucket(&root.join("metadata"), &cache_key, &meta, "metadata path")
        }) {
            return TestResult::error(format!("cache key {cache_key:?}: {e}"));
        }
        let range = manager.get_new_range_file_path(&cache_key, start, end);
        if let Err(e) = check_under(&root.join("ranges"), &range, "range path")
            .and_then(|()| check_in_bucket(&root.join("ranges"), &cache_key, &range, "range path"))
        {
            return TestResult::error(format!("cache key {cache_key:?}: {e}"));
        }
    }
    let upload = mpu_upload_dir(&root, &upload_id.0);
    if let Err(e) = check_under(&root.join("mpus_in_progress"), &upload, "upload directory") {
        return TestResult::error(format!("uploadId {:?}: {e}", upload_id.0));
    }
    TestResult::passed()
}

#[test]
fn cache_paths_stay_under_the_cache_root_for_any_input() {
    QuickCheck::new().tests(2000).gen(Gen::new(64)).quickcheck(
        paths_stay_under_the_cache_root
            as fn(HostileString, HostileString, HostileString, u64, u64, bool, u8) -> TestResult,
    );
}

/// The traversal shapes, checked every run rather than left to the generator.
#[test]
fn cache_paths_stay_under_the_cache_root_for_traversal_shapes() {
    let manager = manager();
    let root = cache_root();
    let shapes = [
        "../../etc/passwd",
        "/../etc/passwd",
        "..",
        "../",
        "./..",
        "bucket/..",
        "bucket/../../x",
        "bucket/..\\..\\x",
        "..\\..\\x",
        "bucket/\0/x",
        "%2e%2e/%2e%2e/x",
        "bucket/../../../_journals/x",
        "bucket/../../../_shard_state/x",
        "bucket/../../../../etc/x",
        "bucket/..%2f..%2f..%2f_journals/x",
        "",
        "/",
    ];
    for cache_key in shapes {
        let meta = manager.get_new_metadata_file_path(cache_key);
        check_under(&root.join("metadata"), &meta, "metadata path")
            .and_then(|()| {
                check_in_bucket(&root.join("metadata"), cache_key, &meta, "metadata path")
            })
            .unwrap_or_else(|e| panic!("cache key {cache_key:?}: {e}"));
        let range = manager.get_new_range_file_path(cache_key, 0, u64::MAX);
        check_under(&root.join("ranges"), &range, "range path")
            .and_then(|()| check_in_bucket(&root.join("ranges"), cache_key, &range, "range path"))
            .unwrap_or_else(|e| panic!("cache key {cache_key:?}: {e}"));
    }
    let long = "a/".repeat(5000);
    check_under(
        &root.join("metadata"),
        &manager.get_new_metadata_file_path(&format!("bucket/{long}")),
        "metadata path",
    )
    .unwrap_or_else(|e| panic!("long key: {e}"));
}

fn parse_rejects_or_round_trips(
    bucket: HostileString,
    key: HostileString,
    slash: bool,
) -> TestResult {
    for cache_key in cache_keys(&bucket.0, &key.0, slash, 2) {
        let Ok((b, k)) = parse_cache_key(&cache_key) else {
            continue;
        };
        let unprefixed = cache_key.strip_prefix('/').unwrap_or(&cache_key);
        if format!("{b}/{k}") != unprefixed {
            return TestResult::error(format!(
                "{cache_key:?} parsed to ({b:?}, {k:?}), which does not re-form it"
            ));
        }
        if b.is_empty()
            || b == "."
            || b == ".."
            || b.bytes()
                .any(|c| c == b'/' || c == b'\\' || c < 0x20 || c == 0x7f)
        {
            return TestResult::error(format!("{cache_key:?} accepted an unsafe bucket {b:?}"));
        }
        if k.is_empty() {
            return TestResult::error(format!("{cache_key:?} accepted an empty object key"));
        }
    }
    TestResult::passed()
}

#[test]
fn parse_cache_key_rejects_or_round_trips_any_input() {
    QuickCheck::new().tests(2000).gen(Gen::new(64)).quickcheck(
        parse_rejects_or_round_trips as fn(HostileString, HostileString, bool) -> TestResult,
    );
}
