//! A client-chosen bucket name must not name one of the proxy's control directories.
//!
//! `metadata/` holds the proxy's own state beside the buckets: `_journals`, `_shard_state`,
//! `_write_ledger` and `_meta_locks`. Scanners and the work list skip a bucket whose name
//! starts with `_` on the assumption that an S3 bucket name cannot, but
//! `disk_cache::validate_bucket_segment` accepts such a name, so a request for
//! `/_journals/x` is cached into the control directory, credited to the size figure and then
//! never counted by full validation or offered to eviction.
//!
//! These tests assert the contract the fix restores: a cache key that is accepted never puts a
//! path component starting with `_` or `.` directly under `metadata/` or `ranges/`, and the
//! origin-marker claim that runs before the origin is asked writes nothing for such a name.
//! The work-list half of this contract (a bucket named `_aborted.json`) is a lib test in
//! `src/eviction_worklist.rs`, because the work-list paths are `pub(crate)`.
//!
//! Each test is red on 3.0.7's code, except the write-arm test, which is red on the first
//! 3.0.8 build that rejected such names.
#[path = "common/proxy_rig.rs"]
mod proxy_rig;
use quickcheck::{Arbitrary, Gen, QuickCheck, TestResult};
use s3_proxy::cache::{CacheEvictionAlgorithm, CacheManager};
use s3_proxy::config::Config;
use s3_proxy::disk_cache::DiskCacheManager;
use s3_proxy::origin_identity::OriginVerdict;
use std::path::{Component, Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;
use tempfile::TempDir;

fn cache_root() -> PathBuf {
    PathBuf::from("/srv/cache-root")
}

fn disk() -> DiskCacheManager {
    DiskCacheManager::new(cache_root(), false, 0, true, 1024 * 1024)
}

/// The first path component of `path` below `root`, if `path` is below it.
fn first_component_below(root: &Path, path: &Path) -> Option<String> {
    let rest = path.strip_prefix(root).ok()?;
    match rest.components().next() {
        Some(Component::Normal(c)) => Some(c.to_string_lossy().to_string()),
        _ => None,
    }
}

/// Every request form the proxy keys a bucket from, for one bucket spelling and object key:
/// path-style, virtual-hosted (regional and accelerate) and access point. Each entry is
/// (description, cache key from `generate_cache_key`).
fn request_forms(bucket: &str, key: &str) -> Vec<(String, String)> {
    let mut out = Vec::new();
    out.push((
        format!("path-style /{bucket}/{key}"),
        CacheManager::generate_cache_key(&format!("/{bucket}/{key}"), None),
    ));
    for host in [
        format!("{bucket}.s3.us-west-2.amazonaws.com"),
        format!("{bucket}.s3.dualstack.us-west-2.amazonaws.com"),
        format!("{bucket}.s3.amazonaws.com"),
        format!("{bucket}.s3-accelerate.amazonaws.com"),
        format!("{bucket}.s3-accesspoint.us-west-2.amazonaws.com"),
    ] {
        out.push((
            format!("host {host} path /{key}"),
            CacheManager::generate_cache_key(&format!("/{key}"), Some(&host)),
        ));
    }
    out
}

/// `Err` names the first accepted cache key whose `.meta` or `.bin` path has a component
/// starting with `_` or `.` directly under `metadata/` or `ranges/`.
fn control_name_check(bucket: &str, key: &str) -> Result<(), String> {
    let manager = disk();
    let root = cache_root();
    for (what, cache_key) in request_forms(bucket, key) {
        if !CacheManager::is_shardable_cache_key(&cache_key) {
            continue;
        }
        let meta = manager.get_new_metadata_file_path(&cache_key);
        let range = manager.get_new_range_file_path(&cache_key, 0, 1023);
        for (tree, path) in [("metadata", &meta), ("ranges", &range)] {
            let Some(first) = first_component_below(&root.join(tree), path) else {
                return Err(format!(
                    "{what}: cache key {cache_key:?} gave {tree} path {path:?}, not under {tree}/"
                ));
            };
            if first.starts_with('_') || first.starts_with('.') {
                return Err(format!(
                    "{what}: the accepted cache key {cache_key:?} puts its {tree} file at \
                     {path:?}, whose first component under {tree}/ is {first:?}"
                ));
            }
        }
    }
    Ok(())
}

/// A bucket spelling built to reach the control-directory names: a leading `_`, `.` or an
/// encoded `_`, then a control name or an ordinary one.
#[derive(Clone, Debug)]
struct BucketSpelling(String);

impl Arbitrary for BucketSpelling {
    fn arbitrary(g: &mut Gen) -> Self {
        const PREFIXES: &[&str] = &["", "_", ".", "%5F", "%5f", "_", "a-"];
        const CORES: &[&str] = &[
            "journals",
            "shard_state",
            "write_ledger",
            "meta_locks",
            "aborted.json",
            "x",
            "bucket",
            "b-1",
            "metadata",
            "ranges",
        ];
        let mut s = String::new();
        s.push_str(g.choose(PREFIXES).expect("prefixes"));
        s.push_str(g.choose(CORES).expect("cores"));
        if u8::arbitrary(g) % 6 == 0 {
            s.push_str(g.choose(&["_", "-", ".x"]).expect("tails"));
        }
        BucketSpelling(s)
    }
}

fn no_accepted_key_lands_in_a_control_name(bucket: BucketSpelling, key: u8) -> TestResult {
    let key = ["x", "a/b", "dir/_x", "k.txt"][usize::from(key) % 4];
    match control_name_check(&bucket.0, key) {
        Ok(()) => TestResult::passed(),
        Err(e) => TestResult::error(e),
    }
}

/// (a) For any accepted cache key, no component directly under `metadata/` or `ranges/`
/// starts with `_` or `.`.
#[test]
fn no_accepted_cache_key_places_an_underscore_or_dot_component_under_metadata_or_ranges() {
    // Positive control: an ordinary bucket stays shardable in every request form, so a fix that
    // made every key unshardable cannot pass this test.
    let mut control_failures = Vec::new();
    for bucket in ["bucket", "b-1", "a-x"] {
        for (what, cache_key) in request_forms(bucket, "x") {
            if !CacheManager::is_shardable_cache_key(&cache_key) {
                control_failures.push(format!(
                    "{what}: the ordinary bucket {bucket:?} is not shardable (cache key {cache_key:?})"
                ));
            }
        }
    }
    // The fixed cases first: the two spellings the report names, and the other control names.
    let mut failures = Vec::new();
    for bucket in [
        "_journals",
        "%5Fjournals",
        "%5fjournals",
        "_shard_state",
        "_write_ledger",
        "_meta_locks",
        "_aborted.json",
        ".hidden",
    ] {
        if let Err(e) = control_name_check(bucket, "x") {
            failures.push(e);
        }
    }
    let fixed = failures.len();
    let first_fixed = failures.first().cloned().unwrap_or_default();
    let property = QuickCheck::new()
        .tests(2000)
        .gen(Gen::new(32))
        .quicktest(no_accepted_key_lands_in_a_control_name as fn(BucketSpelling, u8) -> TestResult);
    assert!(
        fixed == 0 && control_failures.is_empty() && property.is_ok(),
        "{fixed} fixed case(s) place a file under a control name; first: {first_fixed}\n\
         {} ordinary bucket(s) lost their shardable key: {}\nproperty: {}",
        control_failures.len(),
        control_failures.join("; "),
        match &property {
            Ok(n) => format!("held for {n} cases"),
            Err(r) => format!("{r:?}"),
        }
    );
}

async fn make_manager(cache_dir: PathBuf) -> Arc<CacheManager> {
    let mut config = Config::default();
    config.cache.cache_dir = cache_dir;
    config.cache.ram_cache_enabled = false;
    config.cache.write_cache_enabled = true;
    config.cache.max_cache_size = 64 * 1024 * 1024;
    let c = &config.cache;
    let manager = Arc::new(CacheManager::new_with_shared_storage(
        c.cache_dir.clone(),
        c.ram_cache_enabled,
        c.max_ram_cache_size,
        c.max_cache_size,
        CacheEvictionAlgorithm::TinyLFU,
        1024,
        false,
        c.get_ttl,
        c.head_ttl,
        c.put_ttl,
        c.actively_remove_cached_data,
        c.shared_storage.clone(),
        c.write_cache_percent,
        c.write_cache_enabled,
        c.incomplete_upload_ttl,
        c.metadata_cache.clone(),
        c.eviction_trigger_percent,
        c.eviction_target_percent,
        c.read_cache_enabled,
        c.bucket_settings_staleness_threshold,
        c.compression_batch_size,
        c.evaluate_conditions_from_cache,
        Duration::from_secs(10),
        64,
        Duration::from_secs(5),
    ));
    let disk_cache_manager = manager.create_configured_disk_cache_manager();
    manager.initialize().await.expect("cache init");
    disk_cache_manager
        .initialize()
        .await
        .expect("disk cache init");
    manager
}

const HOST: &str = "s3.us-west-2.amazonaws.com";

/// The verdict for `cache_key` once it is not `Unresolved`. `Unresolved` is the one verdict the
/// proxy never memoises: it means the bucket's marker claim has not landed within the bound. Any
/// other verdict is the claim's memoised result, or was decided without a claim, so after it the
/// claim has finished (or never existed) and whatever it wrote is on disk.
async fn settled_verdict(manager: &CacheManager, cache_key: &str) -> OriginVerdict {
    let deadline = std::time::Instant::now() + Duration::from_secs(60);
    loop {
        let verdict = tokio::time::timeout(
            Duration::from_secs(15),
            manager.origin_verdict(cache_key, HOST),
        )
        .await
        .expect("origin_verdict answers within its bound");
        if !matches!(verdict, OriginVerdict::Unresolved) {
            return verdict;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "the origin claim for {cache_key} did not land within 60 s, so the verdict is UNKNOWN"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// (b) The origin verdict runs before the origin is asked. For a bucket named like a control
/// directory it must create no marker and no directory.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_origin_verdict_for_a_control_named_bucket_writes_nothing_under_metadata() {
    let dir = TempDir::new().unwrap();
    let manager = make_manager(dir.path().to_path_buf()).await;
    let metadata = dir.path().join("metadata");
    // `_journals` may be a directory the proxy itself created at start-up, so for it the
    // assertion is on the marker file; `_zz-not-a-control-dir` is never created by the proxy,
    // so for it the assertion is on the directory.
    let journals_existed = metadata.join("_journals").exists();
    let mut failures = Vec::new();
    for bucket in ["_journals", "_zz-not-a-control-dir"] {
        let cache_key = format!("/{bucket}/x");
        // The claim runs detached and may outlast the first answer; wait until its result is
        // memoised, which is when nothing more of it can reach the disk.
        let _ = settled_verdict(&manager, &cache_key).await;
        let marker = metadata.join(bucket).join("_origin.json");
        if marker.exists() {
            failures.push(format!("origin verdict for {cache_key} created {marker:?}"));
        }
        let dir_path = metadata.join(bucket);
        let allowed = bucket == "_journals" && journals_existed;
        if dir_path.exists() && !allowed {
            failures.push(format!(
                "origin verdict for {cache_key} created the directory {dir_path:?}"
            ));
        }
    }
    assert!(failures.is_empty(), "{}", failures.join("; "));
}
/// The regular files directly under the rig's `metadata/` and `ranges/` directories: where
/// the path helpers' flat fallback puts a key that cannot be sharded.
fn files_at_the_roots(rig: &proxy_rig::Rig) -> Vec<String> {
    let mut found = Vec::new();
    for root in ["metadata", "ranges"] {
        for entry in std::fs::read_dir(rig.dir.path().join(root))
            .into_iter()
            .flatten()
            .flatten()
        {
            if entry.path().is_file() {
                found.push(format!("{root}/{}", entry.file_name().to_string_lossy()));
            }
        }
    }
    found.sort();
    found
}
/// Every write arm that settles a key named by its path or its body, for a bucket named
/// `_x`, answered `500 InternalError` (a write that may have been applied, so each arm
/// expires and stamps what it names): unsigned and signed DELETE, unsigned and signed
/// CompleteMultipartUpload, signed CreateMultipartUpload, UploadPart and
/// AbortMultipartUpload, signed and unsigned DeleteObjects, and a form POST. The key cannot
/// be sharded, so none of them may write anything, and nothing may appear at the
/// `metadata/` or `ranges/` root.
///
/// # RED SIDE
///
/// The DELETE, CompleteMultipartUpload, DeleteObjects and form POST settles took no notice
/// of the key's shape, so the write-order marker was stamped at the flat fallback
/// `metadata/{key}.wtok`, outside every shard-rooted walk, where the marker reaper never
/// looks.
#[tokio::test]
async fn no_write_arm_writes_at_the_metadata_root_for_a_control_named_bucket() {
    use bytes::Bytes;
    use proxy_rig::{Rig, RigOptions, AUTH, INTERNAL_ERROR};
    let rig = Rig::new(RigOptions::default()).await;
    rig.mock.set_write_reply(Some((500, INTERNAL_ERROR)));
    let before = files_at_the_roots(&rig);
    let auth = || ("authorization", AUTH.to_string());
    let complete = Bytes::from_static(
        b"<CompleteMultipartUpload><Part><PartNumber>1</PartNumber><ETag>\"e\"</ETag></Part></CompleteMultipartUpload>",
    );
    let delete = Bytes::from_static(
        b"<Delete><Object><Key>objd1</Key></Object><Object><Key>objd2</Key></Object></Delete>",
    );
    let form = Bytes::from_static(
        b"--B\r\nContent-Disposition: form-data; name=\"key\"\r\n\r\nobjf\r\n--B\r\nContent-Disposition: form-data; name=\"file\"; filename=\"f\"\r\nContent-Type: application/octet-stream\r\n\r\nhello\r\n--B--\r\n",
    );
    let form_type = || {
        (
            "content-type",
            "multipart/form-data; boundary=B".to_string(),
        )
    };
    // (arm, method, path and query, headers, body)
    type Case<'a> = (&'a str, &'a str, &'a str, Vec<(&'a str, String)>, Bytes);
    let cases: Vec<Case> = vec![
        (
            "unsigned DELETE",
            "DELETE",
            "/_x/obj1",
            vec![],
            Bytes::new(),
        ),
        (
            "signed DELETE",
            "DELETE",
            "/_x/obj2",
            vec![auth()],
            Bytes::new(),
        ),
        (
            "unsigned CompleteMultipartUpload",
            "POST",
            "/_x/obj3?uploadId=u1",
            vec![],
            complete.clone(),
        ),
        (
            "signed CompleteMultipartUpload",
            "POST",
            "/_x/obj4?uploadId=u1",
            vec![auth()],
            complete,
        ),
        (
            "signed CreateMultipartUpload",
            "POST",
            "/_x/obj5?uploads",
            vec![auth()],
            Bytes::new(),
        ),
        (
            "signed UploadPart",
            "PUT",
            "/_x/obj6?partNumber=1&uploadId=u1",
            vec![auth()],
            Bytes::from_static(b"part bytes"),
        ),
        (
            "signed AbortMultipartUpload",
            "DELETE",
            "/_x/obj7?uploadId=u1",
            vec![auth()],
            Bytes::new(),
        ),
        (
            "signed DeleteObjects",
            "POST",
            "/_x?delete",
            vec![auth()],
            delete.clone(),
        ),
        (
            "unsigned DeleteObjects",
            "POST",
            "/_x?delete",
            vec![],
            delete,
        ),
        ("form POST", "POST", "/_x", vec![form_type()], form),
    ];
    let mut wrong = Vec::new();
    let mut seen = before.clone();
    for (label, method, path, headers, body) in cases {
        let (status, _) = rig.send_body(method, path, &headers, body).await;
        let now = files_at_the_roots(&rig);
        if now != seen {
            let new: Vec<&String> = now.iter().filter(|f| !seen.contains(f)).collect();
            wrong.push(format!(
                "{label} {method} {path} (answered {status}): new files at the roots {new:?}"
            ));
            seen = now;
        }
    }
    assert!(
        wrong.is_empty(),
        "A WRITE ARM WROTE AT THE metadata/ OR ranges/ ROOT FOR A `_x` BUCKET (before: {before:?}):\n{}",
        wrong.join("\n")
    );
}
