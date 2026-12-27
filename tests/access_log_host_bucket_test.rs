//! The access log names a request's bucket and key the way the cache key does: from the `Host`
//! for a virtual-hosted or access-point request, from the path's first segment otherwise.
//!
//! Red side (before 3.0.8, where the entry always split the path): every virtual-hosted
//! row logs the key's first segment as the bucket.
use s3_proxy::cache::CacheManager;
use s3_proxy::logging::{AccessLogMode, LoggerManager, LoggingConfig};
use tempfile::TempDir;

fn entry_for(host: Option<&str>, uri: &str) -> (String, String) {
    let dir = TempDir::new().unwrap();
    let logger = LoggerManager::new(LoggingConfig {
        access_log_dir: dir.path().join("access"),
        app_log_dir: dir.path().join("app"),
        access_log_enabled: true,
        access_log_mode: AccessLogMode::All,
        hostname: "test-host".to_string(),
        log_level: "info".to_string(),
        access_log_flush_interval: std::time::Duration::from_secs(5),
        access_log_buffer_size: 1000,
        access_log_retention_days: 30,
        app_log_retention_days: 30,
        log_cleanup_interval: std::time::Duration::from_secs(86400),
        access_log_file_rotation_interval: std::time::Duration::from_secs(300),
    });
    let e = logger.create_access_log_entry(
        "GET",
        "192.0.2.1".to_string(),
        uri.to_string(),
        200,
        0,
        Some(0),
        1,
        1,
        None,
        None,
        host.map(str::to_string),
        None,
    );
    (e.bucket, e.key)
}

/// (host, request uri, logged bucket, logged key)
const CASES: &[(&str, &str, &str, &str)] = &[
    (
        "s3.us-east-1.amazonaws.com",
        "/b/dir/k.bin",
        "b",
        "dir/k.bin",
    ),
    (
        "b.s3.us-east-1.amazonaws.com",
        "/dir/k.bin",
        "b",
        "dir/k.bin",
    ),
    ("b.s3.amazonaws.com", "/k.bin", "b", "k.bin"),
    (
        "my.dotted.bucket.s3.eu-west-2.amazonaws.com",
        "/a/b.bin?versionId=1",
        "my.dotted.bucket",
        "a/b.bin",
    ),
    (
        "b.s3.dualstack.us-east-1.amazonaws.com",
        "/dir/k.bin",
        "b",
        "dir/k.bin",
    ),
    (
        "s3.dualstack.us-east-1.amazonaws.com",
        "/b/k.bin",
        "b",
        "k.bin",
    ),
    ("b.s3-accelerate.amazonaws.com", "/k.bin", "b", "k.bin"),
    // The proxy strips a Host's port before the cache key and the log see it, so
    // `b.s3.us-east-1.amazonaws.com:8080` arrives as this host and is virtual-hosted.
    ("b.s3.us-east-1.amazonaws.com", "/k.bin", "b", "k.bin"),
    ("10.0.0.5", "/b/k.bin", "b", "k.bin"),
    ("minio.internal.example", "/b/dir/k.bin", "b", "dir/k.bin"),
    (
        "ap-1-111122223333.s3-accesspoint.us-east-1.amazonaws.com",
        "/k.bin",
        "ap-1-111122223333-s3alias",
        "k.bin",
    ),
    // The cache key reads these as S3 does (`cache.rs` `generate_cache_key`), and the log's
    // bucket follows it.
    ("s3.us-east-1.amazonaws.com", "//bkt/k.bin", "bkt", "k.bin"),
    ("s3.us-east-1.amazonaws.com", "/bkt%2Fk.bin", "bkt", "k.bin"),
    ("b.s3.us-east-1.amazonaws.com", "/", "b", "-"),
    ("s3.us-east-1.amazonaws.com", "/b", "b", "-"),
];

#[test]
fn the_logged_bucket_and_key_follow_the_host() {
    let mut failures = Vec::new();
    for (host, uri, bucket, key) in CASES {
        let got = entry_for(Some(host), uri);
        if got != (bucket.to_string(), key.to_string()) {
            failures.push(format!(
                "Host {host} {uri}: logged {got:?}, want ({bucket}, {key})"
            ));
        }
    }
    assert!(failures.is_empty(), "{}", failures.join("\n"));
}

#[test]
fn the_logged_bucket_and_key_join_to_the_cache_key() {
    for (host, uri, _, _) in CASES {
        let path = uri.split('?').next().unwrap();
        let (bucket, key) = entry_for(Some(host), uri);
        if key == "-" {
            continue;
        }
        assert_eq!(
            format!("{bucket}/{key}"),
            CacheManager::generate_cache_key(path, Some(host)),
            "Host {host} {uri}"
        );
    }
}

#[test]
fn no_host_is_path_style() {
    assert_eq!(
        entry_for(None, "/b/k.bin"),
        ("b".to_string(), "k.bin".to_string())
    );
}
