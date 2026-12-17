//! Test metadata update operations with file locking
//! This test validates the new methods added in task 3:
//! - remove_invalidated_range()

#[path = "common/common.rs"]
mod common;
use common::SeedMetadata as _;
use s3_proxy::cache_types::{CompressionInfo, NewCacheMetadata, ObjectMetadata, RangeSpec};
use s3_proxy::compression::CompressionAlgorithm;
use std::time::{Duration, SystemTime};
use tempfile::TempDir;

/// Helper to create a test DiskCacheManager
async fn create_test_cache_manager() -> (s3_proxy::disk_cache::DiskCacheManager, TempDir) {
    let temp_dir = TempDir::new().unwrap();
    let cache_dir = temp_dir.path().to_path_buf();

    let manager = s3_proxy::disk_cache::DiskCacheManager::new(
        cache_dir, true,      // compression_enabled
        false,     // write_cache_enabled
        1_048_576, // compression_batch_size
    );

    // Initialize the cache directory structure
    manager.initialize().await.unwrap();

    (manager, temp_dir)
}

/// Helper to create test metadata with a range
fn create_test_metadata(cache_key: &str) -> NewCacheMetadata {
    let now = SystemTime::now();
    let object_metadata = ObjectMetadata::new(
        "test-etag".to_string(),
        "Wed, 21 Oct 2015 07:28:00 GMT".to_string(),
        10485760,
        Some("application/octet-stream".to_string()),
    );

    let range_spec = RangeSpec::new(
        0,
        8388607,
        format!("{}_0-8388607.bin", cache_key),
        CompressionAlgorithm::Lz4,
        8388608,
        8388608,
    );

    NewCacheMetadata {
        cache_key: cache_key.to_string(),
        object_metadata,
        ranges: vec![range_spec],
        created_at: now,
        expires_at: now + Duration::from_secs(3600),
        compression_info: CompressionInfo::default(),
        ..Default::default()
    }
}

#[tokio::test]
async fn test_remove_invalidated_range() {
    let (manager, _temp_dir) = create_test_cache_manager().await;
    let cache_key = "test-bucket/test-object";

    // Create metadata with an expired range
    let now = SystemTime::now();
    let object_metadata = ObjectMetadata::new(
        "test-etag".to_string(),
        "Wed, 21 Oct 2015 07:28:00 GMT".to_string(),
        10485760,
        Some("application/octet-stream".to_string()),
    );

    // Create an expired range
    let expired_range = RangeSpec {
        start: 0,
        end: 8388607,
        file_path: format!("{}_0-8388607.bin", cache_key),
        compression_algorithm: CompressionAlgorithm::Lz4,
        compressed_size: 8388608,
        uncompressed_size: 8388608,
        created_at: now - Duration::from_secs(7200),
        last_accessed: now - Duration::from_secs(3600),
        access_count: 5,
        staged: None,
        unservable: false,
        file_identity: None,
    };

    let metadata = NewCacheMetadata {
        cache_key: cache_key.to_string(),
        object_metadata,
        ranges: vec![expired_range],
        created_at: now,
        expires_at: now - Duration::from_secs(1), // Expired object
        compression_info: CompressionInfo::default(),
        ..Default::default()
    };

    manager.seed_metadata(&metadata);

    // Remove the invalidated range
    manager
        .remove_invalidated_range(cache_key, 0, 8388607)
        .await
        .unwrap();

    // Verify metadata file was deleted (no ranges remaining)
    let result = manager.get_metadata(cache_key).await.unwrap();
    assert!(result.is_none());
}

#[tokio::test]
async fn test_remove_invalidated_range_with_remaining_ranges() {
    let (manager, _temp_dir) = create_test_cache_manager().await;
    let cache_key = "test-bucket/test-object";

    // Create metadata with two ranges, one expired
    let now = SystemTime::now();
    let object_metadata = ObjectMetadata::new(
        "test-etag".to_string(),
        "Wed, 21 Oct 2015 07:28:00 GMT".to_string(),
        16777216,
        Some("application/octet-stream".to_string()),
    );

    // Expired range
    let expired_range = RangeSpec {
        start: 0,
        end: 8388607,
        file_path: format!("{}_0-8388607.bin", cache_key),
        compression_algorithm: CompressionAlgorithm::Lz4,
        compressed_size: 8388608,
        uncompressed_size: 8388608,
        created_at: now - Duration::from_secs(7200),
        last_accessed: now - Duration::from_secs(3600),
        access_count: 5,
        staged: None,
        unservable: false,
        file_identity: None,
    };

    // Valid range
    let valid_range = RangeSpec::new(
        8388608,
        16777215,
        format!("{}_8388608-16777215.bin", cache_key),
        CompressionAlgorithm::Lz4,
        8388608,
        8388608,
    );

    let metadata = NewCacheMetadata {
        cache_key: cache_key.to_string(),
        object_metadata,
        ranges: vec![expired_range, valid_range],
        created_at: now,
        expires_at: now + Duration::from_secs(3600),
        compression_info: CompressionInfo::default(),
        ..Default::default()
    };

    manager.seed_metadata(&metadata);

    // Remove the invalidated range
    manager
        .remove_invalidated_range(cache_key, 0, 8388607)
        .await
        .unwrap();

    // Verify only the valid range remains
    let updated_metadata = manager.get_metadata(cache_key).await.unwrap().unwrap();
    assert_eq!(updated_metadata.ranges.len(), 1);
    assert_eq!(updated_metadata.ranges[0].start, 8388608);
    assert_eq!(updated_metadata.ranges[0].end, 16777215);
}

/// The rewrite of a `.meta` that keeps ranges is a rename of a complete document, never a write
/// into the file readers have open. An in-place `std::fs::write` truncates the same inode first,
/// so a reader between the truncate and the write sees an empty document. A reader that opened
/// the file before the call must still read the whole old document afterwards, the path must be
/// a different inode, and no temporary file may be left beside it.
#[tokio::test]
async fn test_remove_invalidated_range_publishes_by_rename() {
    use std::io::Read as _;
    use std::os::unix::fs::MetadataExt as _;
    let (manager, _temp_dir) = create_test_cache_manager().await;
    let cache_key = "test-bucket/test-object";
    let now = SystemTime::now();
    let ranges = vec![
        RangeSpec::new(
            0,
            8388607,
            format!("{}_0-8388607.bin", cache_key),
            CompressionAlgorithm::Lz4,
            8388608,
            8388608,
        ),
        RangeSpec::new(
            8388608,
            16777215,
            format!("{}_8388608-16777215.bin", cache_key),
            CompressionAlgorithm::Lz4,
            8388608,
            8388608,
        ),
    ];
    let metadata = NewCacheMetadata {
        cache_key: cache_key.to_string(),
        object_metadata: ObjectMetadata::new(
            "test-etag".to_string(),
            "Wed, 21 Oct 2015 07:28:00 GMT".to_string(),
            16777216,
            Some("application/octet-stream".to_string()),
        ),
        ranges,
        created_at: now,
        expires_at: now + Duration::from_secs(3600),
        compression_info: CompressionInfo::default(),
        ..Default::default()
    };
    manager.seed_metadata(&metadata);
    let meta_path = manager.get_new_metadata_file_path(cache_key);
    let mut reader = std::fs::File::open(&meta_path).unwrap();
    let inode_before = std::fs::metadata(&meta_path).unwrap().ino();
    manager
        .remove_invalidated_range(cache_key, 0, 8388607)
        .await
        .unwrap();
    let inode_after = std::fs::metadata(&meta_path).unwrap().ino();
    let mut seen_by_old_reader = String::new();
    reader.read_to_string(&mut seen_by_old_reader).unwrap();
    let old_ranges = serde_json::from_str::<NewCacheMetadata>(&seen_by_old_reader)
        .map(|m| m.ranges.len())
        .ok();
    let leftovers: Vec<String> = std::fs::read_dir(meta_path.parent().unwrap())
        .unwrap()
        .filter_map(|e| e.ok())
        .map(|e| e.file_name().to_string_lossy().to_string())
        .filter(|name| name.contains(".tmp"))
        .collect();
    println!(
        "inode before {inode_before}, after {inode_after}; the old reader's document parsed with \
         {old_ranges:?} range(s); temporary files left {leftovers:?}"
    );
    assert_ne!(
        inode_before, inode_after,
        "the rewrite went into the file readers have open instead of replacing it by rename"
    );
    assert_eq!(
        old_ranges,
        Some(2),
        "a reader that opened the .meta before the rewrite must still read the whole old document"
    );
    assert!(leftovers.is_empty(), "temporary files left: {leftovers:?}");
    let updated = manager.get_metadata(cache_key).await.unwrap().unwrap();
    assert_eq!(updated.ranges.len(), 1);
}
#[tokio::test]
async fn test_remove_invalidated_range_nonexpired() {
    let (manager, _temp_dir) = create_test_cache_manager().await;
    let cache_key = "test-bucket/test-object";

    // Create metadata with a non-expired range
    let metadata = create_test_metadata(cache_key);
    manager.seed_metadata(&metadata);

    // Remove a non-expired range (removes regardless of expiration status)
    manager
        .remove_invalidated_range(cache_key, 0, 8388607)
        .await
        .unwrap();

    // Verify range was removed (metadata file deleted when no ranges remain)
    let updated_metadata = manager.get_metadata(cache_key).await.unwrap();
    assert!(updated_metadata.is_none(), "remove_invalidated_range removes the specified range regardless of expiration; metadata deleted when no ranges remain");
}
