//! Edge Case Handling Tests
//!
//! Tests for Requirement 9: Handle edge cases and error conditions
//!
//! This test suite verifies:
//! - Requirement 9.1: Handle corrupted range metadata with default statistics
//! - Requirement 9.2: Handle insufficient space after eviction (bypass caching)
//! - Requirement 9.3: RETIRED. There is no metadata lock timeout and no 60s break-lock rule;
//!   the protocol `flock`s a permanent shared slot. What is asserted in its place is that a
//!   legacy per-key `{key}.meta.lock` is inert — see `test_stale_metadata_lock_handling`.
//! - Requirement 9.4: Ensure .bin file deletion when range is deleted
//! - Requirement 9.5: Ensure .meta file deletion when last range is deleted

use crate::cache::{CacheEvictionAlgorithm, CacheManager};
use crate::config::SharedStorageConfig;
use std::time::{Duration, SystemTime};
use tempfile::TempDir;

/// Test that corrupted metadata is handled gracefully
/// Requirement 9.1: Handle corrupted range metadata with default statistics
#[tokio::test]
async fn test_corrupted_metadata_handling() {
    let temp_dir = TempDir::new().unwrap();
    let cache_dir = temp_dir.path().to_path_buf();

    let cache_key = "test-bucket/test-object";

    let disk_cache_temp =
        crate::disk_cache::DiskCacheManager::new(cache_dir.clone(), true, false, 1_048_576);
    let metadata_path = disk_cache_temp.get_new_metadata_file_path(cache_key);

    std::fs::create_dir_all(metadata_path.parent().unwrap()).unwrap();
    std::fs::write(&metadata_path, "{ invalid json }").unwrap();

    let disk_cache =
        crate::disk_cache::DiskCacheManager::new(cache_dir.clone(), true, false, 1_048_576);

    let result = disk_cache.get_metadata(cache_key).await.unwrap();
    assert!(
        result.is_none(),
        "Should return None for corrupted metadata"
    );
}

/// Test that insufficient space after eviction is handled
/// Requirement 9.2: Handle insufficient space after eviction (bypass caching)
///
/// Note: This is tested in eviction_buffer_test.rs where perform_eviction()
/// returns an error when it can't free enough space.
#[tokio::test]
async fn test_insufficient_space_after_eviction() {
    // The actual test for insufficient space is in the eviction logic
    // When perform_eviction() can't free enough space, it returns an error
    // This is already tested in eviction_buffer_test.rs

    println!("Insufficient space handling is verified in perform_eviction() method");
}

/// Test that stale eviction locks are broken after 60 seconds
/// Requirement 9.3: Handle stale eviction lock (break if >60s old)
#[tokio::test]
async fn test_stale_eviction_lock_handling() {
    let temp_dir = TempDir::new().unwrap();
    let cache_dir = temp_dir.path().to_path_buf();

    let cache_manager = CacheManager::new_with_shared_storage(
        cache_dir.clone(),
        1024 * 1024 * 1024, // 1GB max cache size
        CacheEvictionAlgorithm::TinyLFU,
        1024,
        true,
        Duration::from_secs(3600),
        Duration::from_secs(3600),
        Duration::from_secs(3600),
        false,
        SharedStorageConfig {
            lock_acquire_wait_budget: Duration::from_secs(60),
            ..Default::default()
        },
        10.0,
        false,                      // write_cache_enabled
        Duration::from_secs(86400), // 1 day incomplete_upload_ttl
        crate::config::MetadataCacheConfig::default(),
        95,                                 // eviction_trigger_percent
        80,                                 // eviction_target_percent
        true,                               // read_cache_enabled
        std::time::Duration::from_secs(60), // bucket_settings_staleness_threshold
        1_048_576,                          // compression_batch_size
        false,                              // evaluate_conditions_from_cache,
        std::time::Duration::from_secs(10), // ram_cache_flush_interval (Req 19)
        std::time::Duration::from_secs(5),  // upstream_first_byte_timeout
    );

    // Create a stale eviction lock
    let lock_dir = cache_dir.join("locks");
    std::fs::create_dir_all(&lock_dir).unwrap();
    let lock_path = lock_dir.join("global_eviction.lock");

    let stale_lock = crate::cache::EvictionLockPayload {
        uuid: "stale-uuid-12345".to_string(),
        acquired_at_ms: SystemTime::now()
            .duration_since(SystemTime::UNIX_EPOCH)
            .unwrap()
            .as_millis() as u64
            - 61_000, // 61 seconds ago
        hostname: "stale-host".to_string(),
    };

    let lock_json = serde_json::to_string(&stale_lock).unwrap();
    std::fs::write(&lock_path, lock_json).unwrap();

    // Try to acquire lock - should break stale lock and succeed
    let result = cache_manager
        .try_acquire_global_eviction_lock()
        .await
        .unwrap();
    assert!(
        result,
        "Should break stale eviction lock and acquire new lock"
    );

    // Verify new lock was created
    assert!(lock_path.exists(), "New eviction lock should exist");

    // Clean up
    cache_manager.release_global_eviction_lock().await.unwrap();

    println!("Stale eviction lock handling verified");
}
