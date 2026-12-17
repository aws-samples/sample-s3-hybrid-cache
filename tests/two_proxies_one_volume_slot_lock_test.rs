//! Two proxies sharing one cache volume exclude each other through the slot `flock`, not through
//! a proxy's in-process queue for the slot.
//!
//! Two `HttpProxy` instances in one process stand in for two proxies on one cache volume. One
//! process means one queue per slot, which both instances' queued acquisitions share; across
//! processes there is no shared queue at all. So the test asserts the exclusion a second proxy
//! sees through the acquisitions that take no queue turn: the single attempts its journal
//! consolidator, HEAD store and graduation make. A queued holder must hold the `flock` itself,
//! and a proxy's cache write, whose turn in its own queue is free, must still wait for a
//! peer's `flock`.
use s3_proxy::config::Config;
use s3_proxy::http_proxy::HttpProxy;
use s3_proxy::metadata_lock_manager::{
    acquire_slot_lock_within, metadata_lock_acquisitions_failed, slot_lock_path,
    try_acquire_slot_lock,
};
use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;
use tempfile::TempDir;

/// Serializes the tests in this file, which read the process-wide refused-attempt counter.
static SERIAL: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

/// # RED SIDE
///
/// With the non-blocking `flock` attempts in `try_acquire_slot_lock` and the budgeted poll made
/// to succeed without locking, proxy B's single attempt is granted while proxy A's queued
/// acquisition holds the slot.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn two_proxies_on_one_cache_volume_exclude_each_other_through_the_slot_flock() {
    let _serial = SERIAL.lock().await;
    let _ = rustls::crypto::ring::default_provider().install_default();
    let volume = TempDir::new().unwrap();
    let mut config = Config::default();
    config.cache.cache_dir = volume.path().to_path_buf();
    let config = Arc::new(config);
    let proxy_a = HttpProxy::new(SocketAddr::from(([127, 0, 0, 1], 0)), Arc::clone(&config))
        .expect("HttpProxy::new for proxy A");
    let proxy_b = HttpProxy::new(SocketAddr::from(([127, 0, 0, 1], 0)), Arc::clone(&config))
        .expect("HttpProxy::new for proxy B");
    let dir_a = proxy_a.get_config().cache.cache_dir.clone();
    let dir_b = proxy_b.get_config().cache.cache_dir.clone();
    assert_eq!(dir_a, dir_b, "FIXTURE: both proxies use one cache volume");
    let key = "two-proxies-bucket/object";
    assert_eq!(
        slot_lock_path(&dir_a, key),
        slot_lock_path(&dir_b, key),
        "FIXTURE: both proxies name one slot file"
    );

    // Proxy A takes the slot through the queued, budgeted acquisition its cache writes use.
    let held_by_a = acquire_slot_lock_within(&dir_a, key, Duration::from_secs(5))
        .await
        .expect("FIXTURE: the slot is free");

    // Proxy B's single attempt takes no queue turn, so only the flock can refuse it.
    let b_single = try_acquire_slot_lock(&dir_b, key);
    let b_single_refused = matches!(b_single, Err(s3_proxy::ProxyError::LockContention(_)));
    drop(b_single);
    // Proxy B's queued acquisition gives up at its budget while A holds.
    let b_queued = acquire_slot_lock_within(&dir_b, key, Duration::from_millis(300)).await;
    let b_queued_refused = b_queued.is_err();
    drop(b_queued);

    drop(held_by_a);
    let b_after = try_acquire_slot_lock(&dir_b, key);

    assert!(
        b_single_refused,
        "proxy B's single attempt was not refused while proxy A's queued acquisition held the \
         slot: the queued holder does not hold the flock"
    );
    assert!(
        b_queued_refused,
        "proxy B's queued acquisition was granted while proxy A held the slot"
    );
    assert!(
        b_after.is_ok(),
        "after proxy A releases, proxy B's single attempt is granted: {:?}",
        b_after.err()
    );
}

/// Proxy A's cache write takes the slot through the `flock`, not through its in-process queue.
///
/// Proxy B holds the slot with a single attempt, which takes no queue turn, so proxy A's queue
/// for the slot is empty and grants A's turn at once. Proxy A then stores an empty object
/// through its cache manager (`store_put_as_write_cached_range`, the arm a PUT with an empty
/// body takes), whose retrying acquisition the `flock` must refuse, so no `.meta` is published
/// until B releases.
///
/// # RED SIDE
///
/// With the non-blocking `flock` attempts made to succeed without locking, proxy A's store
/// publishes while proxy B holds the slot.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn proxy_a_cache_write_waits_for_proxy_b_slot_flock() {
    let _serial = SERIAL.lock().await;
    let _ = rustls::crypto::ring::default_provider().install_default();
    let volume = TempDir::new().unwrap();
    let mut config = Config::default();
    config.cache.cache_dir = volume.path().to_path_buf();
    let config = Arc::new(config);
    let proxy_a = HttpProxy::new(SocketAddr::from(([127, 0, 0, 1], 0)), Arc::clone(&config))
        .expect("HttpProxy::new for proxy A");
    let proxy_b = HttpProxy::new(SocketAddr::from(([127, 0, 0, 1], 0)), Arc::clone(&config))
        .expect("HttpProxy::new for proxy B");
    let cache_a = proxy_a.get_cache_manager();
    cache_a.initialize().await.expect("cache init for proxy A");
    let dir_b = proxy_b.get_config().cache.cache_dir.clone();
    let key: &'static str = "two-proxies-bucket/written-by-a";
    let meta = cache_a.get_new_metadata_file_path(key);
    assert!(!meta.exists(), "FIXTURE: no entry before the write");

    // Proxy B's single attempt takes no queue turn; only the flock refuses proxy A now.
    let held_by_b = try_acquire_slot_lock(&dir_b, key).expect("FIXTURE: the slot is free");
    let refused_before = metadata_lock_acquisitions_failed();
    let writer = tokio::spawn({
        let cache_a = Arc::clone(&cache_a);
        async move {
            cache_a
                .store_put_as_write_cached_range(
                    key,
                    &[],
                    "\"etag-a\"".to_string(),
                    "Thu, 01 Jan 2026 00:00:00 GMT".to_string(),
                    None,
                    HashMap::new(),
                )
                .await
        }
    });
    tokio::time::sleep(Duration::from_millis(400)).await;
    let refused = metadata_lock_acquisitions_failed() - refused_before;
    let finished_while_held = writer.is_finished();
    let published_while_held = meta.exists();
    drop(held_by_b);
    let stored = tokio::time::timeout(Duration::from_secs(10), writer).await;

    assert!(
        !published_while_held,
        "proxy A's cache write published {} while proxy B held the slot's flock: the queue stood \
         in for the flock",
        meta.display()
    );
    assert!(
        !finished_while_held,
        "proxy A's cache write finished while proxy B held the slot"
    );
    assert!(
        refused >= 1,
        "FIXTURE: proxy A's write reached the slot lock and was refused ({refused} refused attempts)"
    );
    let stored = stored
        .expect("proxy A's write finishes within 10 s of proxy B's release")
        .expect("the write task did not panic");
    assert!(
        stored.is_ok(),
        "proxy A's write succeeds once proxy B releases: {:?}",
        stored.err()
    );
    assert!(
        meta.exists(),
        "proxy A's write published {} after proxy B released",
        meta.display()
    );
}
