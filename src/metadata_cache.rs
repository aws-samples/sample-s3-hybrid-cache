//! Metadata Cache Module
//!
//! Provides RAM-based caching for `NewCacheMetadata` objects to reduce disk I/O.
//! Uses simple LRU eviction (all metadata entries are similar size ~1-2KB).
//! Every operation takes one synchronous mutex for a constant number of steps and awaits
//! nothing, so a cache hit never queues behind another task (see [`MetadataCache`]).

use crate::cache_types::NewCacheMetadata;
use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::{Duration, Instant};
use tracing::{debug, info};

/// Configuration for the MetadataCache
#[derive(Debug, Clone)]
pub struct MetadataCacheConfig {
    /// Whether the metadata cache is enabled
    pub enabled: bool,
    /// How often to re-read from disk (staleness threshold)
    pub refresh_interval: Duration,
    /// Maximum number of entries in the cache
    pub max_entries: usize,
}

impl Default for MetadataCacheConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            refresh_interval: Duration::from_secs(5),
            max_entries: 100000,
        }
    }
}

/// Index value meaning "no node" in [`LruList`]'s links.
const NIL: usize = usize::MAX;

/// One resident entry and its links in the recency list.
#[derive(Debug)]
struct LruNode {
    key: Arc<str>,
    /// Shared, so a hit copies a pointer under the lock and clones the document after it.
    metadata: Arc<NewCacheMetadata>,
    /// When this entry was loaded from disk; compared with `refresh_interval`.
    loaded_at: Instant,
    /// The neighbour towards the least recently used end, or `NIL`.
    prev: usize,
    /// The neighbour towards the most recently used end, or `NIL`.
    next: usize,
}

/// The resident entries in recency order: a key index into a slab of nodes, doubly linked
/// from `head` (least recently used) to `tail` (most recently used). Every operation visits a
/// constant number of nodes, whatever the number resident.
#[derive(Debug)]
struct LruList {
    index: HashMap<Arc<str>, usize>,
    nodes: Vec<Option<LruNode>>,
    free: Vec<usize>,
    head: usize,
    tail: usize,
}

#[cfg(test)]
thread_local! {
    /// Recency-list nodes visited by [`LruList`] operations on this thread.
    static LRU_STEPS: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
}

/// Count one recency-list node visit, for `lru_operations_visit_constant_nodes_at_100k_entries`.
#[inline]
fn lru_step() {
    #[cfg(test)]
    LRU_STEPS.with(|c| c.set(c.get() + 1));
}

impl LruList {
    fn new() -> Self {
        Self {
            index: HashMap::new(),
            nodes: Vec::new(),
            free: Vec::new(),
            head: NIL,
            tail: NIL,
        }
    }

    fn len(&self) -> usize {
        self.index.len()
    }

    fn slot(&self, key: &str) -> Option<usize> {
        self.index.get(key).copied()
    }

    fn node(&self, i: usize) -> &LruNode {
        self.nodes[i]
            .as_ref()
            .expect("every linked or indexed slot holds a node")
    }

    fn node_mut(&mut self, i: usize) -> &mut LruNode {
        self.nodes[i]
            .as_mut()
            .expect("every linked or indexed slot holds a node")
    }

    /// Take node `i` out of the list, leaving it in its slot.
    fn unlink(&mut self, i: usize) {
        lru_step();
        let (prev, next) = {
            let node = self.node(i);
            (node.prev, node.next)
        };
        if prev == NIL {
            self.head = next;
        } else {
            lru_step();
            self.node_mut(prev).next = next;
        }
        if next == NIL {
            self.tail = prev;
        } else {
            lru_step();
            self.node_mut(next).prev = prev;
        }
    }

    /// Link node `i`, which is in no list, at the most recently used end.
    fn push_back(&mut self, i: usize) {
        lru_step();
        let tail = self.tail;
        {
            let node = self.node_mut(i);
            node.prev = tail;
            node.next = NIL;
        }
        if tail == NIL {
            self.head = i;
        } else {
            lru_step();
            self.node_mut(tail).next = i;
        }
        self.tail = i;
    }

    /// Move node `i` to the most recently used end.
    fn touch(&mut self, i: usize) {
        if self.tail != i {
            self.unlink(i);
            self.push_back(i);
        }
    }

    /// Make `metadata` the key's entry, loaded now and most recently used.
    fn insert(&mut self, key: &str, metadata: NewCacheMetadata) {
        let metadata = Arc::new(metadata);
        let loaded_at = Instant::now();
        if let Some(i) = self.slot(key) {
            let node = self.node_mut(i);
            node.metadata = metadata;
            node.loaded_at = loaded_at;
            self.touch(i);
            return;
        }
        let key: Arc<str> = Arc::from(key);
        let node = LruNode {
            key: Arc::clone(&key),
            metadata,
            loaded_at,
            prev: NIL,
            next: NIL,
        };
        let i = match self.free.pop() {
            Some(i) => {
                self.nodes[i] = Some(node);
                i
            }
            None => {
                self.nodes.push(Some(node));
                self.nodes.len() - 1
            }
        };
        self.index.insert(key, i);
        self.push_back(i);
    }

    fn remove_slot(&mut self, i: usize) -> LruNode {
        self.unlink(i);
        let node = self.nodes[i]
            .take()
            .expect("every linked or indexed slot holds a node");
        self.index.remove(&*node.key);
        self.free.push(i);
        node
    }

    /// Remove the key's entry; `true` if it was resident.
    fn remove(&mut self, key: &str) -> bool {
        match self.slot(key) {
            Some(i) => {
                self.remove_slot(i);
                true
            }
            None => false,
        }
    }

    /// Remove the least recently used entry and return its key.
    fn pop_front(&mut self) -> Option<Arc<str>> {
        if self.head == NIL {
            return None;
        }
        let head = self.head;
        Some(self.remove_slot(head).key)
    }
}

/// Metrics for the metadata cache
#[derive(Debug, Default)]
struct MetadataCacheMetrics {
    /// Number of cache hits (found in RAM, not stale) — GET path
    pub hits: AtomicU64,
    /// Number of cache misses (key not in RAM) — GET path
    pub misses: AtomicU64,
    /// Number of stale refreshes (re-reads from disk due to staleness)
    pub stale_refreshes: AtomicU64,
    /// Number of evictions
    pub evictions: AtomicU64,
    // REMOVED: `stale_handle_errors`. Its one increment sat in a loader with no production
    // caller, so it read `0` whatever the volume
    // did. Stale file handles are counted where they actually occur, in
    // `disk_cache::read_and_parse_metadata_blocking` — see
    // `crate::disk_cache::metadata_read_stale_handles_total`.
    /// Number of disk hits (RAM miss but found on disk) — GET path
    pub disk_hits: AtomicU64,
    /// Number of RAM hits from HEAD requests specifically
    pub head_hits: AtomicU64,
    /// Number of RAM misses from HEAD requests specifically
    pub head_misses: AtomicU64,
    /// Number of disk hits from HEAD requests specifically
    pub head_disk_hits: AtomicU64,
}

impl MetadataCacheMetrics {
    /// Get a snapshot of current metrics
    pub fn snapshot(&self) -> MetadataCacheMetricsSnapshot {
        MetadataCacheMetricsSnapshot {
            hits: self.hits.load(Ordering::Relaxed),
            misses: self.misses.load(Ordering::Relaxed),
            stale_refreshes: self.stale_refreshes.load(Ordering::Relaxed),
            evictions: self.evictions.load(Ordering::Relaxed),
            disk_hits: self.disk_hits.load(Ordering::Relaxed),
            head_hits: self.head_hits.load(Ordering::Relaxed),
            head_misses: self.head_misses.load(Ordering::Relaxed),
            head_disk_hits: self.head_disk_hits.load(Ordering::Relaxed),
        }
    }
}

/// Snapshot of metrics for reporting
#[derive(Debug, Clone)]
pub struct MetadataCacheMetricsSnapshot {
    pub hits: u64,
    pub misses: u64,
    pub stale_refreshes: u64,
    pub evictions: u64,
    pub disk_hits: u64,
    pub head_hits: u64,
    pub head_misses: u64,
    pub head_disk_hits: u64,
}

impl MetadataCacheMetricsSnapshot {}

/// The two resolved TTLs that govern the two consumers of a metadata entry.
///
/// # Why BOTH, and why this is a type rather than two loose arguments
///
/// `get_ttl` and `head_ttl` are orthogonal by design and nothing derives one from the
/// other (`get-ttl-zero-enforcement` R1.5). One `MetadataCache` entry serves two
/// consumers with different governing TTLs: `CacheManager::get_metadata_cached`'s
/// GET-path verdicts are bounded by `get_ttl`, and `get_head_cache_entry_unified`'s
/// HEAD serve by `head_ttl` (`is_head_fresh` requires `!head_ttl.is_zero()`).
///
/// So refusing admission on `get_ttl` alone would strip the RAM tier from HEAD for a
/// key whose operator deliberately set a non-zero `head_ttl` alongside `get_ttl: "0s"`.
/// That is a performance regression rather than a correctness one — disk is
/// authoritative and `head_ttl` still bounds the serve — but it silently couples two
/// fields the config keeps orthogonal, in the direction of *more* work for a
/// configuration that explicitly asked for HEAD caching. R4.4, and it was Ed's
/// caution before it was a requirement.
///
/// The rule is therefore: refuse only when **neither** consumer may use the entry. It
/// lives on this type so it exists once rather than being restated at each admission
/// site.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MetadataTtls {
    pub get_ttl: Duration,
    pub head_ttl: Duration,
}

impl MetadataTtls {
    /// Admission is refused only when NEITHER consumer may use the entry.
    ///
    /// Deliberately `&&`, not `||`. If you are here because HEAD got slower for a
    /// `get_ttl: "0s"` key, that is the bug this predicate exists to prevent — read
    /// the type docs above rather than changing the operator.
    pub(crate) fn forbids_admission(&self) -> bool {
        self.get_ttl.is_zero() && self.head_ttl.is_zero()
    }
}

/// The v1.9.4 admission rule: a document carrying **no ranges** must not become resident in
/// the RAM metadata tier.
///
/// # Why, in one paragraph
///
/// `CacheManager::get_metadata_cached`'s first statement returns whatever is resident with no
/// coverage test, so a resident `ranges: []` document answers every range lookup on that key
/// with "no ranges exist" for up to one `MetadataCacheConfig::refresh_interval` — *including
/// after another instance's consolidation has added ranges to the shared `.meta`*, which this
/// instance has no way to learn about inside the window. The `.bin` files are on disk and
/// nothing consults them, so the GET refetches from S3 bytes that are already cached locally.
/// The v1.9.4 fix ("Don't cache empty-ranges metadata in RAM instead of bypassing",
/// 2026-03-16) added the test for exactly this, and `ram-tier-effectiveness:R1.6` extends it to
/// the sites that skipped it.
///
/// Note what this is **not**: it is not a subset test. No admission path can publish a document
/// whose range set is a strict subset of disk's — time creates that, not a writer. It is a
/// coarse proxy for "this entry is likely to be superseded soon", and a future refactor must
/// not be justified on the grounds that it preserves a subset check.
///
/// # This deliberately lives OUTSIDE `MetadataCache::put`
///
/// Moving it inside, beside [`MetadataTtls::forbids_admission`], is the obvious refactor and
/// `ram-tier-effectiveness` task 6 weighed it. Three reasons it did not land:
///
/// - **`ram-tier-effectiveness:R1.8` asks for its guard first.** The size-accounting and
///   eviction test owed by R3.10c fills the tier with HEAD-only entries and asserts eviction;
///   inside `put` this predicate would refuse those entries outright, so that
///   fixture could not be built and the guard the spec wants *before* the refactor could never
///   be written.
/// - **An existing test depends on admitting a ranges-free document directly**, to seed a known
///   `content_length` for the page-widening path
///   (`tests/page_aligned_range_widening_test.rs`). That is a legitimate use of the tier by a
///   caller that is not a cache-coherency consumer, and a chokepoint cannot distinguish it.
/// - **Census row 4 declines by a different mechanism** —
///   `CacheManager::store_head_cache_entry_unified_witnessed`'s `create_head_only_metadata` arm yields
///   `None` so no `put` is reached at all — and a chokepoint would make that arm read as
///   redundant when it is not.
///
/// **So the default for a new caller of `put` is UNGUARDED.** That is the cost
/// of this choice, stated rather than hidden: a comment cannot enforce a contract a future
/// caller can omit. What this function buys instead is that the rule exists **once** and every
/// site that applies it is findable:
///
/// ```text
/// grep -rn ram_admission_permitted src/   # every admission site governed by the rule
/// ```
///
/// A new `put` call site that does not appear in that output has made a decision, whether or
/// not its author knew it. If you are adding one, read
/// the ram tier effectiveness feature.
pub(crate) fn ram_admission_permitted(metadata: &NewCacheMetadata) -> bool {
    !metadata.ranges.is_empty()
}

/// RAM-based cache for NewCacheMetadata objects
///
/// Features:
/// - LRU eviction (all entries similar size), a constant number of steps per operation
/// - Staleness-based refresh
///
/// # One synchronous mutex, and nothing here awaits
///
/// Every cache hit takes this cache's lock, so how the lock is granted bounds the hit rate.
/// A `tokio::sync` lock released while tasks are queued on it is granted to the first of
/// them at once, whether or not that task is running, and stays with it until the runtime
/// next polls that task. Behind such a lock, each hit waits for tasks that are not running.
/// The critical sections here do no I/O and visit a constant number of nodes, so one
/// `std::sync::Mutex`, held only by a running thread for a lookup and a few link updates,
/// guards the entries and their recency order together.
///
/// The guard is never held across an `.await`: `MutexGuard` is not `Send`, so a caller in a
/// spawned task could not compile one that was. The methods stay `async` so that their
/// callers are unchanged, and each completes on its first poll.
pub struct MetadataCache {
    /// The resident entries and their recency order.
    entries: Mutex<LruList>,
    /// Configuration
    config: MetadataCacheConfig,
    /// Metrics
    metrics: MetadataCacheMetrics,
}

impl MetadataCache {
    /// Create a new MetadataCache with the given configuration
    pub fn new(config: MetadataCacheConfig) -> Self {
        info!(
            "Creating MetadataCache: enabled={}, refresh_interval={:?}, max_entries={}",
            config.enabled, config.refresh_interval, config.max_entries
        );
        Self {
            entries: Mutex::new(LruList::new()),
            config,
            metrics: MetadataCacheMetrics::default(),
        }
    }

    /// The entries, for a section that does no I/O and awaits nothing. A poisoned lock is
    /// taken as it is: the only panics inside a section are the `expect`s on the list's own
    /// invariants, so a poisoned list is one those invariants already failed on.
    fn lock(&self) -> MutexGuard<'_, LruList> {
        self.entries.lock().unwrap_or_else(PoisonError::into_inner)
    }
    /// Check if the cache is enabled
    pub(crate) fn is_enabled(&self) -> bool {
        self.config.enabled
    }

    /// Record a disk hit (RAM miss but found on disk) — GET path
    pub(crate) fn record_disk_hit(&self) {
        self.metrics.disk_hits.fetch_add(1, Ordering::Relaxed);
    }

    /// Record a HEAD RAM hit
    pub(crate) fn record_head_hit(&self) {
        self.metrics.head_hits.fetch_add(1, Ordering::Relaxed);
    }

    /// Record a HEAD RAM miss (reached disk lookup)
    pub(crate) fn record_head_miss(&self) {
        self.metrics.head_misses.fetch_add(1, Ordering::Relaxed);
    }

    /// Record a HEAD disk hit (RAM miss but found on disk)
    pub(crate) fn record_head_disk_hit(&self) {
        self.metrics.head_disk_hits.fetch_add(1, Ordering::Relaxed);
    }

    /// Get the configuration
    pub fn config(&self) -> &MetadataCacheConfig {
        &self.config
    }

    /// Get metrics snapshot
    pub fn metrics(&self) -> MetadataCacheMetricsSnapshot {
        self.metrics.snapshot()
    }

    /// Get metadata from cache if present and not stale
    ///
    /// Returns `Some(metadata)` if:
    /// - Entry exists in cache
    /// - Entry is not stale (loaded_at < refresh_interval)
    ///
    /// Returns `None` if entry doesn't exist or is stale.
    pub async fn get(&self, cache_key: &str) -> Option<NewCacheMetadata> {
        if !self.config.enabled {
            return None;
        }

        let found = {
            let mut lru = self.lock();
            lru.slot(cache_key).map(|i| {
                let age = lru.node(i).loaded_at.elapsed();
                if age >= self.config.refresh_interval {
                    Err(age)
                } else {
                    lru.touch(i);
                    Ok(Arc::clone(&lru.node(i).metadata))
                }
            })
        };

        match found {
            Some(Ok(metadata)) => {
                self.metrics.hits.fetch_add(1, Ordering::Relaxed);
                Some(NewCacheMetadata::clone(&metadata))
            }
            Some(Err(age)) => {
                // Entry is stale, return None to trigger disk read
                self.metrics.stale_refreshes.fetch_add(1, Ordering::Relaxed);
                debug!(
                    cache_key = %cache_key,
                    age_ms = age.as_millis(),
                    "MetadataCache entry is stale"
                );
                None
            }
            None => {
                self.metrics.misses.fetch_add(1, Ordering::Relaxed);
                None
            }
        }
    }

    /// The ETag and object length of `cache_key`'s entry when [`Self::get`] would return it,
    /// without touching its recency or the hit, miss and stale counters.
    pub(crate) fn peek_version(&self, cache_key: &str) -> Option<(String, u64)> {
        if !self.config.enabled {
            return None;
        }
        let lru = self.lock();
        let node = lru.node(lru.slot(cache_key)?);
        (node.loaded_at.elapsed() < self.config.refresh_interval).then(|| {
            (
                node.metadata.object_metadata.etag.clone(),
                node.metadata.object_metadata.content_length,
            )
        })
    }

    /// Store metadata in the cache.
    ///
    /// If the cache is at capacity, evicts the least recently used entry.
    ///
    /// `ttls` are the key's **resolved** TTLs; see [`MetadataTtls`] for why both are
    /// required and why admission is refused only when both are zero.
    ///
    /// # The prior decision this changes, and why its justification no longer holds
    ///
    /// This function used to carry the following note, and it is quoted rather than
    /// deleted because it was a **deliberate decision**, not an oversight
    /// (`get-ttl-zero-enforcement` R4.4, task 18):
    ///
    /// > Note: Metadata cache stores entries regardless of the object's get_ttl or
    /// > ram_cache_eligible setting. Even zero-TTL objects are cached here because the
    /// > metadata cache has its own refresh interval and is used for revalidation
    /// > decisions (e.g., If-Modified-Since / If-None-Match). The ram_cache_eligible
    /// > invariant only applies to the RAM range cache. (Requirement 6.6)
    ///
    /// Its stated justification is that the metadata cache is used for revalidation
    /// decisions, naming `If-Modified-Since` / `If-None-Match`. Per
    /// `docs/CACHE_FRESHNESS.md` those two — and `If-Unmodified-Since` — **always
    /// forward to S3** in both Mode A and Mode B, so the metadata cache is not used
    /// for the decisions the note names. The only locally-answered conditional is
    /// `If-Match` (Mode B), which is precisely the one that must not be local for a
    /// key the operator set to always-revalidate.
    ///
    /// (The `Requirement 6.6` reference is to an archived spec that was not
    /// identified. Do not assume it is `fs2-to-fs4-migration`'s or
    /// `cache-eviction-at-scale`'s 6.6.)
    ///
    /// # This is HYGIENE and is NOT the control for the always-revalidate contract
    ///
    /// Stated explicitly because it would be easy to read as the fix. R4.4 forbids
    /// relying on it, for three reasons already recorded in that spec:
    ///
    /// - a rule change cannot evict what already exists, only prevent a new entry, so
    ///   an operator who tightens to `get_ttl: "0s"` gets nothing for what is already
    ///   resident;
    /// - rules are per-glob and hot-reloaded, so the values resolved at admission time
    ///   are not necessarily those resolved at lookup time — the tighten-after-caching
    ///   sequence is the normal case;
    /// - it is per-instance, so proxy 1 refusing admission says nothing about proxy 2.
    ///
    /// The control is the lookup-side gate.
    pub async fn put(&self, cache_key: &str, metadata: NewCacheMetadata, ttls: MetadataTtls) {
        if !self.config.enabled {
            return;
        }

        // Refuse only when NEITHER consumer may use the entry. See MetadataTtls.
        if ttls.forbids_admission() {
            debug!(
                cache_key = %cache_key,
                "MetadataCache declined admission: both get_ttl and head_ttl are zero"
            );
            return;
        }

        // Evict while at capacity, as before a re-put of a resident key too, then insert.
        let mut evicted = Vec::new();
        let entries_count = {
            let mut lru = self.lock();
            while lru.len() >= self.config.max_entries {
                match lru.pop_front() {
                    Some(victim) => evicted.push(victim),
                    None => break,
                }
            }
            lru.insert(cache_key, metadata);
            lru.len()
        };

        for victim in &evicted {
            self.metrics.evictions.fetch_add(1, Ordering::Relaxed);
            debug!(
                evicted_key = %victim,
                "MetadataCache evicted entry (LRU)"
            );
        }
        debug!(
            cache_key = %cache_key,
            entries_count = entries_count,
            "MetadataCache stored entry"
        );
    }

    /// Invalidate a cache entry
    ///
    /// Call this when metadata is written to disk to ensure consistency.
    pub async fn invalidate(&self, cache_key: &str) {
        let removed = self.lock().remove(cache_key);
        if removed {
            debug!(
                cache_key = %cache_key,
                "MetadataCache invalidated entry"
            );
        }
    }

    /// Get the current number of entries in the cache
    pub async fn len(&self) -> usize {
        self.lock().len()
    }

    /// Check if the cache is empty
    pub async fn is_empty(&self) -> bool {
        self.lock().len() == 0
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cache_types::{CompressionInfo, ObjectMetadata};

    /// Whether `key` is resident, read without moving it in the LRU order or checking its age,
    /// so an LRU-order assertion does not disturb the order it asserts.
    fn resident(cache: &MetadataCache, key: &str) -> bool {
        cache.lock().slot(key).is_some()
    }

    /// Helper to create test metadata
    /// Generous TTLs, so admission is never refused in tests whose subject is LRU,
    /// staleness or concurrency rather than the admission gate. The gate itself is
    /// covered by `admission_is_refused_only_when_both_ttls_are_zero`.
    fn generous_ttls() -> MetadataTtls {
        MetadataTtls {
            get_ttl: Duration::from_secs(3600),
            head_ttl: Duration::from_secs(60),
        }
    }

    fn create_test_metadata(cache_key: &str) -> NewCacheMetadata {
        let now = std::time::SystemTime::now();
        NewCacheMetadata {
            cache_key: cache_key.to_string(),
            object_metadata: ObjectMetadata::new(
                format!("etag-{}", cache_key),
                "Wed, 21 Oct 2015 07:28:00 GMT".to_string(),
                1024,
                Some("application/octet-stream".to_string()),
            ),
            ranges: Vec::new(),
            created_at: now,
            expires_at: now + Duration::from_secs(3600),
            compression_info: CompressionInfo::default(),
            head_expires_at: Some(now + Duration::from_secs(60)),
            head_last_accessed: Some(now),
            head_access_count: 0,
            head_cached_at: None,
            last_validated_at: None,
            write_expired_at: None,
        }
    }

    /// Test basic get/put/invalidate operations
    #[tokio::test]
    async fn test_basic_operations() {
        let config = MetadataCacheConfig {
            enabled: true,
            refresh_interval: Duration::from_secs(60), // Long interval for testing
            max_entries: 100,
        };
        let cache = MetadataCache::new(config);

        let key = "test-bucket/test-key";
        let metadata = create_test_metadata(key);

        // Initially empty
        assert!(cache.get(key).await.is_none());
        assert_eq!(cache.len().await, 0);

        // Put and get
        cache.put(key, metadata.clone(), generous_ttls()).await;
        assert_eq!(cache.len().await, 1);

        let retrieved = cache.get(key).await;
        assert!(retrieved.is_some());
        assert_eq!(retrieved.unwrap().cache_key, key);

        // Verify metrics
        let metrics = cache.metrics();
        assert_eq!(metrics.hits, 1);
        assert_eq!(metrics.misses, 1); // Initial get before put

        // Invalidate
        cache.invalidate(key).await;
        assert!(cache.get(key).await.is_none());
        assert_eq!(cache.len().await, 0);
    }

    /// Test LRU eviction at capacity
    #[tokio::test]
    async fn test_lru_eviction() {
        let config = MetadataCacheConfig {
            enabled: true,
            refresh_interval: Duration::from_secs(60),
            max_entries: 3, // Small capacity for testing
        };
        let cache = MetadataCache::new(config);

        // Fill cache to capacity
        for i in 0..3 {
            let key = format!("key-{}", i);
            cache
                .put(&key, create_test_metadata(&key), generous_ttls())
                .await;
        }
        assert_eq!(cache.len().await, 3);

        // Access key-0 and key-2 to make key-1 the LRU
        cache.get("key-0").await;
        cache.get("key-2").await;

        // Add a new entry, should evict key-1 (LRU)
        cache
            .put("key-3", create_test_metadata("key-3"), generous_ttls())
            .await;
        assert_eq!(cache.len().await, 3);

        // key-1 should be evicted
        assert!(cache.get("key-1").await.is_none());
        // Others should still exist
        assert!(resident(&cache, "key-0"));
        assert!(resident(&cache, "key-2"));
        assert!(resident(&cache, "key-3"));

        // Verify eviction metric
        let metrics = cache.metrics();
        assert!(metrics.evictions >= 1);
    }

    /// Test staleness/refresh behavior
    #[tokio::test]
    async fn test_staleness_refresh() {
        let config = MetadataCacheConfig {
            enabled: true,
            refresh_interval: Duration::from_millis(50), // Very short for testing
            max_entries: 100,
        };
        let cache = MetadataCache::new(config);

        let key = "test-key";
        cache
            .put(key, create_test_metadata(key), generous_ttls())
            .await;

        // Should be available immediately
        assert!(cache.get(key).await.is_some());

        // Wait for staleness
        tokio::time::sleep(Duration::from_millis(60)).await;

        // Should return None due to staleness
        assert!(cache.get(key).await.is_none());

        // Verify stale refresh metric
        let metrics = cache.metrics();
        assert!(metrics.stale_refreshes >= 1);

        // Entry should still exist (just stale)
        assert!(resident(&cache, key));
    }

    /// Test disabled cache behavior
    #[tokio::test]
    async fn test_disabled_cache() {
        let config = MetadataCacheConfig {
            enabled: false,
            refresh_interval: Duration::from_secs(60),
            max_entries: 100,
        };
        let cache = MetadataCache::new(config);

        let key = "test-key";

        // Put should be no-op when disabled
        cache
            .put(key, create_test_metadata(key), generous_ttls())
            .await;
        assert_eq!(cache.len().await, 0);

        // Get should return None when disabled
        assert!(cache.get(key).await.is_none());
    }

    /// Admission is refused only when BOTH TTLs are zero.
    ///
    /// `get-ttl-zero-enforcement` R4.4. All four corners of the matrix are asserted,
    /// not just the refusing one: the `get_ttl: 0` + non-zero `head_ttl` corner is the
    /// entire point of the rule, and a test that only checked the both-zero case would
    /// pass just as well against an `||` — which would strip HEAD's RAM tier for a key
    /// whose operator deliberately asked for HEAD caching.
    #[tokio::test]
    async fn admission_is_refused_only_when_both_ttls_are_zero() {
        let zero = Duration::ZERO;
        let some = Duration::from_secs(60);

        assert!(
            MetadataTtls {
                get_ttl: zero,
                head_ttl: zero
            }
            .forbids_admission(),
            "neither consumer may use the entry, so it must not be admitted"
        );
        assert!(
            !MetadataTtls {
                get_ttl: zero,
                head_ttl: some
            }
            .forbids_admission(),
            "THE load-bearing corner: get_ttl: 0 with a non-zero head_ttl must still be \
             admitted, or HEAD loses its RAM tier for a config that explicitly asked \
             for HEAD caching"
        );
        assert!(
            !MetadataTtls {
                get_ttl: some,
                head_ttl: zero
            }
            .forbids_admission(),
            "head_ttl: 0 alone must not refuse admission — the GET consumer still uses it"
        );
        assert!(
            !MetadataTtls {
                get_ttl: some,
                head_ttl: some
            }
            .forbids_admission(),
            "the ordinary case must be admitted"
        );

        // And the same four corners through the real admission path, so the predicate
        // is shown to be WIRED rather than merely correct — a unit test on the
        // predicate alone would pass with the check absent from `put`.
        let cache = MetadataCache::new(MetadataCacheConfig::default());
        for (i, (g, h, expect_present)) in [
            (zero, zero, false),
            (zero, some, true),
            (some, zero, true),
            (some, some, true),
        ]
        .iter()
        .enumerate()
        {
            let key = format!("admission-{}", i);
            cache
                .put(
                    &key,
                    create_test_metadata(&key),
                    MetadataTtls {
                        get_ttl: *g,
                        head_ttl: *h,
                    },
                )
                .await;
            assert_eq!(
                resident(&cache, &key),
                *expect_present,
                "put admission for get_ttl={:?} head_ttl={:?}",
                g,
                h
            );
        }
    }

    /// The v1.9.4 ranges rule, `ram-tier-effectiveness:R1.6`.
    ///
    /// Two corners, and the negative one is the rule: an empty `ranges` array must be
    /// refused. This asserts the predicate only — it deliberately does NOT assert that
    /// `put` applies it, because it does not and must not (see
    /// `ram_admission_permitted`'s own docs for why the check is per-site). The wiring at
    /// each of the eight call sites is asserted from
    /// `src/cache/moved_fill_tests/ram_metadata_admission_unification_test.rs` and
    /// `src/cache/moved_fill_tests/ram_metadata_masking_regression_test.rs`, which drive the production
    /// functions and read residency.
    #[test]
    fn ram_admission_requires_at_least_one_range() {
        let mut metadata = create_test_metadata("ranges-rule");
        assert!(
            metadata.ranges.is_empty(),
            "fixture: create_test_metadata is expected to build a ranges-free document"
        );
        assert!(
            !ram_admission_permitted(&metadata),
            "a document with no ranges must be refused: resident, it answers every range \
             lookup on the key with 'no ranges exist' for up to one refresh_interval"
        );

        metadata.ranges.push(crate::cache_types::RangeSpec::new(
            0,
            1023,
            "ranges-rule_0-1023.bin".to_string(),
            crate::compression::CompressionAlgorithm::Lz4,
            1024,
            1024,
        ));
        assert!(
            ram_admission_permitted(&metadata),
            "a ranges-bearing document must still be admitted — the rule is not 'refuse \
             everything', and an over-broad reading costs the RAM tier the entries it exists \
             for"
        );
    }

    /// `get`, `put` and `invalidate` each visit a constant number of recency-list nodes with
    /// 100,000 entries resident, so a hit costs the same at any cache size. Red side: the
    /// earlier `VecDeque` recency order, whose `retain` visited every resident key on a hit, on
    /// a re-put of a resident key and on an invalidate.
    #[tokio::test]
    async fn lru_operations_visit_constant_nodes_at_100k_entries() {
        const N: usize = 100_000;
        // An unlink visits at most 3 nodes and a push_back at most 2.
        const BOUND: u64 = 8;
        let cache = MetadataCache::new(MetadataCacheConfig {
            enabled: true,
            refresh_interval: Duration::from_secs(3600),
            max_entries: N,
        });
        let key = |i: usize| format!("bkt/key-{i:06}");
        for i in 0..N {
            cache
                .put(&key(i), create_test_metadata(&key(i)), generous_ttls())
                .await;
        }
        assert_eq!(
            cache.len().await,
            N,
            "fixture: the cache must hold {N} entries"
        );
        let steps = || LRU_STEPS.with(|c| c.replace(0));
        steps();
        // key 0 is the least recently used entry, at the far end from a push.
        let hit = cache.get(&key(0)).await.is_some();
        let get_steps = steps();
        cache
            .put(
                &key(N / 2),
                create_test_metadata(&key(N / 2)),
                generous_ttls(),
            )
            .await;
        let reput_steps = steps();
        let reput_resident = resident(&cache, &key(N / 2));
        cache
            .put("bkt/new", create_test_metadata("bkt/new"), generous_ttls())
            .await;
        let new_steps = steps();
        let new_resident = resident(&cache, "bkt/new");
        cache.invalidate(&key(N / 4)).await;
        let invalidate_steps = steps();
        let invalidated = !resident(&cache, &key(N / 4));
        assert!(
            hit && reput_resident && new_resident && invalidated,
            "fixture: every operation must take effect (hit {hit}, re-put resident \
             {reput_resident}, new key resident {new_resident}, invalidated {invalidated})"
        );
        for (op, visited) in [
            ("get (a hit on the least recently used entry)", get_steps),
            ("put (a re-put of a resident key)", reput_steps),
            ("put (a new key)", new_steps),
            ("invalidate (a resident key)", invalidate_steps),
        ] {
            assert!(
                visited <= BOUND,
                "{op} visited {visited} recency-list nodes with {N} entries resident; a \
                 constant-work list visits at most {BOUND}"
            );
        }
    }
}
