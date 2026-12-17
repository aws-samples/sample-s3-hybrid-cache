//! Graceful Shutdown Module
//!
//! Handles graceful shutdown of all system components including signal handling,
//! in-flight request completion, cache lock release, connection pool cleanup,
//! and flushing of buffered logs and cache size tracking data.

use crate::cache::CacheManager;
use crate::connection_pool::ConnectionPoolManager;
use crate::journal_consolidator::JournalConsolidator;
use crate::logging::LoggerManager;
use crate::{ProxyError, Result};
use std::sync::Arc;
use std::time::Duration;
use tokio::signal;
use tokio::sync::{broadcast, Mutex, RwLock};
use tokio::time::timeout;
use tracing::{debug, error, info, warn};

/// Shutdown coordinator for graceful system shutdown
pub struct ShutdownCoordinator {
    cache_manager: Option<Arc<CacheManager>>,
    connection_pool: Option<Arc<RwLock<ConnectionPoolManager>>>,
    /// Logger manager for flushing access log buffer on shutdown
    logger_manager: Option<Arc<Mutex<LoggerManager>>>,
    /// Journal consolidator for running final consolidation and persisting size state
    journal_consolidator: Option<Arc<JournalConsolidator>>,
    shutdown_sender: broadcast::Sender<()>,
    shutdown_timeout: Duration,
}

impl ShutdownCoordinator {
    /// Create new shutdown coordinator
    pub fn new(shutdown_timeout: Duration) -> Self {
        let (shutdown_sender, _) = broadcast::channel(16);

        Self {
            cache_manager: None,
            connection_pool: None,
            logger_manager: None,
            journal_consolidator: None,
            shutdown_sender,
            shutdown_timeout,
        }
    }

    /// Set cache manager reference
    pub fn set_cache_manager(&mut self, cache_manager: Arc<CacheManager>) {
        self.cache_manager = Some(cache_manager);
    }

    /// Set connection pool reference
    pub fn set_connection_pool(&mut self, connection_pool: Arc<RwLock<ConnectionPoolManager>>) {
        self.connection_pool = Some(connection_pool);
    }

    /// Set logger manager reference for flushing access log buffer on shutdown
    pub fn set_logger_manager(&mut self, logger_manager: Arc<Mutex<LoggerManager>>) {
        self.logger_manager = Some(logger_manager);
    }

    /// Set journal consolidator reference for running final consolidation on shutdown
    pub fn set_journal_consolidator(&mut self, journal_consolidator: Arc<JournalConsolidator>) {
        self.journal_consolidator = Some(journal_consolidator);
    }

    /// Get shutdown receiver for components to listen for shutdown signals
    pub fn subscribe(&self) -> broadcast::Receiver<()> {
        self.shutdown_sender.subscribe()
    }

    /// Returns the number of active shutdown signal subscribers.
    ///
    /// This allows tests to verify that all expected background tasks have
    /// subscribed to the shutdown signal. The count reflects the number of
    /// active `broadcast::Receiver` instances created via `subscribe()`.
    /// Test seam: the `background_recovery` and `shutdown` unit tests use it to
    /// prove background tasks subscribe; nothing outside `#[cfg(test)]` reads it.
    #[cfg(test)]
    pub(crate) fn subscriber_count(&self) -> usize {
        self.shutdown_sender.receiver_count()
    }

    /// Start listening for shutdown signals
    pub async fn listen_for_shutdown(&self) -> Result<()> {
        info!("Starting shutdown signal listener");

        // Listen for SIGINT (Ctrl+C) and SIGTERM
        let mut sigint =
            signal::unix::signal(signal::unix::SignalKind::interrupt()).map_err(|e| {
                ProxyError::SystemError(format!("Failed to create SIGINT handler: {}", e))
            })?;

        let mut sigterm =
            signal::unix::signal(signal::unix::SignalKind::terminate()).map_err(|e| {
                ProxyError::SystemError(format!("Failed to create SIGTERM handler: {}", e))
            })?;

        tokio::select! {
            _ = sigint.recv() => {
                info!("Received SIGINT, initiating graceful shutdown");
            }
            _ = sigterm.recv() => {
                info!("Received SIGTERM, initiating graceful shutdown");
            }
        }

        self.initiate_shutdown().await
    }

    /// Initiate graceful shutdown sequence
    pub(crate) async fn initiate_shutdown(&self) -> Result<()> {
        info!("Initiating graceful shutdown sequence");

        // Send shutdown signal to all components
        if let Err(e) = self.shutdown_sender.send(()) {
            // This can happen if no components are listening for shutdown signals
            // or if all receivers have already been dropped - this is normal during shutdown
            debug!("Shutdown signal not sent (no active receivers): {}", e);
        }

        // Perform shutdown with timeout
        let result = match timeout(self.shutdown_timeout, self.perform_shutdown()).await {
            Ok(result) => match result {
                Ok(()) => {
                    info!("Graceful shutdown completed successfully");
                    Ok(())
                }
                Err(e) => {
                    error!("Error during graceful shutdown: {}", e);
                    Err(e)
                }
            },
            Err(_) => {
                error!(
                    "Graceful shutdown timed out after {:?}, forcing shutdown",
                    self.shutdown_timeout
                );
                Err(ProxyError::TimeoutError(
                    "Graceful shutdown timeout".to_string(),
                ))
            }
        };
        self.close_grouped_journal_appends();
        result
    }

    /// Fail every GET-miss fill commit still waiting for a grouped journal append, and every
    /// later one, so each removes its unjournalled `.bin` while the runtime still runs it.
    /// Without this, a commit still queued when the process exits is dropped with the runtime
    /// after its rename: its `.bin` is named by no journal line, and while the key has no
    /// `.meta`, every later fill of it is dropped until that file is older than the orphan
    /// rotation's publish window (600 s). Runs after the shutdown operations, whether or not
    /// they finished in time, so the commits queued until then were written.
    fn close_grouped_journal_appends(&self) {
        if let Some(journal_consolidator) = &self.journal_consolidator {
            let failed = journal_consolidator
                .journal_manager()
                .close_grouped_appends();
            if failed > 0 {
                info!(
                    "Grouped journal appends closed for shutdown: {} waiting fill commits failed \
                     and remove their range files",
                    failed
                );
            } else {
                debug!("Grouped journal appends closed for shutdown: none waiting");
            }
        }
    }
    /// Perform the actual shutdown operations
    async fn perform_shutdown(&self) -> Result<()> {
        info!("Performing shutdown operations");

        // Step 1: Flush access log buffer (Requirement 1.6, Task 5.1)
        if let Some(logger_manager) = &self.logger_manager {
            info!("Flushing access log buffer");
            match timeout(
                Duration::from_secs(5),
                self.flush_access_log_buffer(logger_manager),
            )
            .await
            {
                Ok(result) => {
                    if let Err(e) = result {
                        warn!("Error flushing access log buffer: {}", e);
                    }
                }
                Err(_) => {
                    warn!("Access log buffer flush timed out");
                }
            }
        }

        // Step 2: Run final consolidation cycle and persist size state (Requirement 6.1, 6.2, 6.3)
        // This replaces the old cache size tracker checkpoint writing - the consolidator now
        // handles all size tracking persistence via size_state.json
        if let Some(journal_consolidator) = &self.journal_consolidator {
            info!("Running final journal consolidation and persisting size state");
            match timeout(Duration::from_secs(15), journal_consolidator.shutdown()).await {
                Ok(result) => {
                    if let Err(e) = result {
                        warn!("Error during journal consolidator shutdown: {}", e);
                    } else {
                        info!("Journal consolidator shutdown completed successfully");
                    }
                }
                Err(_) => {
                    warn!("Journal consolidator shutdown timed out");
                }
            }
        }

        // Step 3: Release all cache locks
        if let Some(cache_manager) = &self.cache_manager {
            info!("Releasing cache locks");
            match timeout(
                Duration::from_secs(10),
                self.release_cache_locks(cache_manager),
            )
            .await
            {
                Ok(result) => {
                    if let Err(e) = result {
                        warn!("Error releasing cache locks: {}", e);
                    } else {
                        info!("Cache locks released successfully");
                    }
                }
                Err(_) => {
                    warn!("Cache lock release timed out");
                }
            }
        }

        // Step 4: Close connection pools
        if let Some(connection_pool) = &self.connection_pool {
            info!("Closing connection pools");
            match timeout(
                Duration::from_secs(15),
                self.close_connection_pools(connection_pool),
            )
            .await
            {
                Ok(result) => {
                    if let Err(e) = result {
                        warn!("Error closing connection pools: {}", e);
                    } else {
                        info!("Connection pools closed successfully");
                    }
                }
                Err(_) => {
                    warn!("Connection pool closure timed out");
                }
            }
        }

        // Step 5: Final cleanup
        info!("Performing final cleanup");
        self.final_cleanup().await?;

        info!("Shutdown operations completed");
        Ok(())
    }

    /// Release all cache locks held by this instance
    async fn release_cache_locks(&self, cache_manager: &Arc<CacheManager>) -> Result<()> {
        // Release all write locks
        cache_manager.release_all_locks().await?;

        // Flush any pending cache operations
        cache_manager.flush_pending_operations().await?;

        Ok(())
    }

    /// Flush access log buffer to disk (Task 5.1, Task 5.2)
    ///
    /// This ensures all buffered access log entries are written to disk
    /// before shutdown completes. If flush fails, logs the number of entries lost.
    async fn flush_access_log_buffer(
        &self,
        logger_manager: &Arc<Mutex<LoggerManager>>,
    ) -> Result<()> {
        let logger = logger_manager.lock().await;

        // Get pending entries count before flush attempt (for error reporting)
        let pending_count = logger.pending_entries_count();

        match logger.force_flush().await {
            Ok(result) => {
                if result.skipped {
                    debug!("Access log buffer flush skipped (no pending entries)");
                } else if result.already_in_progress {
                    debug!("Access log buffer flush already in progress");
                } else {
                    info!(
                        "Access log buffer flushed: {} entries written to disk",
                        result.entries_flushed
                    );
                }
                Ok(())
            }
            Err(e) => {
                // Task 5.2: Report number of entries lost on flush failure
                if pending_count > 0 {
                    warn!(
                        "Failed to flush access log buffer: {} ({} entries may be lost)",
                        e, pending_count
                    );
                } else {
                    warn!("Failed to flush access log buffer: {}", e);
                }
                Err(e)
            }
        }
    }

    /// Close all connection pools gracefully
    async fn close_connection_pools(
        &self,
        _connection_pool: &Arc<RwLock<ConnectionPoolManager>>,
    ) -> Result<()> {
        // Hyper manages actual TCP connections; nothing to close here.
        // The pool manager only tracks DNS/IP distribution state.
        info!("Connection pool manager shutdown (hyper manages TCP connections)");
        Ok(())
    }

    /// Perform final cleanup operations
    async fn final_cleanup(&self) -> Result<()> {
        // Flush logs
        info!("Flushing logs");

        // Give a moment for final log messages to be written
        tokio::time::sleep(Duration::from_millis(100)).await;

        Ok(())
    }
}

/// Shutdown signal wrapper for components
pub struct ShutdownSignal {
    receiver: broadcast::Receiver<()>,
}

impl ShutdownSignal {
    /// Create new shutdown signal from receiver
    pub fn new(receiver: broadcast::Receiver<()>) -> Self {
        Self { receiver }
    }

    /// Wait for shutdown signal.
    ///
    /// A received signal, a closed channel (the coordinator was dropped) and a
    /// lagged receiver all mean shutdown was requested, so every outcome returns.
    pub async fn wait_for_shutdown(&mut self) -> Result<()> {
        let _ = self.receiver.recv().await;
        Ok(())
    }
}

/// Write the access-log records still buffered when the process exits.
///
/// The coordinator flushes the buffer at the start of its teardown and stops the flush timer, but
/// connections already open keep serving requests until the runtime stops, and their records
/// would otherwise be flushed only by a later request. `async_main` calls this as its last step,
/// after the server tasks' drain.
pub async fn flush_access_log_at_exit(logger_manager: &Arc<Mutex<LoggerManager>>) {
    let flush = async { logger_manager.lock().await.force_flush().await };
    match timeout(Duration::from_secs(5), flush).await {
        Ok(Ok(result)) => {
            if !result.skipped && !result.already_in_progress {
                info!(
                    "Access log buffer flushed at exit: {} entries written to disk",
                    result.entries_flushed
                );
            }
        }
        Ok(Err(e)) => warn!("Failed to flush the access log buffer at exit: {}", e),
        Err(_) => warn!("Access log buffer flush at exit timed out"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_coordinator_new_has_no_subscribers() {
        let coordinator = ShutdownCoordinator::new(Duration::from_secs(30));
        assert_eq!(coordinator.subscriber_count(), 0);
    }

    #[test]
    fn test_subscribe_increments_subscriber_count() {
        let coordinator = ShutdownCoordinator::new(Duration::from_secs(30));
        let _r1 = coordinator.subscribe();
        assert_eq!(coordinator.subscriber_count(), 1);
        let _r2 = coordinator.subscribe();
        assert_eq!(coordinator.subscriber_count(), 2);
    }

    #[test]
    fn test_dropping_subscriber_decrements_count() {
        let coordinator = ShutdownCoordinator::new(Duration::from_secs(30));
        let r1 = coordinator.subscribe();
        assert_eq!(coordinator.subscriber_count(), 1);
        drop(r1);
        assert_eq!(coordinator.subscriber_count(), 0);
    }

    #[tokio::test]
    async fn test_initiate_shutdown_with_no_components_succeeds() {
        // No cache/pool/logger/consolidator registered: shutdown should still
        // complete cleanly (minimal-config / early-startup case).
        let coordinator = ShutdownCoordinator::new(Duration::from_secs(5));
        let result = coordinator.initiate_shutdown().await;
        assert!(result.is_ok());
    }

    /// A grouped fill's journal entry, for the shutdown test below.
    fn shutdown_test_entry(key: &str) -> crate::journal_manager::JournalEntry {
        let now = std::time::SystemTime::now();
        crate::journal_manager::JournalEntry {
            timestamp: now,
            instance_id: "shutdown-test-instance".to_string(),
            cache_key: key.to_string(),
            range_spec: crate::cache_types::RangeSpec {
                start: 0,
                end: 1023,
                file_path: "shutdown_test_0-1023.bin".to_string(),
                compression_algorithm: crate::compression::CompressionAlgorithm::Lz4,
                compressed_size: 1024,
                uncompressed_size: 1024,
                created_at: now,
                last_accessed: now,
                access_count: 1,
                staged: None,
                unservable: false,
                file_identity: None,
            },
            operation: crate::journal_manager::JournalOperation::Add,
            range_file_path: String::new(),
            metadata_version: 1,
            new_ttl_secs: None,
            object_ttl_secs: Some(3600),
            access_increment: None,
            object_metadata: None,
            fill_witness: None,
        }
    }
    /// `initiate_shutdown` closes the grouped journal appends of the consolidator it was given:
    /// fills queued behind a batch still being written fail, and so does a later one, so each
    /// removes its range file while the runtime still runs it. The consolidator and the hybrid
    /// writer share one `JournalManager`, so the fills here append through the consolidator's.
    ///
    /// RED SIDE: `initiate_shutdown` without its close: the queued fills are written once the
    /// paused batch ends, and the later fill is written too. Vacuity: the first fill's batch is
    /// paused 3 s at its journal-lock acquisition, across the 500 ms shutdown, so the two after
    /// it are queued when the close runs; it must still complete.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn initiate_shutdown_fails_the_consolidators_queued_grouped_fills() {
        let temp = tempfile::TempDir::new().unwrap();
        let journal_manager = Arc::new(crate::journal_manager::JournalManager::new(
            temp.path().to_path_buf(),
            "shutdown-test-instance".to_string(),
        ));
        let consolidator = Arc::new(JournalConsolidator::new(
            temp.path().to_path_buf(),
            Arc::clone(&journal_manager),
            Arc::new(crate::metadata_lock_manager::MetadataLockManager::new(
                temp.path().to_path_buf(),
                Duration::from_secs(30),
                3,
            )),
            crate::journal_consolidator::ConsolidationConfig::default(),
        ));
        let dir = temp.path().join("metadata").join("_journals");
        let _seam = crate::journal_manager::group_commit_seam::watch(
            &dir,
            Some(Duration::from_secs(3)),
            None,
        );
        let mut tasks = Vec::new();
        for i in 0..3 {
            let jm = Arc::clone(&journal_manager);
            let key = format!("shutdown-bucket/f{i}");
            tasks.push(tokio::spawn(async move {
                let r = jm
                    .append_fill_entry_grouped(&key, shutdown_test_entry(&key))
                    .await;
                (key, r)
            }));
            tokio::time::sleep(Duration::from_millis(30)).await;
        }
        let mut coordinator = ShutdownCoordinator::new(Duration::from_millis(500));
        coordinator.set_journal_consolidator(Arc::clone(&consolidator));
        let shutdown = coordinator.initiate_shutdown().await;
        let later = journal_manager
            .append_fill_entry_grouped(
                "shutdown-bucket/late",
                shutdown_test_entry("shutdown-bucket/late"),
            )
            .await;
        let mut outcomes = Vec::new();
        for t in tasks {
            outcomes.push(t.await.unwrap());
        }
        println!("shutdown {shutdown:?}; outcomes {outcomes:?}; later {later:?}");
        assert!(
            outcomes[0].1.is_ok(),
            "fixture precondition: the fill whose batch was paused across the shutdown completes"
        );
        assert!(
            outcomes[1..].iter().all(|(_, r)| r.is_err()) && later.is_err(),
            "INITIATE_SHUTDOWN DID NOT CLOSE THE CONSOLIDATOR'S GROUPED JOURNAL APPENDS: queued \
             {:?}, later {later:?}",
            &outcomes[1..]
        );
    }
    #[tokio::test]
    async fn test_initiate_shutdown_broadcasts_to_subscriber() {
        let coordinator = ShutdownCoordinator::new(Duration::from_secs(5));
        let mut signal = ShutdownSignal::new(coordinator.subscribe());

        coordinator.initiate_shutdown().await.unwrap();

        // The broadcast should have delivered the shutdown signal; the coordinator
        // is still alive, so only a delivered signal (not a closed channel) can
        // unblock the waiter here.
        timeout(Duration::from_secs(1), signal.wait_for_shutdown())
            .await
            .expect("shutdown signal was not delivered")
            .unwrap();
    }

    #[tokio::test]
    async fn test_shutdown_signal_waits_until_signalled() {
        let coordinator = ShutdownCoordinator::new(Duration::from_secs(30));
        let mut signal = ShutdownSignal::new(coordinator.subscribe());
        // No signal sent and the coordinator is alive: the waiter must not return.
        assert!(
            timeout(Duration::from_millis(50), signal.wait_for_shutdown())
                .await
                .is_err()
        );
    }

    #[tokio::test]
    async fn test_shutdown_signal_wait_for_shutdown_receives_signal() {
        let coordinator = ShutdownCoordinator::new(Duration::from_secs(30));
        let mut signal = ShutdownSignal::new(coordinator.subscribe());
        coordinator.shutdown_sender.send(()).unwrap();
        signal.wait_for_shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn test_shutdown_signal_wait_returns_on_closed_channel() {
        let coordinator = ShutdownCoordinator::new(Duration::from_secs(30));
        let mut signal = ShutdownSignal::new(coordinator.subscribe());
        drop(coordinator);
        // A closed channel must unblock the waiter rather than hang.
        timeout(Duration::from_secs(1), signal.wait_for_shutdown())
            .await
            .expect("closed channel did not unblock the waiter")
            .unwrap();
    }
}
