//! The `st_size` fold — the readdir-plus-`stat` producer of the per-shard byte aggregate.
//!
//! # Why this is a separate module and a separate pass
//!
//! [`crate::staged_fold`] parses `.meta` files and is therefore bound to the rolling pass's
//! rotation cadence. This fold needs nothing but `readdir` and `stat`, so it runs on its own
//! interval and touches no `.meta` body. Riding it on the parsing pass's cursor would inherit
//! that cadence and re-create the need for aggregate deltas, which the design retired.
//!
//! The two passes are **two producers of one document**. The document is
//! [`crate::staged_fold::StagedShardCheckpoint`], whose `#[serde(flatten)]` `other` slot exists
//! precisely so this fold can land without a schema change. Neither producer may drop the
//! other's fields, and because both do a read-modify-write of one file, both take the
//! per-document advisory lock in
//! [`crate::staged_fold::lock_checkpoint_document`] — see `install_fold_fields` for why that is
//! not `global_consolidation.lock`.
//!
//! # What it writes, and what it deliberately does not
//!
//! Six fields: `entry_count`, `range_count`, `byte_sum`, `histogram`, `scanned_at` and
//! `scanned_by`. Three further fields belong to the *non-staged* half of the record and are
//! **left absent** rather than written as zero:
//!
//! - `tail_floor` and `tail_entries` describe a partition this pass does not write.
//! - `orphan_bytes_seen` is defined as "readdir, **diffed against the parse**". A `stat`-only
//!   fold cannot compute it, and a name-level approximation is a different quantity.
//!
//! An absent field is a **missing key** in `other`; a folded zero is a key present with value
//! `0`. `serde_json::Map::get` separates them, so a reader can always tell "this fold has not
//! computed that" from "this fold computed zero". Nothing here inserts a key it did not fold.
//!
//! # Orphans are published as a difference, never absorbed
//!
//! `byte_sum` sums **every** `.bin` file, orphans included, and nothing debits an orphan from
//! it. The orphan population is therefore the difference between this figure and a
//! `.meta`-sourced one, which is where the design wants it; this fold does not attempt to
//! identify or subtract it.

use std::collections::BTreeSet;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, Instant};

use serde::{Deserialize, Serialize};
use tracing::{debug, info, warn};

use crate::staged_fold::{
    is_shard_level, lock_checkpoint_document, read_shard_checkpoints, PendingStore, Shard,
    ShardCheckpointSet, StagedShardCheckpoint,
};

/// Number of histogram classes: one below the first edge, thirty-two power-of-two classes, and
/// one open class above the last edge.
///
/// Class `i` of the design's numbering covers `[2^(i+9), 2^(i+10))` for `i = 0..=31`, so
/// `i = 0` is 512 B – 1 KiB and `i = 11` is 1 MiB – 2 MiB. Index 0 here is the design's
/// class `-1` (below 512 B), indices `1..=32` are design classes `0..=31`, and index 33 is the
/// open class at or above `2^41` (2 TiB).
///
/// 34 × 8 bytes is the 272 bytes per shard the design budgets, which is the arithmetic that
/// confirms 34 rather than some other count.
pub const HISTOGRAM_CLASSES: usize = 34;

/// The exponent of the first class edge: `2^9` = 512 B.
const FIRST_EDGE_SHIFT: u32 = 9;

/// Which histogram index a file size falls in.
///
/// Fixed, distribution-independent edges, so two shards' histograms are summable element-wise.
/// Deriving edges from the observed distribution would make two shards compute different edges
/// and their histograms unaddable, which is the property the global sum depends on.
pub(crate) fn histogram_class(size: u64) -> usize {
    if size < (1u64 << FIRST_EDGE_SHIFT) {
        return 0;
    }
    // `ilog2` of a value at or above 512 is at least 9, so the subtraction cannot underflow.
    let idx = (size.ilog2() - FIRST_EDGE_SHIFT) as usize + 1;
    idx.min(HISTOGRAM_CLASSES - 1)
}

/// One shard's folded figure: every field below is computed by this pass from `readdir` plus
/// `stat`. `unstatable` is the one that is not part of the installed checkpoint — see its
/// own comment.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ShardFigure {
    /// Objects, i.e. `.meta` files in this shard. `readdir` of the metadata leaves.
    pub entry_count: u64,
    /// `.bin` files in this shard. `readdir` of the range leaves.
    pub range_count: u64,
    /// Σ `st_size` over those `.bin` files.
    pub byte_sum: u64,
    /// `st_size` binned by [`histogram_class`]. Always [`HISTOGRAM_CLASSES`] long.
    pub histogram: Vec<u64>,
    /// `.bin` files named by a leaf listing that could not then be `stat`ed.
    ///
    /// Not a field of the checkpoint. It exists so a caller can tell a genuinely small shard
    /// from one whose files vanished under the walk — a file removed between the listing and
    /// the `stat` is normal (eviction races a fold), a large count is not.
    pub unstatable: u64,
    /// Leaf directories the walk found holding nothing at all. Not a field of the checkpoint:
    /// the visit removes those older than [`EMPTY_LEAF_MIN_AGE`] after it installs.
    pub empty_leaves: Vec<std::path::PathBuf>,
}
impl Default for ShardFigure {
    fn default() -> Self {
        Self {
            entry_count: 0,
            range_count: 0,
            byte_sum: 0,
            histogram: vec![0; HISTOGRAM_CLASSES],
            unstatable: 0,
            empty_leaves: Vec::new(),
        }
    }
}

impl ShardFigure {
    fn record_range(&mut self, size: u64) {
        self.range_count = self.range_count.saturating_add(1);
        self.byte_sum = self.byte_sum.saturating_add(size);
        let idx = histogram_class(size);
        self.histogram[idx] = self.histogram[idx].saturating_add(1);
    }
}

/// The pass-scoped figure for `.bin` files sitting at the `ranges/` **root**.
///
/// **Pass-scoped and never absorbed into any shard, because a flat file names no shard.** Its
/// path carries neither a bucket nor an `L1`, so no `(bucket, L1)` checkpoint can honestly
/// claim it, and attributing it to one would make that shard's figure wrong in a way nothing
/// could detect. The same reasoning already applies to a legacy flat write-ledger file in
/// [`crate::staged_fold`], which is pass-scoped for exactly this reason.
///
/// The design's own requirement here is a **coverage** one — the population must be visible —
/// and a pass-scoped figure delivers that without corrupting a shard's authority.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct LegacyFlatFigure {
    /// `.bin` files directly under `ranges/`.
    pub range_count: u64,
    /// Σ `st_size` over them.
    pub byte_sum: u64,
    /// Whether the root listing itself failed, which makes the figure unknown rather than zero.
    pub unreadable: bool,
}

/// What happened to one shard's install.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FoldFieldInstall {
    /// The six fields are on disk.
    Installed,
    /// A peer folded this shard after this pass started, so this pass's figure is the older of
    /// the two and was discarded. Newest-`scanned_at` wins.
    DeclinedNewerScan,
}

/// One pass's result.
#[derive(Debug, Clone, Default)]
pub struct StSizeFoldOutcome {
    /// Shards whose six fields this pass installed.
    pub installed: Vec<Shard>,
    /// Shards a peer had folded more recently.
    pub declined_newer: Vec<Shard>,
    /// Shards whose visit or install failed. Each keeps its previous document.
    pub failed: Vec<Shard>,
    /// The `ranges/` root population.
    pub legacy_flat: LegacyFlatFigure,
    /// How long the pass took.
    pub duration: Duration,
    /// Whether the pass stopped on its wall-clock budget with shards still unvisited.
    pub budget_exhausted: bool,
    /// Whether shard enumeration failed, which makes the pass's coverage unknown.
    pub enumeration_failed: bool,
}

/// Default interval between folds: one hour.
///
/// **A planning figure with ±2× headroom, not a measurement of a production cache.** The
/// hour comes from a synthetic scratch subtree of 1-byte files on a shared live EFS volume,
/// from a harness whose sibling occupancy measurement disagrees with an earlier table by an
/// unexplained 40% and is non-monotonic across occupancy — and EFS is not the shared-storage
/// backend the deployment guides recommend. Treat it as the starting point for the scaling
/// below rather than as the interval a large volume will actually run at.
pub(crate) const DEFAULT_SHARD_FOLD_INTERVAL_SECS: u64 = 3_600;

/// How many times the last fold's own duration the next interval must be, at minimum.
///
/// **This is what makes the interval scale with population rather than with a constant.** A
/// fixed hour breaks at large populations: the same traversal over roughly ten times the
/// design point's range count takes roughly ten hours, so an hourly schedule would ask for a
/// fold every hour that cannot finish inside ten. Scaling off the *measured* duration of the
/// last fold sizes the interval on occupancy — which is what the cost actually tracks — and
/// needs no rate constant, so there is no figure here to be withdrawn when a rate is
/// re-measured.
///
/// Two, so a volume spends at most about half its time folding. One would schedule the next
/// fold for the instant the last one ended.
const DURATION_SLACK: u64 = 2;

/// Seconds the last completed fold took. 0 until one completes in this process.
static LAST_FOLD_DURATION_SECS: AtomicU64 = AtomicU64::new(0);

/// When the last fold completed, seconds since the epoch. 0 until this process has either
/// completed a fold or seeded the value from the volume (see [`maybe_run_st_size_fold`]).
static LAST_FOLD_COMPLETED_SECS: AtomicU64 = AtomicU64::new(0);

/// A fold is running in this process right now.
static FOLD_IN_PROGRESS: AtomicBool = AtomicBool::new(false);

/// How many times a scheduling tick found a fold already running.
static FOLDS_DECLINED_OVERLAP_TOTAL: AtomicU64 = AtomicU64::new(0);

/// Seconds the last completed fold took.
pub fn last_fold_duration_secs() -> u64 {
    LAST_FOLD_DURATION_SECS.load(Ordering::Relaxed)
}

/// How many scheduling ticks were declined because a fold was already running.
///
/// A non-zero value is not an error: it is the never-overlap rule doing its job, and it is the
/// signal that the configured interval is shorter than the volume can sustain.
pub(crate) fn folds_declined_overlap_total() -> u64 {
    FOLDS_DECLINED_OVERLAP_TOTAL.load(Ordering::Relaxed)
}
/// `_shard_state` documents this process's passes deleted for shards with no tree left
/// ([`reap_vanished_shard_state`]): `/metrics` `cache.shard_state_reaped_total`.
static SHARD_STATE_REAPED_TOTAL: AtomicU64 = AtomicU64::new(0);
/// Empty directories under `ranges/` and `metadata/` this process's passes removed
/// ([`remove_empty_shard_dirs`]): `/metrics` `cache.empty_shard_dirs_removed_total`.
static EMPTY_SHARD_DIRS_REMOVED_TOTAL: AtomicU64 = AtomicU64::new(0);
/// `_shard_state` documents deleted since this process started.
pub(crate) fn shard_state_reaped_total() -> u64 {
    SHARD_STATE_REAPED_TOTAL.load(Ordering::Relaxed)
}
/// Empty shard directories removed since this process started.
pub(crate) fn empty_shard_dirs_removed_total() -> u64 {
    EMPTY_SHARD_DIRS_REMOVED_TOTAL.load(Ordering::Relaxed)
}
/// How long a leaf directory must have been empty, by its mtime, before a visit removes it.
/// A fill creates its leaf with `create_dir_all`, so a directory a fill has just made is young;
/// one emptied an hour ago is not, and a fill that finds it gone retries `create_dir_all` once.
pub(crate) const EMPTY_LEAF_MIN_AGE: Duration = Duration::from_secs(60 * 60);

/// The interval actually enforced: the configured value, raised to
/// [`DURATION_SLACK`] × the last fold's measured duration when that is larger.
///
/// Never lowers the configured interval. An operator who asks for a longer interval than the
/// volume needs gets what they asked for; an operator who asks for one the volume cannot
/// sustain gets the sustainable one and a WARN.
pub(crate) fn effective_interval_secs(configured_secs: u64) -> u64 {
    let floor = last_fold_duration_secs().saturating_mul(DURATION_SLACK);
    configured_secs.max(floor)
}

/// The three figures that make this pass observable.
///
/// # Why a declined-overlap counter is the one that matters
///
/// This pass's characteristic failure is **silent**. A tick that finds a pass already running
/// returns `None`, which is a normal outcome and not an error; it does not touch the cadence
/// timestamp, and it logs at `debug`. So a deployment where the pass never once completes looks
/// identical on every other signal to one where it completes on schedule — the figures on disk
/// are simply older, and nothing says why.
/// [`StSizeFoldGauges::st_size_folds_declined_overlap_total`] is the discriminator, which is why
/// it is exported rather than left as a process-local counter.
///
/// # Two are per-instance, one is fleet-wide
///
/// The duration and the decline count are process-local atomics, so they describe **this**
/// instance and a zero on one instance says nothing about the fleet. The scan age is read from
/// the shared volume and so is the same on every instance that can read it.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct StSizeFoldGauges {
    /// Seconds the last completed pass took, in this process. 0 before one completes, and 0 for
    /// a pass that finished inside a second — this is a whole-second figure, so a zero is not
    /// evidence that nothing ran. Read it with the scan age below.
    pub st_size_fold_last_duration_secs: u64,

    /// Scheduling ticks declined because a pass was already running, since process start.
    ///
    /// **Non-zero is not an error** — it is the never-overlap rule working, and it says the
    /// configured interval is shorter than this volume can sustain. A value that keeps climbing
    /// while the scan age below also climbs is the failure this gauge exists for: the pass is
    /// being asked for repeatedly and finishing never.
    pub st_size_folds_declined_overlap_total: u64,
    /// `_shard_state` documents this process's passes deleted for shards with no tree left
    /// (checkpoint, repair and orphan checkpoints, and the three claims), since process start.
    #[serde(default)]
    pub shard_state_reaped_total: u64,
    /// Empty leaf and shard directories under `ranges/` and `metadata/` this process's passes
    /// removed, since process start.
    #[serde(default)]
    pub empty_shard_dirs_removed_total: u64,
    /// `max` over shards of `now − scanned_at`, seconds — the age of the **stalest** shard
    /// contributing to the per-shard aggregate.
    ///
    /// A maximum rather than a mean, for the same reason the rolling pass's own age gauge is:
    /// an aggregate is only as fresh as its stalest component, and a mean hides exactly the
    /// shard that is not being visited.
    ///
    /// `None` is the UNREADABLE-or-INCOMPLETE sentinel and never a zero. It means one of three
    /// things, all of which make a number a lie: a shard's document could not be read, no shard
    /// has a figure yet, or **at least one shard has no `scanned_at`** — a partial membership.
    /// A maximum taken over a subset of shards is indistinguishable from a fresher cache.
    pub st_size_fold_oldest_shard_scan_age_secs: Option<u64>,

    /// Σ `byte_sum` over every shard document on the volume, bytes: the per-shard aggregate's own
    /// total, published beside `total_cache_size` so the two can be compared. **Observation only**:
    /// nothing in this release reads it to decide anything.
    ///
    /// `None` is the UNREADABLE-or-INCOMPLETE sentinel and never a partial sum. It means no shard
    /// document exists, a document could not be read, or **at least one document carries no
    /// `byte_sum`** (a shard no `st_size` pass has folded). A sum over a subset of shards reads as a
    /// smaller cache and would show up as a drift that is not one.
    ///
    /// Sums every `.bin` file under the shards, orphans included (see the module doc), so it can
    /// exceed `SizeState.total_size` by the orphan bytes. Legacy flat `ranges/` root files are in no
    /// shard document and are not in this sum.
    pub shard_sum_bytes: Option<u64>,

    /// `shard_sum_bytes − SizeState.total_size`, signed bytes; `None` exactly when `shard_sum_bytes`
    /// is. `total_size` is the `ranges/` bytes alone: `total_cache_size` also holds in-progress part
    /// bytes, which no shard document counts, so it is not the operand. Expected near zero on a
    /// settled cache, plus the orphan bytes; a positive value means the shard documents hold more
    /// than the accounted total.
    ///
    /// On a `/metrics` request the sum is the last full collection's and the total is read now, so
    /// the difference mixes a membership of up to one collection interval old with the live total.
    pub shard_sum_drift_bytes: Option<i64>,
}

/// Collect the three gauges. Safe to call from a metrics scrape.
///
/// # The caller supplies the document set, and that is what removed the doubled read
///
/// The scan age cannot be computed from process-local state: an instance's own last pass says
/// nothing about a shard some other instance folded, or about a shard no instance has reached.
/// It is therefore derived from the per-shard document set — one directory listing plus one small
/// file per shard on shared storage.
///
/// **That listing used to be paid TWICE per scrape**, because this collector read the set from its
/// own entry point while the staged fold's gauge collector read the same set from its own, and the
/// two could not share without a signature change. This is that signature change: the set arrives
/// as an argument, so `/metrics` traverses `checkpoints/` once and both collectors read the same
/// traversal.
///
/// Two consequences worth stating, because neither is visible from the type:
///
/// - **The figures are now mutually consistent.** Two reads microseconds apart could straddle a
///   peer's checkpoint install, so the staged fold's gauges and this scan age could describe two
///   different memberships. One traversal makes that unconstructible rather than merely unlikely.
/// - **This function no longer touches the filesystem at all.** Its cost is the caller's.
///
/// [`oldest_shard_scan_age_secs`] remains for callers that hold only a path and are not on a hot
/// path.
pub fn collect_st_size_fold_gauges(checkpoints: &ShardCheckpointSet) -> StSizeFoldGauges {
    StSizeFoldGauges {
        st_size_fold_last_duration_secs: last_fold_duration_secs(),
        st_size_folds_declined_overlap_total: folds_declined_overlap_total(),
        shard_state_reaped_total: shard_state_reaped_total(),
        empty_shard_dirs_removed_total: empty_shard_dirs_removed_total(),
        st_size_fold_oldest_shard_scan_age_secs: oldest_shard_scan_age_from_checkpoints(
            checkpoints,
        ),
        shard_sum_bytes: shard_sum_from_checkpoints(checkpoints),
        // The total is the caller's: this function holds only the document set.
        shard_sum_drift_bytes: None,
    }
}

/// Σ `byte_sum` over the set, or `None` unless the set is complete, non-empty, and **every**
/// document carries a `byte_sum`. Never a partial sum. See
/// [`StSizeFoldGauges::shard_sum_bytes`].
pub fn shard_sum_from_checkpoints(set: &ShardCheckpointSet) -> Option<u64> {
    if !set.is_complete() {
        return None;
    }
    let mut sum: Option<u64> = None;
    for (_shard, checkpoint) in set.iter() {
        // `?` on a missing key is the whole point: one unfolded shard makes the sum unknown.
        let bytes = checkpoint.other.get("byte_sum").and_then(|v| v.as_u64())?;
        sum = Some(sum.unwrap_or(0).saturating_add(bytes));
    }
    sum
}

/// `sum − total` in signed bytes, saturating at the `i64` range; `None` when there is no sum.
pub fn shard_sum_drift_bytes(sum: Option<u64>, total: u64) -> Option<i64> {
    sum.map(|s| {
        (i128::from(s) - i128::from(total)).clamp(i64::MIN as i128, i64::MAX as i128) as i64
    })
}

/// Age in seconds of the stalest shard figure this pass has installed, or `None`.
///
/// Reads the document set itself. Prefer [`oldest_shard_scan_age_from_checkpoints`] on any path
/// that already holds a set — the scrape path does, and reading it twice there is the cost this
/// split exists to remove.
///
/// See [`StSizeFoldGauges::st_size_fold_oldest_shard_scan_age_secs`] for what `None` means and
/// why it is not a zero.
fn oldest_shard_scan_age_secs(cache_dir: &Path) -> Option<u64> {
    oldest_shard_scan_age_from_checkpoints(&read_shard_checkpoints(cache_dir))
}

/// [`oldest_shard_scan_age_secs`] over a set the caller already holds.
///
/// The whole derivation is a fold over the set plus a clock read, which is what makes the
/// de-duplication above sound: there is no second input this could need, so a shared set cannot
/// give a different answer from a private one.
pub(crate) fn oldest_shard_scan_age_from_checkpoints(set: &ShardCheckpointSet) -> Option<u64> {
    if !set.is_complete() {
        return None;
    }
    let now = now_nanos();
    let mut stalest: Option<u64> = None;
    for (_shard, checkpoint) in set.iter() {
        // A shard with no `scanned_at` has never been folded, so the set is not a complete
        // membership and no maximum over it is honest. Absence is a missing key, which is
        // exactly what this pass's install discipline guarantees it will be.
        let scanned_at = checkpoint
            .other
            .get("scanned_at")
            .and_then(|v| v.as_u64())?;
        let age = now.saturating_sub(scanned_at) / 1_000_000_000;
        stalest = Some(stalest.map_or(age, |s: u64| s.max(age)));
    }
    stalest
}

/// [`oldest_shard_scan_age_secs`] off the async runtime: it lists `checkpoints/` and reads one
/// document per shard, which is blocking I/O on shared storage.
///
/// `None` (a cold volume, an unreadable document, a shard with no `scanned_at`, or a failed
/// task) means the volume cannot show it is fresh, and the caller folds.
///
/// Taken from a fresh [`StSizeAggregate`] when it holds the figure, which is one small read;
/// the document set is read only otherwise.
async fn volume_scan_age_secs(cache_dir: &Path) -> Option<u64> {
    let dir = cache_dir.to_path_buf();
    tokio::task::spawn_blocking(move || {
        read_fresh_aggregate(&dir)
            .and_then(|a| a.oldest_scan_age_secs(now_nanos()))
            .or_else(|| oldest_shard_scan_age_secs(&dir))
    })
    .await
    .ok()
    .flatten()
}

/// Schema of [`StSizeAggregate`]. A reader treats any other value as absent.
pub(crate) const ST_SIZE_AGGREGATE_SCHEMA: u32 = 1;
/// How many of its writer's effective fold intervals an aggregate stays fresh for.
///
/// Two. A pass runs when the stalest shard's `scanned_at` is one effective interval old, plus
/// at most a tenth of it in per-instance jitter ([`seed_jitter_secs`]), and takes at most half
/// an interval, because the interval is raised to [`DURATION_SLACK`] times the last pass's
/// duration. So on a fleet whose passes complete, a pass writes a new aggregate within 1.6
/// intervals of the last one. An aggregate older than two intervals means passes are not
/// completing (or only a 3.0.8 proxy is running them), and readers go back to the full read.
const AGGREGATE_FRESH_INTERVALS: u64 = 2;
/// How far in the future an aggregate's `completed_at` may be and still count as fresh, for a
/// writer whose clock runs ahead of the reader's.
pub(crate) const AGGREGATE_CLOCK_SKEW_SECS: u64 = 60;
/// This process's configured fold interval, seconds, as [`maybe_run_st_size_fold`] last saw it;
/// 0 before its first tick, when [`DEFAULT_SHARD_FOLD_INTERVAL_SECS`] stands in.
static OWN_CONFIGURED_INTERVAL_SECS: AtomicU64 = AtomicU64::new(0);
/// This process's effective fold interval ([`effective_interval_secs`]), which bounds how long
/// any aggregate stays fresh for this process ([`StSizeAggregate::is_fresh_at`]).
fn own_effective_interval_secs() -> u64 {
    let configured = match OWN_CONFIGURED_INTERVAL_SECS.load(Ordering::Relaxed) {
        0 => DEFAULT_SHARD_FOLD_INTERVAL_SECS,
        secs => secs,
    };
    effective_interval_secs(configured)
}
/// A hash of the last malformed aggregate document a WARN named, so a reader logs one WARN
/// per document rather than one per read; 0 before the first.
static LAST_MALFORMED_AGGREGATE_WARNED: AtomicU64 = AtomicU64::new(0);
/// `now − at` in whole seconds, or `None` for a timestamp more than
/// [`AGGREGATE_CLOCK_SKEW_SECS`] ahead of `now_nanos`. Saturating such a timestamp to an age of
/// 0 would let a writer with a fast clock, or a tampered document, report the volume as just
/// scanned and hold the fold back.
fn age_unless_ahead(at_nanos: u64, now_nanos: u64) -> Option<u64> {
    let allowance = AGGREGATE_CLOCK_SKEW_SECS.saturating_mul(1_000_000_000);
    if at_nanos > now_nanos.saturating_add(allowance) {
        return None;
    }
    Some(now_nanos.saturating_sub(at_nanos) / 1_000_000_000)
}
/// What the last completed `st_size` pass read from the shard checkpoint set:
/// `metadata/_shard_state/st_size_aggregate.json`.
///
/// Written by [`maybe_run_st_size_fold`] after each pass, from one read of the set taken after
/// the pass's last install ([`publish_st_size_aggregate`]). Three whole-population readers take
/// their figure from it while it is fresh ([`StSizeAggregate::is_fresh_at`]) and read every
/// checkpoint only when it is absent, unparseable, of another schema, stale, or holds no
/// figure for them: the read-tier selection's histogram
/// ([`crate::cache_size_tracker::global_size_histogram`]), this pass's own cadence gate
/// ([`volume_scan_age_secs`]), and the staged-authority readiness record
/// ([`crate::staged_fold::rotation_evidence_preferring_aggregate`]), whose `Permitted` verdict
/// is re-read from the set before the epoch is activated.
///
/// Each figure is the one a full read returned when the aggregate was written. Between writes a
/// pass only moves `scanned_at` and `staged_scanned_at` forward, so for every checkpoint the
/// aggregate saw, an age taken from it is never younger than a full read's. A checkpoint
/// created after it, or made unreadable, is not in it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct StSizeAggregate {
    /// [`ST_SIZE_AGGREGATE_SCHEMA`].
    pub schema: u32,
    /// When the set was read, seconds since the epoch. Taken before the read, so the document
    /// never claims to be younger than its inputs.
    pub completed_at: u64,
    /// The writer's effective fold interval, seconds ([`effective_interval_secs`]).
    pub interval_secs: u64,
    /// Σ `byte_sum` over the set, as [`shard_sum_from_checkpoints`] computes it.
    pub shard_sum_bytes: Option<u64>,
    /// The stalest shard's `scanned_at`, nanoseconds; `None` exactly when
    /// [`oldest_shard_scan_age_from_checkpoints`] is.
    pub oldest_scanned_at: Option<u64>,
    /// The stalest shard's `staged_scanned_at`, nanoseconds; `None` when the set is incomplete
    /// or empty, as [`crate::staged_fold::rotation_evidence`] is.
    pub stalest_staged_scanned_at: Option<u64>,
    /// The element-wise sum of every checkpoint's histogram, as
    /// [`crate::cache_size_tracker::histogram_of_set`] computes it.
    pub histogram: Option<Vec<u64>>,
    /// The instance that wrote it.
    pub written_by: String,
}
impl StSizeAggregate {
    /// The figures a full read of `set` gives.
    pub(crate) fn from_set(
        set: &ShardCheckpointSet,
        completed_at: u64,
        interval_secs: u64,
        written_by: &str,
    ) -> Self {
        let oldest_scanned_at = if set.is_complete() {
            set.iter()
                .map(|(_, c)| c.other.get("scanned_at").and_then(|v| v.as_u64()))
                // One shard without a `scanned_at` makes the whole figure `None`.
                .try_fold(None, |oldest: Option<u64>, at| {
                    at.map(|at| Some(oldest.map_or(at, |o| o.min(at))))
                })
                .flatten()
        } else {
            None
        };
        let stalest_staged_scanned_at = if set.is_complete() {
            set.iter().map(|(_, c)| c.staged_scanned_at).min()
        } else {
            None
        };
        Self {
            schema: ST_SIZE_AGGREGATE_SCHEMA,
            completed_at,
            interval_secs,
            shard_sum_bytes: shard_sum_from_checkpoints(set),
            oldest_scanned_at,
            stalest_staged_scanned_at,
            histogram: crate::cache_size_tracker::histogram_of_set(set),
            written_by: written_by.to_string(),
        }
    }
    /// Whether a reader at `now_secs` whose effective fold interval is `own_interval_secs` may
    /// take its figure from this document: the schema it knows, and written no more than
    /// [`AGGREGATE_FRESH_INTERVALS`] intervals ago, the interval being the smaller of its
    /// writer's and the reader's.
    ///
    /// The smaller interval, because `interval_secs` is whatever the last process to complete a
    /// pass wrote, on a volume every proxy can write: a peer configured with a longer interval,
    /// or a tampered document, must not keep the figure fresh past this process's own schedule.
    pub(crate) fn is_fresh_at(&self, now_secs: u64, own_interval_secs: u64) -> bool {
        let interval = self.interval_secs.min(own_interval_secs);
        self.schema == ST_SIZE_AGGREGATE_SCHEMA
            && interval > 0
            && self.completed_at <= now_secs.saturating_add(AGGREGATE_CLOCK_SKEW_SECS)
            && now_secs.saturating_sub(self.completed_at)
                <= interval.saturating_mul(AGGREGATE_FRESH_INTERVALS)
    }
    /// Whether every figure a reader uses as an index is in range: the histogram, when present,
    /// has exactly [`HISTOGRAM_CLASSES`] classes. The read tier shifts by each class's index,
    /// so 56 or more would reach a shift of 64 bits.
    pub(crate) fn is_well_formed(&self) -> bool {
        self.histogram
            .as_ref()
            .is_none_or(|h| h.len() == HISTOGRAM_CLASSES)
    }
    /// `now − oldest_scanned_at`, whole seconds; `None` for a timestamp ahead of `now_nanos` by
    /// more than the clock-skew allowance ([`age_unless_ahead`]).
    pub(crate) fn oldest_scan_age_secs(&self, now_nanos: u64) -> Option<u64> {
        self.oldest_scanned_at
            .and_then(|at| age_unless_ahead(at, now_nanos))
    }
    /// `now − stalest_staged_scanned_at`, whole seconds; `None` for a timestamp ahead of
    /// `now_nanos` by more than the clock-skew allowance ([`age_unless_ahead`]).
    pub(crate) fn stalest_staged_age_secs(&self, now_nanos: u64) -> Option<u64> {
        self.stalest_staged_scanned_at
            .and_then(|at| age_unless_ahead(at, now_nanos))
    }
}
/// `metadata/_shard_state/st_size_aggregate.json`.
pub(crate) fn st_size_aggregate_path(cache_dir: &Path) -> PathBuf {
    cache_dir
        .join("metadata")
        .join("_shard_state")
        .join("st_size_aggregate.json")
}
/// The aggregate, when it parses, is well formed ([`StSizeAggregate::is_well_formed`]), has the
/// known schema and is fresh now; `None` otherwise. One small read.
pub(crate) fn read_fresh_aggregate(cache_dir: &Path) -> Option<StSizeAggregate> {
    read_fresh_aggregate_within(cache_dir, own_effective_interval_secs())
}
/// [`read_fresh_aggregate`] for a reader whose effective interval is `own_interval_secs`.
pub(crate) fn read_fresh_aggregate_within(
    cache_dir: &Path,
    own_interval_secs: u64,
) -> Option<StSizeAggregate> {
    let path = st_size_aggregate_path(cache_dir);
    let text = std::fs::read_to_string(&path).ok()?;
    let aggregate: StSizeAggregate = serde_json::from_str(&text).ok()?;
    if !aggregate.is_well_formed() {
        warn_malformed_aggregate_once(&path, &text, &aggregate);
        return None;
    }
    aggregate
        .is_fresh_at(unix_secs(), own_interval_secs)
        .then_some(aggregate)
}
/// One WARN per malformed document, however many readers meet it.
fn warn_malformed_aggregate_once(path: &Path, text: &str, aggregate: &StSizeAggregate) {
    use std::hash::{Hash, Hasher};
    let mut hasher = std::collections::hash_map::DefaultHasher::new();
    text.hash(&mut hasher);
    let id = hasher.finish() | 1;
    if LAST_MALFORMED_AGGREGATE_WARNED.swap(id, Ordering::Relaxed) != id {
        warn!(
            "st_size fold: {:?} (written by {:?}) holds a histogram of {} classes where {} \
             are expected, so its readers read every shard checkpoint instead",
            path,
            aggregate.written_by,
            aggregate.histogram.as_ref().map_or(0, Vec::len),
            HISTOGRAM_CLASSES
        );
    }
}
/// Read the checkpoint set once and write the aggregate of it atomically (temp file, `fsync`,
/// rename). Blocking shared-storage I/O.
pub(crate) fn publish_st_size_aggregate(
    cache_dir: &Path,
    interval_secs: u64,
    written_by: &str,
) -> std::io::Result<StSizeAggregate> {
    use std::io::Write;
    let completed_at = unix_secs();
    let set = read_shard_checkpoints(cache_dir);
    let aggregate = StSizeAggregate::from_set(&set, completed_at, interval_secs, written_by);
    let path = st_size_aggregate_path(cache_dir);
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent)?;
    }
    let body = serde_json::to_vec(&aggregate).map_err(std::io::Error::other)?;
    let tmp = path.with_extension(format!(
        "json.tmp.{}.{:08x}",
        std::process::id(),
        fastrand::u32(..)
    ));
    let written = (|| {
        let mut file = std::fs::File::create(&tmp)?;
        file.write_all(&body)?;
        file.sync_all()?;
        std::fs::rename(&tmp, &path)
    })();
    if written.is_err() {
        let _ = std::fs::remove_file(&tmp);
    }
    written.map(|()| aggregate)
}
fn unix_secs() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0)
}

/// Run a fold if the interval has elapsed and no fold is already running.
///
/// # Never overlapping itself is enforced by scheduling, not by the estimate being right
///
/// Two independent mechanisms, and the second is the one that holds when the first is
/// misconfigured:
///
/// 1. [`effective_interval_secs`] raises the interval to twice the last fold's measured
///    duration, so the *schedule* does not ask for an overlapping fold in the first place.
/// 2. `FOLD_IN_PROGRESS` is a compare-exchange, so even an interval of one second cannot
///    start a second fold. A tick that finds a fold running returns `None` immediately,
///    counts itself in [`folds_declined_overlap_total`], and **does not touch the cadence
///    timestamp** — so the next tick retries rather than the decline consuming an interval.
///
/// A fold still running when the next interval arrives therefore simply continues; the
/// arriving tick is declined and the pass is not interrupted, restarted, or duplicated.
///
/// # The interval is a property of the volume, not of the process
///
/// When the process-local cadence says a fold is due, including the first tick after a
/// process start, the gate reads the age of the stalest shard's `scanned_at` from the shared
/// volume. If that age is inside the interval, no fold runs and the process-local timestamp is
/// seeded to `now − age`, so the next fold falls due when the stalest shard ages past the
/// interval. A restart, or a rolling restart of the whole fleet, inside the interval therefore
/// folds nothing, and a peer's recent fold counts for this instance too.
///
/// A volume that cannot show it is fresh still folds: no shard documents (a cold volume), an
/// unreadable document, or any shard without a `scanned_at`. A pass that ran out of budget
/// leaves its unvisited shards at their older ages, so the next process to check folds.
///
/// The volume is read only when the process-local cadence says a fold is due, so it costs one
/// read per interval, not one per tick: of the aggregate the last pass wrote while it is fresh,
/// and of every shard document otherwise.
///
/// A pass that completes writes that aggregate ([`publish_st_size_aggregate`]) with this
/// process's effective interval.
///
/// `None` means no fold ran, which is a normal outcome and not an error.
pub async fn maybe_run_st_size_fold(
    cache_dir: &Path,
    configured_interval: Duration,
    max_duration: Duration,
    instance_id: &str,
) -> Option<StSizeFoldOutcome> {
    let configured_secs = configured_interval.as_secs();
    OWN_CONFIGURED_INTERVAL_SECS.store(configured_secs, Ordering::Relaxed);
    let effective = effective_interval_secs(configured_secs);
    if effective > configured_secs {
        debug!(
            "st_size fold: configured interval {}s raised to {}s, which is {}x the last \
             fold's measured {}s. The volume cannot sustain the configured interval.",
            configured_secs,
            effective,
            DURATION_SLACK,
            last_fold_duration_secs()
        );
    }

    let now = unix_secs();
    let last = LAST_FOLD_COMPLETED_SECS.load(Ordering::Relaxed);
    if last != 0 && now.saturating_sub(last) < effective {
        return None;
    }

    // Process-local cadence says a fold is due. Before paying for one, ask the volume: if every
    // shard was folded inside the interval, by this process before a restart or by a peer, the
    // volume is not due and this process's cadence is re-seeded from it.
    if let Some(age) = volume_scan_age_secs(cache_dir).await {
        if age < effective {
            // Every instance reads the same volume age, so an unjittered seed puts the whole
            // fleet due at the same second and every instance walks the volume together.
            let jitter = seed_jitter_secs(instance_id, effective);
            let seeded = now.saturating_sub(age).saturating_add(jitter);
            LAST_FOLD_COMPLETED_SECS.store(seeded.max(1), Ordering::Relaxed);
            info!(
                "st_size fold: not due. The stalest shard on the volume was folded {}s ago, \
                 inside the {}s interval, so this process's cadence is seeded from the volume \
                 and the next fold is due in {}s ({}s of it per-instance jitter).",
                age,
                effective,
                (effective - age).saturating_add(jitter),
                jitter
            );
            return None;
        }
    }

    if FOLD_IN_PROGRESS
        .compare_exchange(false, true, Ordering::SeqCst, Ordering::SeqCst)
        .is_err()
    {
        FOLDS_DECLINED_OVERLAP_TOTAL.fetch_add(1, Ordering::Relaxed);
        debug!(
            "st_size fold: a fold is already running, so this tick is declined. The cadence \
             timestamp is untouched, so the next tick retries."
        );
        return None;
    }

    // Clears the flag on every exit, including an abort: the consolidator runs this pass on its
    // own task and aborts that task at shutdown, and a flag left set would refuse every later
    // pass in the process.
    let _reset = scopeguard::guard((), |()| FOLD_IN_PROGRESS.store(false, Ordering::SeqCst));

    let outcome = run_st_size_fold(cache_dir, instance_id, max_duration).await;

    let finished = unix_secs();
    if outcome.enumeration_failed {
        // Nothing was folded, so this is not a completion. The duration is not recorded (it
        // measures a failed listing, not a traversal) and the cadence is stamped so the next
        // attempt falls due after the bounded backoff rather than a whole interval.
        let backoff = enumeration_failure_backoff_secs(effective);
        LAST_FOLD_COMPLETED_SECS.store(
            finished
                .saturating_add(backoff)
                .saturating_sub(effective)
                .max(1),
            Ordering::Relaxed,
        );
        warn!(
            "st_size fold: shard enumeration failed; retrying in {}s rather than after the {}s \
             interval",
            backoff, effective
        );
    } else {
        LAST_FOLD_DURATION_SECS.store(outcome.duration.as_secs(), Ordering::Relaxed);
        LAST_FOLD_COMPLETED_SECS.store(finished, Ordering::Relaxed);
        let dir = cache_dir.to_path_buf();
        let writer = instance_id.to_string();
        match tokio::task::spawn_blocking(move || {
            publish_st_size_aggregate(&dir, effective, &writer)
        })
        .await
        {
            Ok(Ok(_)) => {}
            Ok(Err(e)) => warn!(
                "st_size fold: could not write {:?}: {}. Its readers read every shard \
                 checkpoint until a pass writes it.",
                st_size_aggregate_path(cache_dir),
                e
            ),
            Err(e) => warn!(
                "st_size fold: writing the size aggregate did not complete: {}. Its readers \
                 read every shard checkpoint until a pass writes it.",
                e
            ),
        }
    }
    Some(outcome)
}

/// Longest wait before retrying a pass whose shard enumeration failed: five minutes.
const ENUMERATION_FAILURE_BACKOFF_MAX_SECS: u64 = 300;

/// The retry delay after an enumeration failure: a tenth of the effective interval, at least
/// one second, at most [`ENUMERATION_FAILURE_BACKOFF_MAX_SECS`], and never past the interval
/// itself. A tenth keeps a short test interval testable and an hourly one at six minutes,
/// capped to five.
pub fn enumeration_failure_backoff_secs(effective_secs: u64) -> u64 {
    (effective_secs / 10)
        .clamp(1, ENUMERATION_FAILURE_BACKOFF_MAX_SECS)
        .min(effective_secs)
}

/// Per-instance delay added to a schedule seeded from the volume's age, seconds: stable for an
/// instance id, in `[0, effective / 10)`, so instances reading the same volume age fall due at
/// different moments. Derived from a BLAKE3 hash of the instance id, so it survives a restart.
///
/// Strictly below a tenth: an interval under ten seconds gets no jitter.
pub fn seed_jitter_secs(instance_id: &str, effective_secs: u64) -> u64 {
    let span = effective_secs / 10;
    if span == 0 {
        return 0;
    }
    let hash = blake3::hash(instance_id.as_bytes());
    let mut first = [0u8; 8];
    first.copy_from_slice(&hash.as_bytes()[..8]);
    u64::from_le_bytes(first) % span
}

/// Whether a fold is running in this process right now.
///
/// Lets a scheduler decline to ask for a fold while one runs, so a tick that could never start
/// one is not counted in [`folds_declined_overlap_total`]. The compare-exchange in
/// [`maybe_run_st_size_fold`] still decides; this is a peek.
pub fn fold_in_progress() -> bool {
    FOLD_IN_PROGRESS.load(Ordering::SeqCst)
}

/// One fold pass: enumerate shards, order them, visit each, install its six fields as it goes.
///
/// # Order: unreached shards first, then stalest first
///
/// The pass reads the checkpoint set once at its start (off the async runtime) and visits
/// shards in `fold_order`: shards with no checkpoint document, then shards whose document
/// has no `scanned_at`, then the rest by oldest `scanned_at`, with the shard key breaking ties.
/// A pass that runs out of budget therefore leaves the shards it did not reach at the front of
/// the next pass, and successive passes cover the whole population: with `k` shards per pass,
/// every shard has a figure within `ceil(N / k)` passes. If the checkpoint read fails, the pass
/// logs it and visits in key order.
///
/// Two instances whose passes start close together read the same set and so visit in the
/// same order. The per-document lock and [`install_fold_fields`]' newest-`scanned_at` rule
/// make the second visit to a shard either install a full recount over the first or discard
/// itself, so the overlap costs repeated traversal and never a wrong figure.
///
/// # Abortability
///
/// The shard is the unit. The wall-clock budget is checked at the **top** of the shard loop,
/// before a shard is selected and before any of its leaves are read, so a shard is visited
/// whole or not at all and no half-figure can be installed. A pass that runs out of budget
/// leaves a **mixed-age but well-defined** sum: every shard it reached carries a fresh
/// `scanned_at`, every shard it did not carries its previous one, and the per-shard ages are
/// what make the mix visible. Failing to complete inside the budget is slower convergence,
/// not a correctness failure.
///
/// `max_duration` of zero means unbounded.
pub async fn run_st_size_fold(
    cache_dir: &Path,
    instance_id: &str,
    max_duration: Duration,
) -> StSizeFoldOutcome {
    run_st_size_fold_capped(cache_dir, instance_id, max_duration, None).await
}

/// [`run_st_size_fold`] with an optional cap on shards visited per pass. The cap is a
/// deterministic stand-in for the wall-clock budget, so a test can bound a pass by count.
pub(crate) async fn run_st_size_fold_capped(
    cache_dir: &Path,
    instance_id: &str,
    max_duration: Duration,
    max_shards: Option<usize>,
) -> StSizeFoldOutcome {
    let started = Instant::now();
    let pass_start_nanos = now_nanos();
    let mut outcome = StSizeFoldOutcome::default();

    let shards = match enumerate_shards(cache_dir) {
        Ok(s) => s,
        Err(e) => {
            warn!(
                "st_size fold: could not enumerate shards under {:?}: {}. No shard is folded \
                 this pass; every previous figure stays on disk.",
                cache_dir, e
            );
            outcome.enumeration_failed = true;
            outcome.duration = started.elapsed();
            return outcome;
        }
    };

    let dir = cache_dir.to_path_buf();
    let checkpoints = match tokio::task::spawn_blocking(move || read_shard_checkpoints(&dir)).await
    {
        // The root listing failed: `read_shard_checkpoints` reports that as one unreadable
        // file and nothing read, so no document's absence or age is known.
        Ok(set) if set.files_read == 0 && set.files_unreadable > 0 => {
            warn!(
                "st_size fold: the checkpoint directory under {:?} could not be listed, so \
                 this pass visits shards in key order rather than unreached-then-stalest first",
                cache_dir
            );
            None
        }
        Ok(set) => Some(set),
        Err(e) => {
            warn!(
                "st_size fold: reading the checkpoint set failed ({}), so this pass visits \
                 shards in key order rather than unreached-then-stalest first",
                e
            );
            None
        }
    };
    let order = fold_order(&shards, checkpoints.as_ref());
    // The pending credits and removal debits a reap must find silent, read once per pass and
    // only if some visited shard has no tree left.
    let mut reap_inputs: Option<ReapInputs> = None;

    for (visited, shard) in order.iter().enumerate() {
        let over_count = max_shards.is_some_and(|cap| visited >= cap);
        if over_count || (!max_duration.is_zero() && started.elapsed() >= max_duration) {
            outcome.budget_exhausted = true;
            debug!(
                "st_size fold: budget of {:?} spent after {} shard(s). The rest keep their \
                 previous figures, come first in the next pass, and this pass's sum is \
                 mixed-age.",
                max_duration, visited
            );
            break;
        }

        let figure = match fold_shard(cache_dir, shard).await {
            Ok(f) => f,
            Err(e) => {
                warn!(
                    "st_size fold: could not fold shard {}: {}. Its previous figure stays on \
                     disk.",
                    shard, e
                );
                outcome.failed.push(shard.clone());
                continue;
            }
        };
        if figure.unstatable > 0 {
            debug!(
                "st_size fold: {} range file(s) in shard {} were listed but could not be \
                 stat'ed, so byte_sum is short by them",
                figure.unstatable, shard
            );
        }

        match install_fold_fields(cache_dir, shard, &figure, instance_id, pass_start_nanos) {
            Ok(FoldFieldInstall::Installed) => {
                debug!(
                    "st_size fold installed shard {}: entry_count={}, range_count={}, \
                     byte_sum={}",
                    shard, figure.entry_count, figure.range_count, figure.byte_sum
                );
                outcome.installed.push(shard.clone());
                tidy_shard(cache_dir, shard, &figure, &mut reap_inputs).await;
            }
            Ok(FoldFieldInstall::DeclinedNewerScan) => {
                debug!(
                    "st_size fold: shard {} carries a newer scan than this pass started with, \
                     so this pass's older figure was discarded",
                    shard
                );
                outcome.declined_newer.push(shard.clone());
            }
            Err(e) => {
                warn!(
                    "st_size fold: could not install shard {}'s figure: {}. Its previous \
                     document is intact.",
                    shard, e
                );
                outcome.failed.push(shard.clone());
            }
        }
    }

    outcome.legacy_flat = fold_legacy_flat_root(cache_dir);
    if outcome.legacy_flat.range_count > 0 {
        debug!(
            "st_size fold: the ranges/ root holds {} legacy flat range file(s) totalling {} \
             bytes. Pass-scoped: a flat file names no shard, so no shard's figure claims it.",
            outcome.legacy_flat.range_count, outcome.legacy_flat.byte_sum
        );
    }

    outcome.duration = started.elapsed();
    outcome
}

/// The order a pass visits `shards` in: shards with no checkpoint document, then shards whose
/// document has no `scanned_at`, then the rest by oldest `scanned_at`. The shard key breaks
/// every tie, so the order is deterministic. With no checkpoint set (the read failed), key
/// order.
pub(crate) fn fold_order(
    shards: &BTreeSet<Shard>,
    checkpoints: Option<&ShardCheckpointSet>,
) -> Vec<Shard> {
    let Some(set) = checkpoints else {
        return shards.iter().cloned().collect();
    };
    let mut keyed: Vec<((u8, u64), &Shard)> = shards
        .iter()
        .map(|shard| {
            let rank = match set.get(shard) {
                None => (0, 0),
                Some(c) => match c.other.get("scanned_at").and_then(|v| v.as_u64()) {
                    None => (1, 0),
                    Some(at) => (2, at),
                },
            };
            (rank, shard)
        })
        .collect();
    // `shards` iterates in key order and the sort is stable, so equal ranks stay in key order.
    keyed.sort_by_key(|(rank, _)| *rank);
    keyed.into_iter().map(|(_, s)| s.clone()).collect()
}

/// Every `(bucket, L1)` shard named by either tree.
///
/// The union of `ranges/` and `metadata/`, not either alone: a shard whose `.bin` files have
/// all been evicted still has `.meta` files to count, and a shard mid-write can have range
/// files before its metadata leaf exists. Taking one tree only would leave the other's shards
/// carrying a stale figure indefinitely, which is the one kind of staleness the per-shard ages
/// cannot show, because an unvisited shard looks exactly like a shard that was visited and
/// found unchanged.
///
/// `L1` names are filtered through [`is_shard_level`], so a stray directory cannot become a
/// shard no cache key could ever map to.
///
/// Shards with a checkpoint document are added too. A shard whose trees are both gone (its
/// last `.meta` and `.bin` removed, or its bucket deleted) is otherwise never visited again,
/// so its document keeps the last `byte_sum` for good; visited, it folds to zero, installs
/// that, and is reaped ([`reap_vanished_shard_state`]). A checkpoint listing failure is
/// logged and costs only those shards this pass.
fn enumerate_shards(cache_dir: &Path) -> std::io::Result<BTreeSet<Shard>> {
    let mut out = BTreeSet::new();
    // A missing tree is an empty tree: neither existing is an empty cache, not a failure.
    for root in ["ranges", "metadata"] {
        shards_under_root(&cache_dir.join(root), &mut out)?;
    }
    if let Err(e) = shards_with_checkpoints(cache_dir, &mut out) {
        warn!(
            "st_size fold: could not list the shard checkpoints under {:?}: {}. Shards with \
             a checkpoint and no tree are not visited this pass.",
            cache_dir, e
        );
    }
    Ok(out)
}

/// Insert every shard named by a `metadata/_shard_state/checkpoints/{bucket}/{XX}.json`
/// document. A missing directory contributes nothing.
fn shards_with_checkpoints(cache_dir: &Path, out: &mut BTreeSet<Shard>) -> std::io::Result<()> {
    let root = StagedShardCheckpoint::path(cache_dir, &Shard::new("_", "00"));
    let Some(root) = root.parent().and_then(Path::parent) else {
        return Ok(());
    };
    let buckets = match std::fs::read_dir(root) {
        Ok(d) => d,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        Err(e) => return Err(e),
    };
    for bucket_entry in buckets.flatten() {
        let bucket_path = bucket_entry.path();
        if !bucket_path.is_dir() {
            continue;
        }
        let Some(bucket) = bucket_path
            .file_name()
            .map(|n| n.to_string_lossy().to_string())
        else {
            continue;
        };
        if bucket.starts_with('_') {
            continue;
        }
        for entry in std::fs::read_dir(&bucket_path)?.flatten() {
            let name = entry.file_name().to_string_lossy().to_string();
            // Exactly `{XX}.json`: a lock, torn or temp file names no further shard.
            if let Some(l1) = name.strip_suffix(".json") {
                if is_shard_level(l1) {
                    out.insert(Shard::new(bucket.clone(), l1));
                }
            }
        }
    }
    Ok(())
}

/// Insert every shard under one tree root (`ranges/` or `metadata/`) into `out`. A root that
/// does not exist contributes nothing.
fn shards_under_root(root_path: &Path, out: &mut BTreeSet<Shard>) -> std::io::Result<()> {
    let buckets = match std::fs::read_dir(root_path) {
        Ok(d) => d,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        Err(e) => return Err(e),
    };
    for bucket_entry in buckets.flatten() {
        let bucket_path = bucket_entry.path();
        if !bucket_path.is_dir() {
            continue;
        }
        let bucket = match bucket_path.file_name() {
            Some(n) => n.to_string_lossy().to_string(),
            None => continue,
        };
        // `_shard_state`, `_journals` and `_write_ledger` live under `metadata/` beside the
        // buckets. They are not buckets and hold no cache entries.
        if bucket.starts_with('_') {
            continue;
        }
        let l1s = match std::fs::read_dir(&bucket_path) {
            Ok(d) => d,
            Err(e) => {
                warn!(
                    "st_size fold: could not list {:?}: {}. Shards under it are not folded \
                     this pass.",
                    bucket_path, e
                );
                continue;
            }
        };
        for l1_entry in l1s.flatten() {
            let l1_path = l1_entry.path();
            if !l1_path.is_dir() {
                continue;
            }
            let l1 = match l1_path.file_name() {
                Some(n) => n.to_string_lossy().to_string(),
                None => continue,
            };
            if !is_shard_level(&l1) {
                continue;
            }
            out.insert(Shard::new(bucket.clone(), l1));
        }
    }
    Ok(())
}

/// Fold one shard: `readdir` its metadata and range leaves, `stat` each range file.
///
/// The filesystem work runs on the blocking pool. It is synchronous `readdir` plus `stat`
/// against shared storage, where a single round trip can be milliseconds, and a shard at the
/// design point's occupancy holds thousands of entries — that is not work an async worker may
/// do, because a worker blocked in `stat` is a worker not serving requests.
pub async fn fold_shard(cache_dir: &Path, shard: &Shard) -> std::io::Result<ShardFigure> {
    let cache_dir = cache_dir.to_path_buf();
    let shard = shard.clone();
    tokio::task::spawn_blocking(move || fold_shard_blocking(&cache_dir, &shard))
        .await
        .map_err(|e| std::io::Error::other(format!("st_size fold shard task failed: {e}")))?
}

/// The synchronous body of [`fold_shard`].
///
/// **`readdir` plus `stat` only — never a `.meta` parse.** Keeping the parse out is what makes
/// this fold cheap enough to run on its own cadence, and `entry_count` needs only the count of
/// `.meta` names, not their contents.
fn fold_shard_blocking(cache_dir: &Path, shard: &Shard) -> std::io::Result<ShardFigure> {
    let mut figure = ShardFigure::default();

    // `entry_count`: `.meta` names under `metadata/{bucket}/{L1}/{L2}/`.
    let meta_shard = cache_dir
        .join("metadata")
        .join(&shard.bucket)
        .join(&shard.l1);
    for leaf in shard_leaves(&meta_shard)? {
        let names = leaf_file_names(&leaf)?;
        if names.is_empty() && leaf_is_empty(&leaf) {
            figure.empty_leaves.push(leaf.clone());
        }
        for name in names {
            if is_folded_file(&name, ".meta") {
                figure.entry_count = figure.entry_count.saturating_add(1);
            }
        }
    }

    // `range_count`, `byte_sum`, `histogram`: `.bin` files under `ranges/{bucket}/{L1}/{L2}/`.
    let range_shard = cache_dir.join("ranges").join(&shard.bucket).join(&shard.l1);
    for leaf in shard_leaves(&range_shard)? {
        let names = leaf_file_names(&leaf)?;
        if names.is_empty() && leaf_is_empty(&leaf) {
            figure.empty_leaves.push(leaf.clone());
        }
        for name in names {
            if !is_folded_file(&name, ".bin") {
                continue;
            }
            match std::fs::metadata(leaf.join(&name)) {
                Ok(md) => figure.record_range(md.len()),
                // Removed between the listing and the `stat`. Eviction races a fold by design,
                // so this is expected rather than exceptional — but it is counted, because a
                // large count means something other than eviction is removing files.
                Err(_) => figure.unstatable = figure.unstatable.saturating_add(1),
            }
        }
    }

    Ok(figure)
}

/// The `{L2}` leaf directories of one shard. An absent shard directory yields none.
fn shard_leaves(shard_dir: &Path) -> std::io::Result<Vec<std::path::PathBuf>> {
    let entries = match std::fs::read_dir(shard_dir) {
        Ok(d) => d,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(e) => return Err(e),
    };
    let mut out = Vec::new();
    for entry in entries.flatten() {
        let path = entry.path();
        if path.is_dir() {
            out.push(path);
        }
    }
    Ok(out)
}

/// File names directly in one leaf directory.
fn leaf_file_names(leaf: &Path) -> std::io::Result<Vec<String>> {
    let entries = match std::fs::read_dir(leaf) {
        Ok(d) => d,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(e) => return Err(e),
    };
    let mut out = Vec::new();
    for entry in entries.flatten() {
        if entry.path().is_dir() {
            continue;
        }
        if let Some(name) = entry.path().file_name() {
            out.push(name.to_string_lossy().to_string());
        }
    }
    Ok(out)
}

/// Whether a leaf directory holds no entry at all, subdirectories included. Only asked of a
/// leaf the walk found no file in, so a populated shard costs nothing extra. An error reads as
/// not empty.
fn leaf_is_empty(leaf: &Path) -> bool {
    std::fs::read_dir(leaf).is_ok_and(|mut d| d.next().is_none())
}

/// The pending credits and removal debits on the volume, read once per pass for
/// [`reap_vanished_shard_state`]. `None` when either read was incomplete, which keeps every
/// shard's documents this pass.
struct ReapInputs {
    named: Option<BTreeSet<Shard>>,
}

impl ReapInputs {
    async fn read(cache_dir: &Path) -> Self {
        let pending = PendingStore::new(cache_dir.to_path_buf()).read_all().await;
        if !pending.is_complete() {
            return Self { named: None };
        }
        let mut named = pending.shards();
        let dir = cache_dir.to_path_buf();
        let debits = tokio::task::spawn_blocking(move || {
            crate::staged_fold::shards_named_by_removal_debits(&dir)
        })
        .await
        .ok()
        .flatten();
        match debits {
            Some(debits) => {
                named.extend(debits);
                Self { named: Some(named) }
            }
            None => Self { named: None },
        }
    }
}

/// After a shard's install: remove its empty directories, and if it holds nothing, reap its
/// `_shard_state` documents.
async fn tidy_shard(
    cache_dir: &Path,
    shard: &Shard,
    figure: &ShardFigure,
    reap_inputs: &mut Option<ReapInputs>,
) {
    let holds_nothing =
        figure.entry_count == 0 && figure.range_count == 0 && figure.unstatable == 0;
    if figure.empty_leaves.is_empty() && !holds_nothing {
        return;
    }
    let (dir, s, leaves) = (
        cache_dir.to_path_buf(),
        shard.clone(),
        figure.empty_leaves.clone(),
    );
    let removed = tokio::task::spawn_blocking(move || {
        remove_empty_shard_dirs(
            &dir,
            &s,
            &leaves,
            holds_nothing,
            std::time::SystemTime::now(),
        )
    })
    .await
    .unwrap_or(0);
    if removed > 0 {
        EMPTY_SHARD_DIRS_REMOVED_TOTAL.fetch_add(removed, Ordering::Relaxed);
        debug!(
            "st_size fold: removed {} empty director{} of shard {}",
            removed,
            if removed == 1 { "y" } else { "ies" },
            shard
        );
    }
    if !holds_nothing || !shard_has_no_tree(cache_dir, shard) {
        return;
    }
    let inputs = match reap_inputs {
        Some(inputs) => inputs,
        None => reap_inputs.insert(ReapInputs::read(cache_dir).await),
    };
    let Some(named) = inputs.named.as_ref() else {
        debug!(
            "st_size fold: shard {} has no tree, but the pending credits or removal debits \
             could not all be read, so its documents are kept this pass",
            shard
        );
        return;
    };
    if named.contains(shard) {
        return;
    }
    let (dir, s) = (cache_dir.to_path_buf(), shard.clone());
    match tokio::task::spawn_blocking(move || reap_vanished_shard_state(&dir, &s)).await {
        Ok(Ok(0)) => {}
        Ok(Ok(n)) => {
            SHARD_STATE_REAPED_TOTAL.fetch_add(n, Ordering::Relaxed);
            debug!(
                "st_size fold: shard {} has no tree left; deleted {} _shard_state document(s)",
                shard, n
            );
        }
        Ok(Err(e)) => warn!(
            "st_size fold: could not reap shard {}'s _shard_state documents: {}. The rest \
             stay for a later pass.",
            shard, e
        ),
        Err(e) => warn!("st_size fold: shard {} reap task failed: {}", shard, e),
    }
}

/// Remove `leaves` (each found empty by the walk) whose mtime is at least
/// [`EMPTY_LEAF_MIN_AGE`] before `now`, then, when the shard `holds_nothing`, its
/// `ranges/{bucket}/{XX}` and `metadata/{bucket}/{XX}` directories if they are empty and as old.
/// Every removal is `rmdir`, which fails on a directory that is no longer empty, so a fill that
/// has put a file in one in the meantime keeps it. The age check covers the fill that has not:
/// a cold fill's `create_dir_all` makes the shard directory and then its leaf, and a removal
/// between the two would fail the fill's next create with `ENOENT`. Returns the directories
/// removed.
pub(crate) fn remove_empty_shard_dirs(
    cache_dir: &Path,
    shard: &Shard,
    leaves: &[std::path::PathBuf],
    holds_nothing: bool,
    now: std::time::SystemTime,
) -> u64 {
    let mut removed = 0u64;
    let old_enough = |dir: &Path| {
        std::fs::metadata(dir)
            .and_then(|m| m.modified())
            .ok()
            .and_then(|m| now.duration_since(m).ok())
            .is_some_and(|age| age >= EMPTY_LEAF_MIN_AGE)
    };
    for leaf in leaves {
        if old_enough(leaf.as_path()) && std::fs::remove_dir(leaf).is_ok() {
            removed += 1;
        }
    }
    if holds_nothing {
        for root in ["ranges", "metadata"] {
            let dir = cache_dir.join(root).join(&shard.bucket).join(&shard.l1);
            if old_enough(&dir) && std::fs::remove_dir(&dir).is_ok() {
                removed += 1;
            }
        }
    }
    removed
}

/// Whether `path` is known absent. Any error other than `NotFound` reads as present.
fn known_absent(path: &Path) -> bool {
    matches!(std::fs::symlink_metadata(path), Err(e) if e.kind() == std::io::ErrorKind::NotFound)
}

/// Whether the shard's `ranges/` and `metadata/` directories are both absent.
fn shard_has_no_tree(cache_dir: &Path, shard: &Shard) -> bool {
    ["ranges", "metadata"]
        .iter()
        .all(|root| known_absent(&cache_dir.join(root).join(&shard.bucket).join(&shard.l1)))
}

/// Delete a vanished shard's `_shard_state` documents: its eviction claim once that claim's
/// lease has lapsed ([`reap_lapsed_lease`]), its tail partition, its staged and repair and
/// orphan claims, its repair and orphan rotation checkpoints, and last its shard checkpoint,
/// with the checkpoint's lock file. Returns the documents deleted (the lock file not counted).
///
/// While the eviction claim is held, nothing is deleted. The checkpoint is what lists the shard
/// for a later pass (`enumerate_shards` reads `ranges/`, `metadata/` and the checkpoints), so a
/// shard reaped around a held claim would never be visited again, and a claim its holder never
/// released (a crash) would stay for good. Kept, the shard is visited on each pass and reaped
/// once the claim is released or its lease lapses.
///
/// The tail partition is derived from the shard's `.meta` tree, which (3) found gone, and a
/// missing one reads as absent and is rebuilt when the shard is next selected from, so deleting
/// it loses no figure.
///
/// The caller has found, in this order: no `.pending` credit and no removal debit names the
/// shard (read once per pass, before this call). Here, under [`lock_checkpoint_document`],
/// which every install of either fold into this document also takes:
///
/// 1. the checkpoint reads `byte_sum` 0, `staged_byte_sum` 0 and `staged_range_count` 0;
/// 2. no `metadata/_write_ledger/{bucket}/{XX}` directory exists;
/// 3. neither `ranges/{bucket}/{XX}` nor `metadata/{bucket}/{XX}` exists.
///
/// A credit is never lost by the deletion. A shard with no checkpoint is post-cut for every
/// pending credit ([`crate::staged_fold::PendingReadOutcome::post_cut`]), so a credit appended
/// after the pending read is counted whatever this does, and a credit appended before it was
/// seen. The checkpoint counted no staged bytes (1), so no figure loses any. A staged write
/// appends its ledger line before its pending credit, so one in flight between the pending
/// read and the lock is seen by (2). A fill racing the reap re-creates its tree, and the next
/// pass enumerates the shard from it. Deleting the checkpoint last means a crash part-way
/// leaves the checkpoint, so a later pass finds the shard and finishes.
///
/// **(2) depends on nothing in the proxy removing a `metadata/_write_ledger/{bucket}/{XX}`
/// directory.** The pending read is taken once per pass, and on a large volume it can be
/// hours old by the time a late shard is reaped. A staged credit appended after it, with a
/// seq at or below the shard's cut, is kept from being filtered only because its ledger
/// directory still exists here. Removal of ledger directories is left to the operator's
/// bucket-removal procedure, which waits until no `.pending` names the bucket. A change that
/// makes the proxy remove them must re-read the pending credits under this lock.
pub(crate) fn reap_vanished_shard_state(cache_dir: &Path, shard: &Shard) -> std::io::Result<u64> {
    let checkpoint_path = StagedShardCheckpoint::path(cache_dir, shard);
    let lock_path = checkpoint_path.with_extension("json.lock");
    let Some(_lock) = lock_checkpoint_document(cache_dir, shard) else {
        return Ok(0);
    };
    let Some(checkpoint) = StagedShardCheckpoint::load(cache_dir, shard)? else {
        return Ok(0);
    };
    let byte_sum = checkpoint.other.get("byte_sum").and_then(|v| v.as_u64());
    if byte_sum != Some(0) || !checkpoint.counts_nothing_staged() {
        return Ok(0);
    }
    #[cfg(test)]
    let skip_ledger_check = REAP_SKIPS_LEDGER_CHECK;
    #[cfg(not(test))]
    let skip_ledger_check = false;
    let ledger_dir = cache_dir
        .join("metadata")
        .join("_write_ledger")
        .join(&shard.bucket)
        .join(&shard.l1);
    if (!skip_ledger_check && !known_absent(&ledger_dir)) || !shard_has_no_tree(cache_dir, shard) {
        return Ok(0);
    }
    let mut deleted = 0u64;
    #[cfg(test)]
    let skip_tail_and_claim = REAP_SKIPS_TAIL_AND_EVICTION_CLAIM;
    #[cfg(not(test))]
    let skip_tail_and_claim = false;
    if !skip_tail_and_claim {
        let claim =
            crate::orphan_reclaim::lease_path(cache_dir, crate::cache::EVICTION_CLAIMS_DIR, shard);
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_secs())
            .unwrap_or(0);
        match reap_lapsed_lease(&claim, now)? {
            LeaseReap::Held => return Ok(0),
            LeaseReap::Reaped => deleted += 1,
            LeaseReap::Absent => {}
        }
        let tail =
            crate::cache_size_tracker::tail_partition_path(cache_dir, &shard.bucket, &shard.l1);
        match std::fs::remove_file(&tail) {
            Ok(()) => deleted += 1,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Err(e) => return Err(e),
        }
    }
    let documents = [
        crate::staged_fold::claim_path(cache_dir, shard),
        crate::ledger_repair::repair_claim_path(cache_dir, shard),
        crate::orphan_reclaim::lease_path(
            cache_dir,
            crate::orphan_reclaim::ORPHAN_CLAIMS_DIR,
            shard,
        ),
        crate::ledger_repair::RepairShardCheckpoint::path(cache_dir, shard),
        crate::orphan_reclaim::checkpoint_path(cache_dir, shard),
        checkpoint_path,
    ];
    for path in documents {
        match std::fs::remove_file(&path) {
            Ok(()) => deleted += 1,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Err(e) => return Err(e),
        }
    }
    // Unlinked while held, as the pending store retires its lock. A waiter on the old inode
    // finds after its flock that the path no longer names it, and reopens
    // (`lock_checkpoint_document`); it then loads no document and installs a fresh one, which
    // a later pass reaps again.
    let _ = std::fs::remove_file(&lock_path);
    Ok(deleted)
}

/// Red-side lever: [`reap_vanished_shard_state`] skips its ledger-directory check.
#[cfg(test)]
const REAP_SKIPS_LEDGER_CHECK: bool = false;

/// Red-side lever: [`reap_vanished_shard_state`] leaves the tail partition and the eviction
/// claim, as it did before it reaped them.
#[cfg(test)]
const REAP_SKIPS_TAIL_AND_EVICTION_CLAIM: bool = false;

/// What [`reap_lapsed_lease`] found at a lease path.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum LeaseReap {
    /// No claim file.
    Absent,
    /// A lapsed claim, deleted.
    Reaped,
    /// A claim still held, or one this call could not delete as lapsed; it stays.
    Held,
}

/// Delete the per-shard lease file at `path` if its lease has lapsed at `now`, by the rule
/// `orphan_reclaim::claim_shard_lease` applies before taking one over: a claim whose
/// `claimed_at + lease_secs` is at or before `now`, or an unparseable one at least
/// `UNREADABLE_LEASE_EXPIRE_SECS` old by its modification time. It is moved aside first and
/// deleted only if what was moved is still that claim, so a peer's fresh claim that replaced it
/// in the meantime is put back. A held claim stays, and so does one whose move or check failed:
/// both read as [`LeaseReap::Held`], so the caller keeps the shard for a later pass.
fn reap_lapsed_lease(path: &Path, now: u64) -> std::io::Result<LeaseReap> {
    let text = match std::fs::read_to_string(path) {
        Ok(text) => text,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(LeaseReap::Absent),
        Err(e) => return Err(e),
    };
    let lease = match serde_json::from_str::<crate::orphan_reclaim::ShardLease>(&text) {
        Ok(lease) => lease,
        Err(_) => {
            let reaped = crate::orphan_reclaim::unreadable_lease_expired(path, now)
                && crate::orphan_reclaim::remove_expired_unreadable_lease(
                    path,
                    &text,
                    now,
                    "st-size-reap",
                );
            return Ok(if reaped {
                LeaseReap::Reaped
            } else {
                LeaseReap::Held
            });
        }
    };
    if lease.claimed_at.saturating_add(lease.lease_secs) > now {
        return Ok(LeaseReap::Held);
    }
    let aside = path.with_extension(format!("claim.stale.{}.st-size-reap", std::process::id()));
    if std::fs::rename(path, &aside).is_err() {
        return Ok(LeaseReap::Held);
    }
    if std::fs::read_to_string(&aside).unwrap_or_default() != text {
        let _ = std::fs::rename(&aside, path);
        return Ok(LeaseReap::Held);
    }
    std::fs::remove_file(&aside)?;
    Ok(LeaseReap::Reaped)
}
/// Whether a file name is one this fold counts.
///
/// **`*.tmp` is excluded BY NAME, in both of the two shapes the tree produces.** A partially
/// written file is not resident, and a fold that counted one would credit bytes that are about
/// to be renamed over or deleted. The two shapes are a trailing `.tmp` and the shared-volume
/// form with a hostname and pid appended (`{name}.tmp.{host}.{pid}`), whose *extension* is the
/// pid — so an extension test alone does not catch it and a substring test is what is needed.
fn is_folded_file(name: &str, suffix: &str) -> bool {
    name.ends_with(suffix) && !name.contains(".tmp")
}

/// The `ranges/` root population: `.bin` files sitting directly in `ranges/`.
///
/// See [`LegacyFlatFigure`] for why this is pass-scoped rather than attributed to a shard.
pub fn fold_legacy_flat_root(cache_dir: &Path) -> LegacyFlatFigure {
    let mut out = LegacyFlatFigure::default();
    let root = cache_dir.join("ranges");
    let entries = match std::fs::read_dir(&root) {
        Ok(d) => d,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return out,
        Err(e) => {
            warn!(
                "st_size fold: could not list the ranges/ root {:?}: {}. The legacy flat \
                 figure is unknown rather than zero.",
                root, e
            );
            out.unreadable = true;
            return out;
        }
    };
    for entry in entries.flatten() {
        let path = entry.path();
        if path.is_dir() {
            continue;
        }
        let name = match path.file_name() {
            Some(n) => n.to_string_lossy().to_string(),
            None => continue,
        };
        if !is_folded_file(&name, ".bin") {
            continue;
        }
        match std::fs::metadata(&path) {
            Ok(md) => {
                out.range_count = out.range_count.saturating_add(1);
                out.byte_sum = out.byte_sum.saturating_add(md.len());
            }
            Err(_) => out.unreadable = true,
        }
    }
    out
}

/// Install this fold's six fields into a shard's checkpoint, preserving every other field.
///
/// # This is a read-modify-write of a document with two producers
///
/// The staged fold owns four struct fields of the same document and this fold owns six keys
/// inside its `other` map. Both must read the current document and write it back whole, so two
/// unsynchronised read-modify-writes lose one producer's update with no error and no torn
/// file — the losing write is a complete, parseable, wrong document. The atomic rename each
/// install already performs prevents a *torn* read; it does nothing about a lost update.
///
/// **The lock is per-document, and deliberately NOT `global_consolidation.lock`.** That
/// differs from the rolling pass's write phase, and the reasons are specific rather than
/// stylistic:
///
/// - `JournalConsolidator::try_acquire_global_consolidation_lock` returns `Ok(false)` when
///   this instance already holds it, so it is not re-entrant. The consolidation cycle holds it
///   across the work that would call into here, so a caller reached from inside a cycle could
///   never acquire it and would give up on every attempt.
/// - It is a method on the consolidator, and the staged fold — the *other* producer of this
///   document, which needs the same protection — has no consolidator handle at its install
///   site. A lock only one of two writers can take does not close a lost update.
/// - What needs serialising is one document's read-modify-write. A fleet-wide singleton would
///   serialise this pass against all consolidation for the duration of a whole-volume
///   traversal, which is a much larger cost than the race it would close.
///
/// The rolling pass's own use of the global lock is unaffected and remains correct for what it
/// protects: the derived state in `size_state.json`, which is a single shared document with no
/// per-document lock of its own.
///
/// # Newest-`scanned_at` wins, and it cannot decline this pass's own write
///
/// If the document on disk already carries a `scanned_at` later than this pass's start, a peer
/// folded the shard after this pass began and its figure is the newer one, so this pass
/// discards its own rather than overwriting. The comparison is against **the pass's start**,
/// and this pass visits each shard at most once, so the timestamp it compares against can
/// never be one it wrote itself. That clause matters: comparing against "any timestamp newer
/// than my last write" makes a pass decline its own previous shard and stop after one.
pub fn install_fold_fields(
    cache_dir: &Path,
    shard: &Shard,
    figure: &ShardFigure,
    instance_id: &str,
    pass_start_nanos: u64,
) -> std::io::Result<FoldFieldInstall> {
    // Held until the end of the function, which is after the install.
    let _lock = lock_checkpoint_document(cache_dir, shard);

    let mut checkpoint = match StagedShardCheckpoint::load(cache_dir, shard) {
        Ok(Some(c)) => c,
        Ok(None) => StagedShardCheckpoint::unfolded_for(shard),
        Err(e) => return Err(e),
    };

    if let Some(existing) = checkpoint.other.get("scanned_at").and_then(|v| v.as_u64()) {
        if existing > pass_start_nanos {
            return Ok(FoldFieldInstall::DeclinedNewerScan);
        }
    }

    insert_fold_fields(&mut checkpoint, figure, instance_id);
    checkpoint.install(cache_dir)?;
    Ok(FoldFieldInstall::Installed)
}

/// Write this fold's six fields into `checkpoint`, stamping `scanned_at` now.
fn insert_fold_fields(
    checkpoint: &mut StagedShardCheckpoint,
    figure: &ShardFigure,
    instance_id: &str,
) {
    checkpoint
        .other
        .insert("entry_count".to_string(), figure.entry_count.into());
    checkpoint
        .other
        .insert("range_count".to_string(), figure.range_count.into());
    checkpoint
        .other
        .insert("byte_sum".to_string(), figure.byte_sum.into());
    checkpoint.other.insert(
        "histogram".to_string(),
        serde_json::Value::Array(figure.histogram.iter().map(|c| (*c).into()).collect()),
    );
    checkpoint
        .other
        .insert("scanned_at".to_string(), now_nanos().into());
    checkpoint.other.insert(
        "scanned_by".to_string(),
        serde_json::Value::String(instance_id.to_string()),
    );
}

/// Nanoseconds since the epoch, the unit of `scanned_at` and of a fold's pass start.
pub(crate) fn now_nanos() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_nanos() as u64)
        .unwrap_or(0)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A `_shard_state` document at `path`, parents created.
    fn touch(path: &Path) {
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(path, b"{}").unwrap();
    }

    /// A checkpoint for `shard` carrying `byte_sum`, as an earlier pass would have left it.
    fn seed_checkpoint(dir: &Path, shard: &Shard, byte_sum: u64) {
        let figure = ShardFigure {
            byte_sum,
            range_count: 1,
            ..ShardFigure::default()
        };
        install_fold_fields(dir, shard, &figure, "host:1", 0).unwrap();
    }

    fn byte_sum_of(dir: &Path, shard: &Shard) -> Option<u64> {
        StagedShardCheckpoint::load(dir, shard)
            .unwrap()
            .and_then(|c| c.other.get("byte_sum").and_then(|v| v.as_u64()))
    }

    /// FINDING 6: a shard whose trees are gone (its bucket deleted) keeps its `byte_sum`
    /// checkpoint, because the fold enumerates shards from `ranges/` and `metadata/` only. Now
    /// the checkpoint's shard is visited, folds to 0, and every `_shard_state` document of it
    /// is deleted.
    ///
    /// RED SIDE: `enumerate_shards` without the checkpoint arm. The document keeps
    /// `byte_sum` 4096.
    #[tokio::test]
    async fn a_checkpoint_with_no_tree_is_folded_to_zero_and_reaped() {
        let tmp = tempfile::TempDir::new().unwrap();
        let dir = tmp.path();
        let shard = Shard::new("gone", "ab");
        seed_checkpoint(dir, &shard, 4096);
        let others = [
            crate::staged_fold::claim_path(dir, &shard),
            crate::ledger_repair::repair_claim_path(dir, &shard),
            crate::orphan_reclaim::lease_path(
                dir,
                crate::orphan_reclaim::ORPHAN_CLAIMS_DIR,
                &shard,
            ),
            crate::ledger_repair::RepairShardCheckpoint::path(dir, &shard),
            crate::orphan_reclaim::checkpoint_path(dir, &shard),
        ];
        for path in &others {
            touch(path);
        }
        assert_eq!(
            byte_sum_of(dir, &shard),
            Some(4096),
            "fixture precondition: the vanished shard's checkpoint carries a figure"
        );
        let before = shard_state_reaped_total();
        let outcome = run_st_size_fold(dir, "host:1", Duration::ZERO).await;
        assert!(
            outcome.installed.contains(&shard),
            "THE VANISHED SHARD WAS NOT VISITED: installed {:?}; its checkpoint still reads \
             byte_sum {:?}",
            outcome.installed,
            byte_sum_of(dir, &shard)
        );
        let checkpoint = StagedShardCheckpoint::path(dir, &shard);
        assert!(
            !checkpoint.exists(),
            "THE VANISHED SHARD'S CHECKPOINT WAS NOT REAPED: byte_sum {:?}",
            byte_sum_of(dir, &shard)
        );
        for path in &others {
            assert!(
                !path.exists(),
                "{path:?} was not reaped with the checkpoint"
            );
        }
        assert!(
            !checkpoint.with_extension("json.lock").exists(),
            "the checkpoint's lock file is left behind"
        );
        assert!(
            shard_state_reaped_total() >= before + 6,
            "shard_state_reaped_total counts the six documents"
        );
    }

    /// A vanished shard's tail partition is reaped with its other `_shard_state` documents, and
    /// so is its eviction claim once the claim's lease has lapsed. A shard whose claim is still
    /// held keeps every record, its checkpoint included, so a later pass visits it again, and
    /// that pass reaps it once the claim has lapsed.
    ///
    /// RED SIDES: `REAP_SKIPS_TAIL_AND_EVICTION_CLAIM` set, the reap as it was before: the
    /// lapsed shard's tail and claim stay. And the held claim not stopping the reap
    /// (`LeaseReap::Held` falling through): the held shard's checkpoint is deleted, so nothing
    /// lists it again. Vacuity: the lapsed shard's checkpoint must be reaped, so the visit
    /// reached the reap, and the held shard must be reaped by the second pass, so only its
    /// claim kept it.
    #[tokio::test]
    async fn a_vanished_shards_tail_and_lapsed_eviction_claim_are_reaped_and_a_held_claim_kept() {
        let tmp = tempfile::TempDir::new().unwrap();
        let dir = tmp.path();
        let lapsed = Shard::new("gone", "ab");
        let held = Shard::new("gone", "cd");
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_secs();
        let claim_body = |claimed_at: u64| {
            serde_json::to_vec(&crate::orphan_reclaim::ShardLease {
                instance_id: "peer:7".to_string(),
                claimed_at,
                lease_secs: 900,
            })
            .unwrap()
        };
        let mut tails = Vec::new();
        for (shard, claimed_at) in [(&lapsed, now - 1000), (&held, now)] {
            seed_checkpoint(dir, shard, 4096);
            let tail =
                crate::cache_size_tracker::tail_partition_path(dir, &shard.bucket, &shard.l1);
            std::fs::create_dir_all(tail.parent().unwrap()).unwrap();
            std::fs::write(&tail, b"").unwrap();
            tails.push(tail);
            let claim =
                crate::orphan_reclaim::lease_path(dir, crate::cache::EVICTION_CLAIMS_DIR, shard);
            std::fs::create_dir_all(claim.parent().unwrap()).unwrap();
            std::fs::write(&claim, claim_body(claimed_at)).unwrap();
        }
        let lapsed_claim =
            crate::orphan_reclaim::lease_path(dir, crate::cache::EVICTION_CLAIMS_DIR, &lapsed);
        let held_claim =
            crate::orphan_reclaim::lease_path(dir, crate::cache::EVICTION_CLAIMS_DIR, &held);
        let before = shard_state_reaped_total();
        run_st_size_fold(dir, "host:1", Duration::ZERO).await;
        assert!(
            !StagedShardCheckpoint::path(dir, &lapsed).exists(),
            "fixture precondition: {lapsed}'s checkpoint was reaped, so the visit reached the reap"
        );
        let left: Vec<_> = [&tails[0], &lapsed_claim]
            .into_iter()
            .filter(|p| p.exists())
            .collect();
        assert!(
            left.is_empty(),
            "THE VANISHED SHARDS' TAIL OR LAPSED EVICTION CLAIM WAS NOT REAPED: {left:?}"
        );
        assert!(
            held_claim.exists(),
            "A HELD EVICTION CLAIM WAS DELETED: {held_claim:?}"
        );
        let held_checkpoint = StagedShardCheckpoint::path(dir, &held);
        assert!(
            held_checkpoint.exists() && tails[1].exists(),
            "A SHARD WHOSE EVICTION CLAIM IS HELD WAS REAPED AROUND IT: checkpoint kept {}, tail \
             kept {}; without its checkpoint no later pass lists the shard, so the claim stays \
             for good",
            held_checkpoint.exists(),
            tails[1].exists()
        );
        assert!(
            shard_state_reaped_total() >= before + 3,
            "shard_state_reaped_total counts the lapsed shard's checkpoint, tail and claim"
        );
        std::fs::write(&held_claim, claim_body(now - 1000)).unwrap();
        run_st_size_fold(dir, "host:1", Duration::ZERO).await;
        let left: Vec<_> = [&held_checkpoint, &tails[1], &held_claim]
            .into_iter()
            .filter(|p| p.exists())
            .collect();
        assert!(
            left.is_empty(),
            "fixture precondition: once its claim has lapsed, a later pass reaps the shard the \
             claim kept: {left:?}"
        );
    }

    /// A vanished shard whose shard still has a Write_Ledger directory, or that a `.pending`
    /// credit names, is visited and installs 0, and keeps its checkpoint: a staged write may
    /// be in flight there, or a cut may still filter a credit.
    ///
    /// RED SIDE: `REAP_SKIPS_LEDGER_CHECK` set, so the ledger-directory shard is reaped.
    #[tokio::test]
    async fn a_vanished_shard_with_a_ledger_directory_or_a_pending_credit_keeps_its_checkpoint() {
        let tmp = tempfile::TempDir::new().unwrap();
        let dir = tmp.path();
        let ledgered = Shard::new("gone", "ab");
        let credited = Shard::new("gone", "cd");
        seed_checkpoint(dir, &ledgered, 4096);
        seed_checkpoint(dir, &credited, 4096);
        let ledger_dir = dir
            .join("metadata")
            .join("_write_ledger")
            .join("gone")
            .join("ab");
        std::fs::create_dir_all(&ledger_dir).unwrap();
        let pending = PendingStore::new(dir.to_path_buf())
            .dir()
            .join("peer:7.pending");
        std::fs::create_dir_all(pending.parent().unwrap()).unwrap();
        std::fs::write(
            &pending,
            "{\"seq\":3,\"bucket\":\"gone\",\"l1\":\"cd\",\"bytes\":512}\n",
        )
        .unwrap();
        assert!(
            ledger_dir.is_dir(),
            "fixture precondition: the ledger directory exists"
        );
        let outcome = run_st_size_fold(dir, "host:1", Duration::ZERO).await;
        for shard in [&ledgered, &credited] {
            assert!(
                outcome.installed.contains(shard),
                "fixture precondition: shard {shard} must be visited to reach the guard"
            );
            assert_eq!(
                byte_sum_of(dir, shard),
                Some(0),
                "SHARD {shard} WAS REAPED (or not folded to 0) although a ledger directory or \
                 a pending credit names it"
            );
        }
    }

    /// An empty leaf directory older than an hour is removed; a younger empty one and an old
    /// populated one are kept.
    ///
    /// RED SIDE: no directory removal. The old empty leaf stays.
    #[tokio::test]
    async fn an_empty_leaf_older_than_an_hour_is_removed_and_a_younger_or_populated_one_kept() {
        let tmp = tempfile::TempDir::new().unwrap();
        let dir = tmp.path();
        let shard_dir = dir.join("ranges").join("bucket").join("cd");
        let (old_empty, young_empty, old_full) = (
            shard_dir.join("001"),
            shard_dir.join("002"),
            shard_dir.join("003"),
        );
        for leaf in [&old_empty, &young_empty, &old_full] {
            std::fs::create_dir_all(leaf).unwrap();
        }
        std::fs::write(old_full.join("k_0-9.bin"), b"0123456789").unwrap();
        let old = filetime::FileTime::from_system_time(
            std::time::SystemTime::now() - Duration::from_secs(2 * 60 * 60),
        );
        filetime::set_file_mtime(&old_empty, old).unwrap();
        filetime::set_file_mtime(&old_full, old).unwrap();
        let before = empty_shard_dirs_removed_total();
        run_st_size_fold(dir, "host:1", Duration::ZERO).await;
        assert!(
            !old_empty.exists(),
            "THE EMPTY LEAF OLDER THAN AN HOUR WAS NOT REMOVED"
        );
        assert!(
            young_empty.is_dir(),
            "an empty leaf younger than an hour was removed"
        );
        assert!(old_full.is_dir(), "a populated leaf was removed");
        assert!(
            empty_shard_dirs_removed_total() > before,
            "empty_shard_dirs_removed_total did not count the removal"
        );
    }

    /// A shard that holds nothing keeps an empty `ranges/{bucket}/{XX}` younger than
    /// [`EMPTY_LEAF_MIN_AGE`]: a cold fill may be between its two `mkdir` calls there, and
    /// removing it fails that fill's next create with `ENOENT`. One older than that is removed.
    ///
    /// RED SIDE: the shard directories removed with no age check. The young one goes. Vacuity:
    /// the old one must be removed, so the removal arm ran.
    #[test]
    fn a_young_empty_shard_directory_is_kept_when_the_shard_holds_nothing() {
        let tmp = tempfile::TempDir::new().unwrap();
        let dir = tmp.path();
        let (young, old) = (Shard::new("bucket", "ab"), Shard::new("bucket", "cd"));
        let young_dir = dir.join("ranges").join("bucket").join("ab");
        let old_dir = dir.join("ranges").join("bucket").join("cd");
        std::fs::create_dir_all(&young_dir).unwrap();
        std::fs::create_dir_all(&old_dir).unwrap();
        let aged = filetime::FileTime::from_system_time(
            std::time::SystemTime::now() - Duration::from_secs(2 * 60 * 60),
        );
        filetime::set_file_mtime(&old_dir, aged).unwrap();
        let now = std::time::SystemTime::now();
        let young_removed = remove_empty_shard_dirs(dir, &young, &[], true, now);
        let old_removed = remove_empty_shard_dirs(dir, &old, &[], true, now);
        assert_eq!(
            (
                young_dir.is_dir(),
                young_removed,
                old_dir.exists(),
                old_removed
            ),
            (true, 0, false, 1),
            "(the young shard directory kept, directories removed for it, the old one kept, \
             directories removed for it)"
        );
    }

    /// The class edges are the design's, and the two annotated examples are the check.
    ///
    /// A failure implicates [`histogram_class`]'s `FIRST_EDGE_SHIFT` arithmetic.
    #[test]
    fn the_histogram_classes_are_the_designs_fixed_power_of_two_edges() {
        assert_eq!(histogram_class(0), 0, "below the first edge");
        assert_eq!(histogram_class(511), 0);
        // Design class 0 is [512, 1024) and sits at index 1.
        assert_eq!(histogram_class(512), 1);
        assert_eq!(histogram_class(1023), 1);
        assert_eq!(histogram_class(1024), 2);
        // Design class 11 is [1 MiB, 2 MiB) and sits at index 12.
        assert_eq!(histogram_class(1 << 20), 12);
        assert_eq!(histogram_class((1 << 21) - 1), 12);
        // Design class 31 is [2^40, 2^41). The open class starts at 2^41.
        assert_eq!(histogram_class(1 << 40), 32);
        assert_eq!(histogram_class(1 << 41), HISTOGRAM_CLASSES - 1);
        assert_eq!(histogram_class(u64::MAX), HISTOGRAM_CLASSES - 1);
    }

    /// The interval is raised to the measured duration and never lowered below the configured
    /// value.
    ///
    /// A failure implicates [`effective_interval_secs`].
    #[test]
    fn the_effective_interval_scales_with_the_last_folds_measured_duration() {
        LAST_FOLD_DURATION_SECS.store(0, Ordering::SeqCst);
        assert_eq!(
            effective_interval_secs(3_600),
            3_600,
            "with no measurement the configured value stands"
        );
        // A fold that took ten hours cannot be scheduled hourly.
        LAST_FOLD_DURATION_SECS.store(36_000, Ordering::SeqCst);
        assert_eq!(
            effective_interval_secs(3_600),
            72_000,
            "the hourly interval must scale to twice the measured ten hours"
        );
        // And a longer configured interval is honoured rather than shortened.
        assert_eq!(effective_interval_secs(200_000), 200_000);
        LAST_FOLD_DURATION_SECS.store(0, Ordering::SeqCst);
    }

    /// `*.tmp` is excluded in both of the shapes the tree produces.
    ///
    /// A failure implicates [`is_folded_file`].
    #[test]
    fn a_temp_file_is_excluded_by_name_in_both_shapes() {
        assert!(is_folded_file("key_0-1023.bin", ".bin"));
        assert!(!is_folded_file("key_0-1023.bin.tmp", ".bin"));
        assert!(
            !is_folded_file("key_0-1023.tmp.bin", ".bin"),
            "a `.tmp` anywhere in the name excludes it, not only a trailing one"
        );
        assert!(
            !is_folded_file("key.bin.tmp.host.4242", ".bin"),
            "the shared-volume temp shape does not even end in .bin, but must not be counted \
             through some other suffix rule either"
        );
        assert!(is_folded_file("key.meta", ".meta"));
        assert!(!is_folded_file("key.meta.tmp", ".meta"));
    }

    /// The three ranks in order, key order within a rank and oldest-first within the last.
    ///
    /// A failure implicates [`fold_order`]'s rank or its tie-break.
    #[test]
    fn the_fold_order_is_undocumented_then_unscanned_then_stalest_with_key_ties() {
        let tmp = tempfile::TempDir::new().unwrap();
        let dir = tmp.path();
        let install = |l1: &str, at: Option<u64>| {
            let mut c = StagedShardCheckpoint::unfolded_for(&Shard::new("b", l1));
            if let Some(at) = at {
                c.other.insert("scanned_at".to_string(), at.into());
            }
            c.install(dir).unwrap();
        };
        install("01", Some(50));
        install("02", Some(10));
        install("03", None);
        install("04", Some(10));
        install("05", None);
        let shards: BTreeSet<Shard> = ["00", "01", "02", "03", "04", "05", "06"]
            .iter()
            .map(|l1| Shard::new("b", *l1))
            .collect();
        let set = read_shard_checkpoints(dir);
        let got: Vec<String> = fold_order(&shards, Some(&set))
            .into_iter()
            .map(|s| s.l1)
            .collect();
        assert_eq!(got, ["00", "06", "03", "05", "02", "04", "01"]);
        let fallback: Vec<String> = fold_order(&shards, None)
            .into_iter()
            .map(|s| s.l1)
            .collect();
        assert_eq!(
            fallback,
            ["00", "01", "02", "03", "04", "05", "06"],
            "with no checkpoint set the order is key order"
        );
    }
}

/// The aggregate's readers, the read-tier selection's and the scoped re-fold's
/// checkpoint opens.
#[cfg(test)]
mod aggregate_tests {
    use super::*;
    use crate::staged_fold::{checkpoint_opens_for_tests, checkpoint_opens_since_for_tests};
    use std::collections::BTreeMap;

    const INTERVAL: u64 = 3_600;
    /// The class and count of the sentinel aggregate's histogram, which no planted shard uses.
    const SENTINEL_CLASS: usize = 30;
    const SENTINEL_COUNT: u64 = 99;
    /// How old the sentinel aggregate's two `scanned_at` figures are, seconds.
    const SENTINEL_AGE: u64 = 5_000;
    /// How old the planted shards' two `scanned_at` figures are, seconds.
    const LIVE_AGE: u64 = 100;

    /// A checkpoint as both folds leave it: `scanned_at`, `byte_sum`, a histogram with `count`
    /// ranges in class 12, and a staged figure scanned `age` seconds ago.
    fn plant(dir: &Path, bucket: &str, l1: &str, age: u64, count: u64) {
        let shard = Shard::new(bucket, l1);
        let mut c = StagedShardCheckpoint::unfolded_for(&shard);
        let at = now_nanos() - age * 1_000_000_000;
        c.staged_scanned_at = at;
        let mut histogram = vec![0u64; HISTOGRAM_CLASSES];
        histogram[12] = count;
        c.other
            .insert("histogram".to_string(), serde_json::json!(histogram));
        c.other.insert("scanned_at".to_string(), at.into());
        c.other.insert("byte_sum".to_string(), 4096u64.into());
        c.install(dir).expect("fixture: the checkpoint installs");
    }

    fn plant_live(dir: &Path) {
        plant(dir, "live", "00", LIVE_AGE, 3);
        plant(dir, "live", "01", LIVE_AGE, 4);
    }

    /// An aggregate whose every figure differs from the planted shards', written `age_secs` ago.
    fn sentinel(age_secs: u64, schema: u32) -> StSizeAggregate {
        let at = now_nanos() - SENTINEL_AGE * 1_000_000_000;
        let mut histogram = vec![0u64; HISTOGRAM_CLASSES];
        histogram[SENTINEL_CLASS] = SENTINEL_COUNT;
        StSizeAggregate {
            schema,
            completed_at: unix_secs() - age_secs,
            interval_secs: INTERVAL,
            shard_sum_bytes: Some(7),
            oldest_scanned_at: Some(at),
            stalest_staged_scanned_at: Some(at),
            histogram: Some(histogram),
            written_by: "host:sentinel".to_string(),
        }
    }

    fn write_raw(dir: &Path, bytes: &[u8]) {
        let path = st_size_aggregate_path(dir);
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(&path, bytes).unwrap();
    }

    fn write(dir: &Path, aggregate: &StSizeAggregate) {
        write_raw(dir, &serde_json::to_vec(aggregate).unwrap());
    }

    /// A named state of the aggregate document and the action that plants it.
    type FallbackState = (&'static str, Box<dyn Fn()>);

    /// The states a reader must fall back from, each named, with the precondition that the
    /// planted document is what the state says (the vacuity trap: an aggregate that is always
    /// fresh never reaches the guard).
    fn fallback_states(dir: &Path) -> Vec<FallbackState> {
        let d1 = dir.to_path_buf();
        let d2 = dir.to_path_buf();
        let d3 = dir.to_path_buf();
        let d4 = dir.to_path_buf();
        vec![
            (
                "stale",
                Box::new(move || {
                    let stale = sentinel(2 * INTERVAL + 10, ST_SIZE_AGGREGATE_SCHEMA);
                    // Judged without `is_fresh_at`, the function the guard's red side plants.
                    assert!(
                        unix_secs() - stale.completed_at
                            > AGGREGATE_FRESH_INTERVALS * stale.interval_secs,
                        "FIXTURE: the stale aggregate is past two intervals"
                    );
                    write(&d1, &stale);
                }),
            ),
            (
                "unknown schema",
                Box::new(move || write(&d2, &sentinel(0, ST_SIZE_AGGREGATE_SCHEMA + 1))),
            ),
            (
                "unparseable",
                Box::new(move || write_raw(&d3, b"{\"schema\":1,\"completed_at\":")),
            ),
            (
                "absent",
                Box::new(move || {
                    let _ = std::fs::remove_file(st_size_aggregate_path(&d4));
                }),
            ),
        ]
    }

    /// A pass's aggregate holds what a full read of the set returns.
    #[test]
    fn the_aggregate_holds_what_a_full_read_returns() {
        let tmp = tempfile::TempDir::new().unwrap();
        let dir = tmp.path();
        plant_live(dir);
        let written =
            publish_st_size_aggregate(dir, INTERVAL, "host:1").expect("the aggregate is written");
        let read = read_fresh_aggregate(dir).expect("the aggregate just written is fresh");
        assert_eq!(read, written);
        let set = read_shard_checkpoints(dir);
        assert_eq!(
            read.histogram,
            crate::cache_size_tracker::histogram_of_set(&set)
        );
        assert_eq!(read.shard_sum_bytes, shard_sum_from_checkpoints(&set));
        assert_eq!(read.shard_sum_bytes, Some(8192));
        let now = now_nanos();
        assert_eq!(
            read.oldest_scan_age_secs(now),
            oldest_shard_scan_age_from_checkpoints(&set)
        );
        assert_eq!(
            read.stalest_staged_age_secs(now),
            crate::staged_fold::rotation_evidence(dir)
        );
        assert!(read.oldest_scan_age_secs(now).is_some());
    }

    /// The read-tier selection's histogram comes from a fresh aggregate, and from the set when
    /// the aggregate is stale, of another schema, unparseable or absent.
    ///
    /// RED SIDE: `is_fresh_at` ignoring the age. The stale arm returns the sentinel.
    #[test]
    fn the_global_histogram_reads_a_fresh_aggregate_and_falls_back_otherwise() {
        let tmp = tempfile::TempDir::new().unwrap();
        let dir = tmp.path();
        plant_live(dir);
        let live = crate::cache_size_tracker::histogram_of_set(&read_shard_checkpoints(dir));
        assert_eq!(
            live.as_ref().map(|h| h[12]),
            Some(7),
            "FIXTURE: the live set"
        );
        write(dir, &sentinel(0, ST_SIZE_AGGREGATE_SCHEMA));
        assert_eq!(
            crate::cache_size_tracker::global_size_histogram(dir).map(|h| h[SENTINEL_CLASS]),
            Some(SENTINEL_COUNT),
            "A FRESH AGGREGATE WAS NOT READ"
        );
        for (state, apply) in fallback_states(dir) {
            apply();
            assert_eq!(
                crate::cache_size_tracker::global_size_histogram(dir),
                live,
                "THE HISTOGRAM WAS NOT READ FROM THE SET with the aggregate {state}"
            );
        }
    }

    /// An aggregate whose histogram does not hold
    /// [`HISTOGRAM_CLASSES`] classes is not read, the histogram comes from the set, and one WARN
    /// names the document however often it is read.
    ///
    /// RED SIDE: no length check in `read_fresh_aggregate_within`. The 60-class sentinel is
    /// returned to the read tier.
    #[test]
    fn an_aggregate_with_too_many_histogram_classes_is_not_read() {
        #[derive(Clone)]
        struct Captured(std::sync::Arc<std::sync::Mutex<Vec<u8>>>);
        impl std::io::Write for Captured {
            fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
                self.0.lock().unwrap().extend_from_slice(buf);
                Ok(buf.len())
            }
            fn flush(&mut self) -> std::io::Result<()> {
                Ok(())
            }
        }
        let tmp = tempfile::TempDir::new().unwrap();
        let dir = tmp.path();
        plant_live(dir);
        let live = crate::cache_size_tracker::histogram_of_set(&read_shard_checkpoints(dir));
        assert!(live.is_some(), "FIXTURE: the live set holds a histogram");
        let mut wide = sentinel(0, ST_SIZE_AGGREGATE_SCHEMA);
        let mut histogram = vec![0u64; 60];
        histogram[SENTINEL_CLASS] = SENTINEL_COUNT;
        histogram[59] = 1;
        wide.histogram = Some(histogram);
        assert!(
            wide.is_fresh_at(unix_secs(), INTERVAL),
            "FIXTURE: the document is fresh, so only its length can refuse it"
        );
        write(dir, &wide);
        let buffer = Captured(std::sync::Arc::new(std::sync::Mutex::new(Vec::new())));
        let writer = buffer.clone();
        let subscriber = tracing_subscriber::fmt()
            .with_ansi(false)
            .with_max_level(tracing::Level::WARN)
            .with_writer(move || writer.clone())
            .finish();
        let guard = tracing::subscriber::set_default(subscriber);
        let first = crate::cache_size_tracker::global_size_histogram(dir);
        let second = crate::cache_size_tracker::global_size_histogram(dir);
        drop(guard);
        let text = String::from_utf8(buffer.0.lock().unwrap().clone()).unwrap();
        assert_eq!(first, live, "THE 60-CLASS AGGREGATE WAS READ");
        assert_eq!(
            second, live,
            "THE 60-CLASS AGGREGATE WAS READ the second time"
        );
        assert_eq!(
            text.matches("holds a histogram of 60 classes").count(),
            1,
            "ONE WARN PER DOCUMENT over two reads: {text:?}"
        );
    }
    /// The per-class byte edge the read tier multiplies by is defined for
    /// any class index, so no histogram can overflow `initial_prefix_depth` or
    /// `publish_tail_coverage_ratio`, which both take it from `histogram_class_lower_edge`. A
    /// class past the last counts as the open class.
    ///
    /// RED SIDE: `1u64 << (8 + idx)` unclamped. Class 59 shifts by 67 bits: a panic with
    /// overflow checks, and without them an edge of 8 bytes, which makes the depth the cap.
    #[test]
    fn a_class_index_past_the_last_cannot_overflow_the_prefix_depth() {
        const TARGET: u64 = 1 << 40;
        const SHARDS: usize = 16;
        const CAP: usize = 100_000;
        let mut wide = vec![0u64; 60];
        wide[59] = 1;
        let mut folded = vec![0u64; HISTOGRAM_CLASSES];
        folded[HISTOGRAM_CLASSES - 1] = 1;
        let want =
            crate::cache_size_tracker::initial_prefix_depth(TARGET, Some(&folded), SHARDS, CAP);
        assert!(
            want < CAP,
            "FIXTURE: the open class alone reaches the target"
        );
        let got = std::panic::catch_unwind(|| {
            crate::cache_size_tracker::initial_prefix_depth(TARGET, Some(&wide), SHARDS, CAP)
        });
        assert_eq!(
            got.ok(),
            Some(want),
            "A 60-CLASS HISTOGRAM PANICKED OR GAVE A NONSENSICAL DEPTH"
        );
    }
    /// An aggregate stays fresh for at most two of
    /// the smaller of its writer's interval and the reader's own, so a document declaring a
    /// ten-times longer interval is stale for this reader once two of its intervals have passed.
    ///
    /// RED SIDE: the window taken from the document's `interval_secs` alone. The document, three
    /// of the reader's intervals old, is read as fresh.
    #[test]
    fn an_aggregate_declaring_a_longer_interval_is_fresh_only_for_the_readers_own() {
        let tmp = tempfile::TempDir::new().unwrap();
        let dir = tmp.path();
        let mut long = sentinel(3 * INTERVAL, ST_SIZE_AGGREGATE_SCHEMA);
        long.interval_secs = 10 * INTERVAL;
        assert!(
            unix_secs() - long.completed_at <= AGGREGATE_FRESH_INTERVALS * long.interval_secs,
            "FIXTURE: the document is fresh by the interval it declares"
        );
        assert!(
            !long.is_fresh_at(unix_secs(), INTERVAL),
            "A DOCUMENT DECLARING A TEN-TIMES LONGER INTERVAL IS FRESH PAST TWO OF THE READER'S"
        );
        write(dir, &long);
        assert!(
            read_fresh_aggregate_within(dir, INTERVAL).is_none(),
            "THE AGGREGATE WAS READ PAST TWO OF THE READER'S INTERVALS"
        );
        let mut recent = long.clone();
        recent.completed_at = unix_secs() - INTERVAL;
        assert!(
            recent.is_fresh_at(unix_secs(), INTERVAL),
            "inside two of the reader's intervals it is read, whatever it declares"
        );
        let short = sentinel(3 * INTERVAL, ST_SIZE_AGGREGATE_SCHEMA);
        assert!(
            !short.is_fresh_at(unix_secs(), 10 * INTERVAL),
            "a writer's shorter interval still bounds a reader with a longer one"
        );
        let mut early = sentinel(0, ST_SIZE_AGGREGATE_SCHEMA);
        early.completed_at = unix_secs() + 3_600;
        assert!(
            !early.is_fresh_at(unix_secs(), INTERVAL),
            "a document completed an hour ahead is not fresh (as for any future completion time)"
        );
    }
    /// The production reader, [`read_fresh_aggregate`] through
    /// [`crate::cache_size_tracker::global_size_histogram`], bounds a declared interval by this
    /// process's own ([`own_effective_interval_secs`]), not only the tests' explicit one. A
    /// document declaring a year-long interval, written 30 days ago, is stale for any interval
    /// this process can hold: at most 7 days configured, and twice a measured pass, so the
    /// histogram comes from the set. The test stores no process-global, so tests beside it in
    /// one process cannot move its verdict.
    ///
    /// RED SIDE: `own_effective_interval_secs` returning `u64::MAX`. The year-long document is
    /// read and its sentinel histogram returned.
    #[test]
    fn the_production_reader_bounds_a_declared_interval_by_its_own() {
        const DAY: u64 = 86_400;
        let tmp = tempfile::TempDir::new().unwrap();
        let dir = tmp.path();
        plant_live(dir);
        let live = crate::cache_size_tracker::histogram_of_set(&read_shard_checkpoints(dir));
        let mut long = sentinel(30 * DAY, ST_SIZE_AGGREGATE_SCHEMA);
        long.interval_secs = 365 * DAY;
        assert!(
            long.is_fresh_at(unix_secs(), u64::MAX),
            "FIXTURE: the document is fresh by the interval it declares"
        );
        assert_ne!(
            long.histogram, live,
            "FIXTURE: the sentinel differs from the set"
        );
        write(dir, &long);
        assert_eq!(
            crate::cache_size_tracker::global_size_histogram(dir),
            live,
            "A DOCUMENT DECLARING A YEAR-LONG INTERVAL WAS READ 30 DAYS ON"
        );
        let mut recent = long.clone();
        recent.completed_at = unix_secs();
        write(dir, &recent);
        assert_eq!(
            crate::cache_size_tracker::global_size_histogram(dir),
            recent.histogram,
            "a document written now is read, whatever interval it declares"
        );
    }
    /// A scan timestamp more than the clock-skew allowance ahead of the
    /// reader reads as absent, so both scan-age readers fall back to the set.
    ///
    /// RED SIDE: the accessors saturating a future timestamp to an age of 0. The document dated
    /// an hour ahead reports the volume as just scanned.
    #[tokio::test]
    async fn a_scan_timestamp_an_hour_ahead_reads_as_absent() {
        let tmp = tempfile::TempDir::new().unwrap();
        let dir = tmp.path();
        plant_live(dir);
        let near = |age: Option<u64>, want: u64| age.is_some_and(|a| a.abs_diff(want) <= 2);
        let now = now_nanos();
        let ahead = now + 3_600 * 1_000_000_000;
        let mut doc = sentinel(0, ST_SIZE_AGGREGATE_SCHEMA);
        doc.oldest_scanned_at = Some(ahead);
        doc.stalest_staged_scanned_at = Some(ahead);
        assert_eq!(
            doc.oldest_scan_age_secs(now),
            None,
            "A SCAN TIMESTAMP AN HOUR AHEAD READ AS AN AGE"
        );
        assert_eq!(
            doc.stalest_staged_age_secs(now),
            None,
            "A STAGED SCAN TIMESTAMP AN HOUR AHEAD READ AS AN AGE"
        );
        let mut skewed = doc.clone();
        skewed.oldest_scanned_at = Some(now + 30 * 1_000_000_000);
        assert_eq!(
            skewed.oldest_scan_age_secs(now),
            Some(0),
            "inside the allowance a timestamp ahead is an age of 0"
        );
        write(dir, &doc);
        let age = volume_scan_age_secs(dir).await;
        assert!(
            near(age, LIVE_AGE),
            "THE SCAN AGE WAS TAKEN FROM A DOCUMENT DATED AN HOUR AHEAD: {age:?}"
        );
        let evidence = crate::staged_fold::rotation_evidence_preferring_aggregate(dir);
        assert!(
            near(evidence.0, LIVE_AGE) && !evidence.1,
            "THE ROTATION EVIDENCE WAS TAKEN FROM A DOCUMENT DATED AN HOUR AHEAD: {evidence:?}"
        );
    }

    /// The fold's cadence gate takes the stalest `scanned_at` from a fresh aggregate, and from the
    /// set otherwise.
    ///
    /// RED SIDE: `is_fresh_at` ignoring the age.
    #[tokio::test]
    async fn the_volume_scan_age_reads_a_fresh_aggregate_and_falls_back_otherwise() {
        let tmp = tempfile::TempDir::new().unwrap();
        let dir = tmp.path();
        plant_live(dir);
        let near = |age: Option<u64>, want: u64| age.is_some_and(|a| a.abs_diff(want) <= 2);
        write(dir, &sentinel(0, ST_SIZE_AGGREGATE_SCHEMA));
        let age = volume_scan_age_secs(dir).await;
        assert!(
            near(age, SENTINEL_AGE),
            "A FRESH AGGREGATE WAS NOT READ: {age:?}"
        );
        for (state, apply) in fallback_states(dir) {
            apply();
            let age = volume_scan_age_secs(dir).await;
            assert!(
                near(age, LIVE_AGE),
                "THE SCAN AGE WAS NOT READ FROM THE SET with the aggregate {state}: {age:?}"
            );
        }
    }

    /// The staged-authority readiness evidence takes the stalest `staged_scanned_at` from a
    /// fresh aggregate, and from the set otherwise.
    ///
    /// RED SIDE: `is_fresh_at` ignoring the age.
    #[test]
    fn rotation_evidence_reads_a_fresh_aggregate_and_falls_back_otherwise() {
        let tmp = tempfile::TempDir::new().unwrap();
        let dir = tmp.path();
        plant_live(dir);
        let near = |age: Option<u64>, want: u64| age.is_some_and(|a| a.abs_diff(want) <= 2);
        write(dir, &sentinel(0, ST_SIZE_AGGREGATE_SCHEMA));
        let age = crate::staged_fold::rotation_evidence_preferring_aggregate(dir).0;
        assert!(
            near(age, SENTINEL_AGE),
            "A FRESH AGGREGATE WAS NOT READ: {age:?}"
        );
        assert!(
            near(crate::staged_fold::rotation_evidence(dir), LIVE_AGE),
            "the activation's read takes the set whatever the aggregate holds"
        );
        for (state, apply) in fallback_states(dir) {
            apply();
            let age = crate::staged_fold::rotation_evidence_preferring_aggregate(dir).0;
            assert!(
                near(age, LIVE_AGE),
                "THE ROTATION EVIDENCE WAS NOT READ FROM THE SET with the aggregate {state}: \
                 {age:?}"
            );
        }
    }

    /// A read-tier selection opens no shard checkpoint while the aggregate is fresh, and every
    /// one of them without it.
    ///
    /// The count is of documents under this test's own `checkpoints/`, opened through the one
    /// loader every checkpoint read uses, and the first arm shows the counter sees this
    /// selection's reads (the vacuity trap: counting another directory's opens).
    ///
    /// RED SIDE: `read_fresh_aggregate` returning `None`. The second arm opens every checkpoint.
    #[tokio::test]
    async fn a_read_tier_selection_opens_no_checkpoint_when_the_aggregate_is_fresh() {
        const SHARDS: usize = 32;
        let tmp = tempfile::TempDir::new().unwrap();
        let dir = tmp.path();
        let manager = crate::cache::zero_length_arm_orphan_tests::setup(dir).await;
        for i in 0..SHARDS {
            plant(dir, "sel", &format!("{i:02x}"), LIVE_AGE, 1);
        }
        let before = checkpoint_opens_for_tests(dir);
        let _ = manager.select_eviction_candidates_bounded(0).await;
        let without = checkpoint_opens_since_for_tests(dir, &before);
        assert_eq!(
            without.len(),
            SHARDS,
            "FIXTURE: without an aggregate the selection reads every checkpoint: {without:?}"
        );
        publish_st_size_aggregate(dir, INTERVAL, "host:1").expect("the aggregate is written");
        let before = checkpoint_opens_for_tests(dir);
        let _ = manager.select_eviction_candidates_bounded(0).await;
        let with = checkpoint_opens_since_for_tests(dir, &before);
        assert!(
            with.is_empty(),
            "A READ-TIER SELECTION OPENED {} CHECKPOINT(S) WITH A FRESH AGGREGATE: {with:?}",
            with.values().sum::<u64>()
        );
    }

    /// A scoped re-fold (staging eviction's, `run_staged_fold_over_shards`) opens only its named
    /// shards' checkpoints.
    ///
    /// RED SIDE: the scoped pass reading the whole set (`read_shard_checkpoints` at both reads).
    #[tokio::test]
    async fn a_scoped_refold_opens_only_its_shards_checkpoints() {
        let tmp = tempfile::TempDir::new().unwrap();
        let dir = tmp.path();
        for i in 0..20u32 {
            crate::staged_fold::seed_shard_figure_for_tests(
                dir,
                "scoped",
                &format!("{i:02x}"),
                4096,
                1,
            );
        }
        let named = Shard::new("scoped", "07");
        let ledger = crate::write_ledger::WriteLedger::new(dir.to_path_buf(), "host:1".to_string());
        let before = checkpoint_opens_for_tests(dir);
        let _ = crate::staged_fold::run_staged_fold_over_shards(
            dir,
            &ledger,
            "host:1",
            &BTreeSet::from([named.clone()]),
        )
        .await;
        let opened = checkpoint_opens_since_for_tests(dir, &before);
        let own = StagedShardCheckpoint::path(dir, &named);
        assert!(
            opened.contains_key(&own),
            "FIXTURE: the named shard's own checkpoint is read: {opened:?}"
        );
        let others: Vec<_> = opened.keys().filter(|p| **p != own).collect();
        assert!(
            others.is_empty(),
            "THE SCOPED RE-FOLD OPENED {} OTHER SHARD CHECKPOINT(S): {others:?}",
            others.len()
        );
    }

    /// Opens per pass at the design point's 8,448 live shards (design § B8), with and without a
    /// fresh aggregate, for each whole-population reader this unit changed, and the `/metrics`
    /// collection's, which it did not. Prints one line per reader.
    ///
    /// `cargo test --release --lib st_size_fold::aggregate_tests::opens_per_pass_at_the_design_point -- --ignored --nocapture`
    #[tokio::test]
    #[ignore = "plants 8,448 checkpoints; a measurement, run by name"]
    async fn opens_per_pass_at_the_design_point() {
        const SHARDS: usize = 8_448;
        let tmp = tempfile::TempDir::new().unwrap();
        let dir = tmp.path();
        for i in 0..SHARDS {
            plant(
                dir,
                &format!("b{:02}", i / 256),
                &format!("{:02x}", i % 256),
                LIVE_AGE,
                1,
            );
        }
        let opens = |before: &BTreeMap<PathBuf, u64>| -> u64 {
            checkpoint_opens_since_for_tests(dir, before).values().sum()
        };
        let mut lines = Vec::new();
        for with_aggregate in [false, true] {
            if with_aggregate {
                publish_st_size_aggregate(dir, INTERVAL, "host:1").unwrap();
            }
            let b = checkpoint_opens_for_tests(dir);
            let _ = crate::cache_size_tracker::global_size_histogram(dir);
            let histogram = opens(&b);
            let b = checkpoint_opens_for_tests(dir);
            let _ = volume_scan_age_secs(dir).await;
            let scan_age = opens(&b);
            let b = checkpoint_opens_for_tests(dir);
            let _ = crate::staged_fold::rotation_evidence_preferring_aggregate(dir);
            let rotation = opens(&b);
            let b = checkpoint_opens_for_tests(dir);
            let _ = crate::staged_fold::read_gauge_inputs(dir).await;
            let collection = opens(&b);
            lines.push(format!(
                "aggregate={with_aggregate} shards={SHARDS} global_size_histogram={histogram} \
                 volume_scan_age_secs={scan_age} rotation_evidence={rotation} \
                 metrics_collection={collection}"
            ));
            if with_aggregate {
                assert_eq!((histogram, scan_age, rotation), (0, 0, 0));
            } else {
                assert_eq!(
                    (histogram, scan_age, rotation),
                    (SHARDS as u64, SHARDS as u64, SHARDS as u64)
                );
            }
        }
        let ledger = crate::write_ledger::WriteLedger::new(dir.to_path_buf(), "host:1".to_string());
        let b = checkpoint_opens_for_tests(dir);
        let _ = crate::staged_fold::run_staged_fold_over_shards(
            dir,
            &ledger,
            "host:1",
            &BTreeSet::from([Shard::new("b00", "07")]),
        )
        .await;
        lines.push(format!(
            "shards={SHARDS} scoped_refold_one_shard={}",
            opens(&b)
        ));
        for line in lines {
            println!("AGGREGATE-OPENS {line}");
        }
    }
}
