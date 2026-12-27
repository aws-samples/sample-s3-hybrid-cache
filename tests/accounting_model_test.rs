//! A multi-instance model test: random sequences of S3 operations and cache maintenance
//! against two or three proxies sharing one cache directory, checked by a byte oracle after
//! every read and by accounting invariants at every quiescent point.
//!
//! # Instances
//!
//! Each instance is a separate OS process: this test binary re-executed with the exact filter
//! `model_worker`, which builds a real [`HttpProxy`] (`HttpProxy::new` plus `HttpProxy::start`,
//! the production startup, including `start_put_usage_refresher` and the consolidator wiring)
//! on the shared temporary cache directory and then takes commands on stdin. A process per
//! instance is what gives each one its own instance identity. Every identity on the volume is
//! `{hostname}:{pid}` (`journal_consolidator::get_instance_id`, `capacity_guard::instance_id`,
//! the journal manager, the write ledger, the reservation and pending-credit documents) and no
//! seam overrides it, so two managers in one process would share one journal, one ledger file
//! per shard and one reservation document: the hostname-collision configuration the product
//! declares unsupported. A restart is a new process, so the restarted instance has a new pid
//! and a new identity on the same host, as a production restart does; the dead identity's
//! journal, ledger and temps are what the reapers see.
//!
//! # Origin
//!
//! A versioned fake S3 in the test process. Every object version keeps its bytes for the life
//! of the run, its ETag names it uniquely (`"{key:016x}{n:016x}"`, multipart `-N`), and its
//! bytes are a SplitMix64 stream seeded by `(key, version)`, so any window read from the wrong
//! offset or the wrong version differs from the one asked for. It answers GET and HEAD with
//! `Range`, `partNumber`, `If-None-Match`, `If-Match`, `If-Unmodified-Since` and
//! `If-Modified-Since`, PUT, DELETE, and Create, UploadPart, Complete and Abort for multipart
//! uploads. As S3 does, it answers `412` to `If-Unmodified-Since` when the version was modified
//! after the date and no `If-Match` is present (`If-Match` takes precedence), and it counts every
//! request that carries `If-Unmodified-Since` without `If-Match`. An origin-side overwrite adds a
//! version with no request through any proxy.
//!
//! Every request the model sends carries a SigV4-shaped `Authorization` whose `SignedHeaders` is
//! `host;x-amz-date`, so a ranged GET's `Range` is unsigned: the proxy may rewrite it. The model
//! does not exercise signed-range clients.
//!
//! # Determinism
//!
//! A run is a function of its seed: the scenario (instance count, TTL mode, operations, object
//! lengths) comes from a seeded SplitMix64, and every operation runs to completion before the
//! next starts. After each request the parent sends `settle` to the instance that served it,
//! which waits until no eviction pass of the process is running
//! (`JournalConsolidator::await_eviction_passes`), no work graceful shutdown waits for is running
//! (`shutdown::await_credit_work`: open caching connections, guarded detached request tasks,
//! GET-miss commits and pending cache writes), and the worker's tokio runtime has no more alive
//! tasks than its idle count. So a fill's detached
//! cache write, a detached eviction a cycle spawned, and every maintenance pass
//! (`await_maintenance_passes`) have finished. The idle count is the count at startup plus the
//! product tasks that start on first use and then live for the process without touching the
//! volume or a size figure, each counted from its own evidence: the write ledger's append stage
//! and pending stage (one each once its batch counter is non-zero, `WriteLedger::stage_metrics`)
//! and one connection task per upstream connection (a socket of the worker whose peer is the
//! origin). Any other task keeps `settle` waiting, and one still alive at its 20-second deadline
//! fails the run as `apparatus:settle`, naming the counts.
//!
//! Driven by hand, never by a timer: the consolidation cycle (`run_consolidation_cycle`), the
//! cache-hit buffer flush, the read-tier eviction pass (`enforce_disk_cache_limits`), the
//! staging pass (`evict_staging_tier`), the `st_size` fold (`run_st_size_fold`), and graceful
//! shutdown (SIGTERM, which runs `ShutdownCoordinator`'s production sequence). Not started at
//! all: `main.rs`'s 5-second consolidation and flush loops, DNS refresh, log cleanup, metrics
//! collection and the stamp backlog. Left running: the 5-second PUT-capacity refresher, which
//! `HttpProxy::start` starts and nothing can stop; it only re-reads `size_state.json`, so its
//! timing moves the admission figure by at most one refresh, which the capacity term below
//! allows for. The staged fold, the ledger repair and the orphan pass have fixed 300-second
//! cadences that start due in a new process, so they run in the first consolidation cycle of
//! every process and in no other: the `Restart` operation is how a sequence reaches them, as
//! in production. Their entry points are `pub(crate)` or `#[cfg(test)]` and not reachable from
//! an integration test.
//!
//! # Operations
//!
//! PUT, multipart Create, UploadPart, Complete and Abort (each part and the completion may go
//! through a different instance), full, range and `partNumber` GETs, an origin-side overwrite,
//! DELETE, a read-tier eviction pass, a staging pass, a consolidation cycle, an `st_size` fold,
//! a graceful or a crash (SIGKILL) restart, holding one instance's cycles and flushes back for
//! several of its consolidation operations, and a mid-run quiescent check. Requests are issued
//! one at a time, so what interleaves is the order of operations on shared storage across
//! instances, not two requests in flight at once.
//!
//! # Invariants
//!
//! Bytes, after every read. A `200` or `206` must carry an ETag the origin issued for the key
//! asked for, and its body must equal that version's bytes over the requested range or part,
//! with a `Content-Range` that names the same window and the version's length. The version must
//! be admissible:
//!
//! - `get_ttl: 0` (and `head_ttl: 0`): the version current at the origin when the request was
//!   made. Every hit revalidates, so the bound is zero.
//! - `get_ttl: 1h`, which no run reaches: any origin state no older than the last write to the
//!   key through any proxy (a PUT, a completed upload or a DELETE). The RAM metadata cache is
//!   disabled, so a write through one proxy is visible to the next read on every other through
//!   the shared `.meta`. An origin-side overwrite invalidates nothing, so after one either
//!   version may be served, on any instance and in either order, until a proxy write.
//!
//! A `404` is admissible where a deleted state is. A `416` is admissible where some admissible
//! version is too short for the range or has fewer parts. Anything else is a failure.
//!
//! Figures, at quiescence: every live instance flushed and consolidated, at least once and
//! until a flush on every instance writes no delta file and no journal holds an entry (at most
//! eight rounds, or the quiescence invariant fails). A cycle's own removals debit its
//! instance's accumulator, which reaches a delta file only at the next flush, so a round that
//! ends the loop would leave that debit unapplied.
//! Then, from `size_state.json` and a walk of the volume:
//!
//! - `total_size` equals the bytes the `.meta` files list, and the listed bytes plus the bytes
//!   of `.bin` files no `.meta` lists equal the walk of `ranges/`. The unlisted bytes are the one
//!   tolerance: `total_size` does not count orphans until the orphan pass removes them, which it
//!   does only for files older than ten minutes.
//! - `write_cache_size` equals the compressed bytes of the ranges `is_staged_range_spec`
//!   classifies as staged.
//! - Every listed range's file exists with its recorded `compressed_size`.
//! - Neither figure is negative or wrapped (a value above 2^62), and no delta file survives the
//!   cycles that applied it, so no removal is debited twice and none is left unapplied.
//! - After an `st_size` fold at quiescence, the shard sum (`shard_sum_from_checkpoints`) equals
//!   the walk, orphans included.
//!
//! A new process asks for a full validation pass at startup in the states
//! `CacheInitializationCoordinator::startup_validation_request` names (`docs/SHARED_STORAGE.md`,
//! The validation scan): `size_state.json` unreadable, missing on a cache that holds data, or
//! holding bytes with no object count, or the last validation more than 23 hours old. A cache
//! with no data and a zero figure takes `RecordEmpty` instead: it writes `validation.json` and no
//! `size_state.json`. The first process of every run starts that way, so a restart before any
//! instance has flushed a delta finds `size_state.json` missing on a cache that holds data and
//! requests the pass (the traced replay of FINDING 7's case: `size_tracking/` held
//! `validation.json` only before the restart, and `size_state.json` with `total_size` 38,838
//! and a `validation.json` with `scanned_size` 38,838 after it). Once a flush has written
//! `size_state.json`, a restart requests nothing, because the 23-hour gate is never reached, so
//! the model does not run the overdue arm or the scheduled daily scan. In an interval in which
//! `validation.json` changed (a pass ran), `total_size` must be at least the listed bytes and at
//! most the carried over-count plus the interval's allowance plus the bytes admitted in the
//! interval over the walk (FINDING 7), and `write_cache_size` must be within the bounds
//! `validated_write_cache_bounds` gives; the checks then re-ground. In any other interval, only
//! one with a new process's first cycle may reconcile what earlier intervals carried
//! (`total_size_interval_bounds`): a carried under-count (FINDING 10) cannot pay for a fresh
//! over-count, nor a carried over-count for a fresh under-count.
//!
//! The two figure checks are skipped after a crash restart: a crash loses the instance's
//! unflushed size deltas by design (they are re-grounded only by a validation scan), so exact
//! equality would fail on correct code. Bytes, listing and shard-sum checks still run.
//!
//! Capacity. After every request, the walk of `ranges/` must not exceed `max_cache_size` plus the
//! in-flight term `docs/EVICTION.md` and `docs/ERROR_HANDLING.md` state: the fills and uploads in
//! flight on each proxy (here one object, the largest the origin holds, because requests are
//! sequential) plus what each other proxy admitted over the age of the figure the admitting proxy
//! reads (here every byte another instance added to the walk that its owner has not flushed,
//! because no cycle runs unless the sequence asks for one, plus anything added in the last six
//! seconds, because the 5-second refresher's phase is not controlled). At quiescence the listed
//! bytes must not exceed `max_cache_size` by more than the bytes the read tier may not evict:
//! those of unstaged ranges last accessed less than `ADMISSION_WINDOW` (60 s) ago, plus 15 s of
//! slack outside strict runs, and none when every range expires as soon as it is cached
//! (`get_ttl: 0`; the window does not protect an expired range, `docs/EVICTION.md`). A settled
//! cycle over the trigger has run its pass, and the pass lists nothing inside the window
//! (`NowHot`). `Op::Sleep` ages the fills past the window in the aged `finding_9` case.
//!
//! Orphans. At the end of a run every `.bin` is backdated two hours, every instance is restarted
//! gracefully and consolidated, so each new process runs its orphan pass with every candidate
//! past the ten-minute age floor, and no `.bin` that no `.meta` lists may remain. If no orphan
//! checkpoint was written, the pass did not run (a readiness gate), and the check reports
//! NOT-RUN rather than a pass.
//!
//! # Runs
//!
//! `model_fixed_seeds` runs [`FIXED_SEEDS`] in the normal pass. `sweep_block_N` (ignored) runs
//! seeds `N * SWEEP_BLOCK ..` in parallel; select one with a `--` filter. A failure is shrunk
//! with quickcheck's `Vec<Op>` shrinker (keeping only candidates that fail the same invariant)
//! and printed as a Rust literal for a regression case.
//!
//! # Left out
//!
//! - Direct staged-fold, ledger-repair and orphan-reclaim operations: their entry points are
//!   `pub(crate)` or `#[cfg(test)]`, so the model reaches them only through the first cycle of
//!   a new process (`Restart`), as production does.
//! - A task dropped at a seam mid-operation: no public seam stops a request or a pass part-way.
//!   A crash restart (SIGKILL between operations) is the nearest the model gets.
//! - Holding an instance's journal writes: journal appends happen inside the request, and every
//!   instance's cycle consolidates every journal, so `Hold` holds an instance's own cycles and
//!   size-delta flushes, not its journal lines.
//! - Concurrent requests: one request at a time, so the model cannot see a race between two
//!   requests in flight.
//!
//! # Findings on 3.0.7, and how the model lets the run go on past them
//!
//! Each has an ignored regression case below (`finding_N_*`), and in the normal run each shape is
//! counted in the summary line rather than failed, so the run goes on looking for other
//! defects. `regression` runs a case with every allowance off. The cases are the acceptance list
//! for the fixes. On the 3.0.7 tip (the tree the sweeps ran on) every one fails (`--ignored`) except
//! `finding_2_range_get_after_origin_overwrite_is_cut_short`, whose `206` cut is gone there,
//! and the second FINDING 3 site, which is not a finding (item 3);
//! `finding_2_whole_object_get_after_origin_overwrite_is_truncated` fails there on FINDING 4's
//! figure, not on a truncated `206`. FINDING 9 is not a finding (see item 9) and has two
//! passing cases; FINDING 12 has no case here (item 12). The tree this file is committed on is
//! an earlier 3.0.7 build (the base), where the ranged form of FINDING 2 and the truncated `206` still fail, and
//! `finding_10_refill_after_a_peers_staging_pass_credits_nothing` passes.
//!
//! The over-counts of findings 1, 3 and 4 last until the next daily validation scan, which
//! reconciles `total_size` against the `.meta` files; the model never runs one. Each figure check
//! therefore compares the change in `total_size - walk` (and in the write-cache excess) since the
//! previous quiescent check against what happened in that interval, and re-grounds at every
//! check: an over-count that one interval's allowance or exclusion admitted is carried forward,
//! and cannot cover a later interval's.
//!
//! 1. A peer's debit applied before the credit it cancels: `size_state.json`'s delta apply
//!    saturates at zero, so the difference is lost and `total_size` over-counts until the next
//!    validation scan. An interval has this shape only when an instance removed a range file of
//!    a key for which another instance held a credit it had not flushed, and the removing
//!    instance's cycle then applied that debit while the other instance's credit was still
//!    unflushed. The exact figure checks of that one interval are skipped, and the next check
//!    re-grounds on the figures it finds.
//! 2. WRONG BYTES. After an origin overwrite of a key with cached bytes, a GET with no `Range` is
//!    answered `206` with the first N bytes of the new version, N being the old version's
//!    length, and a range GET is answered `206` cut short at the old version's length. Two forms
//!    are counted, each only when the cut point equals the length of an earlier version of the
//!    key: the whole-object form (a GET with no `Range`, `206 bytes 0-(N-1)/total` with the new
//!    version's first N bytes, N being an earlier length or the new length if shorter) and the
//!    unsigned ranged form (`206 bytes s-(N-1)/total` for a request `bytes=s-e` with `e >= N`, and
//!    the new version's bytes over that window). Any other short or wrong body fails.
//! 3. A credited range file whose `Add` never reached a `.meta` is removed by a DELETE with no
//!    debit. In each interval `total_size - walk` may grow by at most the bytes of range files
//!    that vanished in it without ever being listed. Consolidating conflicting `Add`s (a v0 range
//!    and a v1 whole-object `Add`) also unlinks unlisted files, and debits them, but only at the
//!    unlinking instance's next flush: not a defect once quiescence flushes until a flush writes
//!    nothing new (`finding_3_conflicting_pending_adds_are_unlinked_without_debit` passes).
//! 4. A whole-object GET that meets a newer ETag removes the old version's listed ranges and
//!    debits none of them. In each interval `total_size - walk` may also grow by the listed bytes
//!    a GET removed in it.
//! 5. A graduation (the first GET of a staged object) does not debit `write_cache_size`: on a
//!    peer the `Graduation` journal entry stays in its journal, and on the staging instance after
//!    a quiescent point it is consumed with no debit. `write_cache_size` may exceed the staged
//!    bytes by the `Graduation` entries still in a journal, and in each interval its excess may
//!    also grow by the staged bytes a GET graduated in that interval, on any instance; that
//!    growth is carried forward. Once the FINDING 1 exclusion was narrowed, the consumed-entry
//!    form failed 33 of 250 seeds of sweep block 0 without this allowance, on the staging
//!    instance after a peer's cycle and on a peer (`finding_5_graduation_on_a_peer_is_consumed_without_debit`).
//! 6. A shard whose last range file and `.meta` are removed keeps its `byte_sum` checkpoint, and
//!    the fold enumerates shards from the two trees only, so no fold revisits it and the shard
//!    sum over-counts it. The shard sum may exceed the walk by exactly the checkpoints of shards
//!    neither tree names.
//! 7. A full validation pass takes its baseline from `size_state.json`, the delta files and its
//!    own accumulator, not from a peer's unflushed accumulator. A credit a peer made before the
//!    baseline and flushes after it is in the census and is applied again, so both figures
//!    over-count it until the next full pass. The baseline is taken by
//!    `take_full_scan_baseline`, which the scheduled daily scan (`perform_full_validation`) and
//!    rolling validation call as well as a requested startup pass, so by the code the daily scan
//!    reaches the same double count (not run here). In each interval with a restart, the figures
//!    may grow by the bytes other instances had admitted and not flushed at the restart. The
//!    model reaches a pass only through a restart that finds `size_state.json` missing on a
//!    cache that holds data (`FigureUnvalidated`), as in the case below.
//! 8. A GET that graduates a staged object before the `Add` of the write that staged it is
//!    consolidated: the cycle applies the `Graduation` debit and then the `Add`, which lists the
//!    range as staged again, so `write_cache_size` falls short of the staged bytes. In each
//!    interval the write-cache figure may fall short by the bytes a GET graduated that are
//!    listed as staged at the check.
//! 9. Not a finding (traced separately). A read-tier pass over the trigger frees nothing while every resident
//!    range was last accessed less than `ADMISSION_WINDOW` (60 s) ago: each is `NowHot`, the
//!    pass lists none, and `eviction_last_result.json` reads `bytes_freed` 0 with the whole
//!    shortfall as `unexplained_shortfall_bytes`, a diagnostic gap and not an accounting
//!    defect. The model's capacity invariant excuses exactly the bytes the window protects, and
//!    `finding_9_eviction_pass_frees_nothing_over_the_limit` ages the fills 65 s and asserts the
//!    pass frees bytes, while `finding_9_inside_the_admission_window_the_pass_lists_nothing`
//!    asserts the `NowHot` outcome inside the window.
//! 10. An instance that created a range file and then re-creates it after a peer removed it
//!     (an eviction pass, or a staging pass at a peer's restart) credits nothing for the second
//!     copy, so `total_size` falls short of the walk, the direction that over-admits. In each
//!     interval `total_size - walk` may fall by the bytes of such re-created files.
//! 11. A PUT over an object a GET graduated from a completed upload leaves `write_cache_size`
//!     short by the graduated bytes (`finding_11_*`; found on the tip). It has no allowance,
//!     so a sweep that reaches it fails.
//! 12. `RangeHandler::build_conditional_headers_for_range` injects `If-Unmodified-Since` from the
//!     cached `Last-Modified` independently of `If-Match`, which it injects only for a non-empty
//!     cached ETag, so a cached entry with no ETag sends it alone. The model's origin always
//!     sends an ETag, so any request that carries it without `If-Match` fails the run
//!     (`check_ius`).

use std::collections::{BTreeMap, HashMap};
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant, SystemTime};

use bytes::Bytes;
use http_body_util::{BodyExt, Full};
use hyper::body::Incoming;
use hyper::header::HeaderMap;
use hyper::server::conn::http1;
use hyper::service::service_fn;
use hyper::{Method, Request, Response, StatusCode};
use hyper_util::rt::TokioIo;
use quickcheck::{Arbitrary, Gen};
use serde_json::{json, Value};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, TcpStream};
use tokio::process::{Child, ChildStdin, ChildStdout, Command};
use tokio::sync::oneshot;

const BUCKET: &str = "model-bucket";
const KEYS: u8 = 4;
const AUTH: &str = "AWS4-HMAC-SHA256 Credential=AKIAIOSFODNN7EXAMPLE/20260101/us-east-1/s3/aws4_request, SignedHeaders=host;x-amz-date, Signature=0000"; // gitleaks:allow
/// The cache limit. Two or three objects cross the 95% trigger, so eviction passes remove
/// ranges in most runs; the write cache's 50% is 96 KiB, above the largest object.
const MAX_CACHE_SIZE: u64 = 192 * 1024;
/// Bound on one request, one worker command, or one worker start.
const STEP: Duration = Duration::from_secs(30);
/// Seeds the normal test pass runs.
const FIXED_SEEDS: &[u64] = &[
    1, 2, 3, 5, 8, 13, 21, 34, 55, 89, 144, 233, 377, 610, 987, 1597, 2584, 4181, 6765, 10946,
];
/// Seeds per ignored sweep block.
const SWEEP_BLOCK: u64 = 250;
/// Scenarios run at once in a sweep or in the fixed-seed test.
const PARALLEL: usize = 6;
/// Shrink candidates tried before the smallest failing sequence so far is reported.
const SHRINK_BUDGET: usize = 200;
/// The quiescence loop's round limit.
const QUIESCE_ROUNDS: usize = 8;
/// The read tier's admission window (`ADMISSION_WINDOW`, `src/cache.rs`; `docs/EVICTION.md`): a
/// range last accessed less than this long ago is not an eviction candidate, however far over
/// its limit the cache is, unless its object has passed its expiry.
const ADMISSION_WINDOW: Duration = Duration::from_secs(60);
/// Extra age a non-strict run treats as protected, for the time the quiescence rounds take
/// between a pass's verification and the check that reads the figures.
const WINDOW_SLACK: Duration = Duration::from_secs(15);

// ── Scenario ────────────────────────────────────────────────────────────────

/// How a GET asks for bytes.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum GetKind {
    Full,
    /// `bytes=a-b`, with `a` and `b` as per-mille of the current version's length.
    Range {
        a: u16,
        b: u16,
    },
    /// `?partNumber=n`.
    Part {
        n: u8,
    },
}

/// One operation. Instance, key and upload indexes are taken modulo what exists, so every
/// shrunk sequence is still valid.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Op {
    Put {
        i: u8,
        k: u8,
        len: u32,
    },
    MpuCreate {
        i: u8,
        k: u8,
    },
    MpuPart {
        i: u8,
        u: u8,
        len: u32,
    },
    MpuComplete {
        i: u8,
        u: u8,
    },
    MpuAbort {
        i: u8,
        u: u8,
    },
    Get {
        i: u8,
        k: u8,
        kind: GetKind,
    },
    OriginOverwrite {
        k: u8,
        len: u32,
    },
    Delete {
        i: u8,
        k: u8,
    },
    Evict {
        i: u8,
    },
    StageEvict {
        i: u8,
    },
    Consolidate {
        i: u8,
    },
    Fold {
        i: u8,
    },
    Restart {
        i: u8,
        crash: bool,
    },
    Hold {
        i: u8,
        cycles: u8,
    },
    Check,
    /// Wait `secs` of wall time, so ranges age past `ADMISSION_WINDOW`. Never generated at
    /// random: a sweep sequence would pay for it in every run.
    Sleep {
        secs: u8,
    },
}

#[derive(Clone, Debug)]
pub struct Scenario {
    pub ttl0: bool,
    pub instances: u8,
    /// The length of each key's first origin version.
    pub initial_lens: Vec<u32>,
    pub ops: Vec<Op>,
}

impl Scenario {
    /// The scenario as a Rust literal, for pasting into a regression test.
    pub fn to_rust(&self) -> String {
        let ops: Vec<String> = self.ops.iter().map(|o| format!("Op::{o:?}")).collect();
        format!(
            "Scenario {{ ttl0: {}, instances: {}, initial_lens: vec!{:?}, ops: vec![{}] }}",
            self.ttl0,
            self.instances,
            self.initial_lens,
            ops.join(", ")
        )
        .replace("kind: Full", "kind: GetKind::Full")
        .replace("kind: Range", "kind: GetKind::Range")
        .replace("kind: Part", "kind: GetKind::Part")
    }
}

/// SplitMix64.
#[derive(Clone)]
pub struct Rng(u64);

impl Rng {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }
    fn below(&mut self, n: u64) -> u64 {
        self.next() % n
    }
    fn obj_len(&mut self) -> u32 {
        // 1 KiB to 96 KiB, skewed small.
        let r = self.below(100);
        (if r < 60 {
            1024 + self.below(16 * 1024)
        } else {
            16 * 1024 + self.below(80 * 1024)
        }) as u32
    }
}

fn random_op(r: &mut Rng) -> Op {
    let i = r.below(3) as u8;
    let k = r.below(KEYS as u64) as u8;
    match r.below(100) {
        0..=29 => Op::Get {
            i,
            k,
            kind: match r.below(3) {
                0 => GetKind::Full,
                1 => {
                    let a = r.below(1000) as u16;
                    let b = a + r.below((1000 - a as u64).max(1)) as u16;
                    GetKind::Range { a, b }
                }
                _ => GetKind::Part {
                    n: 1 + r.below(3) as u8,
                },
            },
        },
        30..=40 => Op::Put {
            i,
            k,
            len: r.obj_len(),
        },
        41..=43 => Op::MpuCreate { i, k },
        44..=48 => Op::MpuPart {
            i,
            u: r.below(4) as u8,
            len: 4096 + r.below(28 * 1024) as u32,
        },
        49..=51 => Op::MpuComplete {
            i,
            u: r.below(4) as u8,
        },
        52 => Op::MpuAbort {
            i,
            u: r.below(4) as u8,
        },
        53..=58 => Op::OriginOverwrite {
            k,
            len: r.obj_len(),
        },
        59..=62 => Op::Delete { i, k },
        63..=67 => Op::Evict { i },
        68..=71 => Op::StageEvict { i },
        72..=85 => Op::Consolidate { i },
        86..=88 => Op::Fold { i },
        89..=92 => Op::Restart {
            i,
            crash: r.below(3) == 0,
        },
        93..=95 => Op::Hold {
            i,
            cycles: 1 + r.below(4) as u8,
        },
        _ => Op::Check,
    }
}

pub fn scenario(seed: u64) -> Scenario {
    let mut r = Rng(seed.wrapping_mul(0x2545_F491_4F6C_DD1D) ^ 0x5DEE_CE66);
    let ttl0 = r.below(3) == 0;
    let instances = 2 + r.below(2) as u8;
    let initial_lens = (0..KEYS).map(|_| r.obj_len()).collect();
    let n = 20 + r.below(30);
    let ops = (0..n).map(|_| random_op(&mut r)).collect();
    Scenario {
        ttl0,
        instances,
        initial_lens,
        ops,
    }
}

impl Arbitrary for GetKind {
    fn arbitrary(g: &mut Gen) -> Self {
        let mut r = Rng(u64::arbitrary(g));
        match r.below(3) {
            0 => GetKind::Full,
            1 => {
                let a = r.below(1000) as u16;
                GetKind::Range {
                    a,
                    b: a + r.below((1000 - a as u64).max(1)) as u16,
                }
            }
            _ => GetKind::Part {
                n: 1 + r.below(3) as u8,
            },
        }
    }
    fn shrink(&self) -> Box<dyn Iterator<Item = Self>> {
        match self {
            GetKind::Full => quickcheck::empty_shrinker(),
            _ => quickcheck::single_shrinker(GetKind::Full),
        }
    }
}

impl Arbitrary for Op {
    fn arbitrary(g: &mut Gen) -> Self {
        random_op(&mut Rng(u64::arbitrary(g)))
    }
    /// Simpler forms of one operation: a graceful restart for a crash, a whole-object GET for
    /// a ranged one, a shorter hold.
    fn shrink(&self) -> Box<dyn Iterator<Item = Self>> {
        match self.clone() {
            Op::Restart { i, crash: true } => {
                quickcheck::single_shrinker(Op::Restart { i, crash: false })
            }
            Op::Get { i, k, kind } => {
                Box::new(kind.shrink().map(move |kind| Op::Get { i, k, kind }))
            }
            Op::Hold { i, cycles } if cycles > 1 => {
                quickcheck::single_shrinker(Op::Hold { i, cycles: 1 })
            }
            _ => quickcheck::empty_shrinker(),
        }
    }
}

// ── Origin ──────────────────────────────────────────────────────────────────

#[derive(Clone)]
struct Version {
    data: Bytes,
    etag: String,
    /// Part lengths for a multipart version; empty for a single-part one.
    part_lens: Vec<usize>,
    last_modified: i64,
}

#[derive(Default)]
struct OriginState {
    /// Every version of every key, oldest first.
    versions: Vec<Vec<Version>>,
    /// The current version of each key, `None` once deleted.
    current: Vec<Option<usize>>,
    /// ETag to `(key, version)`.
    by_etag: HashMap<String, (usize, usize)>,
    uploads: HashMap<String, (usize, BTreeMap<u32, Bytes>)>,
    upload_counter: u64,
    clock: i64,
    /// The bytes and ETag of the version the next PUT of each key will create, set by the
    /// parent before it sends the PUT so the oracle knows them in advance.
    next_put: HashMap<usize, Bytes>,
    /// GET and HEAD requests that carried `If-Unmodified-Since` without `If-Match`.
    ius_without_if_match: usize,
    /// Per key, GET answers the origin sent with a non-empty body.
    bodies: HashMap<usize, usize>,
}

#[derive(Clone, Default)]
struct Origin {
    state: Arc<Mutex<OriginState>>,
}

fn stream_bytes(seed: u64, len: usize) -> Bytes {
    let mut r = Rng(seed);
    let mut out = Vec::with_capacity(len + 8);
    while out.len() < len {
        out.extend_from_slice(&r.next().to_le_bytes());
    }
    out.truncate(len);
    Bytes::from(out)
}

fn version_bytes(key: usize, ver: usize, len: usize) -> Bytes {
    stream_bytes(
        ((key as u64) << 40) ^ (ver as u64) ^ 0xA5A5_0000_0000_0000,
        len,
    )
}

fn http_date(secs: i64) -> String {
    chrono::DateTime::<chrono::Utc>::from_timestamp(secs, 0)
        .unwrap()
        .format("%a, %d %b %Y %H:%M:%S GMT")
        .to_string()
}

fn parse_http_date(s: &str) -> Option<i64> {
    chrono::DateTime::parse_from_rfc2822(s)
        .ok()
        .map(|d| d.timestamp())
}

fn key_path(k: usize) -> String {
    format!("/{BUCKET}/k{k}")
}

fn key_of_path(path: &str) -> Option<usize> {
    path.strip_prefix(&format!("/{BUCKET}/k"))?.parse().ok()
}

fn query_map(query: &str) -> HashMap<String, String> {
    query
        .split('&')
        .filter(|p| !p.is_empty())
        .map(|pair| {
            let mut parts = pair.splitn(2, '=');
            (
                parts.next().unwrap_or("").to_ascii_lowercase(),
                parts.next().unwrap_or("").to_string(),
            )
        })
        .collect()
}

fn reply(status: StatusCode, headers: &[(&str, String)], body: Bytes) -> Response<Full<Bytes>> {
    let mut b = Response::builder()
        .status(status)
        .header("content-length", body.len().to_string());
    for (k, v) in headers {
        b = b.header(*k, v.as_str());
    }
    b.body(Full::new(body)).unwrap()
}

fn s3_error(status: StatusCode, code: &str) -> Response<Full<Bytes>> {
    let xml = format!(
        "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n<Error><Code>{code}</Code><Message>model</Message></Error>"
    );
    reply(
        status,
        &[("content-type", "application/xml".to_string())],
        Bytes::from(xml),
    )
}

/// `bytes=a-b`, `bytes=a-`, `bytes=-n` against a length; `None` when unsatisfiable.
fn parse_range(spec: &str, total: usize) -> Option<(usize, usize)> {
    let spec = spec.trim().strip_prefix("bytes=")?;
    let (first, last) = spec.split_once('-')?;
    let (start, end) = match (first.trim().is_empty(), last.trim().is_empty()) {
        (false, false) => (
            first.trim().parse::<usize>().ok()?,
            last.trim()
                .parse::<usize>()
                .ok()?
                .min(total.checked_sub(1)?),
        ),
        (false, true) => (first.trim().parse::<usize>().ok()?, total.checked_sub(1)?),
        (true, false) => (
            total.saturating_sub(last.trim().parse::<usize>().ok()?),
            total.checked_sub(1)?,
        ),
        (true, true) => return None,
    };
    (start < total && start <= end).then_some((start, end))
}

impl Origin {
    fn new(initial_lens: &[u32]) -> Origin {
        let o = Origin::default();
        {
            let mut st = o.state.lock().unwrap();
            st.clock = 1_735_689_600; // 2025-01-01
            for (k, len) in initial_lens.iter().enumerate() {
                st.versions.push(Vec::new());
                st.current.push(None);
                let data = version_bytes(k, 0, *len as usize);
                Self::add_version(&mut st, k, data, Vec::new());
            }
        }
        o
    }

    fn add_version(st: &mut OriginState, k: usize, data: Bytes, part_lens: Vec<usize>) -> usize {
        let ver = st.versions[k].len();
        let mut etag = format!("\"{:016x}{:016x}\"", k as u64 + 1, ver as u64 + 1);
        if !part_lens.is_empty() {
            etag = format!(
                "\"{:016x}{:016x}-{}\"",
                k as u64 + 1,
                ver as u64 + 1,
                part_lens.len()
            );
        }
        st.clock += 7;
        st.versions[k].push(Version {
            data,
            etag: etag.clone(),
            part_lens,
            last_modified: st.clock,
        });
        st.by_etag.insert(etag, (k, ver));
        st.current[k] = Some(ver);
        ver
    }

    /// An overwrite with no request through any proxy.
    fn overwrite(&self, k: usize, len: usize) -> usize {
        let mut st = self.state.lock().unwrap();
        let ver = st.versions[k].len();
        let data = version_bytes(k, ver, len);
        Self::add_version(&mut st, k, data, Vec::new())
    }

    fn current(&self, k: usize) -> Option<usize> {
        self.state.lock().unwrap().current[k]
    }

    fn version(&self, k: usize, ver: usize) -> Version {
        self.state.lock().unwrap().versions[k][ver].clone()
    }

    fn by_etag(&self, etag: &str) -> Option<(usize, usize)> {
        self.state.lock().unwrap().by_etag.get(etag).copied()
    }

    /// The lengths of the versions of `k` older than `ver`.
    fn earlier_lens(&self, k: usize, ver: usize) -> Vec<usize> {
        self.state.lock().unwrap().versions[k][..ver]
            .iter()
            .map(|v| v.data.len())
            .collect()
    }

    fn ius_without_if_match(&self) -> usize {
        self.state.lock().unwrap().ius_without_if_match
    }

    fn largest_object(&self) -> usize {
        let st = self.state.lock().unwrap();
        st.versions
            .iter()
            .flatten()
            .map(|v| v.data.len())
            .max()
            .unwrap_or(0)
    }

    async fn handle(self, req: Request<Incoming>) -> Result<Response<Full<Bytes>>, hyper::Error> {
        let method = req.method().clone();
        let headers = req.headers().clone();
        let path = req.uri().path().to_string();
        let query = query_map(req.uri().query().unwrap_or(""));
        let body = req.into_body().collect().await?.to_bytes();
        let Some(k) = key_of_path(&path) else {
            return Ok(s3_error(StatusCode::NOT_FOUND, "NoSuchKey"));
        };
        let mut st = self.state.lock().unwrap();
        if k >= st.versions.len() {
            return Ok(s3_error(StatusCode::NOT_FOUND, "NoSuchKey"));
        }
        let header = |name: &str| {
            headers
                .get(name)
                .and_then(|v| v.to_str().ok())
                .map(str::to_string)
        };
        if method == Method::PUT {
            if let (Some(upload), Some(part)) = (query.get("uploadid"), query.get("partnumber")) {
                let part: u32 = part.parse().unwrap_or(0);
                let Some((_, parts)) = st.uploads.get_mut(upload) else {
                    return Ok(s3_error(StatusCode::NOT_FOUND, "NoSuchUpload"));
                };
                parts.insert(part, body);
                return Ok(reply(
                    StatusCode::OK,
                    &[("etag", format!("\"p-{upload}-{part}\""))],
                    Bytes::new(),
                ));
            }
            let data = st.next_put.remove(&k).unwrap_or(body.clone());
            assert_eq!(
                data, body,
                "apparatus: the PUT body the origin received is not the body the model sent"
            );
            let ver = Self::add_version(&mut st, k, data, Vec::new());
            let etag = st.versions[k][ver].etag.clone();
            return Ok(reply(StatusCode::OK, &[("etag", etag)], Bytes::new()));
        }
        if method == Method::POST {
            if query.contains_key("uploads") {
                st.upload_counter += 1;
                let upload = format!("UP{:08}", st.upload_counter);
                st.uploads.insert(upload.clone(), (k, BTreeMap::new()));
                let xml = format!(
                    "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n<InitiateMultipartUploadResult><Bucket>{BUCKET}</Bucket><Key>k{k}</Key><UploadId>{upload}</UploadId></InitiateMultipartUploadResult>"
                );
                return Ok(reply(
                    StatusCode::OK,
                    &[("content-type", "application/xml".to_string())],
                    Bytes::from(xml),
                ));
            }
            if let Some(upload) = query.get("uploadid") {
                let Some((_, parts)) = st.uploads.remove(upload) else {
                    return Ok(s3_error(StatusCode::NOT_FOUND, "NoSuchUpload"));
                };
                let text = String::from_utf8_lossy(&body).to_string();
                let listed: Vec<u32> = text
                    .split("<PartNumber>")
                    .skip(1)
                    .filter_map(|s| s.split("</PartNumber>").next()?.trim().parse().ok())
                    .collect();
                let mut data = Vec::new();
                let mut part_lens = Vec::new();
                for n in &listed {
                    let Some(p) = parts.get(n) else {
                        return Ok(s3_error(StatusCode::BAD_REQUEST, "InvalidPart"));
                    };
                    data.extend_from_slice(p);
                    part_lens.push(p.len());
                }
                if part_lens.is_empty() {
                    return Ok(s3_error(StatusCode::BAD_REQUEST, "MalformedXML"));
                }
                let ver = Self::add_version(&mut st, k, Bytes::from(data), part_lens);
                let etag = st.versions[k][ver].etag.clone();
                let xml = format!(
                    "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n<CompleteMultipartUploadResult><Bucket>{BUCKET}</Bucket><Key>k{k}</Key><ETag>{}</ETag></CompleteMultipartUploadResult>",
                    etag.replace('"', "&quot;")
                );
                return Ok(reply(
                    StatusCode::OK,
                    &[("content-type", "application/xml".to_string())],
                    Bytes::from(xml),
                ));
            }
            return Ok(s3_error(StatusCode::NOT_IMPLEMENTED, "NotImplemented"));
        }
        if method == Method::DELETE {
            if let Some(upload) = query.get("uploadid") {
                st.uploads.remove(upload);
                return Ok(reply(StatusCode::NO_CONTENT, &[], Bytes::new()));
            }
            st.current[k] = None;
            return Ok(reply(StatusCode::NO_CONTENT, &[], Bytes::new()));
        }
        if method != Method::GET && method != Method::HEAD {
            return Ok(s3_error(StatusCode::NOT_IMPLEMENTED, "NotImplemented"));
        }
        let if_match = header("if-match");
        let if_unmodified_since = header("if-unmodified-since");
        if if_match.is_none() && if_unmodified_since.is_some() {
            st.ius_without_if_match += 1;
        }
        let Some(ver) = st.current[k] else {
            return Ok(s3_error(StatusCode::NOT_FOUND, "NoSuchKey"));
        };
        let v = st.versions[k][ver].clone();
        drop(st);
        let lm = http_date(v.last_modified);
        if let Some(im) = if_match {
            if im != v.etag && im != "*" {
                return Ok(s3_error(
                    StatusCode::PRECONDITION_FAILED,
                    "PreconditionFailed",
                ));
            }
        } else if let Some(t) = if_unmodified_since.as_deref().and_then(parse_http_date) {
            // S3 evaluates `If-Unmodified-Since` only when `If-Match` is absent.
            if v.last_modified > t {
                return Ok(s3_error(
                    StatusCode::PRECONDITION_FAILED,
                    "PreconditionFailed",
                ));
            }
        }
        let inm = header("if-none-match");
        let not_modified = match &inm {
            Some(t) => t == &v.etag || t == "*",
            None => header("if-modified-since")
                .and_then(|s| parse_http_date(&s))
                .is_some_and(|t| v.last_modified <= t),
        };
        if not_modified {
            return Ok(reply(
                StatusCode::NOT_MODIFIED,
                &[("etag", v.etag.clone()), ("last-modified", lm)],
                Bytes::new(),
            ));
        }
        let total = v.data.len();
        let mut extra: Vec<(&str, String)> = vec![
            ("etag", v.etag.clone()),
            ("last-modified", lm),
            ("content-type", "application/octet-stream".to_string()),
            ("accept-ranges", "bytes".to_string()),
        ];
        let window = if let Some(n) = query.get("partnumber") {
            let n: usize = n.parse().unwrap_or(0);
            let parts = if v.part_lens.is_empty() {
                vec![total]
            } else {
                v.part_lens.clone()
            };
            if n == 0 || n > parts.len() {
                return Ok(s3_error(
                    StatusCode::RANGE_NOT_SATISFIABLE,
                    "InvalidPartNumber",
                ));
            }
            let start: usize = parts[..n - 1].iter().sum();
            if !v.part_lens.is_empty() {
                extra.push(("x-amz-mp-parts-count", parts.len().to_string()));
            }
            Some((start, start + parts[n - 1] - 1))
        } else if let Some(spec) = header("range") {
            match parse_range(&spec, total) {
                Some(w) => Some(w),
                None => {
                    return Ok(reply(
                        StatusCode::RANGE_NOT_SATISFIABLE,
                        &[("content-range", format!("bytes */{total}"))],
                        Bytes::new(),
                    ))
                }
            }
        } else {
            None
        };
        let (status, slice) = match window {
            Some((s, e)) => {
                extra.push(("content-range", format!("bytes {s}-{e}/{total}")));
                (StatusCode::PARTIAL_CONTENT, v.data.slice(s..=e))
            }
            None => (StatusCode::OK, v.data.clone()),
        };
        if method == Method::GET && !slice.is_empty() {
            *self.state.lock().unwrap().bodies.entry(k).or_default() += 1;
        }
        let mut resp = reply(status, &extra, slice.clone());
        if method == Method::HEAD {
            *resp.body_mut() = Full::new(Bytes::new());
        }
        Ok(resp)
    }

    async fn spawn(self) -> (SocketAddr, oneshot::Sender<()>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind origin");
        let addr = listener.local_addr().unwrap();
        let (tx, mut rx) = oneshot::channel::<()>();
        tokio::spawn(async move {
            loop {
                tokio::select! {
                    accept = listener.accept() => {
                        let Ok((stream, _)) = accept else { break };
                        let origin = self.clone();
                        tokio::spawn(async move {
                            let service = service_fn(move |req| origin.clone().handle(req));
                            let _ = http1::Builder::new()
                                .serve_connection(TokioIo::new(stream), service)
                                .await;
                        });
                    }
                    _ = &mut rx => break,
                }
            }
        });
        (addr, tx)
    }
}

// ── Worker process ──────────────────────────────────────────────────────────

/// The worker entry: a real proxy on the shared cache directory, driven over stdin. Run only
/// as a child of the model test; run any other way it finds no handshake and returns at once.
#[test]
#[ignore = "entry point of the model test's worker processes, not a test"]
fn model_worker() {
    let (first_tx, first_rx) = std::sync::mpsc::channel::<String>();
    let (tx, rx) = tokio::sync::mpsc::unbounded_channel::<String>();
    std::thread::spawn(move || {
        let stdin = std::io::stdin();
        let mut line = String::new();
        if !stdin.read_line(&mut line).map(|n| n > 0).unwrap_or(false)
            || first_tx.send(std::mem::take(&mut line)).is_err()
        {
            return;
        }
        while stdin.read_line(&mut line).map(|n| n > 0).unwrap_or(false) {
            if tx.send(std::mem::take(&mut line)).is_err() {
                break;
            }
        }
    });
    let Ok(first) = first_rx.recv_timeout(Duration::from_secs(2)) else {
        return;
    };
    let Some(cfg) = first.strip_prefix("MODEL-WORKER ") else {
        return;
    };
    let cfg: Value = serde_json::from_str(cfg.trim()).expect("worker config");
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(4)
        .enable_all()
        .build()
        .unwrap();
    rt.block_on(worker_main(cfg, rx));
    std::process::exit(0);
}

fn say(v: Value) {
    use std::io::Write;
    let mut out = std::io::stdout().lock();
    let _ = writeln!(out, "@@MODEL {v}");
    let _ = out.flush();
}

/// What `settle` counts as idle in a worker.
struct Idle {
    /// Alive tasks once startup has stopped spawning.
    initial: usize,
    /// The origin's port: a socket of this process whose peer is it is an upstream connection.
    origin_port: u16,
}

/// The write ledger's stage tasks alive: the append stage and the pending stage, each spawned
/// on first use and alive for the process from then on. A stage's batch counter moves when it
/// takes its first batch, and until then the submitter awaiting its reply is an alive task of
/// its own, so the count is never under-stated while a stage has work.
fn ledger_stages(consolidator: &s3_proxy::journal_consolidator::JournalConsolidator) -> usize {
    let m = consolidator.write_ledger().stage_metrics();
    usize::from(m.append_batches_total > 0) + usize::from(m.pending_batches_total > 0)
}

/// Sockets of this process whose peer is `port`. Each upstream connection has one, and the
/// proxy's client (`S3Client`, signed forwards included) spawns one task per connection once its
/// handshake is done and keeps it while the connection is pooled. A socket still connecting
/// belongs to the task that asked for it, so it is over-allowed for the length of its handshake
/// unless that task is request work (`CacheWorkGuard`), which `settle` waits for anyway.
fn sockets_to(port: u16) -> usize {
    let mut inodes = std::collections::HashSet::new();
    for table in ["/proc/self/net/tcp", "/proc/self/net/tcp6"] {
        let Ok(text) = std::fs::read_to_string(table) else {
            continue;
        };
        for line in text.lines().skip(1) {
            let f: Vec<&str> = line.split_whitespace().collect();
            if f.len() > 9
                && f[2]
                    .rsplit(':')
                    .next()
                    .and_then(|p| u16::from_str_radix(p, 16).ok())
                    == Some(port)
            {
                inodes.insert(format!("socket:[{}]", f[9]));
            }
        }
    }
    std::fs::read_dir("/proc/self/fd").map_or(0, |dir| {
        dir.flatten()
            .filter(|e| {
                std::fs::read_link(e.path())
                    .ok()
                    .and_then(|l| l.to_str().map(|l| inodes.contains(l)))
                    .unwrap_or(false)
            })
            .count()
    })
}

/// Wait until nothing this worker started can still change the volume or a size figure: no
/// eviction pass of the process is running, nothing graceful shutdown waits for is running
/// (request work, GET-miss commits, pending cache writes), and the alive tasks are no more than
/// the idle count ([`Idle`] plus the lifelong tasks named by their
/// evidence). A task above that count is waited for, however steady the count, and one still
/// alive at the deadline fails the command as `apparatus:settle` with the counts.
async fn settle(
    idle: &Idle,
    consolidator: &s3_proxy::journal_consolidator::JournalConsolidator,
) -> Value {
    let metrics = tokio::runtime::Handle::current().metrics();
    let deadline = Instant::now() + Duration::from_secs(20);
    loop {
        let n = metrics.num_alive_tasks();
        let pass = consolidator.await_eviction_passes(Duration::ZERO).await;
        let credit = s3_proxy::shutdown::await_credit_work(Duration::ZERO).await;
        let (ledger, upstream) = if n > idle.initial {
            (ledger_stages(consolidator), sockets_to(idle.origin_port))
        } else {
            (0, 0)
        };
        let allowed = idle.initial + ledger + upstream;
        if !pass && credit.is_idle() && n <= allowed {
            return json!({"settled": true, "alive": n, "allowed": allowed});
        }
        if Instant::now() > deadline {
            return json!({"settled": false,
                "reason": "work still running at the 20 s deadline that settle waits for or cannot name",
                "eviction_pass": pass, "credit_work": format!("{credit:?}"), "alive": n,
                "unnamed_tasks": n.saturating_sub(allowed), "initial": idle.initial,
                "ledger_stages": ledger, "upstream_connections": upstream});
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

async fn worker_main(cfg: Value, mut rx: tokio::sync::mpsc::UnboundedReceiver<String>) {
    use s3_proxy::config::{Config, UpstreamOverrideConfig, UpstreamScheme};
    use s3_proxy::http_proxy::HttpProxy;
    use s3_proxy::shutdown::{ShutdownCoordinator, ShutdownSignal};

    let _ = rustls::crypto::ring::default_provider().install_default();
    let cache_dir = PathBuf::from(cfg["cache_dir"].as_str().unwrap());
    let origin = cfg["origin"].as_str().unwrap().to_string();
    let ttl = if cfg["ttl0"].as_bool().unwrap() {
        Duration::ZERO
    } else {
        Duration::from_secs(3600)
    };
    // The port comes from binding port 0 and releasing it, so another process on the host can
    // bind it before `HttpProxy::start` does, and the start then fails with `EADDRINUSE`.
    // A start that fails that way is tried again on a new port.
    let mut coordinator = ShutdownCoordinator::new(Duration::from_secs(30));
    let mut attempt = 0;
    let (port, cache_manager) = loop {
        attempt += 1;
        let port = {
            let l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
            l.local_addr().unwrap().port()
        };
        let mut config = Config::default();
        config.cache.cache_dir = cache_dir.clone();
        config.cache.write_cache_enabled = true;
        config.cache.read_cache_enabled = true;
        config.cache.download_coordination.enabled = false;
        config.cache.get_ttl = ttl;
        config.cache.head_ttl = ttl;
        config.cache.max_cache_size = cfg["max_cache_size"].as_u64().unwrap();
        config.cache.write_cache_percent = 50.0;
        config.cache.metadata_cache.enabled = false;
        config.cache.bucket_settings_staleness_threshold = Duration::ZERO;
        config.server.http_port = port;
        config.logging.local_state_dir = cache_dir.join(format!("_local_{}", std::process::id()));
        config.connection_pool.upstream_overrides.insert(
            origin.clone(),
            UpstreamOverrideConfig {
                scheme: UpstreamScheme::Http,
                validate_tls: true,
            },
        );
        let config = Arc::new(config);
        let addr = SocketAddr::from(([127, 0, 0, 1], port));
        let proxy = HttpProxy::new(addr, Arc::clone(&config)).expect("HttpProxy::new");
        let cache_manager = proxy.get_cache_manager();
        let mut ready = proxy.ready_receiver();
        let proxy_signal = ShutdownSignal::new(coordinator.subscribe());
        let (start_tx, start_rx) = oneshot::channel::<String>();
        tokio::spawn(async move {
            if let Err(e) = proxy.start(proxy_signal).await {
                let _ = start_tx.send(e.to_string());
            }
        });
        if ready.wait_for(|r| *r).await.is_ok() {
            break (port, cache_manager);
        }
        let e = start_rx.await.unwrap_or_default();
        if attempt < 5 && e.contains("Address already in use") {
            eprintln!("HttpProxy::start on port {port} failed ({e}); trying a new port");
            continue;
        }
        panic!("proxy did not become ready on port {port}: {e}");
    };
    coordinator.set_cache_manager(Arc::clone(&cache_manager));
    let consolidator = cache_manager
        .get_journal_consolidator()
        .await
        .expect("shared-storage consolidator");
    let buffer = cache_manager.get_cache_hit_update_buffer().await;
    coordinator.set_journal_consolidator(Arc::clone(&consolidator));
    // The cache-hit buffer's final flush on the shutdown broadcast, as `main.rs` does it.
    if let Some(buffer) = buffer.clone() {
        let mut signal = ShutdownSignal::new(coordinator.subscribe());
        tokio::spawn(async move {
            let _ = signal.wait_for_shutdown().await;
            let _ = buffer.flush().await;
        });
    }
    let coordinator = Arc::new(coordinator);
    {
        let coordinator = Arc::clone(&coordinator);
        tokio::spawn(async move {
            let _ = coordinator.listen_for_shutdown().await;
            say(json!({"shutdown": "done"}));
            std::process::exit(0);
        });
    }
    let instance = consolidator.write_ledger().instance_id().to_string();
    // The idle count: everything alive once startup has stopped spawning.
    let initial = {
        let metrics = tokio::runtime::Handle::current().metrics();
        let mut last = metrics.num_alive_tasks();
        let mut since = Instant::now();
        let deadline = Instant::now() + Duration::from_secs(10);
        while Instant::now() < deadline {
            tokio::time::sleep(Duration::from_millis(10)).await;
            let n = metrics.num_alive_tasks();
            if n != last {
                last = n;
                since = Instant::now();
            } else if since.elapsed() > Duration::from_millis(300) {
                break;
            }
        }
        last
    };
    let idle = Idle {
        initial,
        origin_port: cfg["origin"]
            .as_str()
            .and_then(|o| o.rsplit(':').next())
            .and_then(|p| p.parse().ok())
            .expect("origin host:port"),
    };
    say(json!({"ready": true, "port": port, "instance": instance, "pid": std::process::id()}));
    loop {
        let Some(line) = rx.recv().await else {
            return;
        };
        let cmd: Value = match serde_json::from_str(line.trim()) {
            Ok(v) => v,
            Err(_) => continue,
        };
        let op = cmd["op"].as_str().unwrap_or("").to_string();
        let out = match op.as_str() {
            "settle" => settle(&idle, &consolidator).await,
            "flush" => {
                // The cache-hit buffer and this instance's size deltas, as the first step of a
                // cycle does, without applying anything.
                if let Some(b) = &buffer {
                    let _ = b.flush().await;
                }
                let _ = consolidator.size_accumulator().flush().await;
                settle(&idle, &consolidator).await
            }
            "consolidate" => {
                if let Some(b) = &buffer {
                    let _ = b.flush().await;
                }
                let r = consolidator.run_consolidation_cycle().await;
                consolidator.await_maintenance_passes().await;
                let s = settle(&idle, &consolidator).await;
                match r {
                    Ok(r) => json!({"settled": s["settled"], "entries": r.entries_consolidated,
                        "eviction_triggered": r.eviction_triggered, "size_delta": r.size_delta}),
                    Err(e) => json!({"settled": s["settled"], "error": e.to_string()}),
                }
            }
            "evict" => {
                let r = cache_manager.enforce_disk_cache_limits().await;
                let s = settle(&idle, &consolidator).await;
                match r {
                    Ok(freed) => json!({"settled": s["settled"], "freed": freed}),
                    Err(e) => json!({"settled": s["settled"], "error": e.to_string()}),
                }
            }
            "stage_evict" => {
                let freed = cache_manager.evict_staging_tier().await;
                let s = settle(&idle, &consolidator).await;
                json!({"settled": s["settled"], "freed": freed})
            }
            "fold" => {
                let o =
                    s3_proxy::st_size_fold::run_st_size_fold(&cache_dir, &instance, Duration::ZERO)
                        .await;
                let s = settle(&idle, &consolidator).await;
                json!({"settled": s["settled"], "installed": o.installed.len(), "failed": o.failed.len()})
            }
            _ => json!({"error": format!("unknown op {op}")}),
        };
        say(out);
    }
}

// ── Worker handle ───────────────────────────────────────────────────────────

struct Worker {
    child: Child,
    stdin: ChildStdin,
    stdout: tokio::io::Lines<BufReader<ChildStdout>>,
    /// The worker's stderr log, read back when its stdout closes.
    stderr_path: PathBuf,
    port: u16,
    pid: u32,
    instance: String,
    started: Instant,
    /// Consolidation operations this instance skips before its next one runs.
    held: u8,
}

#[derive(Debug)]
struct Failure {
    invariant: String,
    detail: String,
    op_index: Option<usize>,
}

fn fail(invariant: &str, detail: String) -> Failure {
    Failure {
        invariant: invariant.to_string(),
        detail,
        op_index: None,
    }
}

impl Worker {
    async fn spawn(
        cache_dir: &Path,
        origin: &str,
        ttl0: bool,
        n: usize,
    ) -> Result<Worker, Failure> {
        let exe = std::env::current_exe().unwrap();
        let stderr_path = cache_dir.join(format!("_worker{n}.stderr"));
        let log = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(&stderr_path)
            .unwrap();
        let mut child = Command::new(exe)
            .args([
                "model_worker",
                "--exact",
                "--ignored",
                "--nocapture",
                "--test-threads=1",
            ])
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::from(log))
            .kill_on_drop(true)
            .spawn()
            .map_err(|e| fail("apparatus:spawn", e.to_string()))?;
        let mut stdin = child.stdin.take().unwrap();
        let stdout = BufReader::new(child.stdout.take().unwrap()).lines();
        let cfg = json!({"cache_dir": cache_dir.to_str().unwrap(), "origin": origin,
            "ttl0": ttl0, "max_cache_size": MAX_CACHE_SIZE});
        stdin
            .write_all(format!("MODEL-WORKER {cfg}\n").as_bytes())
            .await
            .map_err(|e| fail("apparatus:spawn", e.to_string()))?;
        let mut w = Worker {
            child,
            stdin,
            stdout,
            stderr_path,
            port: 0,
            pid: 0,
            instance: String::new(),
            started: Instant::now(),
            held: 0,
        };
        let ready = w.read_reply().await?;
        w.port = ready["port"].as_u64().unwrap() as u16;
        w.pid = ready["pid"].as_u64().unwrap() as u32;
        w.instance = ready["instance"].as_str().unwrap().to_string();
        w.started = Instant::now();
        Ok(w)
    }

    async fn read_reply(&mut self) -> Result<Value, Failure> {
        let fut = async {
            loop {
                match self.stdout.next_line().await {
                    Ok(Some(line)) => {
                        // libtest's `test model_worker ... ` has no newline before the
                        // first reply, so the marker is looked for anywhere in the line.
                        if let Some(at) = line.find("@@MODEL ") {
                            let rest = &line[at + "@@MODEL ".len()..];
                            return serde_json::from_str::<Value>(rest)
                                .map_err(|e| fail("apparatus:protocol", e.to_string()));
                        }
                    }
                    _ => return Err(fail("apparatus:worker-exited", "stdout closed".into())),
                }
            }
        };
        let r = tokio::time::timeout(STEP, fut)
            .await
            .unwrap_or_else(|_| Err(fail("apparatus:timeout", "worker reply".into())));
        match r {
            Err(mut f) if f.invariant == "apparatus:worker-exited" => {
                f.detail = format!("{}; {}", f.detail, self.exit_report().await);
                Err(f)
            }
            r => r,
        }
    }

    /// The exited worker's status and the tail of its stderr log.
    async fn exit_report(&mut self) -> String {
        use std::os::unix::process::ExitStatusExt;
        let status = match tokio::time::timeout(Duration::from_secs(5), self.child.wait()).await {
            Ok(Ok(s)) => format!("exit code {:?} signal {:?}", s.code(), s.signal()),
            Ok(Err(e)) => format!("wait failed: {e}"),
            Err(_) => "still running 5 s after stdout closed".to_string(),
        };
        let log = std::fs::read(&self.stderr_path).unwrap_or_default();
        let tail = String::from_utf8_lossy(&log[log.len().saturating_sub(4000)..]).to_string();
        format!("{status}; stderr tail ({} B): {tail}", log.len())
    }

    async fn command(&mut self, op: &str) -> Result<Value, Failure> {
        self.stdin
            .write_all(format!("{}\n", json!({ "op": op })).as_bytes())
            .await
            .map_err(|e| fail("apparatus:worker-exited", e.to_string()))?;
        let v = self.read_reply().await?;
        if v["settled"] == Value::Bool(false) {
            return Err(fail(
                "apparatus:settle",
                format!("{op} on {}: {v}", self.instance),
            ));
        }
        if let Some(e) = v.get("error") {
            if op != "consolidate" && op != "evict" {
                return Err(fail(
                    "apparatus:command",
                    format!("{op} on {}: {e}", self.instance),
                ));
            }
        }
        Ok(v)
    }

    /// SIGTERM: the production graceful shutdown.
    async fn stop_graceful(mut self) -> Result<(), Failure> {
        let _ = std::process::Command::new("kill")
            .args(["-TERM", &self.pid.to_string()])
            .status();
        match tokio::time::timeout(STEP, self.child.wait()).await {
            Ok(_) => Ok(()),
            Err(_) => {
                let _ = self.child.kill().await;
                Err(fail(
                    "apparatus:shutdown",
                    "graceful shutdown did not exit".into(),
                ))
            }
        }
    }

    async fn crash(mut self) {
        let _ = self.child.kill().await;
        let _ = self.child.wait().await;
    }
}

// ── Client ──────────────────────────────────────────────────────────────────

struct Answer {
    status: StatusCode,
    headers: HeaderMap,
    body: Bytes,
}

async fn send(
    port: u16,
    origin_host: &str,
    method: &str,
    target: &str,
    headers: &[(&str, String)],
    body: Bytes,
) -> Result<Answer, Failure> {
    let fut = async {
        let stream = TcpStream::connect(("127.0.0.1", port))
            .await
            .map_err(|e| fail("apparatus:connect", e.to_string()))?;
        let (mut sender, conn) = hyper::client::conn::http1::handshake(TokioIo::new(stream))
            .await
            .map_err(|e| fail("apparatus:handshake", e.to_string()))?;
        tokio::spawn(async move {
            let _ = conn.await;
        });
        let mut b = Request::builder()
            .method(method)
            .uri(target)
            .header("host", origin_host)
            .header("authorization", AUTH)
            .header("x-amz-content-sha256", "UNSIGNED-PAYLOAD")
            .header("content-length", body.len().to_string());
        for (k, v) in headers {
            b = b.header(*k, v.as_str());
        }
        let resp = sender
            .send_request(b.body(Full::new(body)).unwrap())
            .await
            .map_err(|e| fail("transport", format!("{method} {target}: {e}")))?;
        let status = resp.status();
        let headers = resp.headers().clone();
        let body = resp
            .into_body()
            .collect()
            .await
            .map_err(|e| fail("transport", format!("{method} {target} body: {e}")))?
            .to_bytes();
        Ok(Answer {
            status,
            headers,
            body,
        })
    };
    tokio::time::timeout(STEP, fut)
        .await
        .unwrap_or_else(|_| Err(fail("transport", format!("{method} {target} timed out"))))
}

// ── Volume observations ─────────────────────────────────────────────────────

#[derive(Debug, Default, Clone)]
struct Figures {
    total_size: Option<u64>,
    write_cache_size: Option<u64>,
    /// Σ file size of every `.bin` under `ranges/`.
    walk: u64,
    /// Σ `compressed_size` of every range a `.meta` lists.
    listed: u64,
    /// Σ `compressed_size` of the listed ranges classified as staged.
    staged: u64,
    /// `(compressed_size, age)` of every listed range not classified as staged, the age being
    /// the time since its `last_accessed`: what the read tier's admission window protects.
    unstaged_ages: Vec<(u64, Duration)>,
    /// The listed ranges classified as staged, by file, with their `compressed_size`.
    staged_paths: HashMap<PathBuf, u64>,
    /// Every `.bin` and its size.
    bins: HashMap<PathBuf, u64>,
    /// Every `.bin` some `.meta` lists.
    listed_paths: std::collections::HashSet<PathBuf>,
    /// `.bin` files no `.meta` lists, and their bytes.
    unlisted: Vec<PathBuf>,
    unlisted_bytes: u64,
    /// Listed ranges whose file is missing or has another size.
    bad_listings: Vec<String>,
    delta_files: usize,
    journal_bytes: u64,
    /// Journal entries other than `AccessUpdate`. An access-time update for a key or range
    /// no `.meta` lists stays in its journal until the consolidator's 300-second stale-entry
    /// timeout, and moves no figure, so quiescence does not wait for it.
    journal_pending: usize,
    /// Σ `compressed_size` of the `Graduation` entries still in a journal: write-cache debits
    /// no cycle has applied (FINDING 5).
    lingering_graduation_bytes: u64,
}

impl Figures {
    /// Bytes of listed, unstaged ranges last accessed less than `window` ago.
    fn protected(&self, window: Duration) -> u64 {
        self.unstaged_ages
            .iter()
            .filter(|(_, age)| *age < window)
            .map(|(b, _)| *b)
            .sum()
    }
}
/// The key a range file belongs to: its name starts with the sanitized key, `k{n}_`.
fn key_of_bin(p: &Path) -> Option<usize> {
    let name = p.file_name()?.to_str()?;
    name.strip_prefix('k')?.split('_').next()?.parse().ok()
}

fn walk_files(dir: &Path, out: &mut Vec<PathBuf>) {
    let Ok(rd) = std::fs::read_dir(dir) else {
        return;
    };
    for e in rd.flatten() {
        let p = e.path();
        if p.is_dir() {
            walk_files(&p, out);
        } else {
            out.push(p);
        }
    }
}

fn observe(cache_dir: &Path) -> Figures {
    let mut f = Figures::default();
    if let Ok(text) = std::fs::read_to_string(cache_dir.join("size_tracking/size_state.json")) {
        if let Ok(v) = serde_json::from_str::<Value>(&text) {
            f.total_size = v["total_size"].as_u64();
            f.write_cache_size = v["write_cache_size"].as_u64();
        }
    }
    let ranges = cache_dir.join("ranges");
    let mut bins = Vec::new();
    walk_files(&ranges, &mut bins);
    let mut bin_sizes: HashMap<PathBuf, u64> = HashMap::new();
    for b in bins {
        if b.extension().is_some_and(|e| e == "bin") {
            let len = std::fs::metadata(&b).map(|m| m.len()).unwrap_or(0);
            f.walk += len;
            bin_sizes.insert(b, len);
        }
    }
    let mut metas = Vec::new();
    walk_files(&cache_dir.join("metadata"), &mut metas);
    let mut listed_paths = std::collections::HashSet::new();
    for m in metas {
        let rel = m.strip_prefix(cache_dir.join("metadata")).unwrap();
        if rel
            .components()
            .next()
            .is_some_and(|c| c.as_os_str().to_string_lossy().starts_with('_'))
        {
            continue;
        }
        if m.extension().is_none_or(|e| e != "meta") {
            continue;
        }
        let Ok(text) = std::fs::read_to_string(&m) else {
            continue;
        };
        let Ok(meta) = serde_json::from_str::<s3_proxy::cache_types::NewCacheMetadata>(&text)
        else {
            f.bad_listings.push(format!("unparseable {}", m.display()));
            continue;
        };
        for r in &meta.ranges {
            let p = ranges.join(&r.file_path);
            f.listed += r.compressed_size;
            if s3_proxy::cache_types::is_staged_range_spec(r, meta.object_metadata.is_write_cached)
            {
                f.staged += r.compressed_size;
                f.staged_paths.insert(p.clone(), r.compressed_size);
            } else {
                let age = SystemTime::now()
                    .duration_since(r.last_accessed)
                    .unwrap_or(Duration::ZERO);
                f.unstaged_ages.push((r.compressed_size, age));
            }
            match bin_sizes.get(&p) {
                Some(len) if *len == r.compressed_size => {}
                Some(len) => f.bad_listings.push(format!(
                    "{} {}-{}: file {} bytes, recorded {}",
                    meta.cache_key, r.start, r.end, len, r.compressed_size
                )),
                None => f.bad_listings.push(format!(
                    "{} {}-{}: listed file {} missing",
                    meta.cache_key, r.start, r.end, r.file_path
                )),
            }
            listed_paths.insert(p);
        }
    }
    for (p, len) in &bin_sizes {
        if !listed_paths.contains(p) {
            f.unlisted.push(p.clone());
            f.unlisted_bytes += len;
        }
    }
    f.bins = bin_sizes;
    f.listed_paths = listed_paths;
    let mut tracking = Vec::new();
    walk_files(&cache_dir.join("size_tracking"), &mut tracking);
    f.delta_files = tracking
        .iter()
        .filter(|p| {
            p.file_name()
                .is_some_and(|n| n.to_string_lossy().starts_with("delta_"))
        })
        .count();
    let mut journals = Vec::new();
    walk_files(&cache_dir.join("metadata/_journals"), &mut journals);
    for p in journals
        .iter()
        .filter(|p| p.extension().is_some_and(|e| e == "journal"))
    {
        let text = std::fs::read_to_string(p).unwrap_or_default();
        f.journal_bytes += text.len() as u64;
        for l in text
            .lines()
            .filter(|l| l.contains("\"operation\":\"Graduation\""))
        {
            if let Ok(v) = serde_json::from_str::<Value>(l) {
                f.lingering_graduation_bytes +=
                    v["range_spec"]["compressed_size"].as_u64().unwrap_or(0);
            }
        }
        f.journal_pending += text
            .lines()
            .filter(|l| {
                !l.trim().is_empty()
                    && !l.contains("\"operation\":\"AccessUpdate\"")
                    && !l.contains("\"operation\":\"Graduation\"")
            })
            .count();
    }
    f
}

/// Σ `byte_sum` of the shard checkpoints whose `(bucket, L1)` directory exists under
/// `ranges/` or `metadata/`, the same for those under neither, and the latter's names.
fn shard_sums_by_presence(cache_dir: &Path) -> (u64, u64, Vec<String>, usize, usize) {
    let mut missing_live = 0;
    let mut missing_gone = 0;
    let mut live = 0;
    let mut gone = 0;
    let mut names = Vec::new();
    let mut docs = Vec::new();
    let root = cache_dir.join("metadata/_shard_state/checkpoints");
    walk_files(&root, &mut docs);
    for d in docs {
        let Ok(rel) = d.strip_prefix(&root) else {
            continue;
        };
        let parts: Vec<String> = rel
            .components()
            .map(|c| c.as_os_str().to_string_lossy().to_string())
            .collect();
        if parts.len() != 2 || !parts[1].ends_with(".json") {
            continue;
        }
        let l1 = parts[1].trim_end_matches(".json");
        let present = ["ranges", "metadata"]
            .iter()
            .any(|t| cache_dir.join(t).join(&parts[0]).join(l1).is_dir());
        let Some(bytes) = std::fs::read_to_string(&d)
            .ok()
            .and_then(|t| serde_json::from_str::<Value>(&t).ok())
            .and_then(|v| v["byte_sum"].as_u64())
        else {
            if present {
                missing_live += 1;
            } else {
                missing_gone += 1;
            }
            continue;
        };
        if present {
            live += bytes;
        } else {
            gone += bytes;
            names.push(format!("{}/{l1}={bytes}", parts[0]));
        }
    }
    (live, gone, names, missing_live, missing_gone)
}

fn shard_sum(cache_dir: &Path) -> Option<u64> {
    s3_proxy::st_size_fold::shard_sum_from_checkpoints(
        &s3_proxy::staged_fold::read_shard_checkpoints(cache_dir),
    )
}

/// The most `total_size - walk` may fall and grow by in one interval outside a validation pass:
/// `(low, high)` bounds on the change since the previous check. Only an interval in which a
/// new process's first cycle ran may reconcile what earlier intervals carried (`reconcile_ok`);
/// in any other interval a carried under-count (FINDING 10) cannot pay for a fresh over-count,
/// nor a carried over-count for a fresh under-count.
fn total_size_interval_bounds(
    carried: i64,
    allowance: i64,
    refill_lost: i64,
    reconcile_ok: bool,
) -> (i64, i64) {
    let reconcile = if reconcile_ok { carried } else { 0 };
    (
        -refill_lost - reconcile.max(0),
        allowance + (-reconcile).max(0),
    )
}
/// The bounds on the write-cache excess (`write_cache_size - staged`) after an interval in which
/// a full validation pass installed its census: not below what FINDING 8 and the applied
/// `Graduation` entries may take off, and not above what the earlier excess, a graduation
/// (FINDING 5), peers' unflushed bytes at a restart (FINDING 7), the interval's admissions and
/// the `Graduation` entries still in a journal may leave on.
fn validated_write_cache_bounds(
    carried: i64,
    graduated: i64,
    race: i64,
    admitted: i64,
    lingering: i64,
    restaged: i64,
    lingering_before: i64,
) -> (i64, i64) {
    (
        -(restaged + lingering_before),
        carried.max(0) + graduated + race + admitted + lingering,
    )
}
/// The failure for a run whose origin saw `If-Unmodified-Since` without `If-Match`.
/// FINDING 12 is the one shape that sends it alone: a cached ETag that is empty, which an
/// origin that sends none produces. The model's origin always sends an
/// ETag, so no count is excused.
fn check_ius(count: usize) -> Result<(), Failure> {
    if count == 0 {
        return Ok(());
    }
    Err(fail(
        "origin:if-unmodified-since",
        format!("{count} origin GET/HEAD requests carried If-Unmodified-Since without If-Match; the proxy injects both together whenever the cached ETag is non-empty, and the model's origin always sends one"),
    ))
}
// ── The run ─────────────────────────────────────────────────────────────────

/// Per key: the origin states in order (`Some(version)` or `None` for deleted) and the index
/// of the oldest one a read may still return.
#[derive(Clone, Debug)]
struct KeyModel {
    timeline: Vec<Option<usize>>,
    floor: usize,
}

struct Upload {
    k: usize,
    id: String,
    parts: Vec<(u32, String)>,
}

#[derive(Debug, Default)]
pub struct RunStats {
    pub reads_checked: usize,
    pub quiescent_checks: usize,
    pub orphan_check: &'static str,
    pub crashes: usize,
    /// Quiescent checks whose exact figure comparison was skipped for FINDING 1's shape.
    pub excluded_saturation: usize,
    /// Quiescent checks whose exact figure comparison was skipped after a crash restart.
    pub excluded_crash: usize,
    /// Bytes `total_size - walk` grew by inside an interval's FINDING 3 and 4 allowance.
    pub vanished_unlisted_overcount: u64,
    /// Whole-object GETs answered `206` with a prefix of the version cut at an earlier
    /// version's length (FINDING 2, whole-object form), checked and otherwise let through.
    pub full_get_206: usize,
    /// Unsigned range GETs answered `206` cut short at an earlier version's length (FINDING 2,
    /// ranged form), checked and otherwise let through.
    pub range_get_cut: usize,
    /// Origin GETs and HEADs that carried `If-Unmodified-Since` without `If-Match`.
    pub ius_without_if_match: usize,
    /// Bytes `write_cache_size` exceeded the staged bytes by, inside FINDING 5's allowance for
    /// `Graduation` entries still in a journal.
    pub lingering_graduation_overcount: u64,
    /// Bytes the write-cache excess grew by inside FINDING 5's per-interval allowance: staged
    /// bytes a GET graduated in the same interval, with the entry gone from every journal.
    pub stager_graduation_overcount: u64,
    /// Bytes the write-cache figure fell short by inside FINDING 8's allowance: staged bytes a GET
    /// graduated that a later `Add` listed as staged again.
    pub restaged_undercount: u64,
    /// Bytes `total_size - walk` grew by inside FINDING 7's allowance: peers' unflushed
    /// admissions at a restart, counted by the new process's startup validation census.
    pub restart_race_overcount: u64,
    /// Bytes `total_size - walk` fell by inside FINDING 10's allowance.
    pub refill_undercount: u64,
    /// Quiescent checks of an interval in which a full validation pass ran, checked against
    /// the census bounds and re-grounded.
    pub validated_intervals: usize,
    /// Quiescent points with the listed bytes over the limit, all of the excess inside the
    /// read tier's admission window (`NowHot`, not a defect).
    pub window_protected_over: usize,
    /// Shard-sum bytes held by checkpoints of shards neither tree names (FINDING 6).
    pub stale_shard_bytes: u64,
    /// Unlisted range files left after the orphan pass in a run with a crash restart.
    pub orphans_after_crash: usize,
    /// Unlisted range files the orphan pass kept because their key has an upload in progress.
    pub orphans_kept_for_upload: usize,
    /// Journal entries other than `AccessUpdate` and `Graduation` left after the quiescence
    /// rounds (the consolidator drops stale entries after 300 s).
    pub lingering_journal_entries: usize,
}

struct Run {
    sc: Scenario,
    dir: tempfile::TempDir,
    origin: Origin,
    origin_host: String,
    workers: Vec<Option<Worker>>,
    keys: Vec<KeyModel>,
    uploads: Vec<Upload>,
    /// Bytes each instance added to the walk, with when.
    admissions: Vec<(usize, u64, Instant)>,
    figures_exact: bool,
    stats: RunStats,
    /// Distinct seed for each uploaded part's bytes.
    part_counter: u64,
    /// Per instance: it has credited bytes its accumulator has not flushed yet.
    unflushed: Vec<bool>,
    /// Per instance: when its accumulator was last flushed (a cycle, a graceful stop, quiescence).
    last_flush: Vec<Instant>,
    /// Per instance: the keys whose range files it added since its accumulator last flushed.
    unflushed_keys: Vec<std::collections::HashSet<usize>>,
    /// Per instance: how many times its accumulator has flushed.
    flush_epoch: Vec<u64>,
    /// Per instance `i`: `(j, epoch)` for each removal `i` made of a range file of a key for
    /// which `j != i` held an unflushed credit at flush epoch `epoch`. The debit is in `i`'s
    /// accumulator until `i` flushes.
    cross_debits: Vec<Vec<(usize, u64)>>,
    /// A cycle on `i` applied such a debit while `j` had still not flushed since: the order in
    /// which `size_state.json`'s saturating delta apply can lose a debit (FINDING 1). The exact
    /// figure checks at the next quiescent point are skipped unless `strict`, and that check
    /// re-grounds and clears it.
    saturation_shape: bool,
    /// `total_size - walk` at the previous quiescent check: the over-count earlier intervals
    /// admitted, carried forward.
    base_over: i64,
    /// `write_cache_size - staged`, beyond the lingering `Graduation` bytes, at the previous
    /// quiescent check.
    base_wc_over: i64,
    strict: bool,
    trace: bool,
    /// Range files unlisted at the last observation and not seen listed since.
    seen_unlisted: HashMap<PathBuf, u64>,
    /// Bytes of range files that disappeared without ever being listed, since the previous
    /// quiescent check: the most `total_size - walk` may grow by in this interval under
    /// FINDING 3.
    vanished_unlisted: u64,
    /// Bytes of listed range files a GET removed since the previous quiescent check: the most
    /// `total_size - walk` may also grow by in this interval under FINDING 4.
    get_vanished_listed: u64,
    /// Staged bytes a GET reclassified as unstaged, in the request just made.
    last_graduated: u64,
    /// Staged bytes a GET reclassified as unstaged since the previous quiescent check: the most
    /// the write-cache excess may grow by in this interval under FINDING 5, beyond the
    /// `Graduation` entries still in a journal.
    graduated: u64,
    /// The staged range files a GET graduated since the previous quiescent check, and their
    /// sizes: the most the write-cache figure may fall short by in this interval, if a later
    /// `Add` lists them as staged again (FINDING 8).
    graduated_paths: HashMap<PathBuf, u64>,
    /// Bytes other instances had admitted and not flushed when an instance restarted, since the
    /// previous quiescent check: the most the figures may over-count by in this interval if the
    /// new process's startup validation pass counted them in its census (FINDING 7).
    restart_unflushed: u64,
    /// `Graduation` bytes in journals at the previous quiescent check.
    base_lingering: i64,
    /// `validation.json` at the previous quiescent check: a change means a full validation
    /// pass ran in the interval.
    base_validation: Option<String>,
    /// Bytes any instance added to the walk since the previous quiescent check.
    interval_admitted: u64,
    /// The instance that created each range file, while its accumulator lives.
    filled_by: HashMap<PathBuf, usize>,
    /// Range files a peer of their creator removed, with the creator.
    peer_removed: HashMap<PathBuf, usize>,
    /// A process was started since the previous quiescent check, so its first consolidation
    /// cycle ran in the interval (it may reconcile a carried figure).
    restarted: bool,
    /// Bytes an instance re-created since the previous quiescent check of files a peer had
    /// removed after it created them: the most `total_size` may fall short by in this interval
    /// (FINDING 10).
    refill_lost: u64,
    _origin_shutdown: oneshot::Sender<()>,
}

impl Run {
    async fn start(sc: Scenario) -> Result<Run, Failure> {
        let origin = Origin::new(&sc.initial_lens);
        let (addr, shutdown) = origin.clone().spawn().await;
        let dir = tempfile::TempDir::new().unwrap();
        let origin_host = format!("127.0.0.1:{}", addr.port());
        let mut workers = Vec::new();
        let n = sc.instances as usize;
        for n in 0..n {
            workers.push(Some(
                Worker::spawn(dir.path(), &origin_host, sc.ttl0, n).await?,
            ));
        }
        let keys = (0..KEYS)
            .map(|_| KeyModel {
                timeline: vec![Some(0)],
                floor: 0,
            })
            .collect();
        // What the first processes' startup recorded, so the first interval is not read as one
        // in which a validation pass ran.
        let base_validation =
            std::fs::read_to_string(dir.path().join("size_tracking/validation.json")).ok();
        Ok(Run {
            sc,
            dir,
            origin,
            origin_host,
            workers,
            keys,
            uploads: Vec::new(),
            admissions: Vec::new(),
            figures_exact: true,
            stats: RunStats::default(),
            part_counter: 0,
            unflushed: vec![false; n],
            last_flush: vec![Instant::now(); n],
            unflushed_keys: vec![Default::default(); n],
            flush_epoch: vec![0; n],
            cross_debits: vec![Vec::new(); n],
            saturation_shape: false,
            base_over: 0,
            base_wc_over: 0,
            strict: false,
            trace: false,
            seen_unlisted: HashMap::new(),
            vanished_unlisted: 0,
            get_vanished_listed: 0,
            last_graduated: 0,
            graduated: 0,
            graduated_paths: HashMap::new(),
            restart_unflushed: 0,
            base_lingering: 0,
            base_validation,
            interval_admitted: 0,
            filled_by: HashMap::new(),
            peer_removed: HashMap::new(),
            refill_lost: 0,
            restarted: false,
            _origin_shutdown: shutdown,
        })
    }

    fn n(&self) -> usize {
        self.workers.len()
    }

    fn worker(&mut self, i: u8) -> (usize, &mut Worker) {
        let i = i as usize % self.n();
        (i, self.workers[i].as_mut().unwrap())
    }

    /// Observe the volume, and add to `vanished_unlisted` every range file that was unlisted at
    /// the previous observation and is now gone without ever having been listed (FINDING 3).
    fn observe_track(&mut self) -> Figures {
        let f = observe(self.dir.path());
        let mut still = HashMap::new();
        for (p, len) in self.seen_unlisted.drain() {
            if f.listed_paths.contains(&p) {
                continue;
            }
            if f.bins.contains_key(&p) {
                still.insert(p, len);
            } else {
                self.vanished_unlisted += len;
            }
        }
        for p in &f.unlisted {
            still.insert(p.clone(), f.bins[p]);
        }
        self.seen_unlisted = still;
        f
    }

    /// Record what an operation on instance `i` did to the range files: a file it added is a
    /// credit in its accumulator, and a file it removed of a key another instance holds an
    /// unflushed credit for is a cross-instance debit waiting for `i`'s next flush.
    fn track_files(&mut self, i: usize, before: &Figures, after: &Figures) {
        for (p, len) in &after.bins {
            if before.bins.get(p) != Some(len) {
                if let Some(k) = key_of_bin(p) {
                    self.unflushed_keys[i].insert(k);
                }
                if !before.bins.contains_key(p) && self.peer_removed.remove(p) == Some(i) {
                    self.refill_lost += *len;
                }
                self.filled_by.insert(p.clone(), i);
            }
        }
        for (p, len) in &before.bins {
            if after.bins.get(p) == Some(len) {
                continue;
            }
            if !after.bins.contains_key(p) {
                if let Some(c) = self.filled_by.remove(p) {
                    if c != i {
                        self.peer_removed.insert(p.clone(), c);
                    }
                }
            }
            let Some(k) = key_of_bin(p) else { continue };
            for j in 0..self.n() {
                if j != i && self.unflushed_keys[j].contains(&k) {
                    let e = self.flush_epoch[j];
                    self.cross_debits[i].push((j, e));
                }
            }
        }
    }

    /// Instance `i`'s accumulator was flushed (by a quiescence flush, a cycle, or a graceful
    /// stop).
    fn flushed(&mut self, i: usize) {
        self.last_flush[i] = Instant::now();
        self.flush_epoch[i] += 1;
        self.unflushed[i] = false;
        self.unflushed_keys[i].clear();
    }

    /// A cycle on `i` flushed its accumulator and applied every delta file on the volume. A
    /// cross-instance debit `i` held is applied now; if its creditor has not flushed since, the
    /// debit reaches `size_state.json` before the credit it cancels (FINDING 1's order).
    /// `removed_by_cycle` are the files this cycle itself removed: their debits are applied by
    /// `i`'s next flush, not this one.
    fn cycle_ran(&mut self, i: usize, removed_by_cycle: Option<(&Figures, &Figures)>) {
        let pending = std::mem::take(&mut self.cross_debits[i]);
        if pending.iter().any(|(j, e)| self.flush_epoch[*j] == *e) {
            self.saturation_shape = true;
        }
        self.flushed(i);
        if let Some((before, after)) = removed_by_cycle {
            self.track_files(i, before, after);
        }
    }

    /// Record a write through a proxy: the new origin state becomes the floor.
    fn written(&mut self, k: usize) {
        let state = self.origin.current(k);
        let m = &mut self.keys[k];
        m.timeline.push(state);
        m.floor = m.timeline.len() - 1;
    }

    /// Whether `observed` is an admissible state of key `k` now.
    fn admit(&mut self, k: usize, observed: Option<usize>) -> Result<(), String> {
        let ttl0 = self.sc.ttl0;
        let m = &mut self.keys[k];
        let last = m.timeline.len() - 1;
        let from = if ttl0 { last } else { m.floor };
        match (from..=last).find(|j| m.timeline[*j] == observed) {
            Some(_) => Ok(()),
            None => Err(format!(
                "served state {:?} is not admissible: timeline {:?}, admissible from index {} ({})",
                observed,
                m.timeline,
                from,
                if ttl0 {
                    "get_ttl 0: current only"
                } else {
                    "get_ttl 1h: not older than the last write through a proxy"
                }
            )),
        }
    }

    /// Admissible versions of `k` now, for the 416 rule.
    fn admissible_versions(&self, k: usize) -> Vec<usize> {
        let m = &self.keys[k];
        let last = m.timeline.len() - 1;
        let from = if self.sc.ttl0 { last } else { m.floor };
        m.timeline[from..=last].iter().flatten().copied().collect()
    }

    async fn settle(&mut self, i: usize) -> Result<(), Failure> {
        self.workers[i].as_mut().unwrap().command("settle").await?;
        Ok(())
    }

    async fn request(
        &mut self,
        i: usize,
        method: &str,
        target: &str,
        headers: &[(&str, String)],
        body: Bytes,
    ) -> Result<Answer, Failure> {
        let before_f = self.observe_track();
        let before = before_f.walk;
        let port = self.workers[i].as_ref().unwrap().port;
        let a = send(port, &self.origin_host, method, target, headers, body).await?;
        self.settle(i).await?;
        let after_f = self.observe_track();
        let after = after_f.walk;
        self.last_graduated = 0;
        if method == "GET" {
            // A GET graduates a staged range by listing it again as not staged (FINDING 5).
            for (p, len) in before_f.staged_paths.iter().filter(|(p, _)| {
                after_f.listed_paths.contains(*p) && !after_f.staged_paths.contains_key(*p)
            }) {
                self.last_graduated += *len;
                self.graduated_paths.insert(p.clone(), *len);
            }
            // A GET removes a listed range only by invalidating it (FINDING 4).
            self.get_vanished_listed += before_f
                .bins
                .iter()
                .filter(|(p, _)| {
                    before_f.listed_paths.contains(*p) && !after_f.bins.contains_key(*p)
                })
                .map(|(_, len)| *len)
                .sum::<u64>();
        }
        if after > before {
            self.admissions.push((i, after - before, Instant::now()));
            self.interval_admitted += after - before;
        }
        // Any request can remove (an overwrite, a DELETE, a graduation, an invalidation)
        // and any can credit (a fill, an upload).
        self.track_files(i, &before_f, &after_f);
        if after > before || method != "GET" {
            self.unflushed[i] = true;
        }
        self.check_capacity(i, after)?;
        Ok(a)
    }

    fn check_capacity(&self, i: usize, walk: u64) -> Result<(), Failure> {
        if !self.figures_exact {
            return Ok(());
        }
        let others: u64 = self
            .admissions
            .iter()
            .filter(|(j, _, t)| {
                *j != i && (*t > self.last_flush[*j] || t.elapsed() < Duration::from_secs(6))
            })
            .map(|(_, b, _)| *b)
            .sum();
        let in_flight = self.origin.largest_object() as u64;
        let bound = MAX_CACHE_SIZE + in_flight + others;
        if walk > bound {
            return Err(fail(
                "capacity",
                format!(
                    "resident {walk} > max_cache_size {MAX_CACHE_SIZE} + one object in flight {in_flight} + admissions by other proxies their owner has not flushed, or made in the last 6 s, {others} = {bound}"
                ),
            ));
        }
        Ok(())
    }

    fn check_read(
        &mut self,
        k: usize,
        kind: &GetKind,
        range: Option<(usize, usize)>,
        a: &Answer,
    ) -> Result<(), Failure> {
        self.stats.reads_checked += 1;
        let what = format!("GET k{k} {kind:?} {range:?}");
        match a.status {
            StatusCode::OK | StatusCode::PARTIAL_CONTENT => {
                let etag = a
                    .headers
                    .get("etag")
                    .and_then(|v| v.to_str().ok())
                    .unwrap_or("")
                    .to_string();
                let Some((ek, ver)) = self.origin.by_etag(&etag) else {
                    return Err(fail(
                        "bytes",
                        format!(
                            "{what}: {} with ETag {etag:?} the origin never issued",
                            a.status
                        ),
                    ));
                };
                if ek != k {
                    return Err(fail(
                        "bytes",
                        format!("{what}: ETag {etag} names key k{ek}"),
                    ));
                }
                let v = self.origin.version(k, ver);
                let total = v.data.len();
                let window = match kind {
                    GetKind::Full => None,
                    GetKind::Range { .. } => {
                        range.and_then(|(s, e)| (s < total).then_some((s, e.min(total - 1))))
                    }
                    GetKind::Part { n } => {
                        let n = *n as usize;
                        let parts = if v.part_lens.is_empty() {
                            vec![total]
                        } else {
                            v.part_lens.clone()
                        };
                        if n > parts.len() {
                            return Err(fail(
                                "bytes",
                                format!(
                                    "{what}: served part {n} of version {ver}, which has {} parts",
                                    parts.len()
                                ),
                            ));
                        }
                        let s: usize = parts[..n - 1].iter().sum();
                        Some((s, s + parts[n - 1] - 1))
                    }
                };
                let (want, want_cr) = match window {
                    Some((s, e)) if a.status == StatusCode::PARTIAL_CONTENT => {
                        (v.data.slice(s..=e), Some(format!("bytes {s}-{e}/{total}")))
                    }
                    Some((s, e)) if s == 0 && e == total - 1 => (v.data.clone(), None),
                    None if a.status == StatusCode::OK => (v.data.clone(), None),
                    _ => {
                        let cr = a
                            .headers
                            .get("content-range")
                            .and_then(|v| v.to_str().ok())
                            .unwrap_or("");
                        let whole = a.body == v.data;
                        let prefix = !a.body.is_empty()
                            && a.body.len() <= total
                            && a.body == v.data.slice(..a.body.len());
                        // FINDING 2's whole-object form: the proxy asked S3 for
                        // `bytes=0-(L0-1)`, L0 an earlier version's length, and S3 clamped it
                        // to this version's length if shorter.
                        let cut_at_earlier_len = self
                            .origin
                            .earlier_lens(k, ver)
                            .iter()
                            .any(|l0| (*l0).min(total) == a.body.len());
                        let known = matches!(kind, GetKind::Full)
                            && a.status == StatusCode::PARTIAL_CONTENT
                            && prefix
                            && cut_at_earlier_len
                            && cr == format!("bytes 0-{}/{total}", a.body.len() - 1);
                        if known && !self.strict {
                            // FINDING 2's shape: counted, the prefix checked, otherwise let
                            // through so the run goes on to look for other defects.
                            self.stats.full_get_206 += 1;
                            return self
                                .admit(k, Some(ver))
                                .map_err(|e| fail("staleness", format!("{what}: {e}")));
                        }
                        return Err(fail(
                            if whole { "status:full-get-206" } else { "bytes:full-get-truncated" },
                            format!(
                                "{what}: status {} for window {window:?} of version {ver} (length {total}); Content-Range {cr:?}, body {} bytes, body is the whole version: {whole}, body is that version's first {} bytes: {prefix}, cut at an earlier version's length: {cut_at_earlier_len}{}",
                                a.status,
                                a.body.len(),
                                a.body.len(),
                                if whole { "" } else { ". WRONG BYTES: a request for the whole object received part of it" }
                            ),
                        ));
                    }
                };
                if let Some(cr) = want_cr {
                    let got = a
                        .headers
                        .get("content-range")
                        .and_then(|v| v.to_str().ok())
                        .unwrap_or("");
                    if got != cr {
                        // FINDING 2, unsigned ranged form: the proxy clamped the client's
                        // range to an earlier version's length L0 and sent S3 `bytes=s-(L0-1)`,
                        // so the range is cut short at L0 and the body is this version's bytes
                        // over the shorter range. Only a range GET; a part GET has no such form.
                        let (s0, e0) = window.unwrap();
                        let earlier = self.origin.earlier_lens(k, ver);
                        let ranged = matches!(kind, GetKind::Range { .. });
                        let cut = got
                            .strip_prefix("bytes ")
                            .and_then(|r| r.split_once('/'))
                            .filter(|(_, t)| *t == total.to_string())
                            .and_then(|(r, _)| r.split_once('-'))
                            .and_then(|(a, b)| {
                                Some((a.parse::<usize>().ok()?, b.parse::<usize>().ok()?))
                            })
                            .filter(|(gs, ge)| {
                                *gs == s0 && *ge < e0 && a.body == v.data.slice(s0..=*ge)
                            });
                        let at_earlier_len =
                            cut.is_some_and(|(_, ge)| ranged && earlier.contains(&(ge + 1)));
                        if at_earlier_len && !self.strict {
                            self.stats.range_get_cut += 1;
                            return self
                                .admit(k, Some(ver))
                                .map_err(|e| fail("staleness", format!("{what}: {e}")));
                        }
                        return Err(fail(
                            if cut.is_some() { "bytes:range-truncated" } else { "bytes" },
                            format!(
                                "{what}: Content-Range {got:?}, version {ver} wants {cr:?}; body {} bytes, a prefix of the window: {}, cut at an earlier version's length {earlier:?}: {at_earlier_len}. WRONG BYTES",
                                a.body.len(),
                                cut.is_some()
                            ),
                        ));
                    }
                }
                if a.body != want {
                    let first = a.body.iter().zip(want.iter()).position(|(x, y)| x != y);
                    return Err(fail(
                        "bytes",
                        format!(
                            "{what}: body of {} bytes does not equal version {ver} ({etag}) over the window ({} bytes); first difference at {first:?}. WRONG BYTES",
                            a.body.len(),
                            want.len()
                        ),
                    ));
                }
                self.admit(k, Some(ver))
                    .map_err(|e| fail("staleness", format!("{what}: {e}")))
            }
            StatusCode::NOT_FOUND => self
                .admit(k, None)
                .map_err(|e| fail("staleness", format!("{what}: 404: {e}"))),
            StatusCode::RANGE_NOT_SATISFIABLE => {
                let ok = self.admissible_versions(k).iter().any(|ver| {
                    let v = self.origin.version(k, *ver);
                    match kind {
                        GetKind::Range { .. } => range.is_some_and(|(s, _)| s >= v.data.len()),
                        GetKind::Part { n } => (*n as usize) > v.part_lens.len().max(1),
                        GetKind::Full => false,
                    }
                });
                if ok {
                    Ok(())
                } else {
                    Err(fail(
                        "status",
                        format!("{what}: 416 with no admissible version too short"),
                    ))
                }
            }
            s => Err(fail(
                "status",
                format!(
                    "{what}: unexpected status {s}: {}",
                    String::from_utf8_lossy(&a.body)
                ),
            )),
        }
    }

    async fn op(&mut self, op: &Op) -> Result<(), Failure> {
        match op.clone() {
            Op::Get { i, k, kind } => {
                let (i, _) = self.worker(i);
                let k = k as usize;
                let len = self
                    .origin
                    .current(k)
                    .map(|v| self.origin.version(k, v).data.len());
                let (target, headers, range) = match (&kind, len) {
                    (GetKind::Range { a, b }, Some(len)) => {
                        let s = len * *a as usize / 1000;
                        let e = (len * *b as usize / 1000).max(s);
                        (
                            key_path(k),
                            vec![("range", format!("bytes={s}-{e}"))],
                            Some((s, e)),
                        )
                    }
                    (GetKind::Part { n }, _) => {
                        (format!("{}?partNumber={n}", key_path(k)), vec![], None)
                    }
                    _ => (key_path(k), vec![], None),
                };
                let kind = if range.is_none() && matches!(kind, GetKind::Range { .. }) {
                    GetKind::Full
                } else {
                    kind
                };
                let a = self
                    .request(i, "GET", &target, &headers, Bytes::new())
                    .await?;
                self.graduated += self.last_graduated;
                self.check_read(k, &kind, range, &a)?;
            }
            Op::Put { i, k, len } => {
                let (i, _) = self.worker(i);
                let k = k as usize;
                let body = {
                    let mut st = self.origin.state.lock().unwrap();
                    let ver = st.versions[k].len();
                    let data = version_bytes(k, ver, len as usize);
                    st.next_put.insert(k, data.clone());
                    data
                };
                let a = self.request(i, "PUT", &key_path(k), &[], body).await?;
                if a.status != StatusCode::OK {
                    return Err(fail(
                        "status",
                        format!(
                            "PUT k{k}: {} {}",
                            a.status,
                            String::from_utf8_lossy(&a.body)
                        ),
                    ));
                }
                self.written(k);
            }
            Op::MpuCreate { i, k } => {
                let (i, _) = self.worker(i);
                let k = k as usize;
                let a = self
                    .request(
                        i,
                        "POST",
                        &format!("{}?uploads", key_path(k)),
                        &[],
                        Bytes::new(),
                    )
                    .await?;
                if a.status != StatusCode::OK {
                    return Err(fail(
                        "status",
                        format!("CreateMultipartUpload k{k}: {}", a.status),
                    ));
                }
                let text = String::from_utf8_lossy(&a.body).to_string();
                let id = text
                    .split("<UploadId>")
                    .nth(1)
                    .and_then(|s| s.split("</UploadId>").next())
                    .unwrap_or("")
                    .to_string();
                self.uploads.push(Upload {
                    k,
                    id,
                    parts: Vec::new(),
                });
            }
            Op::MpuPart { i, u, len } => {
                if self.uploads.is_empty() {
                    return Ok(());
                }
                let (i, _) = self.worker(i);
                let u = u as usize % self.uploads.len();
                let (k, id, n) = {
                    let up = &self.uploads[u];
                    (up.k, up.id.clone(), up.parts.len() as u32 + 1)
                };
                self.part_counter += 1;
                let body = stream_bytes(0xC0DE_0000_0000_0000 ^ self.part_counter, len as usize);
                let a = self
                    .request(
                        i,
                        "PUT",
                        &format!("{}?partNumber={n}&uploadId={id}", key_path(k)),
                        &[],
                        body,
                    )
                    .await?;
                if a.status != StatusCode::OK {
                    return Err(fail("status", format!("UploadPart k{k} {n}: {}", a.status)));
                }
                let etag = a
                    .headers
                    .get("etag")
                    .and_then(|v| v.to_str().ok())
                    .unwrap_or("")
                    .to_string();
                self.uploads[u].parts.push((n, etag));
            }
            Op::MpuComplete { i, u } => {
                if self.uploads.is_empty() {
                    return Ok(());
                }
                let u = u as usize % self.uploads.len();
                if self.uploads[u].parts.is_empty() {
                    return Ok(());
                }
                let (i, _) = self.worker(i);
                let up = self.uploads.remove(u);
                let mut xml = String::from("<CompleteMultipartUpload>");
                for (n, etag) in &up.parts {
                    xml.push_str(&format!(
                        "<Part><PartNumber>{n}</PartNumber><ETag>{etag}</ETag></Part>"
                    ));
                }
                xml.push_str("</CompleteMultipartUpload>");
                let a = self
                    .request(
                        i,
                        "POST",
                        &format!("{}?uploadId={}", key_path(up.k), up.id),
                        &[],
                        Bytes::from(xml),
                    )
                    .await?;
                if a.status != StatusCode::OK {
                    return Err(fail(
                        "status",
                        format!(
                            "CompleteMultipartUpload k{}: {} {}",
                            up.k,
                            a.status,
                            String::from_utf8_lossy(&a.body)
                        ),
                    ));
                }
                self.written(up.k);
            }
            Op::MpuAbort { i, u } => {
                if self.uploads.is_empty() {
                    return Ok(());
                }
                let (i, _) = self.worker(i);
                let u = u as usize % self.uploads.len();
                let up = self.uploads.remove(u);
                let a = self
                    .request(
                        i,
                        "DELETE",
                        &format!("{}?uploadId={}", key_path(up.k), up.id),
                        &[],
                        Bytes::new(),
                    )
                    .await?;
                if a.status != StatusCode::NO_CONTENT {
                    return Err(fail(
                        "status",
                        format!("AbortMultipartUpload k{}: {}", up.k, a.status),
                    ));
                }
            }
            Op::OriginOverwrite { k, len } => {
                let k = k as usize;
                self.origin.overwrite(k, len as usize);
                let state = self.origin.current(k);
                self.keys[k].timeline.push(state);
            }
            Op::Delete { i, k } => {
                let (i, _) = self.worker(i);
                let k = k as usize;
                let a = self
                    .request(i, "DELETE", &key_path(k), &[], Bytes::new())
                    .await?;
                if a.status != StatusCode::NO_CONTENT {
                    return Err(fail("status", format!("DELETE k{k}: {}", a.status)));
                }
                self.written(k);
            }
            Op::Evict { i } | Op::StageEvict { i } => {
                let cmd = if matches!(op, Op::Evict { .. }) {
                    "evict"
                } else {
                    "stage_evict"
                };
                let before = self.observe_track();
                let (i, w) = self.worker(i);
                w.command(cmd).await?;
                let after = self.observe_track();
                self.track_files(i, &before, &after);
            }
            Op::Consolidate { i } => {
                let (i, w) = self.worker(i);
                if w.held > 0 {
                    w.held -= 1;
                } else {
                    let before = self.observe_track();
                    self.workers[i]
                        .as_mut()
                        .unwrap()
                        .command("consolidate")
                        .await?;
                    let after = self.observe_track();
                    self.cycle_ran(i, Some((&before, &after)));
                }
            }
            Op::Fold { i } => {
                self.worker(i).1.command("fold").await?;
            }
            Op::Hold { i, cycles } => {
                self.worker(i).1.held = cycles;
            }
            Op::Restart { i, crash } => {
                let i = i as usize % self.n();
                self.restart(i, crash).await?;
            }
            Op::Check => {
                self.quiesce_and_check().await?;
            }
            Op::Sleep { secs } => {
                tokio::time::sleep(Duration::from_secs(secs as u64)).await;
            }
        }
        Ok(())
    }

    async fn restart(&mut self, i: usize, crash: bool) -> Result<(), Failure> {
        let before = self.observe_track();
        self.restarted = true;
        let w = self.workers[i].take().unwrap();
        if crash {
            w.crash().await;
            self.figures_exact = false;
            self.stats.crashes += 1;
        } else {
            w.stop_graceful().await?;
            // The shutdown's final cycle flushed and applied, as any cycle does.
            self.cycle_ran(i, None);
        }
        // The new process starts with an empty accumulator.
        self.flushed(i);
        self.cross_debits[i].clear();
        // Its startup may run a validation pass (on a cache whose `validation.json` is missing or
        // overdue), whose census counts the files of credits other instances have not flushed.
        self.restart_unflushed += self
            .admissions
            .iter()
            .filter(|(j, _, t)| *j != i && *t > self.last_flush[*j])
            .map(|(_, b, _)| *b)
            .sum::<u64>();
        if self.trace {
            println!(
                "TRACE restart {i}, before the spawn:{}",
                tracking_dump(self.dir.path())
            );
        }
        let w = Worker::spawn(self.dir.path(), &self.origin_host, self.sc.ttl0, i).await?;
        self.workers[i] = Some(w);
        self.settle(i).await?;
        if self.trace {
            println!(
                "TRACE restart {i}, after the spawn:{}",
                tracking_dump(self.dir.path())
            );
        }
        // What the stop and the new process's startup removed, then a fresh accumulator.
        let after = self.observe_track();
        self.track_files(i, &before, &after);
        self.filled_by.retain(|_, c| *c != i);
        self.peer_removed.retain(|_, c| *c != i);
        Ok(())
    }

    /// Flush and consolidate every instance until no journal holds an entry and no delta file
    /// is left.
    /// The age below which a range is protected from the read tier's eviction: the admission
    /// window, plus slack outside strict runs. Nothing is protected when every range is
    /// expired as soon as it is cached (`get_ttl: 0`; the window does not protect an expired
    /// range).
    fn window(&self) -> Duration {
        if self.sc.ttl0 {
            Duration::ZERO
        } else if self.strict {
            ADMISSION_WINDOW
        } else {
            ADMISSION_WINDOW + WINDOW_SLACK
        }
    }
    /// The listed bytes the read tier could evict (those outside the admission window) exceed
    /// `max_cache_size`.
    fn over_limit(&self, f: &Figures) -> bool {
        f.listed.saturating_sub(f.protected(self.window())) > MAX_CACHE_SIZE
    }
    async fn quiesce(&mut self) -> Result<Figures, Failure> {
        for w in self.workers.iter_mut().flatten() {
            w.held = 0;
        }
        let mut f = self.observe_track();
        for r in 0..=QUIESCE_ROUNDS {
            // Every instance flushes before any applies, so quiescence itself adds no
            // out-of-order debit. A cycle's own removals debit the instance's accumulator,
            // and the debit reaches a delta file only at the next flush, so the volume is
            // settled only when a flush writes nothing new.
            for w in self.workers.iter_mut().flatten() {
                w.command("flush").await?;
            }
            // Every credit and debit is now in a delta file, and the round below applies them
            // together, so no pending cross-instance debit can overtake its credit.
            for j in 0..self.n() {
                self.flushed(j);
                self.cross_debits[j].clear();
            }
            f = self.observe_track();
            // A cycle over the trigger authors an eviction that peers' later cycles execute,
            // so a volume still over the limit gets further rounds.
            // At least one round runs: a new process's first cycle carries its startup passes
            // (the staged fold, the ledger repair, the orphan pass).
            if r > 0 && f.journal_pending == 0 && f.delta_files == 0 && !self.over_limit(&f) {
                return Ok(f);
            }
            if r == QUIESCE_ROUNDS {
                break;
            }
            for j in 0..self.n() {
                let before = self.observe_track();
                self.workers[j]
                    .as_mut()
                    .unwrap()
                    .command("consolidate")
                    .await?;
                let after = self.observe_track();
                self.track_files(j, &before, &after);
                if self.trace {
                    println!(
                        "TRACE quiesce round {r} instance {j}: {}",
                        trace_line(self.dir.path())
                    );
                }
            }
            f = self.observe_track();
        }
        if f.delta_files == 0 && (f.journal_pending == 0 || !self.strict) {
            self.stats.lingering_journal_entries += f.journal_pending;
            return Ok(f);
        }
        Err(fail(
            "quiescence",
            format!(
                "after {QUIESCE_ROUNDS} rounds of consolidation on every instance: {} journal entries other than AccessUpdate and {} delta files remain:{}",
                f.journal_pending,
                f.delta_files,
                volume_dump(self.dir.path())
            ),
        ))
    }

    async fn quiesce_and_check(&mut self) -> Result<Figures, Failure> {
        let f = self.quiesce().await?;
        self.stats.quiescent_checks += 1;
        if self.trace {
            println!(
                "TRACE quiescent check {}: {}",
                self.stats.quiescent_checks,
                trace_line(self.dir.path())
            );
        }
        if !f.bad_listings.is_empty() {
            return Err(fail("listing", f.bad_listings.join("; ")));
        }
        let wrapped = |v: Option<u64>| v.is_some_and(|v| v > (1u64 << 62));
        if wrapped(f.total_size) || wrapped(f.write_cache_size) {
            return Err(fail("figures:negative", format!("{f:?}")));
        }
        if f.listed + f.unlisted_bytes != f.walk {
            return Err(fail(
                "figures:walk-identity",
                format!(
                    "listed {} + unlisted {} != walk {}",
                    f.listed, f.unlisted_bytes, f.walk
                ),
            ));
        }
        // This interval's allowances and FINDING 1 mark, then reset for the next interval.
        let strict = self.strict;
        let pick = |v: u64| if strict { 0 } else { v as i64 };
        let race = pick(self.restart_unflushed);
        let allowance = pick(self.vanished_unlisted + self.get_vanished_listed) + race;
        let saturation = self.saturation_shape && !strict;
        let graduated = pick(self.graduated);
        let restaged = pick(
            self.graduated_paths
                .iter()
                .filter_map(|(p, len)| (f.staged_paths.get(p) == Some(len)).then_some(*len))
                .sum::<u64>(),
        );
        self.graduated = 0;
        self.graduated_paths.clear();
        self.restart_unflushed = 0;
        self.vanished_unlisted = 0;
        self.get_vanished_listed = 0;
        self.saturation_shape = false;
        let total = f.total_size.unwrap_or(0);
        let over = total as i64 - f.walk as i64;
        let wc = f.write_cache_size.unwrap_or(0);
        // The write-cache excess. FINDING 5: a graduation in this interval may leave its bytes
        // in the figure (its `Graduation` entry still in a journal, or consumed with no debit);
        // a `Graduation` entry that was still in a journal at the previous check may since have
        // been applied, taking its bytes out.
        let wc_lingering = pick(f.lingering_graduation_bytes);
        let wc_excess = wc as i64 - f.staged as i64;
        let lingering_before = self.base_lingering;
        self.base_lingering = wc_lingering;
        // A full validation pass in this interval (a new process requests one at startup when
        // `validation.json` is missing or overdue) installs its census of the `.meta` files,
        // which reconciles what earlier intervals carried and drops unlisted files from the
        // figure. Such an interval is checked against the census: `total_size` at least the
        // listed bytes, and no more over the walk than the carried over-count plus this
        // interval's allowance. Then the checks re-ground.
        let validation =
            std::fs::read_to_string(self.dir.path().join("size_tracking/validation.json")).ok();
        let validated = validation.is_some() && validation != self.base_validation;
        self.base_validation = validation;
        // What earlier intervals carried may go, in either direction: a later cycle applies a
        // debit FINDINGS 3 and 4 had left out, and a new process's first cycle may reconcile part
        // of the figure (a rolling install).
        let restarted = std::mem::take(&mut self.restarted);
        let reconcile = if strict || !restarted {
            0
        } else {
            self.base_over
        };
        // A validation pass's census may count any bytes admitted in its interval whose credit
        // is applied after its baseline (FINDING 7).
        let admitted = pick(self.interval_admitted);
        self.interval_admitted = 0;
        let refill_lost = pick(self.refill_lost);
        self.refill_lost = 0;
        if !self.figures_exact {
            self.stats.excluded_crash += 1;
        } else if validated {
            self.stats.validated_intervals += 1;
            if (total as i64) + refill_lost < f.listed as i64
                || over > self.base_over.max(0) + allowance + admitted
            {
                return Err(fail(
                    "figures:total_size",
                    format!(
                        "after a validation pass: size_state.total_size {total}, listed {}, walk of ranges/ {} (unlisted {}); the figure must be at least the listed bytes and at most {:+} over the walk (carried {:+}, this interval's allowance {allowance}, bytes admitted in the interval {admitted})",
                        f.listed,
                        f.walk,
                        f.unlisted_bytes,
                        self.base_over.max(0) + allowance + admitted,
                        self.base_over,
                    ),
                ));
            }
            let (wc_low, wc_high) = validated_write_cache_bounds(
                self.base_wc_over,
                graduated,
                race,
                admitted,
                wc_lingering,
                restaged,
                lingering_before,
            );
            if wc_excess < wc_low || wc_excess > wc_high {
                return Err(fail(
                    "figures:write_cache_size",
                    format!(
                        "after a validation pass: size_state.write_cache_size {wc}, staged range bytes {}; the excess {wc_excess:+} must be within {wc_low}..={wc_high} (carried {:+}, bytes a GET graduated {graduated}, peers' unflushed bytes at a restart {race}, bytes admitted in the interval {admitted}, Graduation entries in a journal {wc_lingering}, bytes a GET graduated that are staged again {restaged}, Graduation entries in a journal at the previous check {lingering_before})",
                        f.staged, self.base_wc_over
                    ),
                ));
            }
            self.base_over = over;
            self.base_wc_over = wc_excess;
        } else if saturation {
            // FINDING 1's order happened in this interval: skip the exact comparison and
            // re-ground on what the figures are now.
            self.stats.excluded_saturation += 1;
            self.base_over = over;
            self.base_wc_over = wc_excess;
        } else {
            let grew = over - self.base_over;
            let (low, high) = total_size_interval_bounds(
                self.base_over,
                allowance,
                refill_lost,
                !strict && restarted,
            );
            if grew < low || grew > high {
                return Err(fail(
                    "figures:total_size",
                    format!(
                        "size_state.total_size {total} != walk of ranges/ {} (listed {}, unlisted {}); difference {over:+}, of which {:+} carried from earlier intervals; this interval's {grew:+} is outside {low}..={high} (bytes an instance re-created of files a peer removed after it created them {refill_lost}; bytes of range files that vanished without ever being listed or that a GET removed, or that peers had not flushed at a restart, {allowance}; carried bytes a restart may reconcile {reconcile:+})",
                        f.walk,
                        f.listed,
                        f.unlisted_bytes,
                        self.base_over,
                    ),
                ));
            }
            if reconcile == 0 {
                self.stats.vanished_unlisted_overcount += grew.max(0) as u64;
                self.stats.refill_undercount += (-grew).max(0) as u64;
            }
            self.stats.restart_race_overcount += grew.min(race).max(0) as u64;
            self.base_over = over;
            let wc_grew = wc_excess - self.base_wc_over;
            let wc_high = graduated + race;
            let wc_low = -(restaged + lingering_before);
            if wc_low <= wc_grew && wc_grew <= wc_high {
                // A debit FINDING 5 lost, or (negative) a graduation FINDING 8 reversed:
                // carried forward like an over-count.
                if wc_grew < 0 {
                    self.stats.restaged_undercount += (-wc_grew) as u64;
                } else {
                    self.stats.stager_graduation_overcount += wc_grew as u64;
                }
                self.stats.lingering_graduation_overcount += wc_lingering.max(0) as u64;
                self.base_wc_over = wc_excess;
            } else {
                return Err(fail(
                    "figures:write_cache_size",
                    format!(
                        "size_state.write_cache_size {wc} != staged range bytes {}; difference {:+}, of which {wc_lingering} are Graduation entries still in a journal and {:+} carried from earlier intervals; this interval's {wc_grew:+} is outside {wc_low}..={wc_high} (bytes a GET graduated that are staged again {restaged}, Graduation entries in a journal at the previous check {lingering_before}; bytes a GET graduated {graduated}, peers' unflushed bytes at a restart {race})",
                        f.staged,
                        wc as i64 - f.staged as i64,
                        self.base_wc_over
                    ),
                ));
            }
        }
        if self.figures_exact && f.listed > MAX_CACHE_SIZE {
            // A settled cycle over the trigger has run its pass, and the pass lists no range
            // inside the admission window, so the bytes it could not take are the protected
            // ones: the volume may stay over the limit by at most those.
            let protected = f.protected(self.window());
            if f.listed - protected > MAX_CACHE_SIZE {
                return Err(fail(
                    "capacity:quiescent",
                    format!(
                        "listed {} > max_cache_size {MAX_CACHE_SIZE} after settled cycles, and the {protected} bytes of ranges last accessed within the {:?} admission window do not account for the excess",
                        f.listed,
                        self.window()
                    ),
                ));
            }
            self.stats.window_protected_over += 1;
        }
        // The shard sum, after a fold at quiescence.
        let i = 0;
        self.workers[i].as_mut().unwrap().command("fold").await?;
        let f2 = self.observe_track();
        let sum = shard_sum(self.dir.path());
        let (live, gone, gone_shards, missing_live, missing_gone) =
            shard_sums_by_presence(self.dir.path());
        if f2.walk > 0 {
            let ok = match sum {
                Some(s) if s == f2.walk => true,
                // FINDING 6's shape: the excess is exactly the figures of shards neither tree
                // names any more, which no fold visits.
                Some(s) if !self.strict && live == f2.walk && s == live + gone => {
                    self.stats.stale_shard_bytes += gone;
                    true
                }
                // FINDING 6 again: a document with no `byte_sum` makes the sum unknown, and it
                // belongs to a shard neither tree names, so no fold will ever add one.
                None if !self.strict
                    && missing_live == 0
                    && missing_gone > 0
                    && live == f2.walk =>
                {
                    self.stats.stale_shard_bytes += gone;
                    true
                }
                _ => false,
            };
            if !ok {
                return Err(fail(
                    "figures:shard_sum",
                    format!(
                        "shard sum {sum:?} after a fold at quiescence, walk {}; shards a tree still names sum to {live}, shards neither tree names sum to {gone}: {gone_shards:?}; documents with no byte_sum: {missing_live} on named shards, {missing_gone} on vanished ones",
                        f2.walk
                    ),
                ));
            }
        }
        Ok(f)
    }

    async fn finish(&mut self) -> Result<(), Failure> {
        self.quiesce_and_check().await?;
        if self.trace {
            println!(
                "TRACE before the orphan phase:{}",
                volume_dump(self.dir.path())
            );
        }
        // Every range file past the orphan pass's age floor, then a new process on every
        // instance: each one's first cycle runs its orphan pass.
        let mut files = Vec::new();
        walk_files(&self.dir.path().join("ranges"), &mut files);
        let old =
            filetime::FileTime::from_system_time(SystemTime::now() - Duration::from_secs(7200));
        for p in &files {
            let _ = filetime::set_file_mtime(p, old);
        }
        for i in 0..self.n() {
            self.restart(i, false).await?;
        }
        let f = self.quiesce_and_check().await?;
        let mut checkpoints = Vec::new();
        walk_files(
            &self.dir.path().join("metadata/_shard_state/orphan"),
            &mut checkpoints,
        );
        if checkpoints.is_empty() {
            self.stats.orphan_check = "NOT-RUN";
            return Ok(());
        }
        self.stats.orphan_check = "checked";
        // `orphan_reclaim` keeps every candidate of a key with a multipart upload in progress
        // (`current_uploads(..).keeps`), by design.
        let open: Vec<String> = self.uploads.iter().map(|u| format!("k{}_", u.k)).collect();
        let (kept, unlisted): (Vec<PathBuf>, Vec<PathBuf>) =
            f.unlisted.iter().cloned().partition(|p| {
                p.file_name().is_some_and(|n| {
                    open.iter()
                        .any(|o| n.to_string_lossy().starts_with(o.as_str()))
                })
            });
        self.stats.orphans_kept_for_upload += kept.len();
        // A crashed instance's journal can still name a pending `Add` for a file, which keeps
        // it from the orphan pass until the consolidator's 300-second stale-entry timeout drops
        // the entry; the model cannot wait that long.
        if !unlisted.is_empty() && self.stats.crashes > 0 && !self.strict {
            self.stats.orphans_after_crash += unlisted.len();
            return Ok(());
        }
        if !unlisted.is_empty() {
            return Err(fail(
                "orphans",
                format!("{} unlisted .bin survive an orphan pass over aged files, on keys with no upload in progress: {:?}", unlisted.len(), unlisted),
            ));
        }
        Ok(())
    }

    async fn shutdown(&mut self) {
        for w in self.workers.iter_mut() {
            if let Some(w) = w.take() {
                w.crash().await;
            }
        }
    }
}

/// `size_tracking/`: each file's name, size and, for the two state documents, its content.
fn tracking_dump(dir: &Path) -> String {
    let mut files = Vec::new();
    walk_files(&dir.join("size_tracking"), &mut files);
    files.sort();
    let mut out = String::new();
    for p in files {
        let name = p.file_name().unwrap().to_string_lossy().to_string();
        let len = std::fs::metadata(&p).map(|m| m.len()).unwrap_or(0);
        out.push_str(&format!("\n  {name} ({len} B)"));
        if name == "validation.json" || name == "size_state.json" {
            out.push_str(&format!(
                ": {}",
                std::fs::read_to_string(&p)
                    .unwrap_or_default()
                    .replace('\n', " ")
            ));
        }
    }
    out
}
/// One line of the volume's figures, for a traced replay.
fn trace_line(dir: &Path) -> String {
    let f = observe(dir);
    format!(
        "total_size={:?} write_cache_size={:?} listed={} staged={} walk={} unlisted={} delta_files={} journal_bytes={} shard_sum={:?}",
        f.total_size, f.write_cache_size, f.listed, f.staged, f.walk, f.unlisted_bytes, f.delta_files, f.journal_bytes, shard_sum(dir)
    )
}

/// What is on the volume that a figure failure needs to be read against.
fn volume_dump(dir: &Path) -> String {
    let mut out = String::new();
    let mut files = Vec::new();
    walk_files(dir, &mut files);
    files.sort();
    for p in files {
        let rel = p.strip_prefix(dir).unwrap().display().to_string();
        if rel.starts_with("_worker") || rel.starts_with("_local") || rel.starts_with("locks") {
            continue;
        }
        let len = std::fs::metadata(&p).map(|m| m.len()).unwrap_or(0);
        out.push_str(&format!("\n  {rel} ({len} bytes)"));
        let show = rel.ends_with(".journal")
            || rel.ends_with("size_state.json")
            || rel.contains("_shard_state/removal")
            || rel.contains("staged_pending")
            || rel.ends_with("eviction_last_result.json");
        if show || (rel.ends_with(".meta") && len < 6000) {
            let text = std::fs::read_to_string(&p).unwrap_or_default();
            let text: String = text.split_whitespace().collect::<Vec<_>>().join(" ");
            out.push_str(&format!(": {}", &text[..text.len().min(1500)]));
        }
    }
    out
}

pub async fn run_scenario(sc: &Scenario) -> Result<RunStats, (String, String, Option<usize>)> {
    run_scenario_traced(sc, false, false).await
}

/// `strict`: check exact figures even after FINDING 1's shape.
pub async fn run_scenario_traced(
    sc: &Scenario,
    trace: bool,
    strict: bool,
) -> Result<RunStats, (String, String, Option<usize>)> {
    let mut run = match Run::start(sc.clone()).await {
        Ok(r) => r,
        Err(f) => return Err((f.invariant, f.detail, None)),
    };
    run.strict = strict;
    run.trace = trace;
    let mut result = Ok(());
    for (n, op) in sc.ops.iter().enumerate() {
        let r = run.op(op).await;
        run.observe_track();
        if trace {
            println!("TRACE op {n} {op:?}: {}", trace_line(run.dir.path()));
        }
        if let Err(mut f) = r {
            f.op_index = Some(n);
            result = Err(f);
            break;
        }
    }
    if trace {
        if let Err(f) = &result {
            println!("TRACE failure [{}] {}", f.invariant, f.detail);
        }
    }
    if result.is_ok() {
        result = run.finish().await;
    }
    if trace {
        if let Err(f) = &result {
            println!("TRACE failure [{}] {}", f.invariant, f.detail);
        }
        println!("TRACE volume:{}", volume_dump(run.dir.path()));
    }
    run.shutdown().await;
    run.stats.ius_without_if_match = run.origin.ius_without_if_match();
    if result.is_ok() {
        result = check_ius(run.stats.ius_without_if_match);
    }
    match result {
        Ok(()) => Ok(std::mem::take(&mut run.stats)),
        Err(f) => Err((f.invariant, f.detail, f.op_index)),
    }
}

/// Shrink a failing scenario with quickcheck's shrinker, keeping only candidates that fail
/// the same invariant.
async fn shrink(sc: Scenario, invariant: &str, strict: bool) -> (Scenario, String, usize) {
    let mut best = sc;
    let mut detail = String::new();
    let mut tried = 0;
    'outer: loop {
        if best.instances > 2 {
            let mut c = best.clone();
            c.instances = 2;
            tried += 1;
            if let Err((inv, d, _)) = run_scenario_traced(&c, false, strict).await {
                if inv == invariant {
                    best = c;
                    detail = d;
                    continue 'outer;
                }
            }
        }
        for ops in best.ops.shrink() {
            if tried >= SHRINK_BUDGET {
                break 'outer;
            }
            tried += 1;
            let c = Scenario {
                ops,
                ..best.clone()
            };
            if let Err((inv, d, _)) = run_scenario_traced(&c, false, strict).await {
                if inv == invariant {
                    best = c;
                    detail = d;
                    continue 'outer;
                }
            }
        }
        break;
    }
    (best, detail, tried)
}

/// Run seeds, `PARALLEL` at a time; on the first failure, shrink it and panic with the
/// shrunk sequence.
async fn run_seeds(seeds: Vec<u64>) {
    let started = Instant::now();
    let sem = Arc::new(tokio::sync::Semaphore::new(PARALLEL));
    let mut tasks = Vec::new();
    for seed in seeds.iter().copied() {
        let sem = Arc::clone(&sem);
        tasks.push(tokio::spawn(async move {
            let _p = sem.acquire_owned().await.unwrap();
            let sc = scenario(seed);
            (seed, sc.clone(), run_scenario(&sc).await)
        }));
    }
    let mut failures = Vec::new();
    let mut reads = 0;
    let mut checks = 0;
    let mut orphan_checked = 0;
    let mut crashes = 0;
    let mut excluded = 0;
    let mut excluded_crash = 0;
    let mut f2r = 0;
    let mut ius = 0;
    let mut f2 = 0;
    let mut f3 = 0u64;
    let mut f5 = 0u64;
    let mut f5b = 0u64;
    let mut f7 = 0u64;
    let mut f8 = 0u64;
    let mut f9 = 0usize;
    let mut validated = 0usize;
    let mut f10 = 0u64;
    let mut orphans_crash = 0usize;
    let mut f6 = 0u64;
    for t in tasks {
        let (seed, sc, r) = t.await.unwrap();
        match r {
            Ok(s) => {
                excluded += s.excluded_saturation;
                excluded_crash += s.excluded_crash;
                f2r += s.range_get_cut;
                ius += s.ius_without_if_match;
                f2 += s.full_get_206;
                f3 += s.vanished_unlisted_overcount;
                f5 += s.lingering_graduation_overcount;
                f5b += s.stager_graduation_overcount;
                f7 += s.restart_race_overcount;
                f8 += s.restaged_undercount;
                f9 += s.window_protected_over;
                validated += s.validated_intervals;
                f10 += s.refill_undercount;
                orphans_crash += s.orphans_after_crash;
                f6 += s.stale_shard_bytes;
                reads += s.reads_checked;
                checks += s.quiescent_checks;
                crashes += s.crashes;
                if s.orphan_check == "checked" {
                    orphan_checked += 1;
                }
            }
            Err((inv, detail, at)) => failures.push((seed, sc, inv, detail, at)),
        }
    }
    println!(
        "MODEL: {} seeds, {} failed, {reads} reads checked, {checks} quiescent checks ({} with exact figures run, {validated} of them against the census bounds after a validation pass, {excluded} skipped for FINDING 1's shape, {excluded_crash} after a crash), {f2} whole-object GETs and {f2r} range GETs answered short at an earlier version's length (FINDING 2), {f3} bytes over-counted inside FINDING 3 and 4's per-interval allowance, {f5} write-cache bytes inside FINDING 5's lingering-entry allowance and {f5b} inside its per-interval graduation allowance, {f6} shard-sum bytes of vanished shards (FINDING 6), {f7} bytes over-counted inside FINDING 7's restart allowance, {f8} write-cache bytes short inside FINDING 8's, {f9} quiescent points over the limit with the excess inside the admission window, {f10} bytes short inside FINDING 10's refill allowance, {ius} origin requests with If-Unmodified-Since and no If-Match, orphan check ran in {orphan_checked} ({orphans_crash} unlisted files left in runs with a crash), {crashes} crash restarts, {:?}",
        seeds.len(),
        failures.len(),
        checks - excluded - excluded_crash,
        started.elapsed()
    );
    for (seed, _, inv, detail, at) in &failures {
        println!("MODEL FAILURE seed {seed} op {at:?}: [{inv}] {detail}");
    }
    if let Some((seed, sc, inv, detail, at)) = failures.into_iter().next() {
        let (small, small_detail, tried) = shrink(sc.clone(), &inv, false).await;
        panic!(
            "model invariant [{inv}] failed on seed {seed} at op {at:?}: {detail}\n\
             shrunk in {tried} runs to {} ops: [{inv}] {small_detail}\n\
             REGRESSION CASE: {}",
            small.ops.len(),
            small.to_rust()
        );
    }
}

/// Seeds a traced replay runs, one at a time.
const REPLAY_SEEDS: &[u64] = &[8, 13, 5, 89];

fn replay_cases() -> Vec<(&'static str, Scenario)> {
    let lens = vec![15738, 16671, 11092, 90435];
    let sc = |ops: Vec<Op>| Scenario {
        ttl0: false,
        instances: 2,
        initial_lens: lens.clone(),
        ops,
    };
    vec![
        (
            "re-PUT through another instance",
            sc(vec![
                Op::Put {
                    i: 0,
                    k: 1,
                    len: 58947,
                },
                Op::Put {
                    i: 1,
                    k: 1,
                    len: 10411,
                },
                Op::Consolidate { i: 1 },
            ]),
        ),
        (
            "re-PUT through the same instance",
            sc(vec![
                Op::Put {
                    i: 0,
                    k: 1,
                    len: 58947,
                },
                Op::Put {
                    i: 0,
                    k: 1,
                    len: 10411,
                },
                Op::Consolidate { i: 0 },
            ]),
        ),
        (
            "range of v0 cached, origin overwrite LONGER, full GET elsewhere",
            sc(vec![
                Op::Get {
                    i: 0,
                    k: 1,
                    kind: GetKind::Range { a: 461, b: 650 },
                },
                Op::Consolidate { i: 0 },
                Op::OriginOverwrite { k: 1, len: 95000 },
                Op::Get {
                    i: 1,
                    k: 1,
                    kind: GetKind::Full,
                },
            ]),
        ),
        (
            "range of v0 cached, origin overwrite LONGER, full GET same instance",
            sc(vec![
                Op::Get {
                    i: 0,
                    k: 1,
                    kind: GetKind::Range { a: 461, b: 650 },
                },
                Op::Consolidate { i: 0 },
                Op::OriginOverwrite { k: 1, len: 95000 },
                Op::Get {
                    i: 0,
                    k: 1,
                    kind: GetKind::Full,
                },
            ]),
        ),
        (
            "range of v0 cached unconsolidated, origin overwrite LONGER, full GET",
            sc(vec![
                Op::Get {
                    i: 0,
                    k: 1,
                    kind: GetKind::Range { a: 461, b: 650 },
                },
                Op::OriginOverwrite { k: 1, len: 95000 },
                Op::Get {
                    i: 0,
                    k: 1,
                    kind: GetKind::Full,
                },
            ]),
        ),
        (
            "range of v0 cached, origin overwrite SHORTER, full GET",
            sc(vec![
                Op::Get {
                    i: 0,
                    k: 1,
                    kind: GetKind::Range { a: 461, b: 650 },
                },
                Op::Consolidate { i: 0 },
                Op::OriginOverwrite { k: 1, len: 9383 },
                Op::Get {
                    i: 0,
                    k: 1,
                    kind: GetKind::Full,
                },
            ]),
        ),
    ]
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "diagnostic: traced replays of named cases and seeds"]
async fn replay() {
    for (name, sc) in replay_cases() {
        println!("REPLAY {name}: {}", sc.to_rust());
        println!(
            "REPLAY result: {:?}",
            run_scenario_traced(&sc, true, true).await
        );
    }
    for seed in REPLAY_SEEDS {
        let sc = scenario(*seed);
        println!("REPLAY seed {seed}: {}", sc.to_rust());
        println!(
            "REPLAY result: {:?}",
            run_scenario_traced(&sc, true, false).await
        );
    }
}

/// Run a regression case with every check exact and every known shape counted as a failure.
async fn regression(sc: Scenario) {
    if let Err((inv, detail, at)) = run_scenario_traced(&sc, false, true).await {
        panic!("[{inv}] at op {at:?}: {detail}\ncase: {}", sc.to_rust());
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn finding_1_cross_instance_debit_before_credit_saturates() {
    regression(Scenario {
        ttl0: false,
        instances: 2,
        initial_lens: vec![15738, 16671, 11092, 90435],
        ops: vec![
            Op::Put {
                i: 0,
                k: 1,
                len: 58947,
            },
            Op::Put {
                i: 1,
                k: 1,
                len: 10411,
            },
            Op::Consolidate { i: 1 },
        ],
    })
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn finding_2_whole_object_get_after_origin_overwrite_is_truncated() {
    regression(Scenario {
        ttl0: false,
        instances: 2,
        initial_lens: vec![15738, 16671, 11092, 90435],
        ops: vec![
            Op::Get {
                i: 0,
                k: 1,
                kind: GetKind::Range { a: 461, b: 650 },
            },
            Op::Consolidate { i: 0 },
            Op::OriginOverwrite { k: 1, len: 95000 },
            Op::Get {
                i: 1,
                k: 1,
                kind: GetKind::Full,
            },
        ],
    })
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn finding_3_unlisted_range_removed_without_debit() {
    regression(Scenario {
        ttl0: false,
        instances: 2,
        initial_lens: vec![7782, 15082, 87736, 14901],
        ops: vec![
            Op::Get {
                i: 0,
                k: 0,
                kind: GetKind::Full,
            },
            Op::Get {
                i: 0,
                k: 3,
                kind: GetKind::Full,
            },
            Op::Delete { i: 0, k: 3 },
        ],
    })
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
/// Not a finding. Consolidating a v0 range `Add` and a v1 whole-object `Add` unlinks both
/// files and debits them, but the debit sits in the unlinking instance's accumulator until its
/// next flush. A quiescent point that stopped at the first round with no journal entry and no
/// delta file read `total_size` over by both files and called it a missed debit. Quiescence now
/// flushes until a flush writes nothing, and this case passes on the base and on the tip.
async fn finding_3_conflicting_pending_adds_are_unlinked_without_debit() {
    regression(Scenario {
        ttl0: false,
        instances: 2,
        initial_lens: vec![15738, 16671, 11092, 90435],
        ops: vec![
            Op::Get {
                i: 0,
                k: 1,
                kind: GetKind::Range { a: 461, b: 650 },
            },
            Op::OriginOverwrite { k: 1, len: 95000 },
            Op::Get {
                i: 0,
                k: 1,
                kind: GetKind::Full,
            },
        ],
    })
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn finding_4_invalidation_on_a_whole_object_get_is_not_debited() {
    regression(Scenario {
        ttl0: false,
        instances: 2,
        initial_lens: vec![57219, 49736, 3147, 9189],
        ops: vec![
            Op::Get {
                i: 0,
                k: 1,
                kind: GetKind::Range { a: 461, b: 650 },
            },
            Op::Consolidate { i: 0 },
            Op::OriginOverwrite { k: 1, len: 9383 },
            Op::Get {
                i: 1,
                k: 1,
                kind: GetKind::Full,
            },
        ],
    })
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn finding_5_graduation_entry_is_never_applied() {
    regression(Scenario {
        ttl0: true,
        instances: 2,
        initial_lens: vec![2845, 14385, 22052, 68977],
        ops: vec![
            Op::Put {
                i: 1,
                k: 0,
                len: 87679,
            },
            Op::Get {
                i: 2,
                k: 0,
                kind: GetKind::Full,
            },
            Op::Consolidate { i: 0 },
        ],
    })
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn finding_6_vanished_shard_keeps_its_byte_sum() {
    regression(Scenario {
        ttl0: true,
        instances: 2,
        initial_lens: vec![2845, 14385, 22052, 68977],
        ops: vec![
            Op::Put {
                i: 1,
                k: 0,
                len: 87679,
            },
            Op::Get {
                i: 2,
                k: 0,
                kind: GetKind::Full,
            },
            Op::Get {
                i: 2,
                k: 3,
                kind: GetKind::Full,
            },
            Op::Put {
                i: 2,
                k: 1,
                len: 59910,
            },
            Op::Delete { i: 2, k: 3 },
        ],
    })
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn finding_2_range_get_after_origin_overwrite_is_cut_short() {
    regression(Scenario {
        ttl0: false,
        instances: 2,
        initial_lens: vec![11807, 79764, 20506, 7543],
        ops: vec![
            Op::Put {
                i: 0,
                k: 1,
                len: 8198,
            },
            Op::OriginOverwrite { k: 1, len: 14334 },
            Op::Get {
                i: 0,
                k: 1,
                kind: GetKind::Range { a: 444, b: 863 },
            },
        ],
    })
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn finding_5_graduation_on_the_staging_instance_is_not_debited() {
    regression(Scenario {
        ttl0: false,
        instances: 2,
        initial_lens: vec![7927, 89141, 3631, 2162],
        ops: vec![
            Op::Put {
                i: 1,
                k: 1,
                len: 2880,
            },
            Op::Check,
            Op::Get {
                i: 1,
                k: 1,
                kind: GetKind::Full,
            },
        ],
    })
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn finding_5_graduation_on_a_peer_is_consumed_without_debit() {
    regression(Scenario {
        ttl0: true,
        instances: 2,
        initial_lens: vec![28987, 27450, 91422, 60957],
        ops: vec![
            Op::Put {
                i: 0,
                k: 3,
                len: 2724,
            },
            Op::Get {
                i: 1,
                k: 3,
                kind: GetKind::Full,
            },
            Op::Consolidate { i: 1 },
        ],
    })
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "FINDING 7 (3.0.7), deferred past 3.1.0: a full validation pass (requested at startup for a missing size_state.json on a cache that holds data; the daily scan shares its baseline) counts a peer's unflushed PUT in its census and the peer's later flush credits it again, so total_size and write_cache_size over-count it until the next full pass. Only a census cut fixes it, which moves to the release after 3.1.0"]
async fn finding_7_startup_validation_counts_a_peers_unflushed_credit_twice() {
    regression(finding_7_case()).await;
}
fn finding_7_case() -> Scenario {
    Scenario {
        ttl0: false,
        instances: 2,
        initial_lens: vec![40415, 10057, 77841, 8841],
        ops: vec![
            Op::Put {
                i: 1,
                k: 3,
                len: 38819,
            },
            Op::Restart { i: 0, crash: false },
        ],
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn finding_8_graduation_before_the_add_is_consolidated_is_reversed() {
    regression(Scenario {
        ttl0: true,
        instances: 2,
        initial_lens: vec![35603, 53878, 9573, 3940],
        ops: vec![
            Op::MpuCreate { i: 0, k: 2 },
            Op::MpuPart {
                i: 0,
                u: 0,
                len: 10388,
            },
            Op::MpuComplete { i: 1, u: 0 },
            Op::Get {
                i: 0,
                k: 2,
                kind: GetKind::Full,
            },
        ],
    })
    .await;
}

/// The scenario of FINDING 9: three full GETs on two instances take the cache over
/// `max_cache_size`, and no range is yet older than the admission window.
fn finding_9_case(sleep_secs: Option<u8>) -> Scenario {
    let mut ops = vec![
        Op::Get {
            i: 1,
            k: 0,
            kind: GetKind::Full,
        },
        Op::Get {
            i: 0,
            k: 1,
            kind: GetKind::Full,
        },
        Op::Get {
            i: 0,
            k: 3,
            kind: GetKind::Full,
        },
    ];
    if let Some(secs) = sleep_secs {
        ops.push(Op::Sleep { secs });
    }
    Scenario {
        ttl0: false,
        instances: 2,
        initial_lens: vec![12551, 95289, 82133, 89054],
        ops,
    }
}
/// Run a scenario with every check exact, then read `eviction_last_result.json` and the
/// figures before the instances stop.
async fn run_strict_and_read_eviction_result(
    sc: Scenario,
) -> (Result<(), Failure>, Option<Value>, Figures) {
    let mut run = Run::start(sc.clone()).await.unwrap();
    run.strict = true;
    let mut result = Ok(());
    for op in &sc.ops {
        if let Err(f) = run.op(op).await {
            result = Err(f);
            break;
        }
    }
    if result.is_ok() {
        result = run.finish().await;
    }
    let last = std::fs::read_to_string(
        run.dir
            .path()
            .join("metadata/_shard_state/eviction_last_result.json"),
    )
    .ok()
    .and_then(|t| serde_json::from_str::<Value>(&t).ok());
    let figures = observe(run.dir.path());
    run.shutdown().await;
    (result, last, figures)
}
/// FINDING 9 as the model first read it was the admission window doing what `docs/EVICTION.md`
/// says: every range was younger than 60 s, so the pass listed none of them. Once the
/// fills are older than the window, a pass over the trigger frees bytes and the volume settles
/// under `max_cache_size`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn finding_9_eviction_pass_frees_nothing_over_the_limit() {
    let (result, last, f) = run_strict_and_read_eviction_result(finding_9_case(Some(65))).await;
    if let Err(fl) = result {
        panic!("[{}] {}", fl.invariant, fl.detail);
    }
    let last = last.expect("eviction_last_result.json after 65 s of aging");
    assert!(
        f.listed <= MAX_CACHE_SIZE,
        "listed {} > max_cache_size {MAX_CACHE_SIZE} after the fills aged past the admission window; last result {last}",
        f.listed
    );
    println!(
        "FINDING 9 aged case: listed {}, last result {last}",
        f.listed
    );
}
/// The same fills inside the admission window: the pass lists nothing (`NowHot`), the volume
/// stays over the limit, and the model's capacity invariant, which excuses only the bytes
/// the window protects, accepts it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn finding_9_inside_the_admission_window_the_pass_lists_nothing() {
    let (result, last, f) = run_strict_and_read_eviction_result(finding_9_case(None)).await;
    if let Err(fl) = result {
        panic!("[{}] {}", fl.invariant, fl.detail);
    }
    let last = last.expect("eviction_last_result.json");
    assert!(
        f.listed > MAX_CACHE_SIZE,
        "listed {} is not over max_cache_size {MAX_CACHE_SIZE}",
        f.listed
    );
    assert!(
        f.listed - f.protected(ADMISSION_WINDOW) <= MAX_CACHE_SIZE,
        "the excess is not inside the admission window: listed {}, protected {}",
        f.listed,
        f.protected(ADMISSION_WINDOW)
    );
    assert_eq!(
        last["bytes_freed"].as_u64(),
        Some(0),
        "a pass inside the window frees nothing: {last}"
    );
    assert!(
        last["shortfall_bytes"].as_u64().unwrap_or(0) > 0,
        "the pass records its shortfall: {last}"
    );
    println!(
        "FINDING 9 NowHot case: listed {}, last result {last}",
        f.listed
    );
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn finding_11_put_over_a_graduated_upload_debits_the_graduation_twice() {
    regression(Scenario {
        ttl0: false,
        instances: 2,
        initial_lens: vec![67737, 58938, 49488, 12575],
        ops: vec![
            Op::MpuCreate { i: 2, k: 1 },
            Op::MpuPart {
                i: 1,
                u: 1,
                len: 7929,
            },
            Op::MpuComplete { i: 2, u: 1 },
            Op::Get {
                i: 0,
                k: 1,
                kind: GetKind::Full,
            },
            Op::Consolidate { i: 0 },
            Op::Put {
                i: 2,
                k: 1,
                len: 52802,
            },
        ],
    })
    .await;
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn finding_10_refill_after_a_peers_staging_pass_credits_nothing() {
    regression(finding_10_case()).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn finding_10_refill_after_a_peers_eviction_credits_nothing() {
    regression(Scenario {
        ttl0: true,
        instances: 2,
        initial_lens: vec![12915, 49719, 90230, 44166],
        ops: vec![
            Op::Get {
                i: 0,
                k: 3,
                kind: GetKind::Full,
            },
            Op::Put {
                i: 1,
                k: 3,
                len: 6866,
            },
            Op::Put {
                i: 1,
                k: 2,
                len: 84404,
            },
            Op::Get {
                i: 1,
                k: 1,
                kind: GetKind::Full,
            },
            Op::Put {
                i: 0,
                k: 0,
                len: 1545,
            },
            Op::Check,
            Op::Get {
                i: 1,
                k: 1,
                kind: GetKind::Full,
            },
        ],
    })
    .await;
}

fn finding_10_case() -> Scenario {
    Scenario {
        ttl0: true,
        instances: 2,
        initial_lens: vec![12069, 9263, 37479, 16906],
        ops: vec![
            Op::Put {
                i: 0,
                k: 3,
                len: 86172,
            },
            Op::Put {
                i: 1,
                k: 0,
                len: 39492,
            },
            Op::Consolidate { i: 0 },
            Op::Restart { i: 1, crash: false },
            Op::Get {
                i: 0,
                k: 3,
                kind: GetKind::Full,
            },
        ],
    }
}

/// Seed 8 shrunk beside a synthetic write load (two 1 GiB write-and-fsync loops on the cache's
/// volume). Both staged objects are over the staging trigger when the run's final restarts stop
/// each instance gracefully. The final cycle of `JournalConsolidator::shutdown` used to nudge a
/// staging pass after the shutdown's last flush, and under the load the process exited before the
/// pass flushed the debit of the 95,039-byte range file it had unlinked, so `total_size` ended that
/// far over the walk. Quiet, the pass finished and flushed before the exit.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn seed_8_under_write_load_15_ops() {
    regression(seed_8_15_ops_case()).await;
}
fn seed_8_15_ops_case() -> Scenario {
    Scenario {
        ttl0: false,
        instances: 2,
        initial_lens: vec![7782, 15082, 87736, 14901],
        ops: vec![
            Op::MpuPart {
                i: 2,
                u: 0,
                len: 29815,
            },
            Op::MpuComplete { i: 2, u: 0 },
            Op::Get {
                i: 0,
                k: 0,
                kind: GetKind::Range { a: 726, b: 838 },
            },
            Op::Restart { i: 2, crash: false },
            Op::MpuComplete { i: 2, u: 1 },
            Op::Get {
                i: 2,
                k: 3,
                kind: GetKind::Range { a: 63, b: 601 },
            },
            Op::OriginOverwrite { k: 3, len: 34666 },
            Op::Delete { i: 0, k: 3 },
            Op::Hold { i: 0, cycles: 2 },
            Op::Get {
                i: 2,
                k: 2,
                kind: GetKind::Part { n: 2 },
            },
            Op::StageEvict { i: 0 },
            Op::Consolidate { i: 0 },
            Op::Get {
                i: 2,
                k: 3,
                kind: GetKind::Full,
            },
            Op::Put {
                i: 1,
                k: 2,
                len: 92784,
            },
            Op::Put {
                i: 0,
                k: 0,
                len: 95016,
            },
        ],
    }
}
/// Seed 8 shrunk beside back-to-back full test runs, where `total_size` ended 892 bytes under the
/// walk. The shutdown race the 15-op case reproduces loses a debit, so it can only over-count,
/// and that under-count is not explained. Beside the write load this case fails as the 15-op case
/// does, 95,039 bytes over. Like that case, it passes without a write load.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn seed_8_under_write_load_21_ops() {
    regression(seed_8_21_ops_case()).await;
}
fn seed_8_21_ops_case() -> Scenario {
    Scenario {
        ttl0: false,
        instances: 2,
        initial_lens: vec![7782, 15082, 87736, 14901],
        ops: vec![
            Op::Get {
                i: 2,
                k: 3,
                kind: GetKind::Range { a: 289, b: 865 },
            },
            Op::MpuPart {
                i: 1,
                u: 2,
                len: 16880,
            },
            Op::Get {
                i: 2,
                k: 1,
                kind: GetKind::Full,
            },
            Op::Get {
                i: 2,
                k: 2,
                kind: GetKind::Part { n: 3 },
            },
            Op::MpuPart {
                i: 2,
                u: 0,
                len: 29815,
            },
            Op::MpuComplete { i: 2, u: 0 },
            Op::Get {
                i: 0,
                k: 0,
                kind: GetKind::Range { a: 726, b: 838 },
            },
            Op::Restart { i: 2, crash: false },
            Op::MpuComplete { i: 2, u: 1 },
            Op::Get {
                i: 2,
                k: 3,
                kind: GetKind::Range { a: 63, b: 601 },
            },
            Op::OriginOverwrite { k: 3, len: 34666 },
            Op::Delete { i: 0, k: 3 },
            Op::Hold { i: 0, cycles: 2 },
            Op::Get {
                i: 2,
                k: 2,
                kind: GetKind::Part { n: 2 },
            },
            Op::Put {
                i: 0,
                k: 0,
                len: 8029,
            },
            Op::StageEvict { i: 0 },
            Op::Get {
                i: 2,
                k: 2,
                kind: GetKind::Part { n: 3 },
            },
            Op::Consolidate { i: 0 },
            Op::Get {
                i: 2,
                k: 3,
                kind: GetKind::Full,
            },
            Op::Put {
                i: 1,
                k: 2,
                len: 92784,
            },
            Op::Put {
                i: 0,
                k: 0,
                len: 95016,
            },
        ],
    }
}
/// Seeds the diagnostic shrinks, in parallel, before replaying each shrunk case traced (none by default).
const DIAG_SEEDS: &[u64] = &[];

fn diag_cases() -> Vec<Scenario> {
    vec![finding_10_case(), finding_7_case()]
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "diagnostic: shrink named seeds and replay the shrunk cases traced"]
async fn diagnose() {
    let mut tasks = Vec::new();
    for seed in DIAG_SEEDS.iter().copied() {
        tasks.push(async move {
            let sc = scenario(seed);
            match run_scenario(&sc).await {
                Err((inv, detail, _)) => {
                    let (small, d, tried) = shrink(sc, &inv, false).await;
                    println!("DIAG seed {seed} [{inv}]: {detail}");
                    println!(
                        "DIAG seed {seed} shrunk in {tried} runs to {} ops: {d}",
                        small.ops.len()
                    );
                    Some(small)
                }
                Ok(_) => {
                    println!("DIAG seed {seed}: passes");
                    None
                }
            }
        });
    }
    let mut cases = diag_cases();
    cases.extend(futures::future::join_all(tasks).await.into_iter().flatten());
    for sc in cases {
        println!("DIAG CASE: {}", sc.to_rust());
        println!(
            "DIAG RESULT: {:?}",
            run_scenario_traced(&sc, true, false).await
        );
    }
}

/// Seeds to run and shrink with every check exact.
const SHRINK_STRICT_SEEDS: &[u64] = &[34];

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "diagnostic: shrink named seeds with every check exact"]
async fn shrink_strict() {
    for seed in SHRINK_STRICT_SEEDS {
        let sc = scenario(*seed);
        if let Err((inv, detail, at)) = run_scenario_traced(&sc, false, true).await {
            let (small, d, tried) = shrink(sc, &inv, true).await;
            println!(
                "SHRINK seed {seed} [{inv}] at {at:?}: {detail}\nSHRINK {tried} runs, {} ops: {d}\nSHRINK CASE: {}",
                small.ops.len(),
                small.to_rust()
            );
        } else {
            println!("SHRINK seed {seed}: passes strict");
        }
    }
}

/// Red sides of the interval bounds. Each asserts the check refuses a shape it must refuse.
#[test]
fn a_carried_under_count_cannot_pay_for_a_fresh_over_count() {
    // FINDING 10 left total_size 49,738 short of the walk. A later interval with no restart
    // that over-counts by the same amount has no allowance for it.
    let (low, high) = total_size_interval_bounds(-49738, 0, 0, false);
    assert!(
        !(low..=high).contains(&49738),
        "a fresh +49,738 over-count passed in {low}..={high}"
    );
    // The interval of a new process's first cycle may reconcile the carried figure.
    let (low, high) = total_size_interval_bounds(-49738, 0, 0, true);
    assert!((low..=high).contains(&49738), "{low}..={high}");
    // The same in the other direction: a carried over-count does not pay for a fresh
    // under-count.
    let (low, high) = total_size_interval_bounds(5000, 0, 0, false);
    assert!(!(low..=high).contains(&-5000), "{low}..={high}");
}
#[test]
fn a_validated_interval_bounds_the_write_cache_excess_on_both_sides() {
    // Nothing graduated, nothing carried, nothing lingering: the figure must equal the staged
    // bytes after a validation pass, whichever way it is off.
    let (low, high) = validated_write_cache_bounds(0, 0, 0, 0, 0, 0, 0);
    assert!(!(low..=high).contains(&1), "{low}..={high}");
    assert!(!(low..=high).contains(&-1), "{low}..={high}");
    assert!((low..=high).contains(&0));
    // A graduation's bytes and peers' unflushed bytes are what may stay on.
    let (low, high) = validated_write_cache_bounds(0, 100, 50, 0, 0, 0, 0);
    assert!((low..=high).contains(&150) && !(low..=high).contains(&151));
    // A FINDING 8 reversal may take off no more than the restaged bytes.
    let (low, high) = validated_write_cache_bounds(0, 0, 0, 0, 0, 40, 0);
    assert!((low..=high).contains(&-40) && !(low..=high).contains(&-41));
}
#[test]
fn an_if_unmodified_since_without_if_match_fails_the_run() {
    assert!(check_ius(0).is_ok());
    assert!(check_ius(1).is_err());
}
/// The shrunk cases that caught the planted defects (a skipped eviction debit, a fill published
/// one byte short, a revalidation that ignores a newer ETag, and a conditional range fetch that
/// sends `If-Unmodified-Since` without `If-Match`), each run as a sweep runs it. On clean code each must pass; with its defect planted it must fail.
fn lever_cases() -> Vec<(&'static str, Scenario)> {
    vec![
        (
            "A",
            Scenario {
                ttl0: true,
                instances: 2,
                initial_lens: vec![2845, 14385, 22052, 68977],
                ops: vec![
                    Op::Put {
                        i: 1,
                        k: 0,
                        len: 87679,
                    },
                    Op::Get {
                        i: 2,
                        k: 0,
                        kind: GetKind::Full,
                    },
                    Op::Get {
                        i: 2,
                        k: 3,
                        kind: GetKind::Full,
                    },
                    Op::Put {
                        i: 2,
                        k: 1,
                        len: 59910,
                    },
                ],
            },
        ),
        (
            "B",
            Scenario {
                ttl0: false,
                instances: 2,
                initial_lens: vec![15738, 16671, 11092, 90435],
                ops: vec![Op::Get {
                    i: 1,
                    k: 2,
                    kind: GetKind::Full,
                }],
            },
        ),
        (
            "IUS",
            Scenario {
                ttl0: false,
                instances: 2,
                initial_lens: vec![4555, 5580, 86533, 6092],
                ops: vec![
                    Op::Get {
                        i: 1,
                        k: 2,
                        kind: GetKind::Range { a: 509, b: 823 },
                    },
                    Op::Consolidate { i: 1 },
                    Op::Get {
                        i: 1,
                        k: 2,
                        kind: GetKind::Full,
                    },
                ],
            },
        ),
        (
            "C",
            Scenario {
                ttl0: true,
                instances: 2,
                initial_lens: vec![17339, 16403, 39015, 41919],
                ops: vec![
                    Op::Put {
                        i: 2,
                        k: 1,
                        len: 34097,
                    },
                    Op::OriginOverwrite { k: 1, len: 30766 },
                    Op::Get {
                        i: 1,
                        k: 1,
                        kind: GetKind::Range { a: 670, b: 853 },
                    },
                ],
            },
        ),
    ]
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "diagnostic: the planted defects' shrunk cases, run as a sweep runs them"]
async fn lever_shrunk_cases() {
    for (name, sc) in lever_cases() {
        match run_scenario(&sc).await {
            Ok(s) => println!(
                "LEVER CASE {name}: pass ({} quiescent checks, {} skipped for FINDING 1's shape)",
                s.quiescent_checks, s.excluded_saturation
            ),
            Err((inv, detail, at)) => {
                println!("LEVER CASE {name}: FAIL [{inv}] at op {at:?}: {detail}")
            }
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn model_fixed_seeds() {
    run_seeds(FIXED_SEEDS.to_vec()).await;
}

macro_rules! sweep_block {
    ($name:ident, $block:expr) => {
        #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
        #[ignore = "long sweep; select a block with a test-name filter"]
        async fn $name() {
            let start = 100_000 + $block * SWEEP_BLOCK;
            run_seeds((start..start + SWEEP_BLOCK).collect()).await;
        }
    };
}

sweep_block!(sweep_block_0, 0);
sweep_block!(sweep_block_1, 1);
sweep_block!(sweep_block_2, 2);
sweep_block!(sweep_block_3, 3);
sweep_block!(sweep_block_4, 4);
sweep_block!(sweep_block_5, 5);
sweep_block!(sweep_block_6, 6);
sweep_block!(sweep_block_7, 7);
sweep_block!(sweep_block_8, 8);
sweep_block!(sweep_block_9, 9);

// ── Three product defects the accounting model's oracle found (3.1.1) ────────
//
// Each asserts what a client receives (which version's ETag, how many bodies S3 sent), through
// the proxies the model runs, with the base model's checks on every operation.

/// Run `ops` on a fresh two-proxy model at `get_ttl` 1 h.
async fn fx2_run(initial_lens: Vec<u32>, ops: &[Op]) -> Run {
    let mut run = Run::start(Scenario {
        ttl0: false,
        instances: 2,
        initial_lens,
        ops: Vec::new(),
    })
    .await
    .unwrap_or_else(|f| panic!("[{}] start: {}", f.invariant, f.detail));
    for (n, op) in ops.iter().enumerate() {
        if let Err(f) = run.op(op).await {
            run.shutdown().await;
            panic!("[{}] at op {n} {op:?}: {}", f.invariant, f.detail);
        }
    }
    run
}

/// GET `k` (`range` as `(first, last)` bytes, or the whole object) through proxy `i`: the
/// version its ETag names, and the bodies S3 sent for `k` during the request.
async fn fx2_get(run: &mut Run, i: usize, k: usize, range: Option<(u64, u64)>) -> (usize, usize) {
    let headers: Vec<(&str, String)> = match range {
        Some((s, e)) => vec![("range", format!("bytes={s}-{e}"))],
        None => Vec::new(),
    };
    let before = run
        .origin
        .state
        .lock()
        .unwrap()
        .bodies
        .get(&k)
        .copied()
        .unwrap_or(0);
    let a = match run
        .request(i, "GET", &key_path(k), &headers, Bytes::new())
        .await
    {
        Ok(a) => a,
        Err(f) => {
            run.shutdown().await;
            panic!("[{}] GET k{k} on {i}: {}", f.invariant, f.detail);
        }
    };
    let after = run
        .origin
        .state
        .lock()
        .unwrap()
        .bodies
        .get(&k)
        .copied()
        .unwrap_or(0);
    assert!(
        a.status.is_success(),
        "GET k{k} {range:?} on proxy {i}: {}",
        a.status
    );
    let etag = a
        .headers
        .get("etag")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("")
        .to_string();
    let (key, ver) = run
        .origin
        .by_etag(&etag)
        .unwrap_or_else(|| panic!("GET k{k} on proxy {i}: ETag {etag:?} the origin never issued"));
    assert_eq!(key, k, "GET k{k} on proxy {i} served another key's ETag");
    (ver, after - before)
}

/// Proxy 1 caches k1 whole (12,157 bytes) and a cycle publishes it. S3's copy is
/// overwritten with a longer object and a later `Last-Modified`. Proxy 0 reads
/// `bytes=30273-32757`, which starts past the cached length, so the proxy forwards it uncached
/// (`RangeParseResult::Invalid`), and S3 answers `206` with the new ETag. After that answer
/// neither proxy may serve the old object. Vacuity traps: the served ETag is read, not the
/// document's presence; the range starts past the cached length (a range inside it takes the
/// fill path, which already acted).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn fx2_a_range_past_the_cached_length_retires_the_replaced_version() {
    let mut run = fx2_run(
        vec![50385, 12157, 9877, 3027],
        &[
            Op::Get {
                i: 1,
                k: 1,
                kind: GetKind::Full,
            },
            Op::Consolidate { i: 1 },
            Op::Consolidate { i: 0 },
            Op::OriginOverwrite { k: 1, len: 57773 },
        ],
    )
    .await;
    let (ver, _) = fx2_get(&mut run, 0, 1, Some((30273, 32757))).await;
    assert_eq!(ver, 1, "the range past the old length is S3's answer");
    let (on_0, _) = fx2_get(&mut run, 0, 1, None).await;
    let (on_1, _) = fx2_get(&mut run, 1, 1, None).await;
    run.shutdown().await;
    assert_ne!(
        on_0, 0,
        "proxy 0 served the replaced k1 after it read S3's newer version"
    );
    assert_ne!(
        on_1, 0,
        "proxy 1 served the replaced k1 after proxy 0 read S3's newer version"
    );
}

/// Proxy 0 caches a range of k3's first version and no cycle publishes it.
/// S3's copy is overwritten. Proxy 0 then fetches k3 whole and gets the new version. After a
/// cycle on each proxy, a read of the old range may not be served the old version. Vacuity
/// traps: the served ETag is read, not a counter; the fill is still unpublished when the newer
/// version is seen (no cycle before it).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn fx2_an_unpublished_fill_is_retired_when_its_proxy_sees_the_newer_version() {
    let mut run = fx2_run(
        vec![67900, 90290, 65056, 8995],
        &[
            Op::Get {
                i: 0,
                k: 2,
                kind: GetKind::Full,
            },
            Op::Put {
                i: 0,
                k: 0,
                len: 90707,
            },
            Op::Get {
                i: 0,
                k: 3,
                kind: GetKind::Range { a: 349, b: 630 },
            },
            Op::OriginOverwrite { k: 3, len: 69029 },
        ],
    )
    .await;
    let (ver, _) = fx2_get(&mut run, 0, 3, None).await;
    assert_eq!(ver, 1, "the whole-object GET is S3's answer");
    for i in [0u8, 1] {
        if let Err(f) = run.op(&Op::Consolidate { i }).await {
            run.shutdown().await;
            panic!("[{}] consolidate {i}: {}", f.invariant, f.detail);
        }
    }
    let (on_0, _) = fx2_get(&mut run, 0, 3, Some((3139, 5666))).await;
    let (on_1, _) = fx2_get(&mut run, 1, 3, Some((3139, 5666))).await;
    run.shutdown().await;
    assert_ne!(
        on_0, 0,
        "proxy 0 served k3's replaced version after it read S3's newer one"
    );
    assert_ne!(
        on_1, 0,
        "proxy 1 served k3's replaced version after proxy 0 read S3's newer one"
    );
}

/// The listed extents of key `k` in the cache directory, from the range files' names.
fn fx2_listed_extents(run: &Run, k: usize) -> Vec<(u64, u64)> {
    let f = observe(run.dir.path());
    let mut out: Vec<(u64, u64)> = f
        .listed_paths
        .iter()
        .filter(|p| key_of_bin(p) == Some(k))
        .filter_map(|p| {
            let name = p.file_name()?.to_str()?;
            let span = name.split_once('_')?.1.strip_suffix(".bin")?;
            let (s, e) = span.split_once('-')?;
            Some((s.parse().ok()?, e.parse().ok()?))
        })
        .collect();
    out.sort_unstable();
    out
}

/// k1 holds `(0, 5001)` and `(10002, 15003)` of its only version. Three
/// whole-object GETs, with a cycle on each proxy after each: the first fetches the holes, no
/// listed extent overlaps another afterwards (R15), and the third fetches no body (R6).
/// Vacuity traps: the bodies S3 sent are counted, not `incomplete_range_fallbacks`; the two
/// listed ranges leave a hole on each side of the second, so the hole fetch spans it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn fx2_overlapping_hole_fetch_does_not_refetch_every_whole_object_get() {
    let mut run = fx2_run(
        vec![15738, 16671, 11092, 90435],
        &[
            Op::Get {
                i: 0,
                k: 1,
                kind: GetKind::Range { a: 0, b: 300 },
            },
            Op::Consolidate { i: 0 },
            Op::Get {
                i: 0,
                k: 1,
                kind: GetKind::Range { a: 600, b: 900 },
            },
            Op::Consolidate { i: 0 },
        ],
    )
    .await;
    let before = fx2_listed_extents(&run, 1);
    let mut bodies = Vec::new();
    for _ in 0..3 {
        let (ver, n) = fx2_get(&mut run, 0, 1, None).await;
        assert_eq!(ver, 0, "k1 has one version");
        bodies.push(n);
        for i in [0u8, 1] {
            if let Err(f) = run.op(&Op::Consolidate { i }).await {
                run.shutdown().await;
                panic!("[{}] consolidate {i}: {}", f.invariant, f.detail);
            }
        }
    }
    let after = fx2_listed_extents(&run, 1);
    run.shutdown().await;
    assert_eq!(
        before,
        vec![(0, 5001), (10002, 15003)],
        "the fixture's listing"
    );
    assert_eq!(
        bodies[2], 0,
        "the third whole-object GET fetched a body: bodies per GET {bodies:?}, listing {after:?}"
    );
    let overlapping: Vec<_> = after.windows(2).filter(|w| w[1].0 <= w[0].1).collect();
    assert!(
        overlapping.is_empty(),
        "listed extents overlap after the hole fetch: {after:?}"
    );
}

// ── The one-cycle allowances of R5 (4) and R6, measured ───────────────────
//
// Cycles in the model run only when an operation asks (`Op::Consolidate`), so each window is
// measured in the filling proxy's own cycles: a read is taken after every event, and the
// window is the reads before that proxy's first cycle after the fill's commit. In production a
// proxy's cycle runs every `consolidation_interval` (`main.rs`'s interval loop), so a window
// that ends at the filler's first cycle ends within one `consolidation_interval` of the commit,
// plus that cycle's own run time. The assertion has no margin in cycles: a read after the
// filler's first cycle that is served the old version, or fetches a body, fails.
/// One read of `k` through proxy `i` after `event`: the version it was served and the bodies
/// S3 sent for `k` during it.
#[derive(Debug, Clone, PartialEq, Eq)]
struct ApRead {
    event: &'static str,
    proxy: usize,
    version: usize,
    bodies: usize,
}
/// Run `ops` on a fresh two-proxy model.
async fn ap_run(ttl0: bool, initial_lens: Vec<u32>, ops: &[Op]) -> Run {
    let mut run = Run::start(Scenario {
        ttl0,
        instances: 2,
        initial_lens,
        ops: Vec::new(),
    })
    .await
    .unwrap_or_else(|f| panic!("[{}] start: {}", f.invariant, f.detail));
    for (n, op) in ops.iter().enumerate() {
        if let Err(f) = run.op(op).await {
            run.shutdown().await;
            panic!("[{}] at op {n} {op:?}: {}", f.invariant, f.detail);
        }
    }
    run
}
async fn ap_cycle(run: &mut Run, i: u8) {
    if let Err(f) = run.op(&Op::Consolidate { i }).await {
        run.shutdown().await;
        panic!("[{}] consolidate {i}: {}", f.invariant, f.detail);
    }
}
/// A whole-object read of `k` on each proxy, recorded under `event`.
async fn ap_read_both(run: &mut Run, k: usize, event: &'static str, out: &mut Vec<ApRead>) {
    for proxy in [1usize, 0] {
        let (version, bodies) = fx2_get(run, proxy, k, None).await;
        out.push(ApRead {
            event,
            proxy,
            version,
            bodies,
        });
    }
}
/// R5 allowance (4): proxy 1 (A) fills k0's version 0 whole, and no cycle publishes it. S3's
/// copy is overwritten. Proxy 0 (B) reads k0 whole and is served version 1. Then each proxy is
/// read after each event, with `cycles` run in order (`1` is A's cycle, `0` is B's). The
/// window is A's reads served version 0; it may last until A's first cycle and no further,
/// and B, which saw version 1, is never served version 0. Vacuity traps: each read's served
/// ETag is the quantity, not a document or a counter; the fixture shows A was served version 0
/// from its own unpublished fill after B saw version 1 (no cycle had run), so the allowance is
/// in force when the measurement starts.
async fn ap_allowance_4(cycles: &[u8]) -> (Vec<ApRead>, Vec<ApRead>, Vec<ApRead>) {
    let mut run = ap_run(
        false,
        vec![7637, 46104, 4996, 46538],
        &[
            Op::Get {
                i: 1,
                k: 0,
                kind: GetKind::Full,
            },
            Op::OriginOverwrite { k: 0, len: 6506 },
        ],
    )
    .await;
    let (b_saw, _) = fx2_get(&mut run, 0, 0, None).await;
    let (a_first, _) = fx2_get(&mut run, 1, 0, None).await;
    let fixture = vec![
        ApRead {
            event: "B reads after the overwrite",
            proxy: 0,
            version: b_saw,
            bodies: 0,
        },
        ApRead {
            event: "A reads before any cycle",
            proxy: 1,
            version: a_first,
            bodies: 0,
        },
    ];
    let mut before = Vec::new();
    let mut after = Vec::new();
    let mut a_cycled = false;
    for &i in cycles {
        ap_cycle(&mut run, i).await;
        a_cycled |= i == 1;
        let event = if i == 1 {
            "after A's cycle"
        } else {
            "after B's cycle"
        };
        if a_cycled {
            ap_read_both(&mut run, 0, event, &mut after).await;
        } else {
            ap_read_both(&mut run, 0, event, &mut before).await;
        }
    }
    run.shutdown().await;
    (fixture, before, after)
}
fn ap_assert_allowance_4(
    label: &str,
    (fixture, before, after): (Vec<ApRead>, Vec<ApRead>, Vec<ApRead>),
) {
    eprintln!("AP-WINDOW R5(4) {label}: fixture {fixture:?}; before A's cycle {before:?}; after {after:?}");
    assert_eq!(
        fixture.iter().map(|r| r.version).collect::<Vec<_>>(),
        vec![1, 0],
        "fixture ({label}): B saw version 1 and A was then served its unpublished version 0: \
         {fixture:?}"
    );
    let b_old: Vec<_> = before
        .iter()
        .chain(&after)
        .filter(|r| r.proxy == 0 && r.version == 0)
        .collect();
    let late: Vec<_> = after.iter().filter(|r| r.version == 0).collect();
    assert!(
        b_old.is_empty() && late.is_empty() && !after.is_empty(),
        "R5 allowance (4) ({label}): version 0 may be served by A only until A's next consolidation cycle finishes, \
         at most one consolidation_interval plus that cycle's run time after the commit. \
         B served version 0: {b_old:?}; served version 0 after A's cycle: {late:?}; \
         reads before A's cycle {before:?}, after it {after:?}"
    );
}
/// A's cycle runs first. Red on a cycle that does no work. A cycle that only skips publishing
/// and retiring other-version fills, with the fill-visibility record's own checks skipped as
/// well, still ends the window here: what ends it is cycle work none of those three covers.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn ap_allowance_4_ends_at_the_filling_proxys_first_cycle() {
    ap_assert_allowance_4("A's cycle first", ap_allowance_4(&[1, 0, 1, 0]).await);
}
/// B's cycle runs first: a peer's fold can publish A's journalled `Add` before A's own cycle.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn ap_allowance_4_holds_when_the_other_proxys_cycle_runs_first() {
    ap_assert_allowance_4("B's cycle first", ap_allowance_4(&[0, 1, 0, 1]).await);
}
/// R6's allowance: proxy 1 (A) fills k1 whole, and no cycle publishes it. Until A's cycle, B
/// (and A itself at `get_ttl` 0) may fetch the body again; from A's first cycle on, no read on
/// either proxy fetches a body: a hit, or at `get_ttl` 0 a `304`. Each proxy is read after each
/// event, with `cycles` run in order. Vacuity traps: the bodies S3 sent are counted per read,
/// not a counter of the proxy's; the fixture shows A's own fill took one body and no cycle ran
/// before the first reads.
async fn ap_allowance_r6(ttl0: bool, cycles: &[u8]) -> (usize, Vec<ApRead>, Vec<ApRead>) {
    let mut run = ap_run(ttl0, vec![15738, 16671, 11092, 90435], &[]).await;
    let (_, filled) = fx2_get(&mut run, 1, 1, None).await;
    let mut before = Vec::new();
    ap_read_both(&mut run, 1, "before any cycle", &mut before).await;
    let mut after = Vec::new();
    let mut a_cycled = false;
    for &i in cycles {
        ap_cycle(&mut run, i).await;
        a_cycled |= i == 1;
        let event = if i == 1 {
            "after A's cycle"
        } else {
            "after B's cycle"
        };
        if a_cycled {
            ap_read_both(&mut run, 1, event, &mut after).await;
        } else {
            ap_read_both(&mut run, 1, event, &mut before).await;
        }
    }
    run.shutdown().await;
    (filled, before, after)
}
fn ap_assert_allowance_r6(label: &str, (filled, before, after): (usize, Vec<ApRead>, Vec<ApRead>)) {
    eprintln!(
        "AP-WINDOW R6 {label}: fill bodies {filled}; before A's cycle {before:?}; after {after:?}"
    );
    assert_eq!(
        filled, 1,
        "fixture ({label}): A's fill fetched the body once"
    );
    let late: Vec<_> = after.iter().filter(|r| r.bodies > 0).collect();
    assert!(
        late.is_empty() && !after.is_empty() && before.iter().chain(&after).all(|r| r.version == 0),
        "R6's allowance ({label}): once A's next consolidation cycle has finished, at most one consolidation_interval plus that cycle's run time after the commit, \
         no read fetches a body. Fetched \
         after A's cycle: {late:?}; reads before A's cycle {before:?}, after it {after:?}"
    );
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn ap_r6_refetch_allowance_ends_at_the_filling_proxys_first_cycle() {
    ap_assert_allowance_r6("get_ttl 1 h", ap_allowance_r6(false, &[0, 1, 0, 1]).await);
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn ap_r6_refetch_allowance_ends_at_the_filling_proxys_first_cycle_at_ttl_zero() {
    ap_assert_allowance_r6("get_ttl 0", ap_allowance_r6(true, &[0, 1, 0, 1]).await);
}

/// R6's allowance for a repeat that arrives while the fill's commit runs: proxy 1 (A) fills k1
/// whole, and once S3 has sent that body (A's client is answered and A's commit runs), k1 is
/// read again on A and on B, concurrently with the commit. Those repeats may fetch the body
/// again. Then each proxy is read after each event, with `cycles` run in order; from A's first
/// cycle on, no read fetches a body. The model runs one request at a time, so the repeats go
/// to the workers' ports directly, beside the harness's own request. With a planted delay in
/// the commit (`DiskCacheManager::commit_incremental_range_shared`), the repeats arrive while
/// it is held, which the red-side job shows (`overlapped`, printed on the `AP-WINDOW` line).
/// Vacuity traps: the bodies S3 sent are counted per read, B's repeat first so each read's
/// count is its own; the fixture shows A's fill fetched a body and each repeat was answered.
async fn ap_allowance_r6_repeat(
    ttl0: bool,
    cycles: &[u8],
) -> (usize, Vec<ApRead>, bool, Vec<ApRead>, Vec<ApRead>) {
    let mut run = ap_run(ttl0, vec![15738, 16671, 11092, 90435], &[]).await;
    let ports = [
        run.workers[0].as_ref().unwrap().port,
        run.workers[1].as_ref().unwrap().port,
    ];
    let host = run.origin_host.clone();
    let state = Arc::clone(&run.origin.state);
    let settled = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let repeats = tokio::spawn({
        let settled = Arc::clone(&settled);
        async move {
            let bodies = |s: &Arc<Mutex<OriginState>>| {
                s.lock().unwrap().bodies.get(&1).copied().unwrap_or(0)
            };
            let deadline = Instant::now() + Duration::from_secs(10);
            while bodies(&state) == 0 && Instant::now() < deadline {
                tokio::time::sleep(Duration::from_millis(2)).await;
            }
            // S3 has sent A's body: A's client is answered and A's commit is under way.
            tokio::time::sleep(Duration::from_millis(100)).await;
            let mut out = Vec::new();
            let mut all_before_settle = true;
            for proxy in [0usize, 1] {
                let before = bodies(&state);
                let answered = send(ports[proxy], &host, "GET", &key_path(1), &[], Bytes::new())
                    .await
                    .is_ok_and(|a| a.status.is_success());
                all_before_settle &= !settled.load(std::sync::atomic::Ordering::SeqCst);
                out.push(ApRead {
                    event: if answered {
                        "repeat during A's commit"
                    } else {
                        "repeat during A's commit, not answered"
                    },
                    proxy,
                    version: 0,
                    bodies: bodies(&state) - before,
                });
            }
            (out, all_before_settle)
        }
    });
    let (_, filled) = fx2_get(&mut run, 1, 1, None).await;
    settled.store(true, std::sync::atomic::Ordering::SeqCst);
    let (during, overlapped) = repeats.await.unwrap();
    for i in [0usize, 1] {
        if let Err(f) = run.settle(i).await {
            run.shutdown().await;
            panic!("[{}] settle {i}: {}", f.invariant, f.detail);
        }
    }
    let mut before = Vec::new();
    ap_read_both(&mut run, 1, "before any cycle", &mut before).await;
    let mut after = Vec::new();
    let mut a_cycled = false;
    for &i in cycles {
        ap_cycle(&mut run, i).await;
        a_cycled |= i == 1;
        let event = if i == 1 {
            "after A's cycle"
        } else {
            "after B's cycle"
        };
        if a_cycled {
            ap_read_both(&mut run, 1, event, &mut after).await;
        } else {
            ap_read_both(&mut run, 1, event, &mut before).await;
        }
    }
    run.shutdown().await;
    (filled, during, overlapped, before, after)
}
fn ap_assert_allowance_r6_repeat(
    label: &str,
    (filled, during, overlapped, before, after): (
        usize,
        Vec<ApRead>,
        bool,
        Vec<ApRead>,
        Vec<ApRead>,
    ),
) {
    eprintln!(
        "AP-WINDOW R6-repeat {label}: fill bodies {filled}; repeats during A's commit \
         {during:?} (sent before A's request settled: {overlapped}); before A's cycle \
         {before:?}; after {after:?}"
    );
    // Whether the repeats overlapped the commit is printed, not asserted: without a planted
    // delay the commit can finish before they arrive.
    assert!(
        filled >= 1
            && during.len() == 2
            && during.iter().all(|r| r.event == "repeat during A's commit"),
        "fixture ({label}): A's fill fetched a body and both repeats were answered: fill bodies \
         {filled}, repeats {during:?}, overlapped {overlapped}"
    );
    let late: Vec<_> = after.iter().filter(|r| r.bodies > 0).collect();
    assert!(
        late.is_empty() && !after.is_empty() && before.iter().chain(&after).all(|r| r.version == 0),
        "R6's allowance ({label}): once A's next consolidation cycle after the commit has \
         finished, at most one consolidation_interval plus that cycle's run time after the commit, no read fetches a \
         body. Fetched after A's cycle: {late:?}; repeats during the commit {during:?}; reads \
         before A's cycle {before:?}, after it {after:?}"
    );
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn ap_r6_repeat_during_the_fills_commit_ends_at_the_filling_proxys_first_cycle() {
    ap_assert_allowance_r6_repeat(
        "get_ttl 1 h",
        ap_allowance_r6_repeat(false, &[0, 1, 0, 1]).await,
    );
}
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn ap_r6_repeat_during_the_fills_commit_ends_at_the_filling_proxys_first_cycle_at_ttl_zero() {
    ap_assert_allowance_r6_repeat(
        "get_ttl 0",
        ap_allowance_r6_repeat(true, &[0, 1, 0, 1]).await,
    );
}
