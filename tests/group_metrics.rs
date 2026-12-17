//! Group test binary: metrics. Every tests/*.rs file is either listed below or has a [[test]]
//! entry of its own in Cargo.toml; a file in neither place is never built or run. To add a test
//! file, add a `#[path = "<file>.rs"]` / `mod <stem>;` pair to the group for its subject. Give it a
//! [[test]] entry instead only for a reason Cargo.toml's [[test]] block lists: a #[global_allocator],
//! a timing budget, or process-global state that another file's tests disturb when `cargo test` runs
//! the group's tests as threads of one process.
//!
//! Each line below compiles an existing tests/<file>.rs as a module of this one binary, so
//! the files stay where they are and their contents are unchanged. A test's name gains the
//! file stem as a path prefix (`<stem>::<test>`). `cargo test --test <this target> -- <stem>::`
//! selects every test whose full name contains `<stem>::`, which is that file's tests plus
//! those of any file whose stem ends in this one's.
//!
//! In this group a stem is the tail of another file's stem, so selecting it alone also runs
//! the other file's tests unless they are skipped:
//!   cargo test --test <this target> -- logging_test:: --skip cache_logging_test::
//!
//! Several of the files below declare `mod common;`, so tests/common/common.rs and the
//! fixtures it declares are loaded as a module more than once in this one crate.
//! That is what grouping means, and the included files are deliberately unchanged,
//! so clippy::duplicate_mod is allowed here rather than worked around by editing the
//! 58 test files that declare it.
#![expect(
    clippy::duplicate_mod,
    reason = "several member files declare `mod common;`, so the shared harness is loaded more than once"
)]

#[path = "access_log_host_bucket_test.rs"]
mod access_log_host_bucket_test;
#[path = "bench_metadata_cli_test.rs"]
mod bench_metadata_cli_test;
#[path = "cache_hit_buffer_metrics_test.rs"]
mod cache_hit_buffer_metrics_test;
#[path = "cache_logging_test.rs"]
mod cache_logging_test;
#[path = "cache_lookup_diagnostic_test.rs"]
mod cache_lookup_diagnostic_test;
#[path = "cache_statistics_test.rs"]
mod cache_statistics_test;
#[path = "dashboard_error_handling_unit_test.rs"]
mod dashboard_error_handling_unit_test;
#[path = "dashboard_log_query_param_escape_test.rs"]
mod dashboard_log_query_param_escape_test;
#[path = "dashboard_log_viewer_masking_test.rs"]
mod dashboard_log_viewer_masking_test;
#[path = "dashboard_property_test.rs"]
mod dashboard_property_test;
#[path = "logging_test.rs"]
mod logging_test;
#[path = "metadata_lock_metrics_test.rs"]
mod metadata_lock_metrics_test;
#[path = "metrics_wire_shape_test.rs"]
mod metrics_wire_shape_test;
#[path = "objects_scan_results_test.rs"]
mod objects_scan_results_test;
#[path = "shard_sum_publication_test.rs"]
mod shard_sum_publication_test;
#[path = "test_otlp.rs"]
mod test_otlp;
