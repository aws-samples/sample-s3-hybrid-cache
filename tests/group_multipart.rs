//! Group test binary: multipart. Every tests/*.rs file is either listed below or has a [[test]]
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

#[path = "incomplete_upload_sweep_wiring_test.rs"]
mod incomplete_upload_sweep_wiring_test;
#[path = "mpu_upload_dir_test.rs"]
mod mpu_upload_dir_test;
#[path = "part_number_caching_property_test.rs"]
mod part_number_caching_property_test;
#[path = "select_refusal_test.rs"]
mod select_refusal_test;
#[path = "signed_write_upstream_timeout_test.rs"]
mod signed_write_upstream_timeout_test;
#[path = "write_cut_short_answer_test.rs"]
mod write_cut_short_answer_test;
#[path = "write_response_passthrough_test.rs"]
mod write_response_passthrough_test;
#[path = "write_result_hold_test.rs"]
mod write_result_hold_test;
#[path = "write_result_ordering_test.rs"]
mod write_result_ordering_test;
#[path = "write_unframed_passthrough_test.rs"]
mod write_unframed_passthrough_test;
#[path = "write_unknown_outcome_test.rs"]
mod write_unknown_outcome_test;
#[path = "write_xml_declaration_passthrough_test.rs"]
mod write_xml_declaration_passthrough_test;
