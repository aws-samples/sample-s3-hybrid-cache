//! The GET-miss commit backlog is sized once at startup from the parsed config:
//! min(600, `server.max_concurrent_requests`) slots.
//!
//! Its own target: `HttpProxy::new` sizes the process-wide backlog once, so a proxy built by
//! another file's test in the same process would size it first.
use s3_proxy::config::Config;
use s3_proxy::disk_cache::{
    get_miss_commit_backlog, get_miss_commit_backlog_slots, get_miss_commit_backlog_slots_for,
    GET_MISS_COMMIT_BACKLOG,
};
use s3_proxy::http_proxy::HttpProxy;
use std::net::SocketAddr;
use std::sync::Arc;
/// A proxy started with `max_concurrent_requests: 50` has 50 backlog slots, and the rule gives
/// 600 at the fleet's 1000.
///
/// Red side: the backlog sized at `GET_MISS_COMMIT_BACKLOG` whatever the config (the rule
/// replaced by the constant): the proxy built with 50 reads 600, and the rule reads 600 at 50.
/// Vacuity: the slots are read from the semaphore the fills take (`available_permits` on
/// `get_miss_commit_backlog`), not only from the recorded count, and the backlog must not have
/// been sized before the proxy was built (nothing in this process touches it first).
#[tokio::test]
async fn the_backlog_has_min_600_and_max_concurrent_requests_slots() {
    let dir = tempfile::TempDir::new().expect("tempdir");
    let mut config = Config::default();
    config.cache.cache_dir = dir.path().join("cache");
    config.cache.download_coordination.enabled = false;
    config.server.max_concurrent_requests = 50;
    let addr: SocketAddr = "127.0.0.1:0".parse().unwrap();
    let _proxy = HttpProxy::new(addr, Arc::new(config)).expect("HttpProxy::new");
    let slots = get_miss_commit_backlog_slots();
    let available = get_miss_commit_backlog().available_permits();
    println!("max_concurrent_requests 50: backlog slots {slots}, available {available}");
    assert_eq!(
        (slots, available),
        (50, 50),
        "A PROXY STARTED WITH max_concurrent_requests 50 DOES NOT HAVE 50 BACKLOG SLOTS"
    );
    let at = |n: usize| (n, get_miss_commit_backlog_slots_for(n));
    let rule: Vec<(usize, usize)> = [1, 50, 599, 600, 601, 1000, 4000].map(at).to_vec();
    println!("rule: {rule:?}");
    assert_eq!(
        rule,
        vec![
            (1, 1),
            (50, 50),
            (599, 599),
            (600, 600),
            (601, 600),
            (1000, 600),
            (4000, 600)
        ],
        "THE BACKLOG IS NOT min({GET_MISS_COMMIT_BACKLOG}, max_concurrent_requests)"
    );
}
