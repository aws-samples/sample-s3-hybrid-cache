//! A warning `Config::load` emits reaches the application log.
//!
//! `async_main` loads the configuration before it initialises logging, so a warning emitted
//! during the load has no subscriber unless it is held and replayed. This runs the built binary
//! with a config carrying a removed key and waits for the warning in the application log file.
//! Red side: the replay removed (a lever that skips the replay), which is the earlier ordering.
//!
//! The proxy replays the held warning before it binds any listener, so a port taken between
//! `free_port` and the bind cannot keep the warning from the log. A start that exits without
//! logging it fails with the proxy's status and the tails of its stderr and application log.

use std::path::Path;
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

struct KillOnDrop(Child);

impl Drop for KillOnDrop {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

fn free_port() -> u16 {
    std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port()
}

/// Every file under `dir`, concatenated.
fn read_tree(dir: &Path) -> String {
    let mut text = String::new();
    let Ok(entries) = std::fs::read_dir(dir) else {
        return text;
    };
    for entry in entries.flatten() {
        let path = entry.path();
        if path.is_dir() {
            text.push_str(&read_tree(&path));
        } else if let Ok(content) = std::fs::read_to_string(&path) {
            text.push_str(&content);
        }
    }
    text
}

/// The last `n` characters of `text`.
fn tail(text: &str, n: usize) -> String {
    let skip = text.chars().count().saturating_sub(n);
    text.chars().skip(skip).collect()
}
/// One start of the proxy under `dir` with a config carrying a removed key, on fresh ports,
/// returning once the warning is logged.
fn start_once(dir: &Path) {
    let app_logs = dir.join("app-logs");
    let config_path = dir.join("config.yaml");
    let stderr_path = dir.join("stderr.log");
    let config = format!(
        "server:\n  http_port: {}\n  https_port: {}\n\
         cache:\n  cache_dir: \"{}\"\n  ram_cache_flush_threshold: 0.5\n\
         logging:\n  access_log_dir: \"{}\"\n  app_log_dir: \"{}\"\n  log_level: \"info\"\n\
         health:\n  port: {}\n\
         metrics:\n  port: {}\n\
         dashboard:\n  enabled: false\n",
        free_port(),
        free_port(),
        dir.join("cache").display(),
        dir.join("access-logs").display(),
        app_logs.display(),
        free_port(),
        free_port(),
    );
    std::fs::write(&config_path, config).unwrap();
    let stderr = std::fs::File::create(&stderr_path).unwrap();
    let mut child = KillOnDrop(
        Command::new(env!("CARGO_BIN_EXE_s3-proxy"))
            .arg("-c")
            .arg(&config_path)
            .env_remove("RUST_LOG")
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::from(stderr))
            .spawn()
            .expect("spawn s3-proxy"),
    );
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        let logged = read_tree(&app_logs);
        if logged.contains(WARNING) {
            assert_eq!(
                logged.matches(WARNING).count(),
                1,
                "the warning must be logged once; application log: {logged}"
            );
            return;
        }
        if let Some(status) = child.0.try_wait().unwrap() {
            let logged = read_tree(&app_logs);
            let err = std::fs::read_to_string(&stderr_path).unwrap_or_default();
            let report = format!(
                "PROXY EXITED ({status}) without logging the removed-key warning; stderr tail: \
                 {}; application log tail: {}",
                tail(&err, 2000),
                tail(&logged, 2000)
            );
            panic!("{report}");
        }
        assert!(
            Instant::now() < deadline,
            "STARTUP WARNING NOT IN APPLICATION LOG: no line containing {WARNING:?} within 30s \
             of start; application log ({} bytes): {}",
            logged.len(),
            logged.chars().take(2000).collect::<String>()
        );
        std::thread::sleep(Duration::from_millis(100));
    }
}
const WARNING: &str = "Configuration field 'cache.ram_cache_flush_threshold' has been removed";
#[test]
fn a_removed_config_key_is_warned_in_the_application_log() {
    let dir = tempfile::tempdir().unwrap();
    start_once(dir.path());
}
