//! Configuration backward compatibility, checked mechanically.
//!
//! The upgrade contract (`docs/UPGRADING.md`) is that an existing config file keeps parsing and
//! running after a binary upgrade, with no edits. Three tests hold it for every field rather than
//! a chosen few:
//!
//! - a minimal config (cache directory and the two log directories) parses to exactly
//!   `Config::default()` given the same three paths, compared field by field through
//!   `serde_json::to_value`, so a field added without a default, or with a serde default that
//!   differs from `Config::default()`, fails here by name;
//! - every past release's `config/config.example.yaml`, kept under
//!   `tests/fixtures/config-corpus/`, parses and passes the startup validation the binary runs;
//! - every key path in each corpus file is a `Config` field, an alias, or a key the loader
//!   names as removed, so a key removed without a deprecation warning is noticed;
//! - a section written as `section: {}` parses to the same value `Config::default()` holds, which
//!   exercises each field's own serde default as a minimal config cannot;
//! - every key path in a proxy-config `yaml` block of `docs/*.md` and `README.md` exists in
//!   `Config`. `Config` has no `deny_unknown_fields`, so a misspelt key in a document parses
//!   silently and does nothing; this test is the only thing that notices.
use s3_proxy::config::Config;
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};

fn manifest_dir() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
}

const MINIMAL_CONFIG: &str = r#"
cache:
  cache_dir: "./cache"
logging:
  access_log_dir: "./logs/access"
  app_log_dir: "./logs/app"
"#;

/// `Config::default()` with the three paths the minimal config sets.
fn default_with_minimal_paths() -> Config {
    let mut config = Config::default();
    config.cache.cache_dir = PathBuf::from("./cache");
    config.logging.access_log_dir = PathBuf::from("./logs/access");
    config.logging.app_log_dir = PathBuf::from("./logs/app");
    config
}

/// Field paths where a minimal parse may differ from `Config::default()`, each with its reason.
/// Empty: no field has a default computed at load time.
const ALLOWED_MINIMAL_DIFFERENCES: &[(&str, &str)] = &[];

/// Field paths where `Config::default()` and the field's serde default disagree today. A config
/// file that omits the field gets the serde value, which is the one `docs/CONFIGURATION.md`
/// documents; the proxy started with no config file gets the `Config::default()` value. Each is a
/// defect in `Config::default()`: fix it there, then delete the entry. The test fails while an
/// entry here no longer differs.
const KNOWN_DEFAULT_MISMATCHES: &[&str] = &[
    "connection_pool.idle_timeout.secs",
    "connection_pool.max_idle_per_host",
    "metrics.port",
];

/// Every leaf where `parsed` and `default` differ, as `path: parsed=..., default=...`.
fn differences(path: &str, parsed: &Value, default: &Value, out: &mut Vec<String>) {
    match (parsed, default) {
        (Value::Object(p), Value::Object(d)) => {
            let keys: BTreeSet<&String> = p.keys().chain(d.keys()).collect();
            for key in keys {
                let child = if path.is_empty() {
                    key.clone()
                } else {
                    format!("{path}.{key}")
                };
                match (p.get(key), d.get(key)) {
                    (Some(a), Some(b)) => differences(&child, a, b, out),
                    (a, b) => out.push(format!(
                        "{child}: minimal parse = {}, Config::default() = {}",
                        a.map_or("<absent>".to_string(), Value::to_string),
                        b.map_or("<absent>".to_string(), Value::to_string)
                    )),
                }
            }
        }
        (a, b) if a != b => out.push(format!(
            "{path}: minimal parse = {a}, Config::default() = {b}"
        )),
        _ => {}
    }
}

#[test]
fn a_minimal_config_parses_to_config_default_in_every_field() {
    let parsed: Config = serde_yaml_ng::from_str(MINIMAL_CONFIG).unwrap_or_else(|e| {
        panic!("MINIMAL CONFIG DOES NOT PARSE: {e}. A field without a serde default?")
    });
    let parsed = serde_json::to_value(&parsed).expect("serialize the parsed config");
    let default = serde_json::to_value(default_with_minimal_paths()).expect("serialize default");
    let mut found = Vec::new();
    differences("", &parsed, &default, &mut found);
    let allowed: BTreeSet<&str> = ALLOWED_MINIMAL_DIFFERENCES
        .iter()
        .map(|(p, _)| *p)
        .chain(KNOWN_DEFAULT_MISMATCHES.iter().copied())
        .collect();
    let field = |d: &String| d.split(':').next().unwrap_or("").to_string();
    let unexpected: Vec<&String> = found
        .iter()
        .filter(|d| !allowed.contains(field(d).as_str()))
        .collect();
    let differing: BTreeSet<String> = found.iter().map(field).collect();
    let fixed: Vec<&str> = KNOWN_DEFAULT_MISMATCHES
        .iter()
        .copied()
        .filter(|p| !differing.contains(*p))
        .collect();
    assert!(
        unexpected.is_empty(),
        "A MINIMAL CONFIG DOES NOT PARSE TO Config::default(): {} field(s) differ. An omitted field \
         must take the value Config::default() gives it, or an upgraded fleet changes behaviour \
         without a config edit.\n{}",
        unexpected.len(),
        unexpected
            .iter()
            .map(|s| s.as_str())
            .collect::<Vec<_>>()
            .join("\n")
    );
    assert!(
        fixed.is_empty(),
        "KNOWN_DEFAULT_MISMATCHES lists fields that no longer differ; delete them: {fixed:?}"
    );
}

fn corpus_files() -> Vec<PathBuf> {
    let dir = manifest_dir().join("tests/fixtures/config-corpus");
    let mut files: Vec<PathBuf> = std::fs::read_dir(&dir)
        .unwrap_or_else(|e| panic!("read {}: {e}", dir.display()))
        .map(|e| e.expect("corpus entry").path())
        .filter(|p| p.extension().is_some_and(|x| x == "yaml"))
        .collect();
    files.sort();
    files
}

/// The corpus holds one `config.example.yaml` per release since 2.8.0. Fewer files than that
/// means the directory was not read, not that every config passed.
const MIN_CORPUS_FILES: usize = 20;

#[test]
fn every_past_release_example_config_parses() {
    let files = corpus_files();
    assert!(
        files.len() >= MIN_CORPUS_FILES,
        "CORPUS NOT READ: {} file(s), expected at least {MIN_CORPUS_FILES}",
        files.len()
    );
    let mut failures = Vec::new();
    for file in &files {
        let text = std::fs::read_to_string(file).expect("read corpus file");
        if let Err(e) = serde_yaml_ng::from_str::<Config>(&text) {
            failures.push(format!("{}: {e}", file.display()));
        }
    }
    assert!(
        failures.is_empty(),
        "A PAST RELEASE'S EXAMPLE CONFIG NO LONGER PARSES ({} of {}):\n{}",
        failures.len(),
        files.len(),
        failures.join("\n")
    );
}

/// Run the binary's own startup on `config`, stopping it before any listener exists.
///
/// The cache directory is overridden on the command line to a path under a regular file, so the
/// directory-permission check that follows `Config::load` cannot create it and the process exits.
/// A config that `Config::load` refuses exits earlier with its validation error; one it accepts
/// exits with the cache-directory error. Command-line overrides apply before validation, so the
/// validated config is the file's own apart from `cache.cache_dir`.
fn startup_verdict(config: &Path, blocked_cache_dir: &Path, home: &Path) -> Result<(), String> {
    startup_verdict_with(config, blocked_cache_dir, home, &[], &[])
}
/// [`startup_verdict`] with extra command-line arguments and environment variables.
fn startup_verdict_with(
    config: &Path,
    blocked_cache_dir: &Path,
    home: &Path,
    args: &[&str],
    env: &[(&str, &str)],
) -> Result<(), String> {
    let mut child = Command::new(env!("CARGO_BIN_EXE_s3-proxy"))
        .arg("-c")
        .arg(config)
        .arg("--cache-dir")
        .arg(blocked_cache_dir)
        .args(args)
        .env_clear()
        .env("HOME", home)
        .envs(env.iter().copied())
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn s3-proxy");
    let deadline = Instant::now() + Duration::from_secs(30);
    let status = loop {
        if let Some(status) = child.try_wait().expect("wait for s3-proxy") {
            break status;
        }
        if Instant::now() > deadline {
            let _ = child.kill();
            let _ = child.wait();
            return Err("did not exit within 30s; it may have started listening".to_string());
        }
        std::thread::sleep(Duration::from_millis(20));
    };
    let mut stderr = String::new();
    if let Some(mut pipe) = child.stderr.take() {
        use std::io::Read;
        let _ = pipe.read_to_string(&mut stderr);
    }
    if !status.success() && stderr.contains("Failed to create Cache directory") {
        Ok(())
    } else {
        Err(format!("exit {status}; stderr: {}", stderr.trim()))
    }
}

/// A minimal config (cache directory and log directories only) passes startup validation, and
/// so does 3.0.8's example config, which sets every field of the removed RAM range cache, when
/// the removed `--ram-cache-enabled` flag and `RAM_CACHE_ENABLED` variable are also given.
#[test]
fn a_minimal_config_and_a_3_0_8_config_with_the_removed_ram_switches_pass_startup_validation() {
    let dir = tempfile::tempdir().expect("tempdir");
    let blocker = dir.path().join("not-a-directory");
    std::fs::write(&blocker, b"").expect("create the blocking file");
    let blocked_cache_dir = blocker.join("cache");
    let minimal = dir.path().join("minimal.yaml");
    std::fs::write(&minimal, MINIMAL_CONFIG).expect("write the minimal config");
    assert_eq!(
        startup_verdict(&minimal, &blocked_cache_dir, dir.path()),
        Ok(()),
        "a minimal config must pass startup validation"
    );
    let v308 = manifest_dir().join("tests/fixtures/config-corpus/3.0.8-version-bump.yaml");
    assert_eq!(
        startup_verdict_with(
            &v308,
            &blocked_cache_dir,
            dir.path(),
            &["--ram-cache-enabled"],
            &[("RAM_CACHE_ENABLED", "true")],
        ),
        Ok(()),
        "3.0.8's config with the removed flag and variable must pass startup validation"
    );
}
#[test]
fn every_past_release_example_config_passes_startup_validation() {
    let files = corpus_files();
    assert!(
        files.len() >= MIN_CORPUS_FILES,
        "CORPUS NOT READ: {} file(s), expected at least {MIN_CORPUS_FILES}",
        files.len()
    );
    let dir = tempfile::tempdir().expect("tempdir");
    let blocker = dir.path().join("not-a-directory");
    std::fs::write(&blocker, b"").expect("create the blocking file");
    let blocked_cache_dir = blocker.join("cache");
    let mut failures = Vec::new();
    for file in &files {
        if let Err(e) = startup_verdict(file, &blocked_cache_dir, dir.path()) {
            failures.push(format!("{}: {e}", file.display()));
        }
    }
    assert!(
        failures.is_empty(),
        "A PAST RELEASE'S EXAMPLE CONFIG FAILS STARTUP VALIDATION ({} of {}):\n{}",
        failures.len(),
        files.len(),
        failures.join("\n")
    );
}

/// Every key path in `value`, with `[]` standing for an array element.
fn key_paths(prefix: &str, value: &Value, out: &mut BTreeSet<String>) {
    match value {
        Value::Object(map) => {
            for (key, child) in map {
                let path = if prefix.is_empty() {
                    key.clone()
                } else {
                    format!("{prefix}.{key}")
                };
                out.insert(path.clone());
                key_paths(&path, child, out);
            }
        }
        Value::Array(items) => {
            for item in items {
                key_paths(&format!("{prefix}.[]"), item, out);
            }
        }
        _ => {}
    }
}

/// Every key path in a YAML document, with `[]` standing for a sequence element.
fn yaml_key_paths(prefix: &str, value: &serde_yaml_ng::Value, out: &mut Vec<String>) {
    match value {
        serde_yaml_ng::Value::Mapping(map) => {
            for (key, child) in map {
                let key = match key {
                    serde_yaml_ng::Value::String(s) => s.clone(),
                    other => serde_yaml_ng::to_string(other)
                        .unwrap_or_default()
                        .trim()
                        .to_string(),
                };
                let path = if prefix.is_empty() {
                    key
                } else {
                    format!("{prefix}.{key}")
                };
                out.push(path.clone());
                yaml_key_paths(&path, child, out);
            }
        }
        serde_yaml_ng::Value::Sequence(items) => {
            for item in items {
                yaml_key_paths(&format!("{prefix}.[]"), item, out);
            }
        }
        serde_yaml_ng::Value::Tagged(tagged) => yaml_key_paths(prefix, &tagged.value, out),
        _ => {}
    }
}

/// Documented key paths that parse but do not appear in a serialised `Config`, each with why
/// the document may show it.
const ALLOWED_DOC_KEYS: &[(&str, &str)] = &[
    (
        "compression.content_aware",
        "deprecated alias of a field that is never serialised; the loader warns when it is set",
    ),
    (
        "cache.shared_storage.lock_timeout",
        "accepted alias of cache.shared_storage.lock_acquire_wait_budget",
    ),
];

/// Documented key paths that do not exist in `Config` today, by `file:path`. Each is a
/// documentation defect: the key parses, is ignored, and does nothing. Fix the document, then
/// delete the entry; the test fails while an entry here no longer matches a miss.
const KNOWN_DOC_MISSES: &[&str] = &[];

/// One fenced `yaml` block: the file it is in, the line its fence opens on, and its text.
struct YamlBlock {
    file: String,
    line: usize,
    text: String,
}

fn yaml_blocks(file: &Path, label: &str) -> Vec<YamlBlock> {
    let text = std::fs::read_to_string(file).unwrap_or_else(|e| panic!("read {label}: {e}"));
    let mut blocks = Vec::new();
    let mut open: Option<(usize, String)> = None;
    for (index, line) in text.lines().enumerate() {
        let trimmed = line.trim();
        match &mut open {
            None => {
                if trimmed == "```yaml" || trimmed == "```yml" {
                    open = Some((index + 1, String::new()));
                }
            }
            Some((start, body)) => {
                if trimmed.starts_with("```") {
                    blocks.push(YamlBlock {
                        file: label.to_string(),
                        line: *start,
                        text: std::mem::take(body),
                    });
                    open = None;
                } else {
                    body.push_str(line);
                    body.push('\n');
                }
            }
        }
    }
    blocks
}

/// The directory holding `README.md` and `docs/`: the crate root, or the directory named by
/// `CONFIG_COMPAT_DOCS_ROOT`. The variable exists so a red side can run against a copy with a
/// misspelt key added, never against the working tree's own `docs/`.
fn docs_root() -> PathBuf {
    std::env::var_os("CONFIG_COMPAT_DOCS_ROOT")
        .map(PathBuf::from)
        .unwrap_or_else(manifest_dir)
}

fn documentation_files() -> Vec<(PathBuf, String)> {
    let root = docs_root();
    let mut files = vec![(root.join("README.md"), "README.md".to_string())];
    let mut docs: Vec<PathBuf> = std::fs::read_dir(root.join("docs"))
        .expect("read docs/")
        .map(|e| e.expect("docs entry").path())
        .filter(|p| p.extension().is_some_and(|x| x == "md"))
        .collect();
    docs.sort();
    for path in docs {
        let label = format!(
            "docs/{}",
            path.file_name().expect("file name").to_string_lossy()
        );
        files.push((path, label));
    }
    files
}

#[test]
fn every_documented_config_key_exists() {
    let default = serde_json::to_value(Config::default()).expect("serialize default");
    let top_level: BTreeSet<String> = default
        .as_object()
        .expect("Config serializes to an object")
        .keys()
        .cloned()
        .collect();
    let mut default_paths = BTreeSet::new();
    key_paths("", &default, &mut default_paths);
    let allowed: BTreeSet<&str> = ALLOWED_DOC_KEYS.iter().map(|(p, _)| *p).collect();

    let mut total_blocks = 0usize;
    let mut checked_blocks = 0usize;
    let mut checked_keys = 0usize;
    let mut misses: BTreeMap<String, String> = BTreeMap::new();
    for (path, label) in documentation_files() {
        for block in yaml_blocks(&path, &label) {
            total_blocks += 1;
            let Ok(document) = serde_yaml_ng::from_str::<serde_yaml_ng::Value>(&block.text) else {
                continue; // not YAML at all: a fragment or a template, not a proxy config
            };
            let Some(map) = document.as_mapping() else {
                continue;
            };
            let is_section =
                |k: &serde_yaml_ng::Value| k.as_str().is_some_and(|k| top_level.contains(k));
            let is_proxy_config = map.keys().any(is_section);
            if !is_proxy_config {
                continue; // Docker Compose, systemd, cache rules: not a proxy config
            }
            checked_blocks += 1;
            // A block with one real section and one misspelt or unknown top-level key is a proxy
            // config with a typo, so each top-level key that is no section is a miss.
            for key in map.keys().filter(|k| !is_section(k)) {
                let name = key.as_str().unwrap_or("<non-string key>");
                misses
                    .entry(format!("{}:{name}", block.file))
                    .or_insert_with(|| {
                        format!(
                            "line {}: a top-level key that is not a Config section",
                            block.line
                        )
                    });
            }
            // A map with user-defined keys (endpoint_overrides, upstream_overrides, per-bucket
            // lists) serialises those keys back out, so the block's own parse supplies them.
            let mut known = default_paths.clone();
            match serde_yaml_ng::from_value::<Config>(document.clone()) {
                Ok(parsed) => key_paths(
                    "",
                    &serde_json::to_value(&parsed).expect("serialize the block's config"),
                    &mut known,
                ),
                Err(e) => {
                    misses.insert(
                        format!("{}:{}", block.file, block.line),
                        format!("the block does not parse as a Config: {e}"),
                    );
                    continue;
                }
            }
            let mut documented = Vec::new();
            yaml_key_paths("", &document, &mut documented);
            for key in documented {
                checked_keys += 1;
                if !known.contains(&key) && !allowed.contains(key.as_str()) {
                    misses
                        .entry(format!("{}:{key}", block.file))
                        .or_insert_with(|| format!("line {}", block.line));
                }
            }
        }
    }
    assert!(
        checked_blocks > 0 && checked_keys > 0,
        "NO PROXY CONFIG BLOCK FOUND in docs/*.md or README.md ({checked_blocks} blocks, \
         {checked_keys} keys): the scan is broken, not the docs clean"
    );
    eprintln!(
        "documented config keys: {total_blocks} yaml blocks, {checked_blocks} of them proxy \
         configs, {checked_keys} key paths, {} miss(es)",
        misses.len()
    );
    let known_misses: BTreeSet<&str> = KNOWN_DOC_MISSES.iter().copied().collect();
    let new: Vec<String> = misses
        .iter()
        .filter(|(k, _)| !known_misses.contains(k.as_str()))
        .map(|(k, v)| format!("{k} ({v})"))
        .collect();
    let fixed: Vec<&str> = known_misses
        .iter()
        .filter(|k| !misses.contains_key(**k))
        .copied()
        .collect();
    assert!(
        new.is_empty() && fixed.is_empty(),
        "DOCUMENTED CONFIG KEYS THAT Config DOES NOT HAVE ({checked_blocks} blocks, \
         {checked_keys} keys checked).\nNot in Config:\n{}\nListed in KNOWN_DOC_MISSES but no \
         longer missing (delete the entry):\n{}",
        new.join("\n"),
        fixed.join("\n")
    );
}

/// Key paths the loader names as removed (`REMOVED_CACHE_KEYS`, `REMOVED_SWITCH_KEYS`,
/// `REMOVED_SHARED_STORAGE_KEYS`, `REMOVED_SERVER_KEYS`) or as accepted but inert
/// (`warn_on_inert_cache_keys`) in `src/config.rs`. Those tables are private, so this is a copy:
/// when one gains a key, this list gains it too, or an old config naming it fails the corpus walk
/// below by name.
const NAMED_REMOVED_KEYS: &[&str] = &[
    "cache.ram_cache_enabled",
    "cache.max_ram_cache_size",
    "cache.ram_cache_shard_count",
    "cache.ram_cache_verification_interval",
    "cache.ram_cache_flush_threshold",
    "cache.ram_cache_flush_on_eviction",
    "cache.metadata_cache.stale_handle_max_retries",
    "cache.shared_storage.orphan_reclaim_enabled",
    "cache.shared_storage.eviction_worklist_enabled",
    "cache.shared_storage.max_cached_objects",
    "cache.shared_storage.recovery_max_concurrent",
    "cache.shared_storage.lock_refresh_interval",
    "cache.shared_storage.metadata_lock_timeout_ms",
    "server.https_mode",
    "cache.shared_storage.consolidation_size_threshold",
    "cache.shared_storage.tail_floor_bytes",
];

/// Key paths some past example config sets that `Config` has no field for and the loader does not
/// name: serde ignores them, so an operator who tuned one gets no signal. Each entry is a
/// finding about the loader, not about the corpus. A fix is a warning in `warn_on_removed_cache_keys`
/// and an entry in `NAMED_REMOVED_KEYS`; the test fails while an entry here no longer flags.
const KNOWN_SILENTLY_IGNORED_KEYS: &[&str] = &[
    // Set at its default in the example config of internal 2.8.2 to 2.9.12 (11 builds, never a
    // public release); `src/config.rs` has no field and no removal warning for it.
    "cache.overhead_calibration_interval",
];

#[test]
fn every_corpus_key_is_a_field_an_alias_or_a_named_removal() {
    let files = corpus_files();
    assert!(
        files.len() >= MIN_CORPUS_FILES,
        "CORPUS NOT READ: {} file(s), expected at least {MIN_CORPUS_FILES}",
        files.len()
    );
    let default = serde_json::to_value(Config::default()).expect("serialize default");
    let mut default_paths = BTreeSet::new();
    key_paths("", &default, &mut default_paths);
    let allowed: BTreeSet<&str> = ALLOWED_DOC_KEYS
        .iter()
        .map(|(p, _)| *p)
        .chain(NAMED_REMOVED_KEYS.iter().copied())
        .collect();
    // key path -> the corpus files that set it
    let mut flagged: BTreeMap<String, Vec<String>> = BTreeMap::new();
    let mut checked = 0usize;
    for file in &files {
        let name = file
            .file_name()
            .expect("file name")
            .to_string_lossy()
            .to_string();
        let text = std::fs::read_to_string(file).expect("read corpus file");
        let document: serde_yaml_ng::Value =
            serde_yaml_ng::from_str(&text).unwrap_or_else(|e| panic!("{name}: not YAML: {e}"));
        // Maps with user-defined keys come back out of the file's own parse, as in the docs walk.
        let mut known = default_paths.clone();
        let parsed: Config = serde_yaml_ng::from_value(document.clone())
            .unwrap_or_else(|e| panic!("{name}: does not parse as a Config: {e}"));
        key_paths(
            "",
            &serde_json::to_value(&parsed).expect("serialize the file's config"),
            &mut known,
        );
        let mut documented = Vec::new();
        yaml_key_paths("", &document, &mut documented);
        for key in documented {
            checked += 1;
            if !known.contains(&key) && !allowed.contains(key.as_str()) {
                flagged.entry(key).or_default().push(name.clone());
            }
        }
    }
    assert!(
        checked > 0,
        "NO KEY PATH WALKED: the corpus walk is broken, not the corpus clean"
    );
    for (key, versions) in &flagged {
        eprintln!("corpus flag: {key} in {}", versions.join(", "));
    }
    let listed: BTreeSet<&str> = KNOWN_SILENTLY_IGNORED_KEYS.iter().copied().collect();
    let new: Vec<String> = flagged
        .iter()
        .filter(|(k, _)| !listed.contains(k.as_str()))
        .map(|(k, v)| format!("{k} (set in {})", v.join(", ")))
        .collect();
    let stale: Vec<&str> = listed
        .iter()
        .filter(|k| !flagged.contains_key(**k))
        .copied()
        .collect();
    assert!(
        new.is_empty() && stale.is_empty(),
        "A PAST RELEASE'S EXAMPLE CONFIG SETS A KEY THAT Config SILENTLY IGNORES ({checked} key \
         paths walked in {} files).\nNot a field, alias or named removal:\n{}\nListed in \
         KNOWN_SILENTLY_IGNORED_KEYS but no longer flagged (delete the entry):\n{}",
        files.len(),
        new.join("\n"),
        stale.join("\n")
    );
}

/// A section written as `section: {}`, with the other sections as the minimal config has them,
/// must parse to the value `Config::default()` holds. A minimal config never calls a field's own
/// `#[serde(default = "...")]` function for a section it omits; a section written but empty does.
#[test]
fn an_empty_section_parses_to_the_default_in_every_section() {
    let default = Config::default();
    let default_json = serde_json::to_value(&default).expect("serialize default");
    let sections: Vec<String> = default_json
        .as_object()
        .expect("Config serializes to an object")
        .keys()
        .cloned()
        .collect();
    assert!(sections.len() >= 8, "SECTIONS NOT READ: {sections:?}");
    let allowed: BTreeSet<&str> = ALLOWED_MINIMAL_DIFFERENCES
        .iter()
        .map(|(p, _)| *p)
        .chain(KNOWN_DEFAULT_MISMATCHES.iter().copied())
        .collect();
    let mut failures = Vec::new();
    for section in &sections {
        let mut document: serde_yaml_ng::Value =
            serde_yaml_ng::from_str(MINIMAL_CONFIG).expect("the minimal config is YAML");
        let map = document.as_mapping_mut().expect("a mapping");
        map.insert(
            serde_yaml_ng::Value::String(section.clone()),
            serde_yaml_ng::Value::Mapping(serde_yaml_ng::Mapping::new()),
        );
        let parsed = match serde_yaml_ng::from_value::<Config>(document) {
            Ok(c) => c,
            Err(e) => {
                failures.push(format!("{section}: `{section}: {{}}` does not parse: {e}"));
                continue;
            }
        };
        // The minimal config's three paths apply except where the section under test replaced them.
        let mut expected = default.clone();
        if section != "cache" {
            expected.cache.cache_dir = PathBuf::from("./cache");
        }
        if section != "logging" {
            expected.logging.access_log_dir = PathBuf::from("./logs/access");
            expected.logging.app_log_dir = PathBuf::from("./logs/app");
        }
        let mut found = Vec::new();
        differences(
            "",
            &serde_json::to_value(&parsed).expect("serialize the parse"),
            &serde_json::to_value(&expected).expect("serialize the expectation"),
            &mut found,
        );
        for d in found {
            let field = d.split(':').next().unwrap_or("").to_string();
            if !allowed.contains(field.as_str()) {
                failures.push(format!("`{section}: {{}}`: {d}"));
            }
        }
    }
    assert!(
        failures.is_empty(),
        "A SECTION WRITTEN AS `section: {{}}` DOES NOT PARSE TO Config::default() ({} difference(s)). \
         A field's own serde default disagrees with its struct's Default impl.\n{}",
        failures.len(),
        failures.join("\n")
    );
}

/// Every path of `value` at depth two or more whose value is a nested object: `cache.shared_storage`,
/// `cache.metadata_cache`, and so on. A `Duration` serialises as an object of `secs` and `nanos`
/// but is written in a config as a string, so it is not a section.
fn nested_section_paths(value: &Value, at: &mut Vec<String>, out: &mut Vec<Vec<String>>) {
    let Value::Object(map) = value else { return };
    for (key, child) in map {
        let is_duration = child
            .as_object()
            .is_some_and(|m| m.len() == 2 && m.contains_key("secs") && m.contains_key("nanos"));
        if is_duration {
            continue;
        }
        at.push(key.clone());
        if at.len() >= 2 && child.is_object() {
            out.push(at.clone());
        }
        nested_section_paths(child, at, out);
        at.pop();
    }
}

/// `path: {}` written into `document`, creating the mappings above it that are missing.
fn write_empty_section(document: &mut serde_yaml_ng::Value, path: &[String]) {
    let mut current = document;
    for (i, key) in path.iter().enumerate() {
        let map = current.as_mapping_mut().expect("a mapping");
        let key = serde_yaml_ng::Value::String(key.clone());
        if i + 1 == path.len() {
            map.insert(
                key,
                serde_yaml_ng::Value::Mapping(serde_yaml_ng::Mapping::new()),
            );
            return;
        }
        if !map.contains_key(&key) {
            map.insert(
                key.clone(),
                serde_yaml_ng::Value::Mapping(serde_yaml_ng::Mapping::new()),
            );
        }
        current = map.get_mut(&key).expect("just inserted");
    }
}

/// A nested section written as `section: {}`, such as `cache.shared_storage: {}`, must parse to
/// the value `Config::default()` holds. The test above covers the top-level sections only; a
/// nested struct's own field-level serde defaults are called only when it is written, and a
/// minimal config, or `cache: {}`, takes the parent's `Default` for it instead.
#[test]
fn an_empty_nested_section_parses_to_the_default_in_every_nested_section() {
    let default = default_with_minimal_paths();
    let default_json = serde_json::to_value(&default).expect("serialize default");
    let mut paths = Vec::new();
    nested_section_paths(&default_json, &mut Vec::new(), &mut paths);
    assert!(
        paths.iter().any(|p| p.join(".") == "cache.shared_storage"),
        "NESTED SECTIONS NOT FOUND: {paths:?}"
    );
    let allowed: BTreeSet<&str> = ALLOWED_MINIMAL_DIFFERENCES
        .iter()
        .map(|(p, _)| *p)
        .chain(KNOWN_DEFAULT_MISMATCHES.iter().copied())
        .collect();
    let mut failures = Vec::new();
    for path in &paths {
        let mut document: serde_yaml_ng::Value =
            serde_yaml_ng::from_str(MINIMAL_CONFIG).expect("the minimal config is YAML");
        write_empty_section(&mut document, path);
        let name = path.join(".");
        let parsed = match serde_yaml_ng::from_value::<Config>(document) {
            Ok(c) => c,
            Err(e) => {
                failures.push(format!("{name}: `{name}: {{}}` does not parse: {e}"));
                continue;
            }
        };
        let mut found = Vec::new();
        differences(
            "",
            &serde_json::to_value(&parsed).expect("serialize the parse"),
            &default_json,
            &mut found,
        );
        for d in found {
            let field = d.split(':').next().unwrap_or("").to_string();
            if !allowed.contains(field.as_str()) {
                failures.push(format!("`{name}: {{}}`: {d}"));
            }
        }
    }
    assert!(
        failures.is_empty(),
        "A NESTED SECTION WRITTEN AS `section: {{}}` DOES NOT PARSE TO Config::default() ({} \
         difference(s) over {} nested sections). A field's own serde default disagrees with its \
         struct's Default impl.\n{}",
        failures.len(),
        paths.len(),
        failures.join("\n")
    );
}
