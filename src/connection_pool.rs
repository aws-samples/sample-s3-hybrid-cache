//! Connection Pool Module
//!
//! Manages IP distribution, DNS resolution, and health tracking for S3 endpoints.
//! Actual TCP connection pooling is handled by hyper's built-in pool.

use crate::destination_policy::DestinationPolicy;
use crate::{ProxyError, Result};
use dashmap::DashMap;
use hickory_resolver::config::{ResolveHosts, ResolverConfig, ResolverOpts};
use hickory_resolver::net::runtime::TokioRuntimeProvider;
use hickory_resolver::TokioResolver;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::net::IpAddr;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tracing::{debug, info, warn};

/// Builds the DNS resolver for every resolver site in the proxy. The lookup strategy is set
/// here explicitly, so a change to the resolver library's default cannot change which address
/// family the proxy dials first. The hosts file is never read.
pub fn build_resolver(
    resolver_config: ResolverConfig,
    strategy: crate::config::DnsIpStrategy,
) -> std::result::Result<TokioResolver, hickory_resolver::net::NetError> {
    TokioResolver::builder_with_config(resolver_config, TokioRuntimeProvider::default())
        .with_options(resolver_options(strategy))
        .build()
}

/// The server list behind every upstream name lookup the proxy makes: the connection pool, the
/// HTTP-path destination policy, `CONNECT` and the port-443 SNI passthrough.
///
/// `dns_servers` entries that parse as IP addresses are used, on port 53. An empty list means
/// the Google and Cloudflare public resolvers. An entry that does not parse is skipped with a
/// warning; `Config` validation refuses a non-empty list in which no entry parses.
///
/// OTLP metrics export is the one lookup this does not cover: `reqwest` resolves the collector
/// name through the system resolver (`getaddrinfo`, `/etc/hosts` and `/etc/resolv.conf`).
pub(crate) fn upstream_resolver_config(dns_servers: &[String]) -> ResolverConfig {
    upstream_resolver_config_on(dns_servers, None)
}
/// [`upstream_resolver_config`] with every configured server's connections moved to `port`,
/// so a test can point the resolver at a local stub.
#[cfg(test)]
pub(crate) fn upstream_resolver_config_on_port(
    dns_servers: &[String],
    port: u16,
) -> ResolverConfig {
    upstream_resolver_config_on(dns_servers, Some(port))
}
fn upstream_resolver_config_on(dns_servers: &[String], port: Option<u16>) -> ResolverConfig {
    use hickory_resolver::config::{NameServerConfig, CLOUDFLARE, GOOGLE};
    let mut resolver_config = ResolverConfig::default();
    if dns_servers.is_empty() {
        for ns in GOOGLE.udp_and_tcp().chain(CLOUDFLARE.udp_and_tcp()) {
            resolver_config.add_name_server(ns);
        }
        return resolver_config;
    }
    for dns_server in dns_servers {
        match dns_server.parse::<std::net::IpAddr>() {
            Ok(ip) => {
                let mut ns_config = NameServerConfig::udp_and_tcp(ip);
                if let Some(port) = port {
                    for connection in ns_config.connections.iter_mut() {
                        connection.port = port;
                    }
                }
                resolver_config.add_name_server(ns_config);
            }
            Err(e) => {
                warn!("Invalid DNS server address '{}': {}", dns_server, e);
            }
        }
    }
    resolver_config
}
/// The resolver options `build_resolver` uses.
pub fn resolver_options(strategy: crate::config::DnsIpStrategy) -> ResolverOpts {
    let mut opts = ResolverOpts::default();
    opts.use_hosts_file = ResolveHosts::Never; // bypass /etc/hosts
    opts.ip_strategy = strategy.to_lookup_strategy();
    opts
}

// ---------------------------------------------------------------------------
// EndpointOverrides — shared exact + suffix hostname-to-IP resolution
// ---------------------------------------------------------------------------

/// Parsed endpoint overrides supporting both exact hostname matches and
/// suffix (wildcard) patterns.
///
/// Config keys starting with `*.` are treated as suffix patterns — the `*`
/// is stripped and the remaining suffix (including the leading dot) is
/// matched against the end of the hostname.  All other keys are exact
/// matches.  At resolve time exact wins first, then the longest matching
/// suffix.
///
/// Host names are case-insensitive and may carry a trailing dot (the root label), so keys
/// and looked-up names are both ASCII-lowercased with one trailing dot removed
/// (`normalise_host`). A name listed here therefore never reaches DNS in any spelling.
#[derive(Debug, Clone)]
pub struct EndpointOverrides {
    exact: HashMap<String, Vec<IpAddr>>,
    /// Sorted longest-suffix-first for most-specific-wins semantics.
    suffixes: Vec<(String, Vec<IpAddr>)>,
}

/// The spelling `endpoint_overrides` compares on: ASCII-lowercase, one trailing dot removed.
/// A lone `.` is kept, so the key `*.` stays a suffix of `.` and is not widened to `*`.
pub(crate) fn normalise_host(name: &str) -> std::borrow::Cow<'_, str> {
    let trimmed = match name.strip_suffix('.') {
        Some(rest) if !rest.is_empty() => rest,
        _ => name,
    };
    if trimmed.bytes().any(|b| b.is_ascii_uppercase()) {
        std::borrow::Cow::Owned(trimmed.to_ascii_lowercase())
    } else {
        std::borrow::Cow::Borrowed(trimmed)
    }
}
/// Whether `key` is a suffix key whose suffix, normalised, is nothing but dots (`*.`, `*..`).
/// Such a suffix can only end a name with an empty label, and no host name has one, so the key
/// matches no host. Before 3.1.0's case and trailing-dot matching, `*.` matched every name
/// written with a trailing dot. `*` alone has an empty suffix and is not one of these.
fn is_degenerate_suffix_key(key: &str) -> bool {
    key.strip_prefix('*').is_some_and(|suffix| {
        !suffix.is_empty() && normalise_host(suffix).bytes().all(|b| b == b'.')
    })
}
/// Keys [`warn_degenerate_suffix_key_once`] has logged. Every listener parses the same
/// `endpoint_overrides` map at startup, so without this the WARN would repeat once per parse.
static DEGENERATE_KEYS_WARNED: std::sync::Mutex<Vec<String>> = std::sync::Mutex::new(Vec::new());
fn warn_degenerate_suffix_key_once(key: &str) {
    let mut warned = DEGENERATE_KEYS_WARNED
        .lock()
        .unwrap_or_else(|e| e.into_inner());
    if warned.iter().any(|k| k == key) {
        return;
    }
    warned.push(key.to_string());
    warn!(
        "endpoint_overrides key '{}' matches no host name and is ignored",
        key
    );
}
impl EndpointOverrides {
    /// Parse from the raw config map.
    ///
    /// Two keys that normalise to the same name keep one entry and log one WARN naming both
    /// spellings. The spelling that is already its normalised form wins; failing that, the
    /// lexicographically smaller one. Keys are visited in sorted order, so the winner does
    /// not depend on `HashMap` iteration order.
    ///
    /// A suffix key of dots alone (`*.`) matches no host name: it is not installed, and one
    /// WARN per process names it.
    pub fn from_config(raw: &HashMap<String, Vec<String>>) -> Self {
        let mut exact: HashMap<String, Vec<IpAddr>> = HashMap::new();
        let mut suffix_map: HashMap<String, Vec<IpAddr>> = HashMap::new();
        // Normalised name -> the spelling whose entry is kept, for the duplicate WARN.
        let mut kept_spelling: HashMap<(bool, String), String> = HashMap::new();
        let mut sorted: Vec<(&String, &Vec<String>)> = raw.iter().collect();
        sorted.sort_by(|a, b| a.0.cmp(b.0));

        for (hostname, ip_strings) in sorted {
            if is_degenerate_suffix_key(hostname) {
                warn_degenerate_suffix_key_once(hostname);
                continue;
            }
            let mut ips = Vec::new();
            for ip_str in ip_strings {
                match ip_str.parse::<IpAddr>() {
                    Ok(ip) => ips.push(ip),
                    Err(e) => {
                        warn!(
                            "Invalid IP address '{}' in endpoint_overrides for '{}': {}",
                            ip_str, hostname, e
                        );
                    }
                }
            }
            if ips.is_empty() {
                continue;
            }
            let (is_suffix, name) = match hostname.strip_prefix('*') {
                Some(suffix) => (true, normalise_host(suffix).into_owned()),
                None => (false, normalise_host(hostname).into_owned()),
            };
            let slot = (is_suffix, name.clone());
            if let Some(kept) = kept_spelling.get(&slot) {
                let replace = hostname.as_str()
                    == if is_suffix {
                        format!("*{name}")
                    } else {
                        name.clone()
                    };
                warn!(
                    "endpoint_overrides has two keys for one name ('{}' and '{}'); keeping '{}'",
                    kept,
                    hostname,
                    if replace { hostname } else { kept }
                );
                if !replace {
                    continue;
                }
            }
            kept_spelling.insert(slot, hostname.clone());
            if is_suffix {
                info!("Endpoint suffix override: *{} -> {:?}", name, ips);
                suffix_map.insert(name, ips);
            } else {
                info!("Endpoint override: {} -> {:?}", name, ips);
                exact.insert(name, ips);
            }
        }
        let mut suffixes: Vec<(String, Vec<IpAddr>)> = suffix_map.into_iter().collect();
        suffixes.sort_by(|a, b| b.0.len().cmp(&a.0.len()).then_with(|| a.0.cmp(&b.0)));

        Self { exact, suffixes }
    }

    /// Resolve a hostname against overrides.  Returns `None` if no match. The name is
    /// compared ASCII-lowercased and without one trailing dot.
    pub fn resolve(&self, endpoint: &str) -> Option<&Vec<IpAddr>> {
        let name = normalise_host(endpoint);
        if let Some(ips) = self.exact.get(name.as_ref()) {
            return Some(ips);
        }
        for (suffix, ips) in &self.suffixes {
            if name.ends_with(suffix.as_str()) {
                return Some(ips);
            }
        }
        None
    }

    /// Whether any overrides (exact or suffix) are configured.
    pub fn is_empty(&self) -> bool {
        self.exact.is_empty() && self.suffixes.is_empty()
    }

    /// Number of exact entries (for log messages).
    pub(crate) fn exact_count(&self) -> usize {
        self.exact.len()
    }

    /// Number of suffix entries (for log messages).
    pub(crate) fn suffix_count(&self) -> usize {
        self.suffixes.len()
    }

    /// Iterate over all exact overrides (for distributor seeding / health reporting).
    pub(crate) fn exact_iter(&self) -> impl Iterator<Item = (&String, &Vec<IpAddr>)> {
        self.exact.iter()
    }

    /// Whether `endpoint` has an exact (non-suffix) override entry.
    ///
    /// Exact entries get a distributor at startup; a host matched only by a
    /// suffix entry gets one on first use through `register_endpoint`.
    pub(crate) fn is_exact(&self, endpoint: &str) -> bool {
        self.exact.contains_key(normalise_host(endpoint).as_ref())
    }
}

// ---------------------------------------------------------------------------
// IpDistributor — lock-free round-robin IP selection
// ---------------------------------------------------------------------------

/// Distributes requests across S3 IP addresses using round-robin selection.
///
/// Maintains a set of IP addresses and an atomic counter for lock-free
/// round-robin distribution. Used by `ConnectionPoolManager` to select
/// target IPs for per-IP connection pool separation.
#[derive(Debug)]
pub struct IpDistributor {
    ips: Vec<IpAddr>,
    counter: AtomicUsize,
}

impl IpDistributor {
    /// Create a new IpDistributor with the given set of IP addresses.
    pub fn new(ips: Vec<IpAddr>) -> Self {
        Self {
            ips,
            counter: AtomicUsize::new(0),
        }
    }

    /// Select the next IP address using round-robin distribution.
    ///
    /// Returns `None` if the IP set is empty. Uses `fetch_add` with
    /// `Relaxed` ordering for lock-free atomic increment.
    pub fn select_ip(&self) -> Option<IpAddr> {
        if self.ips.is_empty() {
            return None;
        }
        let index = self.counter.fetch_add(1, Ordering::Relaxed) % self.ips.len();
        Some(self.ips[index])
    }

    /// Replace the IP set with new IPs from a DNS refresh.
    ///
    /// Logs additions and removals at info level. Resets the round-robin
    /// counter to avoid modulo bias when the set size changes.
    pub(crate) fn update_ips(&mut self, new_ips: Vec<IpAddr>, reason: &str) {
        let added: Vec<&IpAddr> = new_ips.iter().filter(|ip| !self.ips.contains(ip)).collect();
        let removed: Vec<&IpAddr> = self.ips.iter().filter(|ip| !new_ips.contains(ip)).collect();

        for ip in &added {
            info!(ip = %ip, reason = %reason, "IP added to distributor");
        }
        for ip in &removed {
            info!(ip = %ip, reason = %reason, "IP removed from distributor");
        }

        self.ips = new_ips;
        self.counter.store(0, Ordering::Relaxed);
    }

    /// Remove a specific IP address from the selection set.
    ///
    /// Only removes the IP from the distributor's selection Vec so new
    /// requests are no longer routed to it. Existing connections to the removed
    /// IP remain in hyper's internal pool and complete naturally.
    pub(crate) fn remove_ip(&mut self, ip: IpAddr, reason: &str) {
        if let Some(pos) = self.ips.iter().position(|&x| x == ip) {
            self.ips.remove(pos);
            info!(ip = %ip, reason = %reason, "IP removed from distributor");
            self.counter.store(0, Ordering::Relaxed);
        }
    }

    /// Re-admit a single IP into the selection set.
    ///
    /// Returns `true` if the IP was added, `false` if it was already present
    /// (making the call idempotent, so a repeated recovery probe cannot produce
    /// a duplicate entry that would skew round-robin weighting toward that IP).
    ///
    /// Used by the recovery-probe path to restore an IP that was excluded by
    /// [`remove_ip`](Self::remove_ip) once a probe confirms it is reachable
    /// again, without waiting for the next DNS refresh.
    pub(crate) fn add_ip(&mut self, ip: IpAddr, reason: &str) -> bool {
        if self.ips.contains(&ip) {
            return false;
        }
        self.ips.push(ip);
        info!(ip = %ip, reason = %reason, "IP added to distributor");
        self.counter.store(0, Ordering::Relaxed);
        true
    }

    /// Return the number of IPs currently in the selection set.
    pub fn ip_count(&self) -> usize {
        self.ips.len()
    }

    /// Return a snapshot of the current IP set for health check reporting.
    pub(crate) fn get_ips(&self) -> Vec<IpAddr> {
        self.ips.clone()
    }

    /// Select the next IP address using round-robin distribution, skipping excluded IPs.
    ///
    /// Returns `None` if the IP set is empty or every IP is in the exclusion list.
    /// Advances the internal counter by 1 regardless of how many IPs are skipped,
    /// so subsequent calls continue round-robin from a fresh position.
    pub(crate) fn select_ip_excluding(&self, exclude: &[IpAddr]) -> Option<IpAddr> {
        if self.ips.is_empty() {
            return None;
        }
        let len = self.ips.len();
        let start = self.counter.fetch_add(1, Ordering::Relaxed) % len;
        // Scan up to `len` positions to find a non-excluded IP
        for offset in 0..len {
            let candidate = self.ips[(start + offset) % len];
            if !exclude.contains(&candidate) {
                return Some(candidate);
            }
        }
        None
    }
}

// ---------------------------------------------------------------------------
// IpHealthTracker — lock-free per-IP failure tracking with recovery
// ---------------------------------------------------------------------------

/// Per-IP health state tracking unhealthy status and cooldown for recovery probing.
#[derive(Debug, Clone)]
struct IpHealthEntry {
    /// Timestamp when the IP was marked unhealthy (threshold reached).
    pub unhealthy_at: Instant,
    /// Current cooldown duration before the IP becomes a probe candidate.
    pub cooldown: Duration,
}

/// Tracks consecutive failures per IP for automatic exclusion from round-robin.
///
/// Uses `DashMap` for lock-free concurrent access. When an IP's consecutive
/// failure count reaches the threshold, the caller should remove it from the
/// `IpDistributor`. Successes reset the counter. DNS refresh does not restore an
/// excluded IP that DNS still returns; it stays out of the distributor until a recovery
/// probe succeeds. An IP that drops out of DNS has its health state forgotten.
///
/// Recovery: once an IP has been marked unhealthy and its cooldown elapses,
/// it becomes a "probe candidate". A successful probe clears the unhealthy state;
/// a failed probe doubles the cooldown (capped at `max_cooldown`).
pub struct IpHealthTracker {
    failures: DashMap<IpAddr, u32>,
    /// Tracks unhealthy IPs with their cooldown state for recovery probing.
    unhealthy: DashMap<IpAddr, IpHealthEntry>,
    threshold: u32,
    /// Initial cooldown before an unhealthy IP becomes a probe candidate.
    initial_cooldown: Duration,
    /// Maximum cooldown duration (caps exponential backoff).
    max_cooldown: Duration,
}

impl IpHealthTracker {
    pub fn new(threshold: u32) -> Self {
        Self {
            failures: DashMap::new(),
            unhealthy: DashMap::new(),
            threshold,
            initial_cooldown: Duration::from_secs(5),
            max_cooldown: Duration::from_secs(300),
        }
    }

    /// Create a new tracker with configurable cooldown parameters.
    pub(crate) fn new_with_cooldown(
        threshold: u32,
        initial_cooldown: Duration,
        max_cooldown: Duration,
    ) -> Self {
        Self {
            failures: DashMap::new(),
            unhealthy: DashMap::new(),
            threshold,
            initial_cooldown,
            max_cooldown,
        }
    }

    /// Record a successful request. Resets failure count and clears unhealthy state for the IP.
    pub fn record_success(&self, ip: &IpAddr) {
        self.failures.remove(ip);
        self.unhealthy.remove(ip);
    }

    /// Record a failed request. Returns `true` if the threshold is reached
    /// and the IP should be excluded from the distributor.
    ///
    /// When the threshold is reached, the IP is also recorded as unhealthy
    /// with the initial cooldown for recovery probing.
    pub fn record_failure(&self, ip: &IpAddr) -> bool {
        self.record_failure_at(ip, Instant::now())
    }

    /// [`record_failure`](Self::record_failure) with an explicit clock reading.
    ///
    /// The public wrapper passes `Instant::now()`. Tests pass a synthetic `now`
    /// so cooldown behaviour is asserted deterministically instead of by sleeping
    /// (a `thread::sleep`-based assertion with a millisecond budget flakes on a
    /// loaded CI runner, where a single scheduler preemption between two adjacent
    /// statements can exceed the budget).
    pub(crate) fn record_failure_at(&self, ip: &IpAddr, now: Instant) -> bool {
        let mut count = self.failures.entry(*ip).or_insert(0);
        *count += 1;
        let threshold_reached = *count >= self.threshold;
        if threshold_reached {
            // Mark as unhealthy with initial cooldown if not already tracked
            self.unhealthy.entry(*ip).or_insert(IpHealthEntry {
                unhealthy_at: now,
                cooldown: self.initial_cooldown,
            });
        }
        threshold_reached
    }

    /// Record a failed probe attempt on an unhealthy IP.
    /// Doubles the cooldown (capped at max_cooldown) and resets the unhealthy_at timestamp.
    pub(crate) fn record_probe_failure(&self, ip: &IpAddr) {
        self.record_probe_failure_at(ip, Instant::now())
    }

    /// [`record_probe_failure`](Self::record_probe_failure) with an explicit clock reading.
    pub(crate) fn record_probe_failure_at(&self, ip: &IpAddr, now: Instant) {
        if let Some(mut entry) = self.unhealthy.get_mut(ip) {
            let new_cooldown = entry.cooldown.saturating_mul(2);
            entry.cooldown = if new_cooldown > self.max_cooldown {
                self.max_cooldown
            } else {
                new_cooldown
            };
            entry.unhealthy_at = now;
        }
    }

    /// Record a successful probe on a formerly unhealthy IP.
    /// Clears the unhealthy state and failure count.
    pub(crate) fn record_probe_success(&self, ip: &IpAddr) {
        self.failures.remove(ip);
        self.unhealthy.remove(ip);
    }

    /// Returns IPs whose cooldown has elapsed and are eligible for probing.
    /// These IPs are still considered unhealthy until a probe succeeds.
    pub(crate) fn get_probe_candidates(&self) -> Vec<IpAddr> {
        self.get_probe_candidates_at(Instant::now())
    }

    /// [`get_probe_candidates`](Self::get_probe_candidates) with an explicit clock reading.
    pub(crate) fn get_probe_candidates_at(&self, now: Instant) -> Vec<IpAddr> {
        self.unhealthy
            .iter()
            .filter_map(|entry| {
                let elapsed = now.duration_since(entry.value().unhealthy_at);
                if elapsed >= entry.value().cooldown {
                    Some(*entry.key())
                } else {
                    None
                }
            })
            .collect()
    }

    /// Check if an IP is currently marked as unhealthy.
    pub(crate) fn is_unhealthy(&self, ip: &IpAddr) -> bool {
        self.unhealthy.contains_key(ip)
    }

    /// Drop all tracked state for a single IP.
    ///
    /// Used when an IP has left DNS entirely: there is nothing left to re-admit,
    /// so retaining its failure count and cooldown would leak map entries and
    /// could mis-attribute a future reappearance of the same address.
    pub(crate) fn forget(&self, ip: &IpAddr) {
        self.failures.remove(ip);
        self.unhealthy.remove(ip);
    }

    /// Snapshot of every IP currently marked unhealthy.
    ///
    /// Unlike [`get_probe_candidates`](Self::get_probe_candidates) this ignores
    /// cooldown state, so callers can reconcile the tracked set against DNS.
    pub(crate) fn tracked_unhealthy_ips(&self) -> Vec<IpAddr> {
        self.unhealthy.iter().map(|e| *e.key()).collect()
    }

    // NOTE: a blanket `clear()` used to exist and was called on every DNS refresh,
    // which wiped every failure count and cooldown each `pool_check_interval`
    // (default 10s) — so the backoff in `record_probe_failure` could never
    // accumulate and an unreachable IP was re-admitted every 10s. Recovery is now
    // driven by probing, and per-IP state is dropped through `forget`, so nothing
    // needs to reset the whole tracker. Reintroduce a blanket reset only with a
    // caller that genuinely needs one.
}

// ---------------------------------------------------------------------------
// ConnectionPoolManager — DNS resolution + IP distribution
// ---------------------------------------------------------------------------

/// Longest one upstream name lookup may run. hickory allows 5 s per attempt and two attempts
/// per name server by default, so a working resolver answers or fails inside this, and one
/// that goes silent cannot hold a request or the refresh task for longer. A named constant
/// rather than a config field: no setting exists for it and none is added.
const NAME_LOOKUP_TIMEOUT: Duration = Duration::from_secs(10);

/// One lookup's result, shared by every caller that joined it.
type LookupOutcome = std::result::Result<Vec<IpAddr>, String>;

/// A seam answer for a name: what the resolver returns, an optional gate that holds the
/// lookup until the test adds a permit, and how many lookups ran.
#[cfg(test)]
#[derive(Clone)]
struct SeamAnswer {
    result: LookupOutcome,
    gate: Option<Arc<tokio::sync::Semaphore>>,
    started: Arc<AtomicUsize>,
}

/// Name resolution for upstream hosts, separate from the pool's state so a caller can clone
/// the handle out of the pool lock and resolve without holding it.
///
/// One lookup runs per name at a time: callers that arrive while it runs wait for its result.
/// A failed lookup is remembered for `connection_pool.dns_refresh_interval`, so a host that
/// does not resolve is not looked up again on every request.
pub struct NameLookup {
    resolver: TokioResolver,
    overrides: EndpointOverrides,
    /// With `server.tls.connect_allowlist` set, the policy every DNS answer is filtered
    /// through. `endpoint_overrides` answers are never filtered.
    dial_policy: Option<Arc<DestinationPolicy>>,
    lookup_timeout: Duration,
    failure_memory: Duration,
    max_remembered_failures: usize,
    /// Names with a live distributor in the pool. A lookup of one is never answered by, and
    /// never recorded in, the failure memory: a registered host keeps the addresses it has.
    registered: std::sync::Mutex<std::collections::HashSet<String>>,
    /// Failed lookups by name: when, and the error message.
    failures: std::sync::Mutex<HashMap<String, (Instant, String)>>,
    /// Lookups running now, by name. The receiver yields the outcome once.
    in_flight:
        std::sync::Mutex<HashMap<String, tokio::sync::watch::Receiver<Option<LookupOutcome>>>>,
    /// Fixed DNS answers keyed by name, standing in for the resolver in tests.
    #[cfg(test)]
    dns_answers: std::sync::Mutex<HashMap<String, SeamAnswer>>,
}

/// Removes a name from `in_flight` when its lookup task ends, however it ends.
struct InFlightEntry {
    lookup: Arc<NameLookup>,
    name: String,
}

impl Drop for InFlightEntry {
    fn drop(&mut self) {
        self.lookup
            .in_flight
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(&self.name);
    }
}

fn message_of(error: ProxyError) -> String {
    match error {
        ProxyError::ConnectionError(message) => message,
        other => other.to_string(),
    }
}

impl NameLookup {
    fn new(
        resolver: TokioResolver,
        overrides: EndpointOverrides,
        failure_memory: Duration,
        max_remembered_failures: usize,
    ) -> Self {
        Self {
            resolver,
            overrides,
            dial_policy: None,
            lookup_timeout: NAME_LOOKUP_TIMEOUT,
            failure_memory,
            max_remembered_failures,
            registered: std::sync::Mutex::new(std::collections::HashSet::new()),
            failures: std::sync::Mutex::new(HashMap::new()),
            in_flight: std::sync::Mutex::new(HashMap::new()),
            #[cfg(test)]
            dns_answers: std::sync::Mutex::new(HashMap::new()),
        }
    }

    /// Resolve `endpoint`: `endpoint_overrides` first, then DNS (bypasses /etc/hosts).
    /// Holds no lock of the pool's.
    pub async fn resolve(self: &Arc<Self>, endpoint: &str) -> Result<Vec<IpAddr>> {
        // Check overrides (exact then suffix)
        if let Some(ips) = self.overrides.resolve(endpoint) {
            // `debug!`, not `info!`: every registered suffix-override host passes
            // through here on each `dns_refresh_interval`, so at INFO this line
            // repeated once per virtual-hosted bucket per refresh. The one INFO line
            // per host is emitted by `register_endpoint` on first registration.
            debug!("Using endpoint override for {}: {:?}", endpoint, ips);
            return Ok(ips.clone());
        }
        if let Some(message) = self.remembered_failure_unless_registered(endpoint) {
            debug!(
                host = %endpoint,
                "Skipping DNS lookup: it failed within dns_refresh_interval"
            );
            return Err(ProxyError::ConnectionError(message));
        }

        let mut receiver = {
            let mut in_flight = self.in_flight.lock().unwrap_or_else(|e| e.into_inner());
            match in_flight.get(endpoint) {
                Some(receiver) => receiver.clone(),
                None => {
                    let (sender, receiver) = tokio::sync::watch::channel(None);
                    in_flight.insert(endpoint.to_string(), receiver.clone());
                    let entry = InFlightEntry {
                        lookup: Arc::clone(self),
                        name: endpoint.to_string(),
                    };
                    // A task, so a caller that goes away does not abandon the lookup
                    // the others are waiting on.
                    tokio::spawn(async move {
                        let outcome = entry
                            .lookup
                            .resolve_uncached(&entry.name)
                            .await
                            .map_err(message_of);
                        entry.lookup.record_outcome(&entry.name, &outcome);
                        let _ = sender.send(Some(outcome));
                    });
                    receiver
                }
            }
        };
        let ended = || {
            ProxyError::ConnectionError(format!(
                "DNS resolution for {} ended without an answer",
                endpoint
            ))
        };
        let outcome = match receiver.wait_for(|outcome| outcome.is_some()).await {
            Ok(outcome) => outcome.clone(),
            Err(_) => None,
        };
        match outcome {
            Some(Ok(ips)) => Ok(ips),
            Some(Err(message)) => Err(ProxyError::ConnectionError(message)),
            None => Err(ended()),
        }
    }

    /// One lookup, bounded by the timeout, then filtered through the destination policy.
    async fn resolve_uncached(&self, endpoint: &str) -> Result<Vec<IpAddr>> {
        debug!("Resolving DNS for endpoint: {}", endpoint);

        let ip_addresses =
            match tokio::time::timeout(self.lookup_timeout, self.lookup_dns(endpoint)).await {
                Ok(answer) => answer?,
                Err(_) => {
                    return Err(ProxyError::ConnectionError(format!(
                        "DNS resolution timed out for {} after {:?}",
                        endpoint, self.lookup_timeout
                    )))
                }
            };

        if ip_addresses.is_empty() {
            return Err(ProxyError::ConnectionError(format!(
                "No IP addresses found for endpoint: {}",
                endpoint
            )));
        }

        let ip_addresses = match &self.dial_policy {
            None => ip_addresses,
            Some(policy) => match policy.classify_ips(endpoint, &ip_addresses) {
                Ok(kept) => {
                    if kept.len() != ip_addresses.len() {
                        debug!(
                            host = %endpoint,
                            answered = ?ip_addresses,
                            kept = ?kept,
                            "Destination policy dropped addresses from the DNS answer"
                        );
                    }
                    kept
                }
                Err(reason) => {
                    warn!(
                        host = %endpoint,
                        reason = %reason,
                        "Destination policy refused every address the name resolved to; no connection will be attempted"
                    );
                    return Err(ProxyError::ConnectionError(format!(
                        "destination policy refused every address resolved for {}: {}",
                        endpoint, reason
                    )));
                }
            },
        };

        info!(
            "Resolved {} to {} IP addresses: {:?}",
            endpoint,
            ip_addresses.len(),
            ip_addresses
        );
        Ok(ip_addresses)
    }

    fn is_registered(&self, name: &str) -> bool {
        self.registered
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .contains(normalise_host(name).as_ref())
    }

    fn mark_registered(&self, name: &str) {
        self.registered
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(normalise_host(name).into_owned());
    }

    /// The remembered failure for `name`, unless the name is registered.
    fn remembered_failure_unless_registered(&self, name: &str) -> Option<String> {
        if self.is_registered(name) {
            return None;
        }
        self.remembered_failure(name)
    }

    fn remembered_failure(&self, name: &str) -> Option<String> {
        let mut failures = self.failures.lock().unwrap_or_else(|e| e.into_inner());
        match failures.get(name) {
            Some((at, message)) if at.elapsed() < self.failure_memory => Some(message.clone()),
            Some(_) => {
                failures.remove(name);
                None
            }
            None => None,
        }
    }

    /// A success clears the name's remembered failure; a failure is remembered, within a
    /// bound on how many names are held.
    fn record_outcome(&self, name: &str, outcome: &LookupOutcome) {
        if outcome.is_err() && self.is_registered(name) {
            return;
        }
        let mut failures = self.failures.lock().unwrap_or_else(|e| e.into_inner());
        match outcome {
            Ok(_) => {
                failures.remove(name);
            }
            Err(message) => {
                if self.failure_memory.is_zero() {
                    return;
                }
                if failures.len() >= self.max_remembered_failures && !failures.contains_key(name) {
                    let memory = self.failure_memory;
                    failures.retain(|_, (at, _)| at.elapsed() < memory);
                    // Still full of unexpired entries: the oldest makes room.
                    while failures.len() >= self.max_remembered_failures {
                        let oldest = failures
                            .iter()
                            .min_by_key(|(_, (at, _))| *at)
                            .map(|(key, _)| key.clone());
                        match oldest {
                            Some(key) => failures.remove(&key),
                            None => return,
                        };
                    }
                }
                failures.insert(name.to_string(), (Instant::now(), message.clone()));
            }
        }
    }

    async fn lookup_dns(&self, endpoint: &str) -> Result<Vec<IpAddr>> {
        #[cfg(test)]
        {
            let seeded = self
                .dns_answers
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .get(endpoint)
                .cloned();
            if let Some(answer) = seeded {
                answer.started.fetch_add(1, Ordering::SeqCst);
                if let Some(gate) = &answer.gate {
                    if let Ok(permit) = gate.acquire().await {
                        permit.forget();
                    }
                }
                return answer.result.map_err(ProxyError::ConnectionError);
            }
        }
        let response = self.resolver.lookup_ip(endpoint).await.map_err(|e| {
            ProxyError::ConnectionError(format!("DNS resolution failed for {}: {}", endpoint, e))
        })?;
        Ok(response.iter().collect())
    }
}

/// Manages DNS resolution and IP distribution for S3 endpoints.
///
/// Actual TCP connection pooling is handled by hyper's built-in pool.
/// This struct provides:
/// - DNS resolution with configurable servers (bypasses /etc/hosts)
/// - Static endpoint overrides for PrivateLink deployments
/// - Per-endpoint IpDistributor for round-robin IP selection
/// - Hostname lookup for TLS SNI when URI authority is rewritten to IP
pub struct ConnectionPoolManager {
    lookup: Arc<NameLookup>,
    default_dns_refresh_interval: Duration,
    dns_refresh_count: u64,
    /// Parsed endpoint overrides (exact + suffix) for PrivateLink etc.
    overrides: EndpointOverrides,
    /// `connection_pool.endpoint_overrides_tls12_only`: offer override-matched hosts TLS 1.2 only.
    endpoint_overrides_tls12_only: bool,
    /// Per-endpoint IP distributors for round-robin request distribution.
    ///
    /// This map, `resolved_ips` and `last_dns_refresh` are keyed by [`normalise_host`] of the
    /// hostname, and every method that takes a hostname normalises it, so the spellings of one
    /// name (letter case, a trailing dot) share one distributor, one registration and one
    /// health exclusion.
    pub ip_distributors: HashMap<String, IpDistributor>,
    /// Resolved IPs per endpoint (for DNS refresh tracking)
    resolved_ips: HashMap<String, Vec<IpAddr>>,
    /// Last DNS refresh time per endpoint
    last_dns_refresh: HashMap<String, std::time::SystemTime>,
    /// Maximum number of registered endpoints (prevents unbounded growth)
    max_registered_endpoints: usize,
}

impl ConnectionPoolManager {
    /// Create a new connection pool manager with configuration
    pub fn new_with_config(config: crate::config::ConnectionPoolConfig) -> Result<Self> {
        let resolver_config = upstream_resolver_config(&config.dns_servers);
        if config.dns_servers.is_empty() {
            info!("DNS resolver initialized with default servers: Google DNS + Cloudflare DNS (bypassing /etc/hosts)");
        } else {
            info!(
                "DNS resolver initialized with custom servers: {:?} (bypassing /etc/hosts)",
                config.dns_servers
            );
        }

        let resolver = build_resolver(resolver_config, config.dns_ip_strategy).map_err(|e| {
            ProxyError::ConnectionError(format!("Failed to build DNS resolver: {}", e))
        })?;

        // Parse endpoint overrides (exact + suffix patterns)
        let overrides = EndpointOverrides::from_config(&config.endpoint_overrides);

        // Eagerly initialize distributors for exact endpoint overrides
        let mut ip_distributors = HashMap::new();
        for (hostname, ips) in overrides.exact_iter() {
            info!(
                endpoint = %hostname,
                ip_count = ips.len(),
                "Initializing IP distributor from endpoint overrides"
            );
            ip_distributors.insert(hostname.clone(), IpDistributor::new(ips.clone()));
        }
        // A host matched only by a suffix (`*.`) entry gets its distributor on
        // first use, because the concrete hostname is not known until request
        // time: `register_endpoint` seeds it, keyed by that hostname, from the
        // suffix entry's IPs (`NameLookup::resolve` consults overrides first).

        Ok(Self {
            lookup: Arc::new(NameLookup::new(
                resolver,
                overrides.clone(),
                config.dns_refresh_interval,
                config.max_registered_endpoints,
            )),
            default_dns_refresh_interval: config.dns_refresh_interval,
            dns_refresh_count: 0,
            overrides,
            endpoint_overrides_tls12_only: config.endpoint_overrides_tls12_only,
            ip_distributors,
            resolved_ips: HashMap::new(),
            last_dns_refresh: HashMap::new(),
            max_registered_endpoints: config.max_registered_endpoints,
        })
    }

    /// Filter every DNS answer through `policy` from here on (see [`NameLookup`]).
    /// Call before the manager is shared.
    pub(crate) fn with_dial_policy(mut self, policy: Option<Arc<DestinationPolicy>>) -> Self {
        Arc::get_mut(&mut self.lookup)
            .expect("the name lookup is not shared before the manager is built")
            .dial_policy = policy;
        self
    }

    /// The shared name-resolution handle. Clone it out under a read guard, drop the guard, and
    /// resolve with the handle, so a slow lookup never holds the pool's lock.
    pub fn lookup(&self) -> Arc<NameLookup> {
        Arc::clone(&self.lookup)
    }

    /// Whether override-matched hosts are limited to TLS 1.2
    /// (`connection_pool.endpoint_overrides_tls12_only`).
    pub(crate) fn endpoint_overrides_tls12_only(&self) -> bool {
        self.endpoint_overrides_tls12_only
    }
    /// Look up an endpoint override — exact match first, then longest-suffix match.
    /// Returns the IPs if found, None otherwise.
    pub fn resolve_override(&self, endpoint: &str) -> Option<&Vec<IpAddr>> {
        self.overrides.resolve(endpoint)
    }

    /// Register an endpoint for DNS-based IP distribution.
    ///
    /// Performs an immediate DNS resolution and seeds the IP distributor.
    /// Subsequent calls to `refresh_dns` will keep the distributor up to date.
    /// No-op if the endpoint is already registered or has an exact
    /// `endpoint_overrides` entry (those are seeded at startup).
    ///
    /// A host matched only by a suffix (`*.`) override IS registered: the
    /// resolve goes through `NameLookup::resolve`, which returns the suffix entry's
    /// IPs, so the host gets a distributor of its own, keyed by the concrete
    /// hostname. Its IPs then sit in `resolved_ips`, which is what lets the
    /// recovery probe map an excluded IP back to this host, and what makes a DNS
    /// refresh rebuild the distributor from the override list minus unhealthy IPs.
    pub async fn register_endpoint(&mut self, endpoint: &str) {
        let Some(lookup) = self.begin_registration(endpoint) else {
            return;
        };
        let result = lookup.resolve(endpoint).await;
        self.finish_registration(endpoint, result);
    }

    /// First half of registration, for a caller that resolves outside the pool's lock:
    /// the lookup handle to resolve `endpoint` with, or `None` when there is nothing to do
    /// (already registered, an exact `endpoint_overrides` entry, or the cap reached).
    pub(crate) fn begin_registration(&self, endpoint: &str) -> Option<Arc<NameLookup>> {
        // Skip if already registered or seeded at startup from an exact override
        if self
            .resolved_ips
            .contains_key(normalise_host(endpoint).as_ref())
            || self.overrides.is_exact(endpoint)
        {
            return None;
        }
        // Cap: prevent unbounded growth of registered endpoints. Suffix-override
        // hosts count against the same cap as DNS hosts, one slot per concrete
        // hostname; a host refused here gets no distributor and its requests
        // connect to the first IP `NameLookup::resolve` returns.
        if self.resolved_ips.len() >= self.max_registered_endpoints {
            warn!(
                endpoint = %endpoint,
                cap = self.max_registered_endpoints,
                "Endpoint registration cap reached; ignoring new endpoint"
            );
            return None;
        }
        Some(Arc::clone(&self.lookup))
    }

    /// Second half of registration: store the lookup's result and seed the distributor.
    /// A failed lookup stores nothing. Registrations of one host that overlap in time
    /// store the result once.
    pub(crate) fn finish_registration(&mut self, endpoint: &str, result: Result<Vec<IpAddr>>) {
        if self
            .resolved_ips
            .contains_key(normalise_host(endpoint).as_ref())
            || self.resolved_ips.len() >= self.max_registered_endpoints
        {
            return;
        }
        match result {
            Ok(ips) => {
                if let Some(override_ips) = self.overrides.resolve(endpoint) {
                    // Logged once per host at INFO; later refreshes log at debug in
                    // `NameLookup::resolve`.
                    info!(
                        endpoint = %endpoint,
                        ips = ?override_ips,
                        "Using endpoint override for suffix-matched host; registering its IP distributor"
                    );
                } else {
                    info!(endpoint = %endpoint, "Registering endpoint for DNS-based IP distribution");
                }
                // `None`: this is a first-time registration, so no health tracker is
                // consulted. For a suffix-override host an IP can already be marked
                // unhealthy by a failure on the hostname path before this ran; it is
                // seeded anyway, removed again by its next failure (`record_failure`
                // returns true at or above the threshold), and held out by the next
                // `refresh_dns`.
                self.apply_resolution(endpoint, ips, None);
            }
            Err(e) => warn!(
                "Initial DNS resolution failed for endpoint {}: {}",
                endpoint, e
            ),
        }
    }

    /// The registered endpoints whose `dns_refresh_interval` has elapsed since their last
    /// resolution.
    pub(crate) fn endpoints_due_for_refresh(&self) -> Vec<String> {
        let now = std::time::SystemTime::now();
        self.resolved_ips
            .keys()
            .filter(|endpoint| {
                self.last_dns_refresh
                    .get(*endpoint)
                    .map(|last| {
                        now.duration_since(*last).unwrap_or(Duration::ZERO)
                            >= self.default_dns_refresh_interval
                    })
                    .unwrap_or(true)
            })
            .cloned()
            .collect()
    }

    /// Refresh DNS for all registered endpoints whose refresh interval has elapsed.
    ///
    /// When `health_tracker` is `Some`, IPs the tracker still considers unhealthy
    /// are held out of the rebuilt distributor so a refresh cannot silently undo a
    /// health exclusion. Pass `None` to rebuild from the raw DNS result (the
    /// pre-recovery behaviour, retained for tests that exercise DNS alone).
    pub async fn refresh_dns(&mut self, health_tracker: Option<&IpHealthTracker>) -> Result<()> {
        for endpoint in self.endpoints_due_for_refresh() {
            if let Err(e) = self.refresh_endpoint_dns(&endpoint, health_tracker).await {
                warn!("Failed to refresh DNS for endpoint {}: {}", endpoint, e);
            }
        }

        Ok(())
    }

    /// Refresh DNS for a specific endpoint and update the IP distributor.
    ///
    /// `resolved_ips` always records the complete DNS result, but the distributor
    /// is rebuilt from the result minus any IP `health_tracker` still considers
    /// unhealthy. Recovery from an exclusion is the recovery probe's job (a probe
    /// success clears the unhealthy state, after which the IP is re-admitted
    /// immediately and by every later refresh); a DNS refresh must not short-circuit
    /// the cooldown, or the exponential backoff can never accumulate.
    ///
    /// Tracker entries for IPs that have vanished from DNS entirely are dropped,
    /// so the unhealthy map cannot grow without bound as S3 rotates addresses.
    pub(crate) async fn refresh_endpoint_dns(
        &mut self,
        endpoint: &str,
        health_tracker: Option<&IpHealthTracker>,
    ) -> Result<()> {
        debug!("Refreshing DNS for endpoint: {}", endpoint);

        let new_ip_addresses = self.lookup.resolve(endpoint).await?;
        self.apply_resolution(endpoint, new_ip_addresses, health_tracker);
        Ok(())
    }

    /// Store a resolution result for `endpoint` and rebuild its distributor from it, as
    /// [`refresh_endpoint_dns`](Self::refresh_endpoint_dns) describes. Does no I/O, so a
    /// caller that resolved outside the pool's lock holds the write guard only for this.
    pub(crate) fn apply_resolution(
        &mut self,
        endpoint: &str,
        new_ip_addresses: Vec<IpAddr>,
        health_tracker: Option<&IpHealthTracker>,
    ) {
        let endpoint = normalise_host(endpoint);
        let endpoint = endpoint.as_ref();
        self.lookup.mark_registered(endpoint);
        self.resolved_ips
            .insert(endpoint.to_string(), new_ip_addresses.clone());
        self.last_dns_refresh
            .insert(endpoint.to_string(), std::time::SystemTime::now());

        self.dns_refresh_count += 1;
        debug!("DNS refresh count: {}", self.dns_refresh_count);

        // Forget tracked IPs that no endpoint resolves to any more, then hold back
        // the ones still under a health exclusion. Pruning is computed against the
        // union of every endpoint's resolved set, not just this endpoint's, so a
        // refresh of one endpoint cannot discard another endpoint's exclusions.
        let distributor_ips = match health_tracker {
            Some(tracker) => {
                // Exact-override IPs never enter `resolved_ips`, but the probe
                // re-admits them through `get_hostname_for_ip`, so their health
                // state must survive a refresh too. Without them in the union, a
                // refresh of any registered endpoint (including a suffix-override
                // host) would forget an excluded exact-override IP, and nothing
                // would ever probe it back into its distributor.
                let all_resolved: std::collections::HashSet<IpAddr> = self
                    .resolved_ips
                    .values()
                    .flatten()
                    .chain(self.overrides.exact_iter().flat_map(|(_, ips)| ips.iter()))
                    .copied()
                    .collect();
                for ip in tracker.tracked_unhealthy_ips() {
                    if !all_resolved.contains(&ip) {
                        debug!(ip = %ip, "Forgetting health state for IP no longer present in DNS");
                        tracker.forget(&ip);
                    }
                }
                let (healthy, excluded): (Vec<IpAddr>, Vec<IpAddr>) = new_ip_addresses
                    .iter()
                    .partition(|ip| !tracker.is_unhealthy(ip));
                if !excluded.is_empty() {
                    info!(
                        endpoint = %endpoint,
                        excluded = ?excluded,
                        "Holding unhealthy IPs out of distributor on DNS refresh (awaiting recovery probe)"
                    );
                }
                healthy
            }
            None => new_ip_addresses.clone(),
        };

        // Rebuild the distributor with the healthy subset of resolved IPs
        if let Some(distributor) = self.ip_distributors.get_mut(endpoint) {
            info!(
                endpoint = %endpoint,
                ip_count = distributor_ips.len(),
                "Updating IP distributor on DNS refresh"
            );
            distributor.update_ips(distributor_ips, "DNS refresh");
        } else {
            info!(
                endpoint = %endpoint,
                ip_count = distributor_ips.len(),
                "Creating IP distributor on DNS refresh"
            );
            self.ip_distributors
                .insert(endpoint.to_string(), IpDistributor::new(distributor_ips));
        }
    }

    /// Get a distributed IP address for the given endpoint using round-robin selection.
    ///
    /// Returns `None` if no distributor exists or the IP set is empty, triggering
    /// fallback to hostname-based resolution.
    pub fn get_distributed_ip(&self, endpoint: &str) -> Option<IpAddr> {
        self.ip_distributors
            .get(normalise_host(endpoint).as_ref())
            .and_then(|d| d.select_ip())
    }

    /// Get up to `n` distinct healthy IPs for the given endpoint.
    ///
    /// Uses `select_ip` for the first pick, then `select_ip_excluding` for each
    /// subsequent pick to ensure distinctness. Returns an empty `Vec` when the
    /// endpoint has no distributor (DNS not yet resolved).
    ///
    /// A result shorter than `n` is **not** an error — the caller handles:
    /// - 2 IPs → pin original and hedge to distinct IPs
    /// - 1 IP → pin both arms to the same IP (separate connections)
    /// - 0 IPs → run both arms unpinned
    pub(crate) fn get_distinct_distributed_ips(&self, host: &str, n: usize) -> Vec<IpAddr> {
        let distributor = match self.ip_distributors.get(normalise_host(host).as_ref()) {
            Some(d) => d,
            None => return Vec::new(),
        };

        let mut result = Vec::with_capacity(n);

        // First pick: normal round-robin
        if let Some(first) = distributor.select_ip() {
            result.push(first);
        } else {
            return result;
        }

        // Subsequent picks: exclude already-selected IPs
        for _ in 1..n {
            if let Some(ip) = distributor.select_ip_excluding(&result) {
                result.push(ip);
            } else {
                break;
            }
        }

        result
    }

    /// Look up the endpoint hostname that owns a given IP address.
    ///
    /// Searches all IP distributors to find which endpoint the IP belongs to.
    /// A request's TLS name and the distributor its failures exclude from come
    /// from the host the request targeted, carried in the rewritten authority,
    /// not from this lookup. It answers for callers with no request host:
    /// `CustomHttpsConnector` when the authority carries no usable name (an
    /// IP-literal `Host` or `upstream_overrides` target), and, through
    /// `get_endpoint_for_ip`, the recovery probe that picks the distributor to
    /// re-admit an IP to.
    ///
    /// Deterministic when more than one endpoint owns the IP:
    ///
    /// 1. An exact `endpoint_overrides` entry wins. An IP listed in both an exact
    ///    and a suffix (`*.`) entry maps to the exact host, whether or not the IP
    ///    is currently in that host's distributor.
    /// 2. Otherwise the lexicographically smallest endpoint whose live
    ///    distributor holds the IP. Every suffix-matched bucket hostname shares
    ///    the suffix entry's IPs, so several distributors hold the same IP;
    ///    `HashMap` iteration order would otherwise decide.
    pub fn get_hostname_for_ip(&self, ip: &IpAddr) -> Option<String> {
        if let Some(endpoint) = self
            .overrides
            .exact_iter()
            .filter(|(_, ips)| ips.contains(ip))
            .map(|(endpoint, _)| endpoint)
            .min()
        {
            return Some(endpoint.clone());
        }
        self.ip_distributors
            .iter()
            .filter(|(_, distributor)| distributor.get_ips().contains(ip))
            .map(|(endpoint, _)| endpoint)
            .min()
            .cloned()
    }

    /// Look up the endpoint key to file a *metric* against for a given IP.
    ///
    /// This is deliberately NOT
    /// [`get_hostname_for_ip`](Self::get_hostname_for_ip), which answers for an
    /// exact `endpoint_overrides` entry or an IP still in a live distributor.
    /// Two properties matter for
    /// a metric key and for nothing else:
    ///
    /// 1. **It must resolve an IP that `remove_ip` has excluded.**
    ///    `get_hostname_for_ip` searches the exact overrides and the live
    ///    distributor sets, so it returns `None` for an excluded IP that no
    ///    exact override lists, and its caller falls back to the
    ///    dotted quad. A creation filed under a dotted quad can never match the
    ///    request side's key, because the request side keys on the signed Host.
    ///    This lookup also consults `resolved_ips`, which retains the full DNS
    ///    result per endpoint and is not touched by `remove_ip`.
    /// 2. **It must be deterministic.** Path-style and virtual-hosted authorities
    ///    for one region resolve to overlapping IP sets, so more than one endpoint
    ///    can own an IP, and `HashMap` iteration order is unspecified. This lookup
    ///    returns the lexicographically smallest matching endpoint across live
    ///    distributors, retained DNS results and exact overrides, so the same IP
    ///    always yields the same key.
    ///
    /// Returns `None` when the IP belongs to no known endpoint at all. The caller
    /// must then record nothing rather than invent a key — see
    /// [`MetricsManager::record_connection_created`](crate::metrics::MetricsManager::record_connection_created).
    pub(crate) fn get_metrics_endpoint_key(&self, ip: &IpAddr) -> Option<String> {
        let mut candidates: Vec<&str> = Vec::new();
        for (endpoint, distributor) in &self.ip_distributors {
            if distributor.get_ips().contains(ip) {
                candidates.push(endpoint);
            }
        }
        for (endpoint, ips) in &self.resolved_ips {
            if ips.contains(ip) {
                candidates.push(endpoint);
            }
        }
        for (endpoint, ips) in self.overrides.exact_iter() {
            if ips.contains(ip) {
                candidates.push(endpoint);
            }
        }
        candidates.into_iter().min().map(|s| s.to_string())
    }

    /// NAMED TEST SEAM. Seed the retained DNS result for an endpoint.
    ///
    /// `resolved_ips` is private and is only ever written by DNS resolution. The
    /// key-coherence test for `connection_keepalive` has to construct an IP that
    /// is excluded from the live distributor but still present in the retained DNS
    /// result — the exact state route 1 of the key divergence needs — and that
    /// state cannot be reached from outside this module without either running DNS
    /// or widening the field's visibility. This seam is the narrower of the two.
    #[cfg(test)]
    pub(crate) fn seed_resolved_ips_for_test(&mut self, endpoint: &str, ips: Vec<IpAddr>) {
        self.resolved_ips
            .insert(normalise_host(endpoint).into_owned(), ips);
    }

    /// NAMED TEST SEAM. Make `NameLookup::resolve` answer `ips` for `name` in place of
    /// a DNS query. `endpoint_overrides` still win, and the destination policy
    /// still filters the answer, as it does a real one.
    #[cfg(test)]
    pub(crate) fn seed_dns_answer_for_test(&self, name: &str, ips: Vec<IpAddr>) {
        self.seam_answer(name, Ok(ips));
    }

    /// NAMED TEST SEAM. Make the lookup of `name` fail.
    #[cfg(test)]
    pub(crate) fn seed_dns_failure_for_test(&self, name: &str) {
        self.seam_answer(
            name,
            Err(format!("DNS resolution failed for {name}: fixture")),
        );
    }

    #[cfg(test)]
    fn seam_answer(&self, name: &str, result: LookupOutcome) {
        let mut answers = self
            .lookup
            .dns_answers
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let entry = answers
            .entry(name.to_string())
            .or_insert_with(|| SeamAnswer {
                result: Ok(Vec::new()),
                gate: None,
                started: Arc::new(AtomicUsize::new(0)),
            });
        entry.result = result;
    }

    /// NAMED TEST SEAM. Hold every lookup of `name` until a permit is added to the returned
    /// semaphore. Seed the name's answer first.
    #[cfg(test)]
    pub(crate) fn gate_dns_lookups_for_test(&self, name: &str) -> Arc<tokio::sync::Semaphore> {
        let gate = Arc::new(tokio::sync::Semaphore::new(0));
        let mut answers = self
            .lookup
            .dns_answers
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        answers.get_mut(name).expect("seed the answer first").gate = Some(Arc::clone(&gate));
        gate
    }

    /// NAMED TEST SEAM. How many lookups of `name` reached the resolver.
    #[cfg(test)]
    pub(crate) fn dns_lookups_started_for_test(&self, name: &str) -> usize {
        let answers = self
            .lookup
            .dns_answers
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        answers
            .get(name)
            .map_or(0, |a| a.started.load(Ordering::SeqCst))
    }

    /// NAMED TEST SEAM. The counter behind `dns_lookups_started_for_test`, for a test that
    /// must read it while the pool is locked.
    #[cfg(test)]
    pub(crate) fn dns_lookups_counter_for_test(&self, name: &str) -> Arc<AtomicUsize> {
        let answers = self
            .lookup
            .dns_answers
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        Arc::clone(&answers.get(name).expect("seed the answer first").started)
    }

    /// NAMED TEST SEAM. Replace the lookup timeout. Call before the manager is shared.
    #[cfg(test)]
    pub(crate) fn with_lookup_timeout_for_test(mut self, timeout: Duration) -> Self {
        Arc::get_mut(&mut self.lookup)
            .expect("the name lookup is not shared before the manager is built")
            .lookup_timeout = timeout;
        self
    }

    /// Look up the endpoint that owns an IP, including IPs currently excluded
    /// from their distributor for health reasons.
    ///
    /// [`get_hostname_for_ip`](Self::get_hostname_for_ip) searches only the live
    /// distributor sets, so it returns `None` for an IP that `remove_ip` has
    /// already excluded — precisely the IP a recovery probe needs to resolve.
    /// This lookup additionally consults `resolved_ips`, which retains the full
    /// DNS result per endpoint and is not touched by `remove_ip`.
    ///
    /// Returns `None` when the IP has disappeared from DNS entirely, which the
    /// probe path treats as "stop tracking this IP" rather than "probe it".
    pub(crate) fn get_endpoint_for_ip(&self, ip: &IpAddr) -> Option<String> {
        if let Some(endpoint) = self.get_hostname_for_ip(ip) {
            return Some(endpoint);
        }
        for (endpoint, ips) in &self.resolved_ips {
            if ips.contains(ip) {
                return Some(endpoint.clone());
            }
        }
        None
    }

    /// Get mutable reference to a distributor for IP exclusion.
    pub(crate) fn get_distributor_mut(&mut self, endpoint: &str) -> Option<&mut IpDistributor> {
        self.ip_distributors
            .get_mut(normalise_host(endpoint).as_ref())
    }

    /// Get per-IP connection distribution statistics for all endpoints with active distributors.
    pub fn get_ip_distribution_stats(&self) -> IpDistributionStats {
        let mut endpoints = Vec::new();

        for (endpoint, distributor) in &self.ip_distributors {
            let distributor_ips = distributor.get_ips();
            let ip_stats: Vec<IpConnectionStats> = distributor_ips
                .iter()
                .map(|ip| IpConnectionStats {
                    ip: ip.to_string(),
                    active_connections: 0,
                    idle_connections: 0,
                })
                .collect();

            endpoints.push(EndpointIpDistributionStats {
                endpoint: endpoint.clone(),
                total_distributor_ips: distributor_ips.len(),
                ips: ip_stats,
            });
        }

        IpDistributionStats { endpoints }
    }

    /// Get DNS refresh count
    pub(crate) fn get_dns_refresh_count(&self) -> u64 {
        self.dns_refresh_count
    }
}

// ---------------------------------------------------------------------------
// Observability types
// ---------------------------------------------------------------------------

/// Per-IP connection count statistics for observability
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct IpConnectionStats {
    pub ip: String,
    pub active_connections: usize,
    pub idle_connections: usize,
}

/// IP distribution statistics for a single endpoint
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct EndpointIpDistributionStats {
    pub endpoint: String,
    pub total_distributor_ips: usize,
    pub ips: Vec<IpConnectionStats>,
}

/// Aggregated IP distribution statistics across all endpoints
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct IpDistributionStats {
    pub endpoints: Vec<EndpointIpDistributionStats>,
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;
    use std::net::{IpAddr, Ipv4Addr};

    fn test_ips(count: u8) -> Vec<IpAddr> {
        (1..=count)
            .map(|i| IpAddr::V4(Ipv4Addr::new(10, 0, 0, i)))
            .collect()
    }

    // --- IpDistributor tests ---

    #[test]
    fn test_select_ip_returns_none_when_empty() {
        let distributor = IpDistributor::new(vec![]);
        assert!(distributor.select_ip().is_none());
    }

    #[test]
    fn test_round_robin_cycles_through_all_ips_in_order() {
        let ips = test_ips(3);
        let distributor = IpDistributor::new(ips.clone());

        assert_eq!(distributor.select_ip(), Some(ips[0]));
        assert_eq!(distributor.select_ip(), Some(ips[1]));
        assert_eq!(distributor.select_ip(), Some(ips[2]));
        assert_eq!(distributor.select_ip(), Some(ips[0]));
    }

    #[test]
    fn test_update_ips_replaces_set_and_resets_counter() {
        let mut distributor = IpDistributor::new(test_ips(3));
        distributor.select_ip();
        distributor.select_ip();

        let new_ips = vec![
            IpAddr::V4(Ipv4Addr::new(192, 168, 1, 1)),
            IpAddr::V4(Ipv4Addr::new(192, 168, 1, 2)),
        ];
        distributor.update_ips(new_ips.clone(), "DNS refresh");

        assert_eq!(distributor.select_ip(), Some(new_ips[0]));
        assert_eq!(distributor.select_ip(), Some(new_ips[1]));
        assert_eq!(distributor.ip_count(), 2);
    }

    #[test]
    fn test_remove_ip_excludes_from_selection() {
        let ips = test_ips(3);
        let mut distributor = IpDistributor::new(ips.clone());

        distributor.remove_ip(ips[1], "health exclusion");
        assert_eq!(distributor.ip_count(), 2);

        let selected: Vec<IpAddr> = (0..4).filter_map(|_| distributor.select_ip()).collect();
        assert_eq!(selected, vec![ips[0], ips[2], ips[0], ips[2]]);
    }

    #[test]
    fn test_remove_ip_nonexistent_is_noop() {
        let ips = test_ips(2);
        let mut distributor = IpDistributor::new(ips.clone());
        let nonexistent = IpAddr::V4(Ipv4Addr::new(99, 99, 99, 99));
        distributor.remove_ip(nonexistent, "health exclusion");
        assert_eq!(distributor.ip_count(), 2);
    }

    #[test]
    fn test_remove_all_ips_then_select_returns_none() {
        let ips = test_ips(2);
        let mut distributor = IpDistributor::new(ips.clone());
        distributor.remove_ip(ips[0], "health exclusion");
        distributor.remove_ip(ips[1], "health exclusion");
        assert!(distributor.select_ip().is_none());
    }

    #[test]
    fn test_single_ip_always_selected() {
        let ip = IpAddr::V4(Ipv4Addr::new(10, 0, 0, 1));
        let distributor = IpDistributor::new(vec![ip]);
        for _ in 0..5 {
            assert_eq!(distributor.select_ip(), Some(ip));
        }
    }

    // --- IpHealthTracker tests ---

    #[test]
    fn test_health_tracker_success_resets_count() {
        let tracker = IpHealthTracker::new(3);
        let ip = IpAddr::V4(Ipv4Addr::new(10, 0, 0, 1));

        tracker.record_failure(&ip);
        tracker.record_failure(&ip);
        tracker.record_success(&ip);
        // After success, count is reset — next failure starts from 1
        assert!(!tracker.record_failure(&ip));
        assert!(!tracker.record_failure(&ip));
        assert!(tracker.record_failure(&ip)); // 3rd failure hits threshold
    }

    #[test]
    fn test_health_tracker_threshold_triggers() {
        let tracker = IpHealthTracker::new(3);
        let ip = IpAddr::V4(Ipv4Addr::new(10, 0, 0, 1));

        assert!(!tracker.record_failure(&ip)); // 1
        assert!(!tracker.record_failure(&ip)); // 2
        assert!(tracker.record_failure(&ip)); // 3 — threshold reached
    }

    #[test]
    fn test_health_tracker_independent_per_ip() {
        let tracker = IpHealthTracker::new(3);
        let ip1 = IpAddr::V4(Ipv4Addr::new(10, 0, 0, 1));
        let ip2 = IpAddr::V4(Ipv4Addr::new(10, 0, 0, 2));

        // Failures are tracked independently per IP
        tracker.record_failure(&ip1);
        tracker.record_failure(&ip2);
        // ip1 has 1 failure, ip2 has 1 failure — neither at threshold (3)
        assert!(!tracker.record_failure(&ip1)); // ip1 now at 2
        assert!(!tracker.record_failure(&ip2)); // ip2 now at 2
        assert!(tracker.record_failure(&ip1)); // ip1 now at 3 — threshold
        assert!(tracker.record_failure(&ip2)); // ip2 now at 3 — threshold
    }

    #[test]
    fn test_health_tracker_marks_unhealthy_at_threshold() {
        let tracker = IpHealthTracker::new(3);
        let ip = IpAddr::V4(Ipv4Addr::new(10, 0, 0, 1));

        assert!(!tracker.is_unhealthy(&ip));
        tracker.record_failure(&ip);
        tracker.record_failure(&ip);
        assert!(!tracker.is_unhealthy(&ip));
        tracker.record_failure(&ip); // threshold reached
        assert!(tracker.is_unhealthy(&ip));
    }

    #[test]
    fn test_health_tracker_probe_candidate_after_cooldown() {
        // Synthetic clock: production-realistic 5s cooldown, advanced explicitly
        // rather than slept through, so the assertion cannot flake under load.
        let tracker =
            IpHealthTracker::new_with_cooldown(3, Duration::from_secs(5), Duration::from_secs(300));
        let ip = IpAddr::V4(Ipv4Addr::new(10, 0, 0, 1));
        let t0 = Instant::now();

        // Hit threshold
        tracker.record_failure_at(&ip, t0);
        tracker.record_failure_at(&ip, t0);
        tracker.record_failure_at(&ip, t0);
        assert!(tracker.is_unhealthy(&ip));

        // Cooldown has elapsed
        let after_cooldown = t0 + Duration::from_secs(5);
        assert!(tracker
            .get_probe_candidates_at(after_cooldown)
            .contains(&ip));
        let candidates = tracker.get_probe_candidates_at(after_cooldown);
        assert!(candidates.contains(&ip));
    }

    #[test]
    fn test_health_tracker_not_probe_candidate_before_cooldown() {
        // Use a long cooldown so it doesn't elapse
        let tracker = IpHealthTracker::new_with_cooldown(
            3,
            Duration::from_secs(300),
            Duration::from_secs(300),
        );
        let ip = IpAddr::V4(Ipv4Addr::new(10, 0, 0, 1));

        tracker.record_failure(&ip);
        tracker.record_failure(&ip);
        tracker.record_failure(&ip);
        assert!(tracker.is_unhealthy(&ip));
        assert!(!tracker.get_probe_candidates().contains(&ip));
        assert!(tracker.get_probe_candidates().is_empty());
    }

    #[test]
    fn test_health_tracker_probe_success_clears_unhealthy() {
        let tracker = IpHealthTracker::new_with_cooldown(
            3,
            Duration::from_millis(1),
            Duration::from_secs(300),
        );
        let ip = IpAddr::V4(Ipv4Addr::new(10, 0, 0, 1));

        // Hit threshold
        tracker.record_failure(&ip);
        tracker.record_failure(&ip);
        tracker.record_failure(&ip);
        assert!(tracker.is_unhealthy(&ip));

        // Probe success clears unhealthy state
        tracker.record_probe_success(&ip);
        assert!(!tracker.is_unhealthy(&ip));
        assert!(!tracker.get_probe_candidates().contains(&ip));
    }

    #[test]
    fn test_health_tracker_probe_failure_doubles_cooldown() {
        // Synthetic clock throughout. The previous sleep-based version budgeted
        // 10ms/20ms windows and asserted the IP was not a probe candidate on the statement
        // immediately after `record_probe_failure`, so a >=20ms scheduler stall
        // between two adjacent statements failed it on the shared CI runner.
        let tracker =
            IpHealthTracker::new_with_cooldown(3, Duration::from_secs(5), Duration::from_secs(300));
        let ip = IpAddr::V4(Ipv4Addr::new(10, 0, 0, 1));
        let t0 = Instant::now();

        // Hit threshold — initial cooldown is 5s
        tracker.record_failure_at(&ip, t0);
        tracker.record_failure_at(&ip, t0);
        tracker.record_failure_at(&ip, t0);

        // Initial cooldown elapsed — eligible for probing
        let t_probe = t0 + Duration::from_secs(5);
        assert!(tracker.get_probe_candidates_at(t_probe).contains(&ip));

        // Probe fails — cooldown doubles to 10s and unhealthy_at re-anchors to t_probe
        tracker.record_probe_failure_at(&ip, t_probe);
        assert_eq!(
            tracker.unhealthy.get(&ip).unwrap().cooldown,
            Duration::from_secs(10),
            "probe failure should double the 5s cooldown"
        );

        // Immediately after the failed probe: not a candidate, cooldown re-anchored
        assert!(!tracker.get_probe_candidates_at(t_probe).contains(&ip));

        // Partway through the doubled cooldown: still not a candidate
        assert!(!tracker
            .get_probe_candidates_at(t_probe + Duration::from_secs(9))
            .contains(&ip));

        // Full doubled cooldown elapsed: candidate again
        assert!(tracker
            .get_probe_candidates_at(t_probe + Duration::from_secs(10))
            .contains(&ip));
    }

    // -----------------------------------------------------------------------
    // Recovery probe: re-admission, endpoint resolution, and DNS-refresh
    // interaction. Before these, the probe API had no production callers and a
    // DNS refresh (every pool_check_interval, default 10s) both re-admitted
    // excluded IPs and cleared all cooldown state, so backoff never accumulated.
    // -----------------------------------------------------------------------

    #[test]
    fn test_add_ip_readmits_and_is_idempotent() {
        let ip_a = IpAddr::V4(Ipv4Addr::new(10, 0, 0, 1));
        let ip_b = IpAddr::V4(Ipv4Addr::new(10, 0, 0, 2));
        let mut dist = IpDistributor::new(vec![ip_a, ip_b]);

        dist.remove_ip(ip_b, "test exclusion");
        assert_eq!(dist.ip_count(), 1);

        assert!(dist.add_ip(ip_b, "recovery probe succeeded"));
        assert_eq!(dist.ip_count(), 2);
        assert!(dist.get_ips().contains(&ip_b));

        // Idempotent: a repeat probe must not duplicate the entry, which would
        // skew round-robin weighting toward the re-admitted IP.
        assert!(!dist.add_ip(ip_b, "recovery probe succeeded"));
        assert_eq!(dist.ip_count(), 2);
    }

    #[test]
    fn test_get_endpoint_for_ip_resolves_health_removed_dns_ip() {
        // The capability the probe path depends on. `get_hostname_for_ip` searches
        // the live distributor sets plus the *exact endpoint_overrides* map, so for
        // a DNS-derived IP it goes blind the moment `remove_ip` excludes it —
        // exactly the IP a probe needs to resolve. Seed the DNS-derived state
        // directly (no network) rather than via endpoint_overrides, because an
        // override-seeded IP stays findable through `exact_iter` and would make
        // this assertion pass for the wrong reason.
        let endpoint = "s3.us-west-2.amazonaws.com";
        let kept = IpAddr::V4(Ipv4Addr::new(10, 0, 1, 100));
        let excluded = IpAddr::V4(Ipv4Addr::new(10, 0, 2, 100));

        let mut manager =
            ConnectionPoolManager::new_with_config(crate::config::ConnectionPoolConfig::default())
                .unwrap();
        manager
            .resolved_ips
            .insert(endpoint.to_string(), vec![kept, excluded]);
        manager.ip_distributors.insert(
            endpoint.to_string(),
            IpDistributor::new(vec![kept, excluded]),
        );

        // While in rotation, both lookups agree
        assert_eq!(
            manager.get_hostname_for_ip(&excluded).as_deref(),
            Some(endpoint)
        );
        assert_eq!(
            manager.get_endpoint_for_ip(&excluded).as_deref(),
            Some(endpoint)
        );

        manager
            .get_distributor_mut(endpoint)
            .unwrap()
            .remove_ip(excluded, "test exclusion");

        // Once excluded, they diverge — which is the whole reason the new lookup exists
        assert_eq!(
            manager.get_hostname_for_ip(&excluded),
            None,
            "live-distributor lookup cannot see a health-excluded DNS IP"
        );
        assert_eq!(
            manager.get_endpoint_for_ip(&excluded).as_deref(),
            Some(endpoint),
            "probe lookup must still resolve an excluded IP via resolved_ips"
        );
    }

    #[test]
    fn test_get_endpoint_for_ip_returns_none_for_unknown_ip() {
        // Drives the probe path's "IP left DNS entirely" branch, which drops the
        // tracked health state instead of probing an address nothing resolves to.
        let manager =
            ConnectionPoolManager::new_with_config(crate::config::ConnectionPoolConfig::default())
                .unwrap();
        assert_eq!(
            manager.get_endpoint_for_ip(&IpAddr::V4(Ipv4Addr::new(203, 0, 113, 9))),
            None
        );
    }

    #[test]
    fn test_dns_refresh_holds_back_unhealthy_ip() {
        let mut overrides = std::collections::HashMap::new();
        overrides.insert(
            "s3.us-west-2.amazonaws.com".to_string(),
            vec!["10.0.1.100".to_string(), "10.0.2.100".to_string()],
        );
        let config = crate::config::ConnectionPoolConfig {
            endpoint_overrides: overrides,
            ..Default::default()
        };
        let mut manager = ConnectionPoolManager::new_with_config(config).unwrap();
        let tracker = IpHealthTracker::new(3);
        let unhealthy = IpAddr::V4(Ipv4Addr::new(10, 0, 2, 100));
        let healthy = IpAddr::V4(Ipv4Addr::new(10, 0, 1, 100));

        tracker.record_failure(&unhealthy);
        tracker.record_failure(&unhealthy);
        assert!(tracker.record_failure(&unhealthy));

        futures::executor::block_on(
            manager.refresh_endpoint_dns("s3.us-west-2.amazonaws.com", Some(&tracker)),
        )
        .unwrap();

        let ips = manager
            .get_distributor_mut("s3.us-west-2.amazonaws.com")
            .unwrap()
            .get_ips();
        assert!(ips.contains(&healthy), "healthy IP stays in rotation");
        assert!(
            !ips.contains(&unhealthy),
            "a DNS refresh must not undo a health exclusion — that is what let the \
             cooldown reset every 10s and prevented backoff from accumulating"
        );
        // The exclusion state itself survives the refresh
        assert!(tracker.is_unhealthy(&unhealthy));
        // And the IP is still resolvable for probing
        assert_eq!(
            manager.get_endpoint_for_ip(&unhealthy).as_deref(),
            Some("s3.us-west-2.amazonaws.com")
        );
    }

    /// Callers that arrive while a lookup of one name runs share its result.
    #[tokio::test]
    async fn concurrent_lookups_of_one_name_share_one_resolution() {
        let host = "shared.example.test";
        let ip: IpAddr = "192.0.2.10".parse().unwrap();
        let pm = ConnectionPoolManager::new_with_config(Default::default()).unwrap();
        pm.seed_dns_answer_for_test(host, vec![ip]);
        let gate = pm.gate_dns_lookups_for_test(host);
        let lookup = pm.lookup();
        let waiters: Vec<_> = (0..4)
            .map(|_| {
                let lookup = Arc::clone(&lookup);
                tokio::spawn(async move { lookup.resolve(host).await })
            })
            .collect();
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert_eq!(pm.dns_lookups_started_for_test(host), 1);

        gate.add_permits(1);

        for waiter in waiters {
            assert_eq!(waiter.await.unwrap().unwrap(), vec![ip]);
        }
        assert_eq!(pm.dns_lookups_started_for_test(host), 1);
    }

    /// A lookup that never answers ends at the timeout, and the failure is remembered.
    #[tokio::test]
    async fn a_lookup_that_never_answers_times_out_and_is_remembered() {
        let host = "silent.example.test";
        let pm = ConnectionPoolManager::new_with_config(Default::default())
            .unwrap()
            .with_lookup_timeout_for_test(Duration::from_millis(100));
        pm.seed_dns_answer_for_test(host, vec!["192.0.2.10".parse().unwrap()]);
        let _held = pm.gate_dns_lookups_for_test(host);

        let first = tokio::time::timeout(Duration::from_secs(5), pm.lookup().resolve(host))
            .await
            .expect("the lookup is bounded");
        match first {
            Err(ProxyError::ConnectionError(message)) => {
                assert!(message.contains("timed out"), "{message}")
            }
            other => panic!("expected a timeout, got {other:?}"),
        }
        assert!(pm.lookup().resolve(host).await.is_err());
        assert_eq!(
            pm.dns_lookups_started_for_test(host),
            1,
            "the second call within dns_refresh_interval must not look the name up again"
        );
    }

    /// A failed background refresh of a registered host keeps its addresses and is not
    /// remembered, so the next per-request lookup of that host runs and succeeds.
    #[tokio::test]
    async fn a_failed_refresh_of_a_registered_host_does_not_fail_later_lookups() {
        let host = "registered.example.test";
        let ip: IpAddr = "192.0.2.10".parse().unwrap();
        let mut pm = ConnectionPoolManager::new_with_config(Default::default()).unwrap();
        pm.seed_dns_answer_for_test(host, vec![ip]);
        pm.register_endpoint(host).await;
        assert_eq!(pm.get_distributed_ip(host), Some(ip));

        pm.seed_dns_failure_for_test(host);
        assert!(pm.refresh_endpoint_dns(host, None).await.is_err());
        assert_eq!(
            pm.get_distributed_ip(host),
            Some(ip),
            "a failed refresh keeps the addresses the host already has"
        );

        pm.seed_dns_answer_for_test(host, vec![ip]);
        assert_eq!(
            pm.lookup().resolve(host).await.unwrap(),
            vec![ip],
            "a per-request lookup of a registered host is not answered by a failed refresh"
        );
    }

    /// A name that fails while the memory is full is still remembered: the oldest entry
    /// makes room.
    #[tokio::test]
    async fn a_full_failure_memory_evicts_its_oldest_entry() {
        let config = crate::config::ConnectionPoolConfig {
            max_registered_endpoints: 2,
            ..Default::default()
        };
        let pm = ConnectionPoolManager::new_with_config(config).unwrap();
        for host in ["a.example.test", "b.example.test", "c.example.test"] {
            pm.seed_dns_failure_for_test(host);
            assert!(pm.lookup().resolve(host).await.is_err());
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        let host = "c.example.test";
        for _ in 0..3 {
            assert!(pm.lookup().resolve(host).await.is_err());
        }
        assert_eq!(
            pm.dns_lookups_started_for_test(host),
            1,
            "the newest failing name is looked up once, not once per request"
        );
    }

    fn allowlist_policy(host: &str) -> Arc<DestinationPolicy> {
        Arc::new(DestinationPolicy::new(
            80,
            Some(vec![host.to_string()]),
            std::collections::HashSet::new(),
        ))
    }

    /// With an allowlist the DNS answer keeps only the addresses the policy accepts.
    #[tokio::test]
    async fn dns_answer_is_filtered_through_the_policy_when_one_is_set() {
        let loopback: IpAddr = "127.0.0.1".parse().unwrap();
        let public: IpAddr = "192.0.2.10".parse().unwrap();
        let pm = ConnectionPoolManager::new_with_config(Default::default())
            .unwrap()
            .with_dial_policy(Some(allowlist_policy("named.example.test")));
        pm.seed_dns_answer_for_test("named.example.test", vec![loopback, public]);

        assert_eq!(
            pm.lookup().resolve("named.example.test").await.unwrap(),
            vec![public]
        );
    }

    /// With no policy the answer is exactly what DNS returned.
    #[tokio::test]
    async fn dns_answer_is_unfiltered_without_a_policy() {
        let loopback: IpAddr = "127.0.0.1".parse().unwrap();
        let public: IpAddr = "192.0.2.10".parse().unwrap();
        let pm = ConnectionPoolManager::new_with_config(Default::default())
            .unwrap()
            .with_dial_policy(None);
        pm.seed_dns_answer_for_test("named.example.test", vec![loopback, public]);

        assert_eq!(
            pm.lookup().resolve("named.example.test").await.unwrap(),
            vec![loopback, public]
        );
    }

    /// When the policy refuses every address the lookup fails and names the policy.
    #[tokio::test]
    async fn dns_answer_the_policy_refuses_entirely_is_a_connection_error() {
        let loopback: IpAddr = "127.0.0.1".parse().unwrap();
        let pm = ConnectionPoolManager::new_with_config(Default::default())
            .unwrap()
            .with_dial_policy(Some(allowlist_policy("named.example.test")));
        pm.seed_dns_answer_for_test("named.example.test", vec![loopback]);

        match pm.lookup().resolve("named.example.test").await {
            Err(ProxyError::ConnectionError(message)) => {
                assert!(message.contains("destination policy"), "{message}")
            }
            other => panic!("expected a ConnectionError, got {other:?}"),
        }
    }

    /// `endpoint_overrides` answers are the documented carve-out: never filtered.
    #[tokio::test]
    async fn endpoint_override_answers_are_not_filtered_by_the_policy() {
        let private: IpAddr = "127.0.0.1".parse().unwrap();
        let mut overrides = std::collections::HashMap::new();
        overrides.insert("pinned.example.test".to_string(), vec![private.to_string()]);
        let config = crate::config::ConnectionPoolConfig {
            endpoint_overrides: overrides,
            ..Default::default()
        };
        let pm = ConnectionPoolManager::new_with_config(config)
            .unwrap()
            .with_dial_policy(Some(allowlist_policy("pinned.example.test")));

        assert_eq!(
            pm.lookup().resolve("pinned.example.test").await.unwrap(),
            vec![private]
        );
    }

    /// The DNS-answer seam stands in for the resolver and never for an override.
    #[tokio::test]
    async fn seeded_dns_answer_replaces_the_resolver_and_overrides_still_win() {
        let loopback: IpAddr = "127.0.0.1".parse().unwrap();
        let public: IpAddr = "192.0.2.10".parse().unwrap();
        let pinned: IpAddr = "198.51.100.7".parse().unwrap();
        let mut overrides = std::collections::HashMap::new();
        overrides.insert("pinned.example.test".to_string(), vec![pinned.to_string()]);
        let config = crate::config::ConnectionPoolConfig {
            endpoint_overrides: overrides,
            ..Default::default()
        };
        let pm = ConnectionPoolManager::new_with_config(config).unwrap();
        pm.seed_dns_answer_for_test("named.example.test", vec![loopback, public]);
        pm.seed_dns_answer_for_test("pinned.example.test", vec![loopback]);

        assert_eq!(
            pm.lookup().resolve("named.example.test").await.unwrap(),
            vec![loopback, public]
        );
        assert_eq!(
            pm.lookup().resolve("pinned.example.test").await.unwrap(),
            vec![pinned]
        );
    }

    /// `connection_pool.dns_refresh_interval` reaches `refresh_dns`'s per-endpoint gate
    /// through `new_with_config`, the constructor `S3Client::new` uses. The background task
    /// ticks every `pool_check_interval`; on each tick an endpoint is re-resolved only once
    /// `dns_refresh_interval` has elapsed since its last resolution. Both sides are asserted:
    /// a zero interval re-resolves on the next tick, an hour-long one does not.
    #[test]
    fn dns_refresh_interval_from_config_gates_refresh_dns() {
        let refreshes_after_one_tick = |interval: Duration| {
            let mut overrides = std::collections::HashMap::new();
            overrides.insert(
                "s3.us-west-2.amazonaws.com".to_string(),
                vec!["10.0.1.100".to_string()],
            );
            let config = crate::config::ConnectionPoolConfig {
                endpoint_overrides: overrides,
                dns_refresh_interval: interval,
                ..Default::default()
            };
            let mut manager = ConnectionPoolManager::new_with_config(config).unwrap();
            futures::executor::block_on(
                manager.refresh_endpoint_dns("s3.us-west-2.amazonaws.com", None),
            )
            .unwrap();
            let before = manager.get_dns_refresh_count();
            futures::executor::block_on(manager.refresh_dns(None)).unwrap();
            manager.get_dns_refresh_count() - before
        };
        assert_eq!(
            refreshes_after_one_tick(Duration::ZERO),
            1,
            "dns_refresh_interval 0s: the tick must re-resolve the endpoint"
        );
        assert_eq!(
            refreshes_after_one_tick(Duration::from_secs(3600)),
            0,
            "dns_refresh_interval 1h: the tick must not re-resolve a just-resolved endpoint"
        );
    }

    #[test]
    fn test_dns_refresh_readmits_after_probe_success_clears_state() {
        let mut overrides = std::collections::HashMap::new();
        overrides.insert(
            "s3.us-west-2.amazonaws.com".to_string(),
            vec!["10.0.1.100".to_string(), "10.0.2.100".to_string()],
        );
        let config = crate::config::ConnectionPoolConfig {
            endpoint_overrides: overrides,
            ..Default::default()
        };
        let mut manager = ConnectionPoolManager::new_with_config(config).unwrap();
        let tracker = IpHealthTracker::new(3);
        let ip = IpAddr::V4(Ipv4Addr::new(10, 0, 2, 100));

        tracker.record_failure(&ip);
        tracker.record_failure(&ip);
        tracker.record_failure(&ip);
        futures::executor::block_on(
            manager.refresh_endpoint_dns("s3.us-west-2.amazonaws.com", Some(&tracker)),
        )
        .unwrap();
        assert!(!manager
            .get_distributor_mut("s3.us-west-2.amazonaws.com")
            .unwrap()
            .get_ips()
            .contains(&ip));

        // A successful probe clears the exclusion; the next refresh is then free
        // to restore the IP (the probe path also re-admits it immediately).
        tracker.record_probe_success(&ip);
        futures::executor::block_on(
            manager.refresh_endpoint_dns("s3.us-west-2.amazonaws.com", Some(&tracker)),
        )
        .unwrap();
        assert!(manager
            .get_distributor_mut("s3.us-west-2.amazonaws.com")
            .unwrap()
            .get_ips()
            .contains(&ip));
    }

    #[test]
    fn test_dns_refresh_forgets_ip_absent_from_dns() {
        let mut overrides = std::collections::HashMap::new();
        overrides.insert(
            "s3.us-west-2.amazonaws.com".to_string(),
            vec!["10.0.1.100".to_string()],
        );
        let config = crate::config::ConnectionPoolConfig {
            endpoint_overrides: overrides,
            ..Default::default()
        };
        let mut manager = ConnectionPoolManager::new_with_config(config).unwrap();
        let tracker = IpHealthTracker::new(3);
        // An IP that no endpoint resolves to — e.g. S3 rotated it away while it
        // was excluded. Left tracked, it would leak a map entry forever.
        let departed = IpAddr::V4(Ipv4Addr::new(203, 0, 113, 9));

        tracker.record_failure(&departed);
        tracker.record_failure(&departed);
        tracker.record_failure(&departed);
        assert!(tracker.is_unhealthy(&departed));

        futures::executor::block_on(
            manager.refresh_endpoint_dns("s3.us-west-2.amazonaws.com", Some(&tracker)),
        )
        .unwrap();

        assert!(
            !tracker.is_unhealthy(&departed),
            "health state for an IP no longer in DNS should be dropped"
        );
        assert!(tracker.tracked_unhealthy_ips().is_empty());
    }

    #[test]
    fn test_dns_refresh_of_one_endpoint_preserves_another_endpoints_exclusion() {
        // Pruning is computed against the union of all resolved sets, so
        // refreshing endpoint A must not discard endpoint B's exclusions.
        let mut overrides = std::collections::HashMap::new();
        overrides.insert("a.example.com".to_string(), vec!["10.0.1.1".to_string()]);
        overrides.insert("b.example.com".to_string(), vec!["10.0.2.1".to_string()]);
        let config = crate::config::ConnectionPoolConfig {
            endpoint_overrides: overrides,
            ..Default::default()
        };
        let mut manager = ConnectionPoolManager::new_with_config(config).unwrap();
        let tracker = IpHealthTracker::new(3);
        let b_ip = IpAddr::V4(Ipv4Addr::new(10, 0, 2, 1));

        // Register both endpoints so resolved_ips knows about b.example.com
        futures::executor::block_on(manager.refresh_endpoint_dns("a.example.com", None)).unwrap();
        futures::executor::block_on(manager.refresh_endpoint_dns("b.example.com", None)).unwrap();

        tracker.record_failure(&b_ip);
        tracker.record_failure(&b_ip);
        tracker.record_failure(&b_ip);

        futures::executor::block_on(manager.refresh_endpoint_dns("a.example.com", Some(&tracker)))
            .unwrap();

        assert!(
            tracker.is_unhealthy(&b_ip),
            "refreshing a.example.com must not prune b.example.com's exclusion"
        );
    }

    #[test]
    fn test_health_tracker_forget_drops_all_state() {
        let tracker = IpHealthTracker::new(3);
        let ip = IpAddr::V4(Ipv4Addr::new(10, 0, 0, 1));

        tracker.record_failure(&ip);
        tracker.record_failure(&ip);
        tracker.record_failure(&ip);
        assert!(tracker.is_unhealthy(&ip));
        assert_eq!(tracker.tracked_unhealthy_ips(), vec![ip]);

        tracker.forget(&ip);
        assert!(!tracker.is_unhealthy(&ip));
        assert!(tracker.tracked_unhealthy_ips().is_empty());
        // Failure count dropped too, so the IP starts from zero if it returns
        assert!(!tracker.record_failure(&ip));
    }

    #[test]
    fn test_tracked_unhealthy_ips_ignores_cooldown_unlike_probe_candidates() {
        let tracker = IpHealthTracker::new_with_cooldown(
            3,
            Duration::from_secs(300),
            Duration::from_secs(300),
        );
        let ip = IpAddr::V4(Ipv4Addr::new(10, 0, 0, 1));

        tracker.record_failure(&ip);
        tracker.record_failure(&ip);
        tracker.record_failure(&ip);

        assert_eq!(tracker.tracked_unhealthy_ips(), vec![ip]);
        assert!(
            tracker.get_probe_candidates().is_empty(),
            "cooldown has not elapsed, so it is tracked but not yet probeable"
        );
    }

    #[test]
    fn test_health_tracker_probe_failure_caps_at_max_cooldown() {
        let tracker = IpHealthTracker::new_with_cooldown(
            3,
            Duration::from_secs(200),
            Duration::from_secs(300), // max 5 min
        );
        let ip = IpAddr::V4(Ipv4Addr::new(10, 0, 0, 1));

        // Hit threshold
        tracker.record_failure(&ip);
        tracker.record_failure(&ip);
        tracker.record_failure(&ip);

        // Probe failure: 200s * 2 = 400s, but capped at 300s
        tracker.record_probe_failure(&ip);

        // Verify cooldown is capped
        let entry = tracker.unhealthy.get(&ip).unwrap();
        assert_eq!(entry.cooldown, Duration::from_secs(300));
    }

    #[test]
    fn test_health_tracker_success_clears_unhealthy_state() {
        let tracker = IpHealthTracker::new(3);
        let ip = IpAddr::V4(Ipv4Addr::new(10, 0, 0, 1));

        // Hit threshold
        tracker.record_failure(&ip);
        tracker.record_failure(&ip);
        tracker.record_failure(&ip);
        assert!(tracker.is_unhealthy(&ip));

        // Regular success also clears unhealthy state
        tracker.record_success(&ip);
        assert!(!tracker.is_unhealthy(&ip));
    }

    // --- ConnectionPoolManager tests ---

    #[test]
    fn test_endpoint_overrides_used_for_distribution() {
        let mut overrides = std::collections::HashMap::new();
        overrides.insert(
            "s3.us-west-2.amazonaws.com".to_string(),
            vec!["10.0.1.100".to_string(), "10.0.2.100".to_string()],
        );

        let config = crate::config::ConnectionPoolConfig {
            endpoint_overrides: overrides,
            ..Default::default()
        };

        let manager = ConnectionPoolManager::new_with_config(config).unwrap();

        let expected_ips = [
            IpAddr::V4(Ipv4Addr::new(10, 0, 1, 100)),
            IpAddr::V4(Ipv4Addr::new(10, 0, 2, 100)),
        ];

        // Eagerly initialized — no lazy init needed
        let ip1 = manager.get_distributed_ip("s3.us-west-2.amazonaws.com");
        let ip2 = manager.get_distributed_ip("s3.us-west-2.amazonaws.com");
        let ip3 = manager.get_distributed_ip("s3.us-west-2.amazonaws.com");

        assert_eq!(ip1, Some(expected_ips[0]));
        assert_eq!(ip2, Some(expected_ips[1]));
        assert_eq!(ip3, Some(expected_ips[0]));
    }

    #[test]
    fn test_get_distributed_ip_returns_none_no_distributor() {
        let config = crate::config::ConnectionPoolConfig::default();
        let manager = ConnectionPoolManager::new_with_config(config).unwrap();
        assert_eq!(
            manager.get_distributed_ip("s3.eu-west-1.amazonaws.com"),
            None
        );
    }

    #[test]
    fn test_startup_before_dns_resolution_falls_back_to_hostname() {
        let config = crate::config::ConnectionPoolConfig {
            ip_distribution_enabled: true,
            ..crate::config::ConnectionPoolConfig::default()
        };
        let manager = ConnectionPoolManager::new_with_config(config).unwrap();

        assert_eq!(
            manager.get_distributed_ip("s3.eu-west-1.amazonaws.com"),
            None
        );
        assert_eq!(
            manager.get_distributed_ip("s3.us-east-1.amazonaws.com"),
            None
        );
    }

    #[test]
    fn test_get_hostname_for_ip_returns_endpoint_from_distributor() {
        let config = crate::config::ConnectionPoolConfig::default();
        let mut manager = ConnectionPoolManager::new_with_config(config).unwrap();

        let ips = vec![
            IpAddr::V4(Ipv4Addr::new(52, 92, 17, 224)),
            IpAddr::V4(Ipv4Addr::new(52, 92, 17, 225)),
        ];
        let endpoint = "s3.eu-west-1.amazonaws.com";
        manager
            .ip_distributors
            .insert(endpoint.to_string(), IpDistributor::new(ips.clone()));

        assert_eq!(
            manager.get_hostname_for_ip(&ips[0]),
            Some(endpoint.to_string())
        );
        assert_eq!(
            manager.get_hostname_for_ip(&ips[1]),
            Some(endpoint.to_string())
        );
    }

    #[test]
    fn test_get_hostname_for_ip_returns_endpoint_from_overrides() {
        let mut overrides = std::collections::HashMap::new();
        overrides.insert(
            "s3.us-east-1.amazonaws.com".to_string(),
            vec!["10.0.1.50".to_string(), "10.0.1.51".to_string()],
        );

        let config = crate::config::ConnectionPoolConfig {
            endpoint_overrides: overrides,
            ..Default::default()
        };

        let manager = ConnectionPoolManager::new_with_config(config).unwrap();
        let ip = IpAddr::V4(Ipv4Addr::new(10, 0, 1, 50));
        assert_eq!(
            manager.get_hostname_for_ip(&ip),
            Some("s3.us-east-1.amazonaws.com".to_string())
        );
    }

    #[test]
    fn test_get_hostname_for_ip_returns_none_when_not_found() {
        let config = crate::config::ConnectionPoolConfig::default();
        let manager = ConnectionPoolManager::new_with_config(config).unwrap();
        let unknown_ip = IpAddr::V4(Ipv4Addr::new(99, 99, 99, 99));
        assert_eq!(manager.get_hostname_for_ip(&unknown_ip), None);
    }

    #[test]
    fn test_get_ip_distribution_stats_returns_correct_per_ip_counts() {
        let mut overrides = std::collections::HashMap::new();
        overrides.insert(
            "s3.eu-west-1.amazonaws.com".to_string(),
            vec![
                "10.0.0.1".to_string(),
                "10.0.0.2".to_string(),
                "10.0.0.3".to_string(),
            ],
        );

        let config = crate::config::ConnectionPoolConfig {
            endpoint_overrides: overrides,
            ..Default::default()
        };

        let manager = ConnectionPoolManager::new_with_config(config).unwrap();
        let stats = manager.get_ip_distribution_stats();

        assert_eq!(stats.endpoints.len(), 1);
        let ep = &stats.endpoints[0];
        assert_eq!(ep.endpoint, "s3.eu-west-1.amazonaws.com");
        assert_eq!(ep.total_distributor_ips, 3);
        assert_eq!(ep.ips.len(), 3);
    }

    #[test]
    fn test_get_ip_distribution_stats_empty_when_no_distributors() {
        let config = crate::config::ConnectionPoolConfig::default();
        let manager = ConnectionPoolManager::new_with_config(config).unwrap();
        let stats = manager.get_ip_distribution_stats();
        assert!(stats.endpoints.is_empty());
    }

    #[test]
    fn test_get_distributed_ip_returns_none_when_distributor_has_zero_ips() {
        let config = crate::config::ConnectionPoolConfig {
            ip_distribution_enabled: true,
            ..crate::config::ConnectionPoolConfig::default()
        };
        let mut manager = ConnectionPoolManager::new_with_config(config).unwrap();

        let ips = vec![
            IpAddr::V4(Ipv4Addr::new(52, 92, 17, 1)),
            IpAddr::V4(Ipv4Addr::new(52, 92, 17, 2)),
        ];
        let endpoint = "s3.eu-west-1.amazonaws.com";
        manager
            .ip_distributors
            .insert(endpoint.to_string(), IpDistributor::new(ips.clone()));

        assert!(manager.get_distributed_ip(endpoint).is_some());

        let distributor = manager.ip_distributors.get_mut(endpoint).unwrap();
        distributor.remove_ip(ips[0], "health exclusion");
        distributor.remove_ip(ips[1], "health exclusion");

        assert_eq!(manager.get_distributed_ip(endpoint), None);
    }

    // --- EndpointOverrides tests ---

    #[test]
    fn test_endpoint_overrides_exact_match() {
        let mut raw = HashMap::new();
        raw.insert(
            "s3.us-west-2.amazonaws.com".to_string(),
            vec!["10.0.1.100".to_string()],
        );
        let eo = EndpointOverrides::from_config(&raw);
        assert!(eo.resolve("s3.us-west-2.amazonaws.com").is_some());
        assert!(eo.resolve("other.s3.us-west-2.amazonaws.com").is_none());
    }

    #[test]
    fn test_endpoint_overrides_suffix_match() {
        let mut raw = HashMap::new();
        raw.insert(
            "*.s3.us-west-2.amazonaws.com".to_string(),
            vec!["10.0.1.100".to_string()],
        );
        let eo = EndpointOverrides::from_config(&raw);
        // Suffix should match any subdomain
        assert!(eo.resolve("mybucket.s3.us-west-2.amazonaws.com").is_some());
        assert!(eo.resolve("other.s3.us-west-2.amazonaws.com").is_some());
        // Bare apex should also match (ends with ".s3.us-west-2.amazonaws.com")
        // But "s3.us-west-2.amazonaws.com" itself does NOT end with ".s3.us-west-2..."
        assert!(eo.resolve("s3.us-west-2.amazonaws.com").is_none());
    }

    #[test]
    fn test_endpoint_overrides_exact_wins_over_suffix() {
        let mut raw = HashMap::new();
        raw.insert(
            "*.s3.us-west-2.amazonaws.com".to_string(),
            vec!["10.0.1.100".to_string()],
        );
        raw.insert(
            "special.s3.us-west-2.amazonaws.com".to_string(),
            vec!["10.0.2.200".to_string()],
        );
        let eo = EndpointOverrides::from_config(&raw);
        // Exact match should return the exact IP
        let exact_ips = eo.resolve("special.s3.us-west-2.amazonaws.com").unwrap();
        assert_eq!(exact_ips[0], IpAddr::V4(Ipv4Addr::new(10, 0, 2, 200)));
        // Other subdomains hit the suffix
        let suffix_ips = eo.resolve("other.s3.us-west-2.amazonaws.com").unwrap();
        assert_eq!(suffix_ips[0], IpAddr::V4(Ipv4Addr::new(10, 0, 1, 100)));
    }

    #[test]
    fn test_endpoint_overrides_longest_suffix_wins() {
        let mut raw = HashMap::new();
        raw.insert("*.amazonaws.com".to_string(), vec!["10.0.0.1".to_string()]);
        raw.insert(
            "*.accesspoint.s3-global.amazonaws.com".to_string(),
            vec!["10.0.0.2".to_string()],
        );
        let eo = EndpointOverrides::from_config(&raw);
        // MRAP hostname should match the more specific suffix
        let ips = eo
            .resolve("myalias.mrap.accesspoint.s3-global.amazonaws.com")
            .unwrap();
        assert_eq!(ips[0], IpAddr::V4(Ipv4Addr::new(10, 0, 0, 2)));
        // Regular S3 hostname matches the shorter suffix
        let ips2 = eo.resolve("mybucket.s3.us-west-2.amazonaws.com").unwrap();
        assert_eq!(ips2[0], IpAddr::V4(Ipv4Addr::new(10, 0, 0, 1)));
    }

    #[test]
    fn test_endpoint_overrides_is_empty() {
        let eo = EndpointOverrides::from_config(&HashMap::new());
        assert!(eo.is_empty());

        let mut raw = HashMap::new();
        raw.insert(
            "*.s3.us-west-2.amazonaws.com".to_string(),
            vec!["10.0.0.1".to_string()],
        );
        let eo2 = EndpointOverrides::from_config(&raw);
        assert!(!eo2.is_empty());
    }

    fn mixed_case_overrides() -> EndpointOverrides {
        let mut raw = HashMap::new();
        raw.insert(
            "s3.us-west-2.amazonaws.com".to_string(),
            vec!["10.0.1.100".to_string()],
        );
        raw.insert(
            "*.accesspoint.s3-global.amazonaws.com".to_string(),
            vec!["10.0.1.101".to_string()],
        );
        EndpointOverrides::from_config(&raw)
    }
    /// RED SIDE (defect: case-sensitive `HashMap` lookup and `ends_with`): the four case and
    /// trailing-dot spellings miss on the base. The two `None` cases and the lower-case
    /// control pass on the base, so the test cannot be vacuous on the host it names.
    #[test]
    fn endpoint_overrides_ignore_case_and_a_trailing_dot() {
        let eo = mixed_case_overrides();
        let exact: Vec<IpAddr> = vec!["10.0.1.100".parse().unwrap()];
        let suffix: Vec<IpAddr> = vec!["10.0.1.101".parse().unwrap()];
        assert_eq!(eo.resolve("s3.us-west-2.amazonaws.com"), Some(&exact));
        assert_eq!(eo.resolve("S3.US-West-2.AmazonAWS.com"), Some(&exact));
        assert_eq!(eo.resolve("s3.us-west-2.amazonaws.com."), Some(&exact));
        assert_eq!(
            eo.resolve("X.MRAP.AccessPoint.S3-Global.AmazonAWS.com"),
            Some(&suffix)
        );
        assert_eq!(
            eo.resolve("x.mrap.accesspoint.s3-global.amazonaws.com."),
            Some(&suffix)
        );
        assert!(eo.resolve("s3.us-east-1.amazonaws.com").is_none());
        assert!(eo
            .resolve("x.accesspoint.s3-global.amazonaws.com.evil.test")
            .is_none());
        assert!(eo.resolve("accesspoint.s3-global.amazonaws.com").is_none());
    }
    /// RED SIDE (defect: keys stored as written): an upper-case key matches a lower-case
    /// request host. The lower-case request on a lower-case key is the base's own case.
    #[test]
    fn an_upper_case_key_matches_a_lower_case_host() {
        let mut raw = HashMap::new();
        raw.insert("S3.Example.TEST.".to_string(), vec!["10.0.1.9".to_string()]);
        raw.insert("*.Mrap.TEST".to_string(), vec!["10.0.1.10".to_string()]);
        let eo = EndpointOverrides::from_config(&raw);
        assert!(eo.resolve("s3.example.test").is_some());
        assert!(eo.is_exact("s3.example.test"));
        assert!(eo.is_exact("S3.EXAMPLE.TEST."));
        assert!(eo.resolve("a.mrap.test").is_some());
        assert!(eo.resolve("mrap.test").is_none());
    }
    /// Two spellings of one name keep one entry: the already-normalised spelling wins.
    #[test]
    fn two_spellings_of_one_key_keep_the_normalised_one() {
        let mut raw = HashMap::new();
        raw.insert("S3.Dup.test".to_string(), vec!["10.0.0.1".to_string()]);
        raw.insert("s3.dup.test".to_string(), vec!["10.0.0.2".to_string()]);
        for _ in 0..20 {
            let eo = EndpointOverrides::from_config(&raw);
            assert_eq!(eo.exact_count(), 1);
            assert_eq!(
                eo.resolve("s3.dup.test"),
                Some(&vec!["10.0.0.2".parse::<IpAddr>().unwrap()])
            );
        }
    }
    /// The end-to-end branch: a mixed-case listed host is answered from the override and no
    /// DNS lookup starts, although the test resolver holds a different answer for that very
    /// spelling. An assertion on the address alone could also be met by a DNS answer.
    #[tokio::test]
    async fn a_mixed_case_listed_host_never_starts_a_dns_lookup() {
        let mut config = crate::config::ConnectionPoolConfig::default();
        config.endpoint_overrides.insert(
            "s3.us-west-2.amazonaws.com".to_string(),
            vec!["10.0.1.100".to_string()],
        );
        let pm = ConnectionPoolManager::new_with_config(config).unwrap();
        let spelling = "S3.US-West-2.AmazonAWS.com.";
        pm.seed_dns_answer_for_test(spelling, vec!["52.218.0.1".parse().unwrap()]);
        let ips = tokio::time::timeout(Duration::from_secs(5), pm.lookup().resolve(spelling))
            .await
            .expect("the override answers at once")
            .unwrap();
        assert_eq!(ips, vec!["10.0.1.100".parse::<IpAddr>().unwrap()]);
        assert_eq!(pm.dns_lookups_started_for_test(spelling), 0);
    }
    #[tokio::test]
    async fn test_register_endpoint_stops_at_cap() {
        let config = crate::config::ConnectionPoolConfig {
            max_registered_endpoints: 2,
            ..crate::config::ConnectionPoolConfig::default()
        };
        let mut manager = ConnectionPoolManager::new_with_config(config).unwrap();

        // Manually insert endpoints to simulate successful registration without DNS
        manager
            .resolved_ips
            .insert("endpoint-a.example.com".to_string(), vec![]);
        manager
            .resolved_ips
            .insert("endpoint-b.example.com".to_string(), vec![]);

        // Cap is 2 — a third endpoint should be rejected
        manager.register_endpoint("endpoint-c.example.com").await;
        assert!(
            !manager.resolved_ips.contains_key("endpoint-c.example.com"),
            "third endpoint should be rejected when cap is reached"
        );

        // Existing endpoints are unaffected
        assert!(manager.resolved_ips.contains_key("endpoint-a.example.com"));
        assert!(manager.resolved_ips.contains_key("endpoint-b.example.com"));
    }

    #[tokio::test]
    async fn test_register_endpoint_dedup_before_cap() {
        let config = crate::config::ConnectionPoolConfig {
            max_registered_endpoints: 2,
            ..crate::config::ConnectionPoolConfig::default()
        };
        let mut manager = ConnectionPoolManager::new_with_config(config).unwrap();

        // Pre-register one endpoint
        manager
            .resolved_ips
            .insert("endpoint-a.example.com".to_string(), vec![]);

        // Re-registering the same endpoint is a no-op (dedup), does not count toward cap
        manager.register_endpoint("endpoint-a.example.com").await;
        assert_eq!(manager.resolved_ips.len(), 1);
    }

    // --- IpDistributor::select_ip_excluding tests ---

    #[test]
    fn test_select_ip_excluding_skips_excluded_ips() {
        let ips = vec![
            IpAddr::V4(Ipv4Addr::new(10, 0, 0, 1)),
            IpAddr::V4(Ipv4Addr::new(10, 0, 0, 2)),
            IpAddr::V4(Ipv4Addr::new(10, 0, 0, 3)),
        ];
        let distributor = IpDistributor::new(ips.clone());

        let exclude = vec![ips[0]];
        // Call multiple times — should never return the excluded IP
        for _ in 0..10 {
            let picked = distributor.select_ip_excluding(&exclude);
            assert!(picked.is_some());
            assert_ne!(picked.unwrap(), ips[0]);
        }
    }

    #[test]
    fn test_select_ip_excluding_returns_none_when_all_excluded() {
        let ips = vec![
            IpAddr::V4(Ipv4Addr::new(10, 0, 0, 1)),
            IpAddr::V4(Ipv4Addr::new(10, 0, 0, 2)),
        ];
        let distributor = IpDistributor::new(ips.clone());

        let result = distributor.select_ip_excluding(&ips);
        assert_eq!(result, None);
    }

    #[test]
    fn test_select_ip_excluding_returns_none_on_empty_distributor() {
        let distributor = IpDistributor::new(vec![]);
        let exclude = vec![IpAddr::V4(Ipv4Addr::new(10, 0, 0, 1))];
        assert_eq!(distributor.select_ip_excluding(&exclude), None);
    }

    #[test]
    fn test_select_ip_excluding_with_empty_exclude_list() {
        let ips = vec![
            IpAddr::V4(Ipv4Addr::new(10, 0, 0, 1)),
            IpAddr::V4(Ipv4Addr::new(10, 0, 0, 2)),
        ];
        let distributor = IpDistributor::new(ips.clone());

        // With no exclusions, behaves like select_ip
        let result = distributor.select_ip_excluding(&[]);
        assert!(result.is_some());
        assert!(ips.contains(&result.unwrap()));
    }

    // --- ConnectionPoolManager::get_distinct_distributed_ips tests ---

    #[test]
    fn test_get_distinct_distributed_ips_returns_2_for_3_ip_endpoint() {
        let ips = vec![
            IpAddr::V4(Ipv4Addr::new(10, 0, 0, 1)),
            IpAddr::V4(Ipv4Addr::new(10, 0, 0, 2)),
            IpAddr::V4(Ipv4Addr::new(10, 0, 0, 3)),
        ];
        let config = crate::config::ConnectionPoolConfig::default();
        let mut manager = ConnectionPoolManager::new_with_config(config).unwrap();
        manager.ip_distributors.insert(
            "s3.us-west-2.amazonaws.com".to_string(),
            IpDistributor::new(ips.clone()),
        );

        let result = manager.get_distinct_distributed_ips("s3.us-west-2.amazonaws.com", 2);
        assert_eq!(result.len(), 2);
        assert_ne!(result[0], result[1], "IPs must be distinct");
    }

    #[test]
    fn test_get_distinct_distributed_ips_returns_1_for_1_ip_endpoint() {
        let ips = vec![IpAddr::V4(Ipv4Addr::new(10, 0, 0, 1))];
        let config = crate::config::ConnectionPoolConfig::default();
        let mut manager = ConnectionPoolManager::new_with_config(config).unwrap();
        manager.ip_distributors.insert(
            "s3.eu-west-1.amazonaws.com".to_string(),
            IpDistributor::new(ips.clone()),
        );

        let result = manager.get_distinct_distributed_ips("s3.eu-west-1.amazonaws.com", 2);
        assert_eq!(result.len(), 1);
        assert_eq!(result[0], ips[0]);
    }

    #[test]
    fn test_get_distinct_distributed_ips_returns_empty_for_unknown_endpoint() {
        let config = crate::config::ConnectionPoolConfig::default();
        let manager = ConnectionPoolManager::new_with_config(config).unwrap();

        let result = manager.get_distinct_distributed_ips("unknown.example.com", 2);
        assert!(result.is_empty());
    }

    #[test]
    fn test_get_distinct_distributed_ips_all_distinct() {
        let ips = vec![
            IpAddr::V4(Ipv4Addr::new(10, 0, 0, 1)),
            IpAddr::V4(Ipv4Addr::new(10, 0, 0, 2)),
            IpAddr::V4(Ipv4Addr::new(10, 0, 0, 3)),
            IpAddr::V4(Ipv4Addr::new(10, 0, 0, 4)),
        ];
        let config = crate::config::ConnectionPoolConfig::default();
        let mut manager = ConnectionPoolManager::new_with_config(config).unwrap();
        manager.ip_distributors.insert(
            "s3.us-west-2.amazonaws.com".to_string(),
            IpDistributor::new(ips),
        );

        let result = manager.get_distinct_distributed_ips("s3.us-west-2.amazonaws.com", 3);
        assert_eq!(result.len(), 3);
        // All elements must be distinct
        let mut unique = result.clone();
        unique.sort();
        unique.dedup();
        assert_eq!(unique.len(), 3);
    }

    // -----------------------------------------------------------------------
    // Suffix (`*.`) endpoint overrides: distributor on first use, failover,
    // and recovery. A host matched only by a suffix entry used to get no
    // distributor at all, so it dialled the entry's first IP forever.
    // -----------------------------------------------------------------------

    const SUFFIX_KEY: &str = "*.vpce-0abc.s3.us-west-2.vpce.amazonaws.com";
    const SUFFIX_HOST: &str = "mybucket.bucket.vpce-0abc.s3.us-west-2.vpce.amazonaws.com";
    const EXACT_HOST: &str = "bucket.vpce-0abc.s3.us-west-2.vpce.amazonaws.com";

    fn suffix_ips() -> Vec<IpAddr> {
        vec![
            IpAddr::V4(Ipv4Addr::new(10, 0, 1, 100)),
            IpAddr::V4(Ipv4Addr::new(10, 0, 2, 100)),
            IpAddr::V4(Ipv4Addr::new(10, 0, 3, 100)),
        ]
    }

    fn exact_ips() -> Vec<IpAddr> {
        vec![
            IpAddr::V4(Ipv4Addr::new(10, 0, 9, 1)),
            IpAddr::V4(Ipv4Addr::new(10, 0, 9, 2)),
        ]
    }

    /// A manager with one suffix entry and one exact entry on disjoint IPs, so a
    /// lookup that returns an IP can only have come from one of them.
    fn manager_with_suffix_and_exact_overrides() -> ConnectionPoolManager {
        let mut endpoint_overrides = HashMap::new();
        endpoint_overrides.insert(
            SUFFIX_KEY.to_string(),
            suffix_ips().iter().map(|ip| ip.to_string()).collect(),
        );
        endpoint_overrides.insert(
            EXACT_HOST.to_string(),
            exact_ips().iter().map(|ip| ip.to_string()).collect(),
        );
        let config = crate::config::ConnectionPoolConfig {
            endpoint_overrides,
            ..crate::config::ConnectionPoolConfig::default()
        };
        ConnectionPoolManager::new_with_config(config).unwrap()
    }

    #[tokio::test]
    async fn test_suffix_override_host_round_robins_after_registration() {
        let mut manager = manager_with_suffix_and_exact_overrides();
        assert!(
            manager.get_distributed_ip(SUFFIX_HOST).is_none(),
            "precondition: no distributor before first use"
        );

        // First use: `S3Client` spawns exactly this on a `None` distributor read.
        manager.register_endpoint(SUFFIX_HOST).await;

        let mut seen: Vec<IpAddr> = (0..6)
            .map(|_| {
                manager
                    .get_distributed_ip(SUFFIX_HOST)
                    .expect("a suffix-override host must get a distributor on first use")
            })
            .collect();
        assert_eq!(
            &seen[..3],
            &seen[3..],
            "selection must cycle in a fixed order"
        );
        seen.sort();
        seen.dedup();
        assert_eq!(
            seen,
            suffix_ips(),
            "round-robin must cover every IP of the suffix entry, not only the first"
        );
        // The rewritten-to-IP connection must map back to the concrete hostname,
        // which is what the connector uses for SNI and for the exclusion lookup.
        for ip in suffix_ips() {
            assert_eq!(
                manager.get_hostname_for_ip(&ip).as_deref(),
                Some(SUFFIX_HOST)
            );
        }
    }

    #[tokio::test]
    async fn test_suffix_override_failing_ip_is_excluded_then_probe_readmits_it() {
        let mut manager = manager_with_suffix_and_exact_overrides();
        manager.register_endpoint(SUFFIX_HOST).await;
        let tracker =
            IpHealthTracker::new_with_cooldown(1, Duration::from_secs(5), Duration::from_secs(300));
        let bad = suffix_ips()[0];
        let t0 = Instant::now();

        // The connector's failure path, verbatim in shape: record, then remove
        // from the distributor owning the IP's hostname.
        assert!(tracker.record_failure_at(&bad, t0));
        let host = manager
            .get_hostname_for_ip(&bad)
            .expect("the failing IP must map to its suffix-override host");
        manager
            .get_distributor_mut(&host)
            .expect("the suffix-override host must have a distributor to exclude from")
            .remove_ip(bad, "TCP connect failure");
        for _ in 0..6 {
            assert_ne!(manager.get_distributed_ip(SUFFIX_HOST), Some(bad));
        }

        // A DNS refresh (override-first, so the suffix IPs) must hold it out.
        manager
            .refresh_endpoint_dns(SUFFIX_HOST, Some(&tracker))
            .await
            .unwrap();
        for _ in 0..6 {
            assert_ne!(
                manager.get_distributed_ip(SUFFIX_HOST),
                Some(bad),
                "a refresh must not re-admit an excluded suffix-override IP"
            );
        }
        assert!(tracker.is_unhealthy(&bad), "refresh must not forget it");

        // The recovery probe's own steps: candidate after cooldown, owning
        // endpoint lookup, then re-admission on success.
        let candidates = tracker.get_probe_candidates_at(t0 + Duration::from_secs(5));
        assert_eq!(candidates, vec![bad]);
        let endpoint = manager.get_endpoint_for_ip(&bad).expect(
            "the probe must map an excluded suffix-override IP back to its host, \
             or probe_unhealthy_ips forgets it instead of probing",
        );
        assert_eq!(endpoint, SUFFIX_HOST);
        tracker.record_probe_success(&bad);
        assert!(manager
            .get_distributor_mut(&endpoint)
            .unwrap()
            .add_ip(bad, "recovery probe succeeded"));
        let readmitted = (0..3).any(|_| manager.get_distributed_ip(SUFFIX_HOST) == Some(bad));
        assert!(readmitted, "the probed IP must be back in round-robin");
    }

    #[tokio::test]
    async fn test_exact_override_unchanged_by_suffix_registration() {
        let mut manager = manager_with_suffix_and_exact_overrides();

        // Exact entries are seeded at startup and registration leaves them alone.
        manager.register_endpoint(EXACT_HOST).await;
        assert!(
            !manager.resolved_ips.contains_key(EXACT_HOST),
            "an exact-override host must not be registered for DNS refresh"
        );
        let mut seen: Vec<IpAddr> = (0..4)
            .map(|_| manager.get_distributed_ip(EXACT_HOST).unwrap())
            .collect();
        seen.sort();
        seen.dedup();
        assert_eq!(seen, exact_ips());
        assert!(manager.get_hostname_for_ip(&exact_ips()[0]).as_deref() == Some(EXACT_HOST));

        // An excluded exact-override IP must survive a refresh of another
        // endpoint: a registered suffix host makes refreshes actually run in a
        // PrivateLink-only deployment, and the prune must not forget this IP.
        let tracker = IpHealthTracker::new(1);
        let bad = exact_ips()[0];
        assert!(tracker.record_failure(&bad));
        manager
            .get_distributor_mut(EXACT_HOST)
            .unwrap()
            .remove_ip(bad, "TCP connect failure");
        manager.register_endpoint(SUFFIX_HOST).await;
        manager
            .refresh_endpoint_dns(SUFFIX_HOST, Some(&tracker))
            .await
            .unwrap();
        assert!(
            tracker.is_unhealthy(&bad),
            "a refresh of a suffix-override host must not forget an exact-override IP's \
             exclusion, or the probe never re-admits it"
        );
        assert_eq!(
            manager.get_endpoint_for_ip(&bad).as_deref(),
            Some(EXACT_HOST),
            "the probe maps an excluded exact-override IP back through the exact entry"
        );
    }

    /// An IP listed in BOTH an exact and a suffix entry, with two suffix-matched
    /// bucket hosts registered, sits in three distributors at once. The lookup
    /// that picks the SNI name, the exclusion target and the probe's re-admission
    /// target must not depend on `HashMap` iteration order.
    ///
    /// `RandomState` reseeds per map, so each fresh manager is an independent
    /// draw of iteration order. An order-dependent lookup returns a suffix host
    /// for about two draws in three here, so 64 managers make a false pass
    /// negligible.
    #[tokio::test]
    async fn test_ip_in_exact_and_suffix_entries_maps_to_exact_host_deterministically() {
        const OTHER_SUFFIX_HOST: &str = "abucket.bucket.vpce-0abc.s3.us-west-2.vpce.amazonaws.com";
        let shared = IpAddr::V4(Ipv4Addr::new(10, 0, 5, 5));
        let suffix_only = suffix_ips()[0];
        for draw in 0..64 {
            let mut endpoint_overrides = HashMap::new();
            let mut suffix_list: Vec<String> =
                suffix_ips().iter().map(|ip| ip.to_string()).collect();
            suffix_list.push(shared.to_string());
            endpoint_overrides.insert(SUFFIX_KEY.to_string(), suffix_list);
            endpoint_overrides.insert(
                EXACT_HOST.to_string(),
                vec![exact_ips()[0].to_string(), shared.to_string()],
            );
            let config = crate::config::ConnectionPoolConfig {
                endpoint_overrides,
                ..crate::config::ConnectionPoolConfig::default()
            };
            let mut manager = ConnectionPoolManager::new_with_config(config).unwrap();
            manager.register_endpoint(SUFFIX_HOST).await;
            manager.register_endpoint(OTHER_SUFFIX_HOST).await;
            assert_eq!(
                manager.ip_distributors.len(),
                3,
                "fixture precondition: the shared IP must sit in three distributors"
            );

            assert_eq!(
                manager.get_hostname_for_ip(&shared).as_deref(),
                Some(EXACT_HOST),
                "draw {draw}: an IP in an exact and a suffix entry must map to the exact host"
            );
            assert_eq!(
                manager.get_endpoint_for_ip(&shared).as_deref(),
                Some(EXACT_HOST),
                "draw {draw}: the probe's lookup must agree"
            );
            // Excluded from the exact distributor: still the exact host.
            manager
                .get_distributor_mut(EXACT_HOST)
                .unwrap()
                .remove_ip(shared, "test: excluded from the exact distributor");
            assert_eq!(
                manager.get_hostname_for_ip(&shared).as_deref(),
                Some(EXACT_HOST),
                "draw {draw}: exclusion from the exact distributor must not hand the IP to a suffix host"
            );
            // An IP only the suffix entry lists: the smallest suffix host, always.
            assert_eq!(
                manager.get_hostname_for_ip(&suffix_only).as_deref(),
                Some(OTHER_SUFFIX_HOST),
                "draw {draw}: suffix-only IPs must map to the smallest registered host"
            );
        }
    }

    /// EO2 (W1036) item 1: two spellings of one listed host share the distributor created at
    /// startup, so round-robin advances across both and an IP excluded through one spelling is
    /// excluded for the other.
    ///
    /// RED SIDE: the distributor lookups keyed by the raw host. The upper-case spelling finds
    /// no distributor, so its pick is `None`.
    #[test]
    fn two_spellings_of_a_listed_host_share_one_distributor() {
        const UPPER: &str = "S3.US-WEST-2.AMAZONAWS.COM";
        const DOTTED: &str = "s3.us-west-2.amazonaws.com.";
        // The vacuity trap: spellings that differ for some other reason than case and the dot.
        assert_eq!(
            normalise_host(UPPER),
            normalise_host(DOTTED),
            "FIXTURE: the two spellings name one host"
        );
        let a: IpAddr = "10.0.1.100".parse().unwrap();
        let b: IpAddr = "10.0.2.100".parse().unwrap();
        let mut config = crate::config::ConnectionPoolConfig::default();
        config.endpoint_overrides.insert(
            "s3.us-west-2.amazonaws.com".to_string(),
            vec![a.to_string(), b.to_string()],
        );
        let mut manager = ConnectionPoolManager::new_with_config(config).unwrap();
        let picks = vec![
            manager.get_distributed_ip(UPPER),
            manager.get_distributed_ip(DOTTED),
            manager.get_distributed_ip(UPPER),
            manager.get_distributed_ip(DOTTED),
        ];
        assert_eq!(
            picks,
            vec![Some(a), Some(b), Some(a), Some(b)],
            "THE TWO SPELLINGS DO NOT SHARE ONE ROUND-ROBIN"
        );
        manager
            .get_distributor_mut(UPPER)
            .expect("THE UPPER-CASE SPELLING HAS NO DISTRIBUTOR")
            .remove_ip(a, "test: an exclusion through one spelling");
        for _ in 0..4 {
            assert_eq!(
                manager.get_distributed_ip(DOTTED),
                Some(b),
                "AN IP EXCLUDED THROUGH ONE SPELLING IS STILL SELECTED THROUGH THE OTHER"
            );
        }
        assert_eq!(manager.get_distinct_distributed_ips(DOTTED, 2), vec![b]);
        assert_eq!(manager.get_ip_distribution_stats().endpoints.len(), 1);
    }

    /// EO2 (W1036) item 1 for a DNS host: a second spelling of a registered name joins its
    /// distributor and starts no lookup of its own.
    ///
    /// RED SIDE: the maps keyed by the raw host. The second spelling registers a second
    /// distributor from its own seeded answer, which the assertions below name.
    #[tokio::test]
    async fn two_spellings_of_a_dns_host_share_one_distributor() {
        const FIRST: &str = "Bucket.S3.Example.test";
        const SECOND: &str = "bucket.s3.example.test.";
        assert_eq!(
            normalise_host(FIRST),
            normalise_host(SECOND),
            "FIXTURE: the two spellings name one host"
        );
        let first_ip: IpAddr = "52.218.0.1".parse().unwrap();
        let second_ip: IpAddr = "52.218.0.2".parse().unwrap();
        let mut manager =
            ConnectionPoolManager::new_with_config(crate::config::ConnectionPoolConfig::default())
                .unwrap();
        manager.seed_dns_answer_for_test(FIRST, vec![first_ip]);
        manager.seed_dns_answer_for_test(SECOND, vec![second_ip]);
        manager.register_endpoint(FIRST).await;
        manager.register_endpoint(SECOND).await;
        assert_eq!(
            manager.dns_lookups_started_for_test(FIRST),
            1,
            "FIXTURE: the first spelling was resolved"
        );
        assert_eq!(
            manager.dns_lookups_started_for_test(SECOND),
            0,
            "THE SECOND SPELLING STARTED A LOOKUP OF ITS OWN"
        );
        assert_eq!(manager.get_distributed_ip(SECOND), Some(first_ip));
        assert_eq!(
            manager.get_ip_distribution_stats().endpoints.len(),
            1,
            "ONE HOST HAS TWO DISTRIBUTORS"
        );
    }

    /// EO2 (W1036) item 3: a suffix key of dots alone (`*.`, `*..`) is not installed, one WARN
    /// per key names it however many times the map is parsed, and a config holding it still
    /// parses and builds the pool.
    ///
    /// RED SIDE: no refusal. `*.` is installed as the suffix `.`, so `foo..` and `.` resolve to
    /// its address and no WARN is logged.
    #[test]
    fn a_suffix_key_of_dots_alone_is_refused_with_one_warn() {
        #[derive(Clone)]
        struct Captured(Arc<std::sync::Mutex<Vec<u8>>>);
        impl std::io::Write for Captured {
            fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
                self.0.lock().unwrap().extend_from_slice(buf);
                Ok(buf.len())
            }
            fn flush(&mut self) -> std::io::Result<()> {
                Ok(())
            }
        }
        let yaml = "cache:\n  cache_dir: \"./cache\"\nlogging:\n  access_log_dir: \"./logs/access\"\n  app_log_dir: \"./logs/app\"\nconnection_pool:\n  endpoint_overrides:\n    \"*.\": [\"10.0.0.9\"]\n    \"*..\": [\"10.0.0.8\"]\n    s3.us-west-2.amazonaws.com: [\"10.0.1.100\"]\n";
        let config: crate::config::Config =
            serde_yaml_ng::from_str(yaml).expect("A CONFIG WITH '*.' DOES NOT PARSE");
        let buffer = Captured(Arc::new(std::sync::Mutex::new(Vec::new())));
        let writer = buffer.clone();
        let subscriber = tracing_subscriber::fmt()
            .with_ansi(false)
            .with_max_level(tracing::Level::WARN)
            .with_writer(move || writer.clone())
            .finish();
        let guard = tracing::subscriber::set_default(subscriber);
        let manager = ConnectionPoolManager::new_with_config(config.connection_pool.clone())
            .expect("A CONFIG WITH '*.' DOES NOT BUILD THE POOL");
        let eo = EndpointOverrides::from_config(&config.connection_pool.endpoint_overrides);
        drop(guard);
        let text = String::from_utf8(buffer.0.lock().unwrap().clone()).unwrap();
        for name in ["foo.", "foo..", ".", "..", "foo", "s3.amazonaws.com."] {
            assert_eq!(
                eo.resolve(name),
                None,
                "'{name}' MATCHED A KEY OF DOTS ALONE"
            );
            assert_eq!(manager.resolve_override(name), None, "'{name}' (pool)");
        }
        assert_eq!(eo.suffix_count(), 0, "A KEY OF DOTS ALONE WAS INSTALLED");
        assert_eq!(
            eo.resolve("S3.US-WEST-2.AMAZONAWS.COM."),
            Some(&vec!["10.0.1.100".parse::<IpAddr>().unwrap()]),
            "the other entry is unaffected"
        );
        for key in ["'*.'", "'*..'"] {
            let needle = format!("endpoint_overrides key {key} matches no host name");
            assert_eq!(
                text.matches(needle.as_str()).count(),
                1,
                "THE WARN FOR {key} WAS NOT LOGGED EXACTLY ONCE over two parses: {text:?}"
            );
        }
    }
}

/// The resolver every upstream lookup uses asks `connection_pool.dns_servers`, shown against a
/// local UDP stub that answers two names and counts the queries it receives.
#[cfg(test)]
mod upstream_resolver_stub_tests {
    use super::*;
    use crate::destination_policy::{DestinationPolicy, RejectionReason};
    use std::collections::HashSet;
    use std::net::Ipv4Addr;
    use std::sync::atomic::AtomicUsize;
    const PUBLIC_NAME: &str = "s3.stub.test";
    const PUBLIC_ANSWER: Ipv4Addr = Ipv4Addr::new(52, 218, 0, 1);
    const PRIVATE_NAME: &str = "private.stub.test";
    const PRIVATE_ANSWER: Ipv4Addr = Ipv4Addr::new(10, 0, 0, 5);
    /// The question name of a DNS query as `a.b.c`, and the byte offset just past the question.
    fn question(packet: &[u8]) -> Option<(String, usize, u16)> {
        let mut at = 12;
        let mut labels = Vec::new();
        loop {
            let len = *packet.get(at)? as usize;
            at += 1;
            if len == 0 {
                break;
            }
            labels.push(String::from_utf8_lossy(packet.get(at..at + len)?).to_string());
            at += len;
        }
        let qtype = u16::from_be_bytes([*packet.get(at)?, *packet.get(at + 1)?]);
        Some((labels.join("."), at + 4, qtype))
    }
    /// A UDP DNS stub on 127.0.0.1 answering `A` queries for the two names (NODATA for
    /// anything else). Returns its port and the number of queries it has received.
    async fn start_stub() -> (u16, Arc<AtomicUsize>) {
        let socket = tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let port = socket.local_addr().unwrap().port();
        let queries = Arc::new(AtomicUsize::new(0));
        let counter = queries.clone();
        tokio::spawn(async move {
            let mut buf = [0u8; 512];
            loop {
                let Ok((n, from)) = socket.recv_from(&mut buf).await else {
                    return;
                };
                counter.fetch_add(1, Ordering::SeqCst);
                let packet = &buf[..n];
                let Some((name, end, qtype)) = question(packet) else {
                    continue;
                };
                let answer = match (name.as_str(), qtype) {
                    (PUBLIC_NAME, 1) => Some(PUBLIC_ANSWER),
                    (PRIVATE_NAME, 1) => Some(PRIVATE_ANSWER),
                    _ => None,
                };
                let mut reply = Vec::new();
                reply.extend_from_slice(&packet[0..2]);
                reply.extend_from_slice(&[0x81, 0x80, 0, 1, 0, answer.is_some() as u8, 0, 0, 0, 0]);
                reply.extend_from_slice(&packet[12..end]);
                if let Some(ip) = answer {
                    reply.extend_from_slice(&[0xC0, 0x0C, 0, 1, 0, 1, 0, 0, 0, 60, 0, 4]);
                    reply.extend_from_slice(&ip.octets());
                }
                let _ = socket.send_to(&reply, from).await;
            }
        });
        (port, queries)
    }
    fn resolver_for(port: u16) -> hickory_resolver::TokioResolver {
        build_resolver(
            upstream_resolver_config_on_port(&["127.0.0.1".to_string()], port),
            crate::config::DnsIpStrategy::Ipv4Only,
        )
        .expect("resolver builds")
    }
    #[test]
    fn an_empty_list_means_the_public_resolvers_and_a_list_replaces_them() {
        assert_eq!(upstream_resolver_config(&[]).name_servers().len(), 8);
        let one = upstream_resolver_config(&["10.0.0.2".to_string()]);
        assert_eq!(one.name_servers().len(), 1);
        assert_eq!(
            one.name_servers()[0].ip,
            "10.0.0.2".parse::<std::net::IpAddr>().unwrap()
        );
        assert_eq!(
            upstream_resolver_config(&["bogus".to_string(), "10.0.0.3".to_string()])
                .name_servers()
                .len(),
            1
        );
    }
    /// The destination policy's lookups reach the configured server and its answers are
    /// classified: the public answer is allowed, the private one refused.
    #[tokio::test]
    async fn the_policy_resolver_asks_the_configured_server() {
        let (port, queries) = start_stub().await;
        let resolver = resolver_for(port);
        let policy = DestinationPolicy::new(80, None, HashSet::new());
        let allowed = tokio::time::timeout(
            Duration::from_secs(10),
            policy.check(PUBLIC_NAME, 80, &resolver),
        )
        .await
        .expect("lookup finishes");
        assert_eq!(allowed.unwrap(), vec![std::net::IpAddr::V4(PUBLIC_ANSWER)]);
        assert!(queries.load(Ordering::SeqCst) >= 1, "the stub saw no query");
        let refused = policy.check(PRIVATE_NAME, 80, &resolver).await;
        assert!(
            matches!(refused, Err(RejectionReason::IpRangeBlocked { .. })),
            "{refused:?}"
        );
    }
    /// A name in `endpoint_overrides` is answered from the map: the resolver, which points at
    /// a port nothing listens on, is never consulted, and the override address is still
    /// classified.
    #[tokio::test]
    async fn an_overridden_name_never_reaches_dns() {
        let resolver = resolver_for(9);
        let mut raw = HashMap::new();
        raw.insert("s3.override.test".to_string(), vec!["10.0.0.7".to_string()]);
        raw.insert(
            "bad.override.test".to_string(),
            vec!["169.254.169.254".to_string()],
        );
        let carve_out: HashSet<std::net::IpAddr> = ["10.0.0.7".parse().unwrap()].into();
        let policy = DestinationPolicy::new(80, None, carve_out)
            .with_endpoint_overrides(EndpointOverrides::from_config(&raw));
        let started = Instant::now();
        let allowed = policy.check("s3.override.test", 80, &resolver).await;
        assert_eq!(
            allowed.unwrap(),
            vec!["10.0.0.7".parse::<std::net::IpAddr>().unwrap()]
        );
        assert!(started.elapsed() < Duration::from_secs(2), "waited on DNS");
        let refused = policy.check("bad.override.test", 80, &resolver).await;
        assert!(
            matches!(refused, Err(RejectionReason::IpRangeBlocked { .. })),
            "{refused:?}"
        );
    }
}
