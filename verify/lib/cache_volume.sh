# dv_cache_volume_why [write] — why this client cannot use the cache volume, or nothing. Prints a reason when
# cache_volume.path is not set, is not a directory this client can list, or (with write) is not writable. Every line that
# reads the cache volume reads NOT-RUN with this reason (run.sh does it for a group of kind cache_rules or cache_volume,
# with write), so a configuration without the path never reads FAIL or APPARATUS for it. With the path set and readable,
# a missing .meta stays the group's own verdict: a write-through PUT that leaves none is a FAIL.
dv_cache_volume_why() {
    if [[ -z "${CACHE_DIR:-}" ]]; then
        echo "cache_volume.path is not set in ${DV_CONFIG_PATH}, so the cache volume cannot be read from this client"
    elif [[ ! -d "$CACHE_DIR" || ! -r "$CACHE_DIR" || ! -x "$CACHE_DIR" ]]; then
        echo "cache_volume.path ${CACHE_DIR} is not a directory this client can read"
    elif [[ "${1:-}" == write && ! -w "$CACHE_DIR" ]]; then
        echo "cache_volume.path ${CACHE_DIR} is not writable from this client"
    fi
    return 0
}
# dv_cache_volume_notrun GROUP N REASON — N NOT-RUN lines naming REASON, for a group that writes the cache volume and
# finds it unusable after run.sh's check (a write probe that fails on a path the client reports writable).
dv_cache_volume_notrun() {
    local i
    for (( i = 1; i <= $2; i++ )); do notrun "$1: line ${i} of $2: $3"; done
}
# t26_t28_not_evaluated CAUSE LINE...
# Emits one `fail` per named assertion line, each carrying CAUSE. Used by T26,
# T27 and T28 so every branch of each group contributes the met-state count.
t26_t28_not_evaluated() {
    local cause="$1"; shift
    local line
    for line in "$@"; do
        fail "${line}: NOT EVALUATED — ${cause}"
    done
}
# scoped_key_pattern KEY_FRAGMENT
# Builds the percent-encoded match pattern for a key belonging to THIS run.
#
# Every test key in this suite is prefixed with $RUN_ID, so the pattern is
# always scoped to the current run. This scoping is load-bearing, not tidiness:
# matching on a bare fragment like "t35-photo.jpg" also matches leftover files
# from earlier runs, and a multi-match returns several newline-separated paths
# in one variable. A caller that then treats that variable as a single path
# fails in a way that looks like a proxy defect:
#   - T35 read it as one path and got "ratio=error" (json.load on a two-line
#     string), reported as "compression not applied" while the on-disk .meta
#     it meant to read held entirely correct ratios.
#   - T21e's "expected empty" negative assertion can be satisfied by a stale
#     file from an earlier run, failing for a reason unrelated to the run.
# Scoping to $RUN_ID makes both impossible. Callers may pass the fragment with
# or without a leading "$RUN_ID/"; it is normalised here.
# The cache stores object keys with '/' percent-encoded to '%2F'.
scoped_key_pattern() {
    local fragment="${1#"${RUN_ID}"/}"
    echo "${RUN_ID}/${fragment}" | sed 's|/|%2F|g'
}

# find_cache_meta KEY_FRAGMENT
# Searches $CACHE_DIR/metadata/$BUCKET for a .meta file belonging to this run
# whose path contains the percent-encoded key fragment. Returns the path (or
# empty if not found).
# Uses -maxdepth 4 (bucket/XX/YYY/filename) to avoid walking millions of
# entries in a large cache — the sharded directory structure means the target
# file is always at exactly depth 4 from the cache metadata root.
find_cache_meta() {
    local encoded_fragment
    encoded_fragment=$(scoped_key_pattern "$1")
    find "$CACHE_DIR/metadata/$BUCKET" -maxdepth 4 -name "*.meta" 2>/dev/null \
        | grep "$encoded_fragment" || true
}

# dv_meta_path KEY_FRAGMENT [NAMESPACE] — the exact path of the fragment's .meta, metadata/{NAMESPACE}/{XX}/{YYY}/{file}, as
# get_sharded_path (src/disk_cache.rs) names it for the object key ${RUN_ID}/KEY_FRAGMENT (normalised as scoped_key_pattern
# normalises it). NAMESPACE is $BUCKET unless given. lib/shardpath.py computes it; empty when it cannot.
dv_meta_path() {
    python3 "${DV_ROOT}/lib/shardpath.py" "$CACHE_DIR/metadata" "${2:-$BUCKET}" "${RUN_ID}/${1#"${RUN_ID}"/}" .meta 2>/dev/null || true
}
# dv_meta_seen KEY_FRAGMENT [NAMESPACE] — prints dv_meta_path's path when a stat of it succeeds, else nothing. A wait for a
# cache file looks its exact path up rather than walking the tree: the test client may answer a directory listing from its
# attribute cache for up to acdirmax (60 s), so a find can miss a shard directory created after the cached listing for a whole
# wait, while a lookup of a name the client holds no entry for (lookupcache=pos caches no negative entry) asks the server.
dv_meta_seen() {
    local p
    p=$(dv_meta_path "$@")
    [[ -n "$p" ]] && stat "$p" > /dev/null 2>&1 && printf '%s\n' "$p"
    return 0
}
# dv_bin_seen KEY_FRAGMENT START END [NAMESPACE] — the same for the range file of bytes START-END,
# ranges/{NAMESPACE}/{XX}/{YYY}/{file}_{START}-{END}.bin: printed when a stat of it succeeds, else nothing.
dv_bin_seen() {
    local p
    p=$(python3 "${DV_ROOT}/lib/shardpath.py" "$CACHE_DIR/ranges" "${4:-$BUCKET}" "${RUN_ID}/${1#"${RUN_ID}"/}" "_${2}-${3}.bin" 2>/dev/null) || p=""
    [[ -n "$p" ]] && stat "$p" > /dev/null 2>&1 && printf '%s\n' "$p"
    return 0
}
# dv_meta_bins KEY_FRAGMENT [NAMESPACE] — the range files the fragment's .meta lists (ranges[].file_path, relative to ranges/),
# each printed when a stat of it succeeds. Nothing when the .meta is not at its exact path or does not parse.
dv_meta_bins() {
    local m
    m=$(dv_meta_seen "$@")
    [[ -n "$m" ]] || return 0
    python3 -c 'import json, os, sys
try:
    d = json.load(open(sys.argv[1]))
except Exception:
    sys.exit(0)
for r in d.get("ranges") or []:
    f = r.get("file_path") or ""
    if f and os.path.exists(os.path.join(sys.argv[2], f)):
        print(os.path.join(sys.argv[2], f))' "$m" "$CACHE_DIR/ranges" 2>/dev/null || true
}
# dv_ci_secs: consolidation_interval in seconds from the shared fleet config, 5 when unreadable.
dv_ci_secs() {
    local raw
    raw=$(grep -E '^[[:space:]]*consolidation_interval:' "${DV_FLEET_CONFIG}" 2>/dev/null \
        | head -1 | sed -E 's/^[^:]*:[[:space:]]*//; s/[[:space:]]*#.*$//; s/["'"'"']//g')
    raw="${raw%s}"
    [[ "$raw" =~ ^[0-9]+$ ]] && (( raw > 0 )) && echo "$raw" || echo 5
}
# dv_wait_meta KEY_FRAGMENT BOUND_SECS — a POSITIVE wait for the fragment's .meta at its exact path
# (dv_meta_seen), polled every 2 s. Prints "<path>|<seconds waited>"; an empty path means the bound passed without one. Each
# caller decides what that means: most read it as APPARATUS, and T77e reads FAIL past 150 s.
dv_wait_meta() {
    local t0 m=""
    t0=$(date +%s)
    while true; do
        m=$(dv_meta_seen "$1")
        [[ -n "$m" ]] && break
        (( $(date +%s) - t0 >= $2 )) && break
        sleep 2
    done
    echo "${m}|$(( $(date +%s) - t0 ))"
}

# find_cache_bins KEY_FRAGMENT
# Searches $CACHE_DIR/ranges/$BUCKET for .bin files belonging to this run whose
# path contains the percent-encoded key fragment. Returns paths (or empty if
# not found).
find_cache_bins() {
    local encoded_fragment
    encoded_fragment=$(scoped_key_pattern "$1")
    find "$CACHE_DIR/ranges/$BUCKET" -maxdepth 4 -name "*.bin" 2>/dev/null \
        | grep "$encoded_fragment" || true
}

