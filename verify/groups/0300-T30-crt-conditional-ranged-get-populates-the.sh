# DV_GROUP=T30 DV_ORDER=0300 DV_LINES=4 DV_PLACEMENT=core (header written by split.py)
DV_GROUP=T30
DV_ORDER=0300
DV_LINES=4
# ── T30: CRT conditional ranged-GET populates the cache ─
# The headline fix. The AWS CLI CRT client stamps If-Match on every ranged GET
# of a multipart download. Before v2.2.0 the proxy routed any conditional request
# to a non-caching forward, so CRT large-object downloads NEVER populated the
# cache — FSx/EFS held a .meta with "ranges": [] and zero .bin files, and every
# pass ran at the cache-miss rate. This asserts that a SINGLE proxied CRT pass now
# caches: the .meta ranges array is non-empty AND at least one .bin range file
# exists.
#
# Isolation: the object is uploaded DIRECT to S3 (no --endpoint-url → bypasses the
# proxy, so write-through caching does not pre-populate it). A non-empty cache
# after the proxied CRT GET is therefore attributable to the GET alone, not the
# upload. `aws s3 cp` on this instance is the CRT transfer client (the same client
# T1 uses); a 64 MiB object is well above the 8 MiB multipart threshold, so
# CRT issues conditional (If-Match) ranged GETs rather than one full GET.
# Requires CACHE_DIR readable on this instance (cache_volume.path, the shared cache volume mounted on the client,
# as T21/T22 already require).
echo ""
echo "T30: CRT conditional ranged-GET populates cache (single pass)"
echo "  GROUP_START_EPOCH T30 $(date +%s)"
T30_KEY="$(dv_key t30-crt.bin)"
T30_SRC="${WORKDIR}/t30-src.bin"
T30_GET="${WORKDIR}/t30-get.bin"
dd if=/dev/urandom of="$T30_SRC" bs=1M count=64 2>/dev/null
# Upload DIRECT to S3 so the proxy cache starts empty for this key. On the test
# instance the Route53 private zone resolves s3.<region>.amazonaws.com to the proxy,
# so a default `aws s3 cp` would tunnel through it; the dualstack endpoint bypasses
# that zone and reaches real S3 directly. This guarantees a non-empty cache after the proxied CRT
# GET is attributable to the GET, not the upload.
aws s3 cp "$T30_SRC" "s3://${BUCKET}/${T30_KEY}" --endpoint-url ${DV_DIRECT_EP} --region "${DV_S3_REGION}" --quiet
# Sanity (not counted): the key must not already be cached before the CRT GET.
if [[ -n "$(find_cache_meta "t30-crt.bin")" ]]; then
    echo "  NOTE: a .meta for t30-crt.bin existed before the CRT GET — isolation weakened (stale run?). Continuing."
fi
# Proxied CRT ranged GET — each range carries an If-Match precondition.
aws s3 cp "s3://${BUCKET}/${T30_KEY}" "$T30_GET" --endpoint-url "$ENDPOINT" --quiet
assert_file_eq "T30a: CRT ranged download round-trips correctly through the proxy" "$T30_SRC" "$T30_GET"
# Poll up to ~15s for the asynchronous range cache commit(s) to land on disk.
T30_META=""
T30_BINS=""
T30_CV="$(dv_cache_volume_why)"
T30_POLLS=30; [[ -n "$T30_CV" ]] && T30_POLLS=0
for _ in $(seq 1 "$T30_POLLS"); do
    T30_META=$(find_cache_meta "t30-crt.bin" | head -1)
    T30_BINS=$(find_cache_bins "t30-crt.bin")
    [[ -n "$T30_META" && -n "$T30_BINS" ]] && break
    sleep 0.5
done
if [[ -n "$T30_CV" ]]; then
    notrun "T30b: ${T30_CV}, so whether the CRT pass wrote range data cannot be read"
else
    assert_not_empty "T30b: single CRT pass wrote range data (.bin present) — was zero before the fix" "$T30_BINS"
fi
# Range entries land in the per-instance journal first; the background consolidator
# applies them to the on-disk .meta. A JournalOnly fill creates NO .meta until that
# apply, so the poll RE-FINDS the .meta every round: keeping T30b's possibly-empty path
# would print the same message for "no .meta yet" as for "a .meta with no
# ranges". The apply is not one consolidation_interval away. Every
# lock-holder cycle also runs the write-ledger compaction pass under the global lock,
# which takes about 55 s on a volume holding thousands of ledger files, so the effective
# cadence is about 55-60 s against a configured 5 s. Bound = 2 x consolidation_interval (read from the shared config the way T51l
# reads it) + T30C_COMPACTION_ALLOWANCE (120 s, two compaction passes), capped at
# T30C_CAP (150 s). A timeout is a consolidation-latency verdict
T30C_COMPACTION_ALLOWANCE="${T30C_COMPACTION_ALLOWANCE:-120}"
T30C_CAP="${T30C_CAP:-150}"
T30C_POLL=2
T30C_CI_SECS=5
T30C_CI_SRC="assumed (fleet config not readable from this host)"
T30C_CI_RAW=$(grep -E '^[[:space:]]*consolidation_interval:' "${DV_FLEET_CONFIG}" 2>/dev/null \
    | head -1 | sed -E 's/^[^:]*:[[:space:]]*//; s/[[:space:]]*#.*$//; s/["'"'"']//g')
case "$T30C_CI_RAW" in
    *ms) [[ "${T30C_CI_RAW%ms}" =~ ^[0-9]+$ ]] && { T30C_CI_SECS=$(( (${T30C_CI_RAW%ms} + 999) / 1000 )); T30C_CI_SRC="read '${T30C_CI_RAW}' from ${DV_FLEET_CONFIG}"; } ;;
    *s)  [[ "${T30C_CI_RAW%s}"  =~ ^[0-9]+$ ]] && { T30C_CI_SECS=${T30C_CI_RAW%s}; T30C_CI_SRC="read '${T30C_CI_RAW}' from ${DV_FLEET_CONFIG}"; } ;;
    *m)  [[ "${T30C_CI_RAW%m}"  =~ ^[0-9]+$ ]] && { T30C_CI_SECS=$(( ${T30C_CI_RAW%m} * 60 )); T30C_CI_SRC="read '${T30C_CI_RAW}' from ${DV_FLEET_CONFIG}"; } ;;
    *)   [[ "$T30C_CI_RAW" =~ ^[0-9]+$ ]] && { T30C_CI_SECS=$T30C_CI_RAW; T30C_CI_SRC="read '${T30C_CI_RAW}' from ${DV_FLEET_CONFIG}"; } ;;
esac
(( T30C_CI_SECS < 1 )) && T30C_CI_SECS=1
T30C_BOUND=$(( 2 * T30C_CI_SECS + T30C_COMPACTION_ALLOWANCE ))
(( T30C_BOUND > T30C_CAP )) && T30C_BOUND=$T30C_CAP
T30C_WAIT_DESC="bound ${T30C_BOUND}s = 2 x consolidation_interval ${T30C_CI_SECS}s (${T30C_CI_SRC}) + ${T30C_COMPACTION_ALLOWANCE}s compaction allowance, cap ${T30C_CAP}s"
T30_RANGE_COUNT=0
# ZERO IS AMBIGUOUS HERE IN A WAY THE OLD `|| echo 0` ERASED. Inside the poll it has
# a legitimate meaning — the consolidator has not applied the journal yet — so the
# count must stay numeric and the loop must keep breaking on `> 0`. But a `.meta`
# that fails to PARSE also produced 0, and then the timeout message read ".meta
# ranges empty after CRT pass", accusing the caching path when the real finding is an
# unparseable metadata document, which is T27/T28's subject and has a different
# remedy. The flag records which of the two the last read was, without changing the
# figure the loop arithmetic sees; it is reset to 0 before any `(( ))` so no
# non-numeric token can reach it under `set -u`. Line count is unchanged: the fail
# arm still emits exactly one line, now naming the cause.
T30_RANGE_READ_FAILED=false
T30C_START=$(date +%s)
T30C_WAITED=0
T30_RANGE_COUNT=0
while [[ -z "$T30_CV" ]]; do
    T30_META=$(find_cache_meta "t30-crt.bin" | head -1)
    T30_RANGE_COUNT=0
    T30_RANGE_READ_FAILED=false
    if [[ -n "$T30_META" ]]; then
        if T30_RANGE_COUNT=$(python3 -c "import json,sys; print(len(json.load(open(sys.argv[1])).get('ranges',[])))" "$T30_META" 2>/dev/null) \
                && [[ "$T30_RANGE_COUNT" =~ ^[0-9]+$ ]]; then
            :
        else
            T30_RANGE_READ_FAILED=true
            T30_RANGE_COUNT=0
        fi
    fi
    T30C_WAITED=$(( $(date +%s) - T30C_START ))
    (( T30_RANGE_COUNT > 0 )) && break
    (( T30C_WAITED >= T30C_BOUND )) && break
    sleep "$T30C_POLL"
done
if [[ -n "$T30_CV" ]]; then
    notrun "T30c: ${T30_CV}, so the .meta's ranges cannot be read"
elif (( T30_RANGE_COUNT > 0 )); then
    pass "T30c: .meta ranges non-empty after a single CRT pass (${T30_RANGE_COUNT} range(s), applied within ${T30C_WAITED}s; ${T30C_WAIT_DESC})"
elif [[ "$T30_RANGE_READ_FAILED" == "true" ]]; then
    fail "T30c: META UNREADABLE — ${T30_META} could not be parsed as JSON on the final poll (${T30C_WAITED}s), so the range count was NOT read and is NOT zero. APPARATUS or a metadata-integrity finding (T27/T28's subject), NOT a caching verdict: whether the CRT pass populated the cache is UNKNOWN."
elif [[ -z "$T30_META" ]]; then
    fail "T30c: CONSOLIDATION-LATENCY TIMEOUT — NO .meta for t30-crt.bin after ${T30C_WAITED}s (${T30C_WAIT_DESC}), although T30b's .bin landed: the JournalOnly fill's journal entries were not applied within the bound. The verdict is consolidation latency (the ledger compaction pass can hold the global lock for ~55 s per cycle), not proof a range entry was lost."
else
    fail "T30c: CONSOLIDATION-LATENCY TIMEOUT — ${T30_META} exists but its ranges array is EMPTY after ${T30C_WAITED}s (${T30C_WAIT_DESC}): the consolidator has not applied this pass's range entries within the bound (or applied a .meta without them). Expected > 0."
fi
# T30d: cached-data integrity. T30a proved the CLIENT-facing bytes of the
# populating pass were correct; this proves the CACHED copy is correct. A
# truncated or corrupted range cache write could pass T30a (the client's bytes
# came straight from S3 via the tee) yet serve bad bytes on a later hit. Re-read
# the now-warm object through the proxy and assert byte-exact against the source —
# the data-correctness guarantee that matters for a caching fix.
T30_GET2="${WORKDIR}/t30-get2.bin"
aws s3 cp "s3://${BUCKET}/${T30_KEY}" "$T30_GET2" --endpoint-url "$ENDPOINT" --quiet
assert_file_eq "T30d: re-read through the warm cache is byte-exact (cached range-data integrity)" "$T30_SRC" "$T30_GET2"
rm -f "$T30_SRC" "$T30_GET" "$T30_GET2"

