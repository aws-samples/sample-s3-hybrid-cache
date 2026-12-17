# DV_GROUP=T59 DV_ORDER=0580 DV_LINES=5 DV_PLACEMENT=core (header written by split.py)
DV_GROUP=T59
DV_ORDER=0580
DV_LINES=5
if [[ " ${DV_LIBS_LOADED} " != *" ledger "* ]]; then DV_LIBS_LOADED+=" ledger"; [[ -f "${DV_ROOT}/lib/ledger.sh" ]] && source "${DV_ROOT}/lib/ledger.sh"; [[ -n "${DV_LAYER_DIR}" && -f "${DV_LAYER_DIR}/lib/ledger.sh" ]] && source "${DV_LAYER_DIR}/lib/ledger.sh"; fi
# ── T59: the design premise — a very large single GET, and HEAD's zero cost ───
#
# WHAT IT COVERS: two verification clauses of the buffered-serve memory bound, neither of which had any fleet coverage. The suite's
# largest single-object fixtures are T10 (256 MiB PUT) and T25 (512 MiB PUT),
# both WRITE-path, so nothing exercised the premise the whole bound rests on: a
# multi-gigabyte object is read through the proxy without materialising it.
#
#   Clause 1 — a 5 GiB single object round-trips: read cold through the proxy
#          byte-exact (T59a), then re-read from cache byte-exact (T59b), with
#          `inflight_memory.reserved_bytes` never rising across the cached read
#          (T59c) — the T40h pattern, reusing its `ledger_metric` reader.
#   Clause 2 — a HEAD against the large cached object must not move the peak
#          materialised-buffer gauge (T59d), with a control that proves the
#          reader and the mechanism both work in the same run (T59e).
#
# SIZE AND COST. 5 GiB, i.e. clause 1 as written, overridable with T59_SIZE_BYTES for
# a run that cannot afford it. Money is negligible and dominated by request
# count: one multipart upload of 5 GiB at the CLI's 8 MiB default chunk is ~640
# PUTs (~$0.003), the reads are 3 GETs (~$0.0000012), in-region S3 transfer and
# intra-VPC transfer are free, and 5 GiB of Standard storage for the ~20 minutes
# before the EXIT trap deletes it is ~$0.00004. WALL CLOCK is the real cost and
# is NOT measured: generating the fixture, uploading it and reading it twice is
# ~20 GiB of I/O, so budget several minutes on a suite already measured at
# 21-35 min. The group prints its own elapsed seconds in every line so the NEXT
# run has a measurement instead of this estimate.
#
# OPT-IN. Runs only with opt_in.large_objects = true in the configuration (T59a NOT-RUN naming it otherwise),
# because the round trip is the run's largest upload and its longest wait.
#
# DISK. Needs the fixture on local disk (WORKDIR, /tmp) plus ~1 GiB of slack; the
# reads stream into `md5sum` and are never written to disk. The precondition
# checks free space and fails naming it rather than filling the volume.
#
# COLD CACHE BY CONSTRUCTION. Seeded DIRECT to S3 over the dualstack endpoint,
# never through the proxy — a proxied PUT is write-through cached, and T59a's
# whole point is the cold read. (5 GiB is far above the 256 MiB
# write_cache_max_object_size anyway, but the direct seed does not depend on
# that.) Same requirement as T30/T38/T44/T55.
#
# THE PREDICATES, EACH NAMED:
#   - `reserved_bytes` (T59c): src/metrics.rs `inflight_memory`, the same figure
#     T40h samples; an over-bound cached range must be STREAMED, so the ledger
#     must not see it.
#   - `buffered_serve_peak_materialised_bytes` (T59d/T59e): the atomic at
#     `BUFFERED_SERVE_PEAK_MATERIALISED_BYTES` in src/http_proxy.rs, raised ONLY by
#     `note_buffered_serve_materialised` via `fetch_max`, read by
#     `buffered_serve_peak_materialised_bytes()`, published under
#     `inflight_memory` (src/metrics.rs:1175). A HEAD is metadata-only, so it reaches no buffered serve and the gauge cannot move.
#   - `buffered_serve_size_le_8mib_total` (T59e): the DISJOINT bucket array at
#     `BUFFERED_SERVE_SIZE_BUCKETS` in src/http_proxy.rs, incremented on the same
#     call as the peak above. `le_8mib` covers
#     1048577..8388608 bytes ONLY; 1 MiB and under land in a different bucket.
#     Both counters are raised from two call sites: `serve_range_from_cache_buffered`,
#     the ranged buffered serve, which is what T59e drives, and
#     `serve_full_object_from_cache`, the no-`Range` whole-object serve, via
#     `note_buffered_serve_materialised_full_object`.
#
# WHY THE CONTROL IS A BUCKET COUNTER AND NOT THE GAUGE. The gauge is a
# monotonic HIGH-WATER MARK (`fetch_max`), so "the control raised it" is not
# assertable — by the time T59 runs, earlier groups have almost certainly already
# set a peak above anything a control read would materialise, and the control
# would pass or fail for reasons unrelated to itself. T59e therefore drives a
# small (1.5 MiB) RANGED cached read of a 2 MiB object, which is within the bound
# and so takes the ranged buffered path, and asserts the BUCKET counter moved while
# reporting the gauge's value. An earlier form was a no-`Range` WHOLE-OBJECT read,
# and that was a defect, not a product finding — see T59e's own block for the evidence
# and the traced path. That is what makes T59d's negative reading trustworthy: an
# unreadable gauge yields the literal UNREADABLE (never 0), and a run where the
# buffered path is not being counted at all fails T59e instead of passing T59d
# vacuously.
#
# LINE COUNT: exactly 5 lines (T59a-T59e) in EVERY state. Any unmet precondition
# emits the cause on T59a and four skip lines. T59a's class says what stopped it: NOT-RUN
# for a client or configuration that cannot hold the fixture (cache.max_cache_size
# unreadable or too small, the cache too full, too little room under the work directory),
# APPARATUS for a figure the client could not read or a client tool that failed (df, the
# fixture's generation or md5, the direct seed, the presign). A T59_SIZE_BYTES at or below
# the bound is refused as FAIL.
#
# RED-SIDE LEVERS (not taken):
#   - a build without the buffered-serve bound: T59c fails "PRODUCT — reserved_bytes rose to ..." as the
#     over-bound cached read is materialised against the ledger;
#   - a build whose HEAD path consults the body (revert the metadata-only HEAD,
#     or call get_cached_range_data from the HEAD arm): T59d fails "PRODUCT — the
#     peak materialised gauge moved A->B across a metadata-only HEAD";
#   - BUFFERED_OPERATION_BOUND = 0: T59e fails "the 1.5 MiB cached RANGED control
#     read moved no <= 8 MiB size bucket", because nothing takes the buffered path;
#   - reverting the whole-object counting: T59e is UNAFFECTED, by
#     design. Its assertion is true on both trees, which is why the fix was the
#     `Range` header and not an assertion against the whole-object counter;
#   - T59_SIZE_BYTES set below the bound: T59c passes vacuously, which is why the
#     precondition refuses any size at or under the 8 MiB bound.
echo ""
echo "T59: a 5 GiB single GET round-trips, and HEAD materialises nothing"
echo "  GROUP_START_EPOCH T59 $(date +%s)"
T59_PROXY="${T59_PROXY:-${T40_PROXY:-${DV_P1}}}"
T59_SIZE_BYTES="${T59_SIZE_BYTES:-5368709120}"
T59_BOUND=8388608
T59_CTL_BYTES=2097152
T59_START_EPOCH=$(date +%s)
T59_SRC="${WORKDIR}/t59-large.bin"
T59_BLOCK="${WORKDIR}/t59-block.bin"
T59_KEY="$(dv_key t59-large/premise.bin)"
T59_CTL_KEY="$(dv_key t59-large/control.bin)"
T59_PRE=""
T59_PRE_CLASS=fail
# The proxy declines to cache an object larger than its whole cache (cache.max_cache_size), by design, so T59b could
# not pass. Read from proxy_config.file; left out of it, the proxy's default of 10 GiB applies.
T59_MAXC=$(dv_proxy_cfg_u64 cache.max_cache_size 10737418240)
# The same decline fires when the cache's current total plus the fixture passes the limit, so a cache that earlier
# groups or earlier runs have filled cannot pass T59b either. Read from the pinned proxy's /metrics, both shared-cache
# figures; unreadable, the group runs and judges as it would without this check.
T59_TOTAL=$(ledger_metric "$T59_PROXY" cache total_cache_size)
T59_LIMIT=$(ledger_metric "$T59_PROXY" cache max_cache_size_limit)
# Free space on WORKDIR's filesystem, in bytes, for the fixture plus 1 GiB slack.
T59_FREE=$(df -kP "$WORKDIR" 2>/dev/null | awk 'NR==2 {print $4 * 1024}')
if [[ "${DV_OPT_IN_LARGE_OBJECTS:-false}" != true ]]; then
    T59_PRE_CLASS=notrun
    T59_PRE="PRECONDITION MISSING — opt_in.large_objects is not true in ${DV_CONFIG_PATH}, so the ${T59_SIZE_BYTES}-byte round trip (a direct upload and two reads through the proxy) was not run; set it to true to run it"
elif ! [[ "$T59_SIZE_BYTES" =~ ^[0-9]+$ ]] || (( T59_SIZE_BYTES <= T59_BOUND )); then
    T59_PRE="PRECONDITION REFUSED — T59_SIZE_BYTES='${T59_SIZE_BYTES}' is not an integer above the ${T59_BOUND}-byte buffered-operation bound. At or below the bound the cached read is allowed to materialise, so T59c would pass vacuously and assert nothing about the 5 GiB round trip"
elif [[ "$T59_MAXC" == UNREADABLE ]]; then
    T59_PRE_CLASS=notrun
    T59_PRE="PRECONDITION MISSING — cache.max_cache_size in ${DV_FLEET_CONFIG} could not be read as a whole number of bytes, so whether the ${T59_SIZE_BYTES}-byte fixture fits the cache is unknown; write it as a plain integer to run it"
elif [[ "$T59_MAXC" =~ ^[0-9]+$ ]] && (( T59_SIZE_BYTES > T59_MAXC )); then
    T59_PRE_CLASS=notrun
    T59_PRE="PRECONDITION MISSING — the ${T59_SIZE_BYTES}-byte fixture is larger than the proxy's cache.max_cache_size (${T59_MAXC}, read from ${DV_FLEET_CONFIG}), and the proxy declines to cache an object larger than the cache; set cache.max_cache_size above ${T59_SIZE_BYTES} to run it"
elif [[ "$T59_TOTAL" =~ ^[0-9]+$ && "$T59_LIMIT" =~ ^[0-9]+$ ]] && (( T59_LIMIT > 0 && T59_TOTAL + T59_SIZE_BYTES > T59_LIMIT )); then
    T59_PRE_CLASS=notrun
    T59_PRE="PRECONDITION MISSING — the cache already holds ${T59_TOTAL} bytes (cache.total_cache_size on ${T59_PROXY}), and with the ${T59_SIZE_BYTES}-byte fixture it would pass cache.max_cache_size_limit (${T59_LIMIT}), so the proxy declines to cache the cold read and T59b could not pass; run T59 with at least ${T59_SIZE_BYTES} bytes free under cache.max_cache_size"
elif ! [[ "$T59_FREE" =~ ^[0-9]+$ ]]; then
    T59_PRE_CLASS=apparatus
    T59_PRE="APPARATUS — free space on ${WORKDIR} could not be read (df returned '${T59_FREE}'), so a ${T59_SIZE_BYTES}-byte fixture was not generated; product verdict UNKNOWN"
elif (( T59_FREE < T59_SIZE_BYTES + 1073741824 )); then
    # The client's disk, not the proxy: NOT-RUN. WORKDIR is under /tmp, a tmpfs of half the memory on some hosts.
    T59_PRE_CLASS=notrun
    T59_PRE="PRECONDITION MISSING — ${WORKDIR} has ${T59_FREE} bytes free, below the ${T59_SIZE_BYTES}-byte fixture plus 1 GiB slack. Run from a host with room, or set T59_SIZE_BYTES lower (must stay above the ${T59_BOUND}-byte bound); the 5 GiB round trip is UNVERIFIED on this run"
fi

if [[ -z "$T59_PRE" ]]; then
    # 64 MiB of /dev/urandom repeated to size: /dev/urandom alone is the slowest
    # part of the fixture, and LZ4's window is far below 64 MiB so repetition
    # does not make any single range artificially compressible.
    dd if=/dev/urandom of="$T59_BLOCK" bs=1M count=64 2>/dev/null || true
    : > "$T59_SRC"
    T59_BLOCKS=$(( (T59_SIZE_BYTES + 67108863) / 67108864 ))
    for _ in $(seq 1 "$T59_BLOCKS"); do cat "$T59_BLOCK" >> "$T59_SRC"; done
    truncate -s "$T59_SIZE_BYTES" "$T59_SRC" 2>/dev/null || true
    rm -f "$T59_BLOCK"
    head -c "$T59_CTL_BYTES" "$T59_SRC" > "${WORKDIR}/t59-ctl.bin"
    T59_ACTUAL=$(wc -c < "$T59_SRC" 2>/dev/null || echo 0)
    T59_MD5=$(md5sum < "$T59_SRC" 2>/dev/null | cut -d' ' -f1)
    T59_CTL_MD5=$(md5sum < "${WORKDIR}/t59-ctl.bin" 2>/dev/null | cut -d' ' -f1)
    if [[ "$T59_ACTUAL" != "$T59_SIZE_BYTES" || -z "$T59_MD5" || -z "$T59_CTL_MD5" ]]; then
        T59_PRE_CLASS=apparatus
        T59_PRE="APPARATUS — the local fixture is ${T59_ACTUAL} bytes (wanted ${T59_SIZE_BYTES}) or its md5 was unreadable, so nothing was uploaded; product verdict UNKNOWN"
    elif ! HTTP_PROXY= HTTPS_PROXY= NO_PROXY="*" aws s3 cp "$T59_SRC" "s3://${BUCKET}/${T59_KEY}" \
            --endpoint-url "${DV_DIRECT_EP}" --region "${DV_S3_REGION}" \
            --quiet --no-cli-pager 2>"${WORKDIR}/t59-seed.err" \
        || ! HTTP_PROXY= HTTPS_PROXY= NO_PROXY="*" aws s3 cp "${WORKDIR}/t59-ctl.bin" "s3://${BUCKET}/${T59_CTL_KEY}" \
            --endpoint-url "${DV_DIRECT_EP}" --region "${DV_S3_REGION}" \
            --quiet --no-cli-pager 2>>"${WORKDIR}/t59-seed.err"; then
        # The last lines of the CLI's stderr go in the message, so an intermittent seed failure names its own cause.
        T59_SEED_ERR=$(grep -v '^[[:space:]]*$' "${WORKDIR}/t59-seed.err" 2>/dev/null | tail -n 3 | tr -d '\r' | tr '\n' '|' | sed 's/|$//' | cut -c1-600)
        T59_PRE_CLASS=apparatus
        T59_PRE="APPARATUS — the direct-to-S3 seed of ${T59_KEY} (${T59_SIZE_BYTES} bytes) or its ${T59_CTL_BYTES}-byte control failed (last lines of aws s3 cp's stderr: ${T59_SEED_ERR:-no error output}), so no cold proxied read was attempted; product verdict UNKNOWN"
    else
        T59_URL=$(HTTP_PROXY= HTTPS_PROXY= NO_PROXY="*" aws s3 presign "s3://${BUCKET}/${T59_KEY}" \
            --endpoint-url "$ENDPOINT" --region "${DV_S3_REGION}" --expires-in 3600 --no-cli-pager 2>/dev/null || echo "")
        T59_CTL_URL=$(HTTP_PROXY= HTTPS_PROXY= NO_PROXY="*" aws s3 presign "s3://${BUCKET}/${T59_CTL_KEY}" \
            --endpoint-url "$ENDPOINT" --region "${DV_S3_REGION}" --expires-in 3600 --no-cli-pager 2>/dev/null || echo "")
        if [[ -z "$T59_URL" || -z "$T59_CTL_URL" ]]; then
            T59_PRE_CLASS=apparatus
            T59_PRE="APPARATUS — presigning ${T59_KEY} or its control through ${ENDPOINT} failed, so no proxied read was attempted; product verdict UNKNOWN"
        fi
    fi
fi

if [[ -n "$T59_PRE" ]]; then
    "$T59_PRE_CLASS" "T59a: ${T59_PRE}"
    notrun "T59b: skipped — see T59a, no cached re-read judged"
    notrun "T59c: skipped — see T59a, no over-bound cached read judged, so reserved_bytes was not sampled"
    notrun "T59d: skipped — see T59a, no HEAD judged against the peak materialised gauge"
    notrun "T59e: skipped — see T59a, the buffered-path control did not run"
else
    # ── T59a: the COLD read. One GET through the pinned proxy, streamed into
    # md5sum so the 5 GiB never lands on disk twice. --proxy, never HTTP_PROXY:
    # curl ignores the uppercase form (measured).
    T59_COLD_T0=$(date +%s)
    T59_COLD_MD5=$(curl -sS --proxy "$(dv_px "${T59_PROXY}")" --max-time 1800 \
        --dump-header "${WORKDIR}/t59-cold.headers" --output - "$T59_URL" 2>/dev/null \
        | md5sum | cut -d' ' -f1)
    T59_COLD_SECS=$(( $(date +%s) - T59_COLD_T0 ))
    T59_COLD_STATUS=$(awk 'NR==1 {print $2}' "${WORKDIR}/t59-cold.headers" 2>/dev/null || echo missing)
    if [[ "$T59_COLD_MD5" == "$T59_MD5" && "$T59_COLD_STATUS" == "200" ]]; then
        pass "T59a: a ${T59_SIZE_BYTES}-byte single object read COLD through ${T59_PROXY} in one GET is byte-exact (md5 ${T59_MD5}, http=200, ${T59_COLD_SECS}s)"
    else
        fail "T59a: the ${T59_SIZE_BYTES}-byte cold single GET through ${T59_PROXY} expected http=200 and md5 ${T59_MD5}; got http=${T59_COLD_STATUS:-missing} md5=${T59_COLD_MD5:-<none>} after ${T59_COLD_SECS}s"
    fi

    # ── T59b/T59c: the CACHED re-read, byte-exact and HIT, with reserved_bytes
    # sampled throughout (T40h's pattern: the read runs in the background and the
    # ledger figure is polled until the .rc marker appears).
    T59_RESERVED_BEFORE=$(ledger_metric "$T59_PROXY" inflight_memory reserved_bytes)
    rm -f "${WORKDIR}/t59-warm.rc" "${WORKDIR}/t59-warm.md5"
    T59_WARM_T0=$(date +%s)
    (
        curl -sS --proxy "$(dv_px "${T59_PROXY}")" --max-time 1800 \
            --dump-header "${WORKDIR}/t59-warm.headers" --output - "$T59_URL" 2>/dev/null \
            | md5sum | cut -d' ' -f1 > "${WORKDIR}/t59-warm.md5"
        echo "$?" > "${WORKDIR}/t59-warm.rc"
    ) &
    T59_WARM_PID=$!
    T59_SAMPLES=0
    T59_UNREADABLE=0
    T59_MAX=0
    while [[ ! -e "${WORKDIR}/t59-warm.rc" ]]; do
        T59_S=$(ledger_metric "$T59_PROXY" inflight_memory reserved_bytes)
        if [[ "$T59_S" =~ ^[0-9]+$ ]]; then
            T59_SAMPLES=$((T59_SAMPLES + 1))
            if (( T59_S > T59_MAX )); then T59_MAX="$T59_S"; fi
        else
            T59_UNREADABLE=$((T59_UNREADABLE + 1))
        fi
        sleep 0.5
    done
    wait "$T59_WARM_PID" 2>/dev/null || true
    T59_WARM_SECS=$(( $(date +%s) - T59_WARM_T0 ))
    T59_WARM_MD5=$(cat "${WORKDIR}/t59-warm.md5" 2>/dev/null || echo "")
    T59_WARM_STATUS=$(awk 'NR==1 {print $2}' "${WORKDIR}/t59-warm.headers" 2>/dev/null || echo missing)
    T59_WARM_XCACHE=$(grep -im1 '^x-cache:' "${WORKDIR}/t59-warm.headers" 2>/dev/null | cut -d: -f2- | tr -d ' \r\n' || true)
    if [[ "$T59_WARM_MD5" == "$T59_MD5" && "$T59_WARM_STATUS" == "200" && "$T59_WARM_XCACHE" == "HIT" ]]; then
        pass "T59b: the re-read of the same ${T59_SIZE_BYTES}-byte object was served from cache byte-exact (http=200 x-cache=HIT md5 ${T59_MD5}, ${T59_WARM_SECS}s vs ${T59_COLD_SECS}s cold)"
    else
        fail "T59b: the cached re-read expected http=200 x-cache=HIT md5 ${T59_MD5}; got http=${T59_WARM_STATUS:-missing} x-cache=${T59_WARM_XCACHE:-<absent>} md5=${T59_WARM_MD5:-<none>} after ${T59_WARM_SECS}s (no x-cache at all means it forwarded to S3, so the cold read cached nothing)"
    fi
    # String guard before any arithmetic on the sampled figure — see the
    # metric_sentinel banner; UNREADABLE in `(( ))` exits the shell.
    if ! [[ "$T59_RESERVED_BEFORE" =~ ^[0-9]+$ ]] || (( T59_SAMPLES < 4 )); then
        apparatus "T59c: APPARATUS — reserved_bytes before=${T59_RESERVED_BEFORE}, ${T59_SAMPLES} readable / ${T59_UNREADABLE} unreadable samples across the ${T59_WARM_SECS}s cached read; need a numeric baseline and >= 4 samples to vouch for the window. NOT a product verdict. CAUSE: $(metrics_cause "${T59_PROXY}" inflight_memory reserved_bytes)"
    elif (( T59_MAX > T59_RESERVED_BEFORE )); then
        fail "T59c: PRODUCT — reserved_bytes rose to ${T59_MAX} (from ${T59_RESERVED_BEFORE}) while a ${T59_SIZE_BYTES}-byte cached object was read, so an object far above the ${T59_BOUND}-byte bound was materialised against the ledger rather than streamed"
    else
        pass "T59c: reserved_bytes never rose above ${T59_RESERVED_BEFORE} across ${T59_SAMPLES} samples of the ${T59_SIZE_BYTES}-byte cached read, so the whole object was streamed and none of it was materialised"
    fi

    # ── T59d: a HEAD of the large cached object must not move the peak
    # materialised gauge. HEAD is metadata-only, so it reaches no
    # buffered serve; the gauge is raised only by `note_buffered_serve_materialised`
    # in src/http_proxy.rs (cited by SYMBOL, not line — this citation has gone stale
    # twice: `grep -n 'fn note_buffered_serve_materialised' src/http_proxy.rs`).
    # WHY THIS IS NOT `curl -I` AGAINST $T59_URL. That
    # form reported `http=403` and the HEAD clause went UNVERIFIED. `aws s3 presign` signs the GET
    # method — SigV4's canonical request BEGINS with the HTTP verb — so `curl -I` against
    # a presigned GET URL is a HEAD carrying a GET signature, and the signature cannot
    # match. `aws s3 presign` cannot emit a HEAD URL at all, so this is not fixable by
    # presigning differently.
    #
    # WHICH PARTY REFUSED IT: S3, not the proxy. The proxy has exactly two 403 sites
    # (`grep -n 'StatusCode::FORBIDDEN' src/http_proxy.rs`): the destination-policy
    # rejection at src/http_proxy.rs:1796 and the expired-presigned-URL check at :3061.
    # Neither can fire here — T59a/T59b drove GETs through the SAME proxy at the SAME host
    # with the SAME URL seconds earlier and got http=200, which rules out the policy
    # rejection, and the URL is presigned `--expires-in 3600` inside this group, which
    # rules out expiry (and that check is method-agnostic in any case). Meanwhile :12904
    # documents the forward path's contract — a 4xx from S3 is returned to the client
    # unchanged — and :4616/:8899 are the sites that handle a FORBIDDEN *received from*
    # upstream. So the 403 was minted by S3 and relayed.
    #
    # THE INSTRUMENT: a correctly SigV4 **header**-signed HEAD from the AWS CLI, pinned
    # the T14/T39 way. HTTP_PROXY is honoured by the AWS CLI (botocore reads both cases,
    # unlike curl, which reads only the lowercase form) so the request is DIALLED at
    # $T59_PROXY while the signed Host stays s3.<region>.amazonaws.com — which is what
    # makes the per-process peak gauge below a reading of the instance the HEAD went to.
    # NO_PROXY keeps the IMDS credential fetch off the proxy. Do not "harmonise" this onto
    # curl's --proxy: curl cannot sign.
    #
    # ContentLength is asserted, not just the exit status: a HEAD that returns the
    # fixture's own byte count proves it reached the proxy's metadata path for THIS object
    # and came back with real metadata, where `rc=0` alone would also be satisfied by a
    # HEAD of something else.
    T59_PEAK_BEFORE=$(ledger_metric "$T59_PROXY" inflight_memory buffered_serve_peak_materialised_bytes)
    T59_HEAD_OUT=$(HTTP_PROXY="$(dv_px "${T59_PROXY}")" NO_PROXY="169.254.169.254" \
        aws s3api head-object --bucket "$BUCKET" --key "$T59_KEY" \
        --endpoint-url "$ENDPOINT" --region "${DV_S3_REGION}" --no-cli-pager 2>&1)
    T59_HEAD_RC=$?
    T59_HEAD_LEN=$(printf '%s' "$T59_HEAD_OUT" | python3 -c "
import sys, json
try:
    print(json.load(sys.stdin)['ContentLength'])
except Exception:
    print('UNREADABLE')
" 2>/dev/null || echo UNREADABLE)
    T59_PEAK_AFTER=$(ledger_metric "$T59_PROXY" inflight_memory buffered_serve_peak_materialised_bytes)
    if [[ "$T59_PEAK_BEFORE" == "UNREADABLE" || "$T59_PEAK_AFTER" == "UNREADABLE" ]]; then
        T59D=(apparatus "T59d: APPARATUS — inflight_memory.buffered_serve_peak_materialised_bytes was unreadable (before=${T59_PEAK_BEFORE} after=${T59_PEAK_AFTER}), so the HEAD clause is UNVERIFIED and this is NOT a product verdict. CAUSE: $(metrics_cause "${T59_PROXY}" inflight_memory buffered_serve_peak_materialised_bytes)")
    elif (( T59_HEAD_RC != 0 )) || [[ "$T59_HEAD_LEN" != "$T59_SIZE_BYTES" ]]; then
        T59D=(apparatus "T59d: APPARATUS — the signed HEAD of ${T59_KEY} through ${T59_PROXY} exited rc=${T59_HEAD_RC} with ContentLength=${T59_HEAD_LEN} (wanted ${T59_SIZE_BYTES}), so no HEAD reached the proxy's metadata path for this object and the HEAD clause is UNVERIFIED — NOT a product verdict (peak ${T59_PEAK_BEFORE}->${T59_PEAK_AFTER}). CLI said: ${T59_HEAD_OUT//$'\n'/ }")
    elif [[ "$T59_PEAK_BEFORE" != "$T59_PEAK_AFTER" ]]; then
        T59D=(fail "T59d: PRODUCT — the peak materialised gauge moved ${T59_PEAK_BEFORE}->${T59_PEAK_AFTER} across a HEAD of the ${T59_SIZE_BYTES}-byte cached object, so the HEAD path materialised a buffer (a HEAD is metadata-only and must not)")
    else
        T59D=(pass "T59d: a HEAD of the ${T59_SIZE_BYTES}-byte cached object left buffered_serve_peak_materialised_bytes unchanged at ${T59_PEAK_AFTER} — trustworthy because T59e shows the same reader and the buffered path both live in this run")
    fi

    # ── T59e: the control that makes T59d's negative reading mean something.
    #
    # WHY IT IS A **RANGED** READ. An earlier form drove a
    # 2 MiB no-`Range` WHOLE-OBJECT read and assert `buffered_serve_size_le_8mib_total`
    # moved. On the fleet the read was served `x-cache=HIT` byte-exact and the bucket did
    # not move (36 -> 36), and T59e reported that as "NO buffered serve is being counted on
    # this proxy" — a product indictment. The product reading was WRONG and the assertion
    # was the defect: a no-`Range` whole-object hit takes
    # `Self::serve_full_object_from_cache`, not the ranged buffered serve, and at that
    # commit NOTHING counted the whole-object path in the size buckets. The request it issued could
    # not move the counter it asserted.
    #
    # THE PATH THIS CONTROL NOW TAKES, traced. A `Range` header routes the cached hit to
    # `Self::serve_range_from_cache_buffered`, which calls `Self::get_cached_range_data`
    # and then `note_buffered_serve_materialised(range_data.len())` UNCONDITIONALLY
    # — the same `range_data.len()` it puts in the 206's
    # `content-length`, so the figure bucketed is the REQUESTED range length. That function
    # (`note_buffered_serve_materialised`) is the sole raiser of both
    # `BUFFERED_SERVE_SIZE_BUCKETS` and `BUFFERED_SERVE_PEAK_MATERIALISED_BYTES`, the
    # latter being the figure T59d reads.
    #
    # THE BUCKET BOUNDARY, stated rather than assumed, because the buckets are DISJOINT and
    # an adjacent one is the classic vacuity trap: `le_64kib` is <= 65536, `le_1mib` is
    # 65537..1048576, `le_8mib` is 1048577..8388608 (= BUFFERED_OPERATION_BOUND), `gt_8mib`
    # above. So the requested length must land strictly INSIDE (1 MiB, 8 MiB] or the
    # assertion goes red for a reason unrelated to the property — a 1 MiB range would land
    # in `le_1mib` and read as "the buffered path is not counted". The range below is
    # 1,572,864 bytes, which is 1.5 MiB: comfortably above 1 MiB and 5.3x under the bound,
    # so it both materialises (it is under the bound, so `may_materialise` admits it) and
    # counts where asserted. The first arm asserts that arithmetic so a later change to
    # T59_CTL_BYTES cannot silently make this vacuous again.
    #
    # A WARM FIXTURE is sound here because the increment is not conditional on where the
    # bytes came from: every buffered serve materialises the range into one buffer and
    # counts it, and the proxy keeps no copy of range bytes in memory that could answer
    # instead. So a warm fixture cannot make this control pass or fail for a reason
    # unrelated to the buffered path.
    #
    # The gauge itself is a monotonic high-water mark, so it is REPORTED here and not
    # asserted — see the banner.
    T59_CTL_RANGE_START=524288
    T59_CTL_RANGE_LEN=$(( T59_CTL_BYTES - T59_CTL_RANGE_START ))
    T59_CTL_RANGE_MD5=$(tail -c "$T59_CTL_RANGE_LEN" "${WORKDIR}/t59-ctl.bin" 2>/dev/null | md5sum | cut -d' ' -f1)
    # Warm the whole object into the cache first, then let the journal consolidate. The
    # BEFORE reading is taken AFTER this warm-up, never before it: on a tree where the
    # whole-object path IS counted, a BEFORE captured ahead of the warm-up would let the
    # warm-up's own increment satisfy the assertion while the measured ranged read counted
    # nothing — the assertion would pass without its subject having run.
    curl -sS --proxy "$(dv_px "${T59_PROXY}")" --max-time 120 --output "${WORKDIR}/t59-ctl-warm1.bin" \
        "$T59_CTL_URL" >/dev/null 2>&1 || true
    sleep 6
    T59_CTL_BUCKET_BEFORE=$(ledger_metric "$T59_PROXY" inflight_memory buffered_serve_size_le_8mib_total)
    T59_CTL_MD5_GOT=$(curl -sS --proxy "$(dv_px "${T59_PROXY}")" --max-time 120 \
        --header "Range: bytes=${T59_CTL_RANGE_START}-$(( T59_CTL_BYTES - 1 ))" \
        --dump-header "${WORKDIR}/t59-ctl.headers" --output - "$T59_CTL_URL" 2>/dev/null \
        | md5sum | cut -d' ' -f1)
    T59_CTL_XCACHE=$(grep -im1 '^x-cache:' "${WORKDIR}/t59-ctl.headers" 2>/dev/null | cut -d: -f2- | tr -d ' \r\n' || true)
    T59_CTL_STATUS=$(awk 'NR==1 {print $2}' "${WORKDIR}/t59-ctl.headers" 2>/dev/null || echo missing)
    T59_CTL_BUCKET_AFTER=$(ledger_metric "$T59_PROXY" inflight_memory buffered_serve_size_le_8mib_total)
    # A cached range at or above cache.disk_streaming_threshold is streamed from disk and never reaches the buffered serve,
    # so the control proves something only when the threshold is above its length. Left out of proxy_config.file, the
    # proxy's default of 1 MiB applies.
    T59_DST=$(dv_proxy_cfg_u64 cache.disk_streaming_threshold 1048576)
    if [[ "$T59_DST" == UNSET ]]; then
        T59E=(notrun "T59e: PRECONDITION MISSING — proxy_config.file is not set in ${DV_CONFIG_PATH} (or cannot be read), so whether cache.disk_streaming_threshold exceeds the ${T59_CTL_RANGE_LEN}-byte control range, which decides whether the control reaches the buffered serve at all, is unknown")
    elif [[ "$T59_DST" == UNREADABLE ]]; then
        T59E=(notrun "T59e: PRECONDITION MISSING — cache.disk_streaming_threshold in ${DV_FLEET_CONFIG} could not be read as a whole number of bytes, so whether it exceeds the ${T59_CTL_RANGE_LEN}-byte control range, which decides whether the control reaches the buffered serve at all, is unknown; write it as a plain integer to run it")
    elif ! [[ "$T59_DST" =~ ^[0-9]+$ ]] || (( T59_DST <= T59_CTL_RANGE_LEN )); then
        T59E=(notrun "T59e: PRECONDITION MISSING — cache.disk_streaming_threshold in ${DV_FLEET_CONFIG} is ${T59_DST}, not above the ${T59_CTL_RANGE_LEN}-byte control range, so the proxy streams the control from disk and the buffered serve it checks is never reached; set it above ${T59_CTL_RANGE_LEN} (the fleet uses 268435456) to run it")
    elif (( T59_CTL_RANGE_LEN <= 1048576 || T59_CTL_RANGE_LEN > T59_BOUND )); then
        T59E=(apparatus "T59e: PRECONDITION REFUSED — the control range is ${T59_CTL_RANGE_LEN} bytes, outside the (1048576, ${T59_BOUND}] window that the le_8mib bucket covers, so asserting that bucket would be asserting an ADJACENT figure. Fix T59_CTL_BYTES/T59_CTL_RANGE_START, not the assertion. APPARATUS, not a product verdict")
    elif [[ "$T59_CTL_BUCKET_BEFORE" == "UNREADABLE" || "$T59_CTL_BUCKET_AFTER" == "UNREADABLE" ]]; then
        T59E=(apparatus "T59e: APPARATUS — inflight_memory.buffered_serve_size_le_8mib_total was unreadable (before=${T59_CTL_BUCKET_BEFORE} after=${T59_CTL_BUCKET_AFTER}), so the buffered path was NOT shown live in this run and T59d's unchanged gauge proves nothing. CAUSE: $(metrics_cause "${T59_PROXY}" inflight_memory buffered_serve_size_le_8mib_total)")
    elif [[ "$T59_CTL_MD5_GOT" != "$T59_CTL_RANGE_MD5" || "$T59_CTL_XCACHE" != "HIT" || "$T59_CTL_STATUS" != "206" ]]; then
        T59E=(fail "T59e: the ${T59_CTL_RANGE_LEN}-byte RANGED control read (bytes=${T59_CTL_RANGE_START}-$(( T59_CTL_BYTES - 1 ))) expected http=206 x-cache=HIT md5 ${T59_CTL_RANGE_MD5}; got http=${T59_CTL_STATUS:-missing} x-cache=${T59_CTL_XCACHE:-<absent>} md5=${T59_CTL_MD5_GOT:-<none>}, so the control was not a cached within-bound RANGED serve and cannot vouch for T59d (buckets ${T59_CTL_BUCKET_BEFORE}->${T59_CTL_BUCKET_AFTER})")
    elif (( T59_CTL_BUCKET_AFTER <= T59_CTL_BUCKET_BEFORE )); then
        T59E=(fail "T59e: the ${T59_CTL_RANGE_LEN}-byte cached RANGED control read moved no <= 8 MiB size bucket (${T59_CTL_BUCKET_BEFORE}->${T59_CTL_BUCKET_AFTER}) even though it was served http=206 x-cache=HIT byte-exact, so note_buffered_serve_materialised, the size buckets' only increment, which serve_range_from_cache_buffered calls, did not count it on ${T59_PROXY} and T59d's unchanged gauge is not evidence about HEAD")
    else
        T59E=(pass "T59e: a ${T59_CTL_RANGE_LEN}-byte within-bound RANGED cached read moved buffered_serve_size_le_8mib_total ${T59_CTL_BUCKET_BEFORE}->${T59_CTL_BUCKET_AFTER} while served http=206 x-cache=HIT byte-exact, so the ranged buffered path and its counters are live in this run (peak gauge reads ${T59_PEAK_AFTER:-unread}; it is a monotonic high-water mark and is deliberately not asserted to move)")
    fi
    # T59d's unchanged gauge is evidence only when T59e showed the buffered path and its reader live in this run, so its
    # verdict waits for T59e's. When T59e could not show that, T59d reads NOT-RUN with T59e's cause (T59e did not run) or
    # APPARATUS (T59e ran and did not show it), never a PASS that leans on a control that did not pass.
    if [[ "${T59D[0]}" == pass && "${T59E[0]}" == notrun ]]; then
        T59D=(notrun "T59d: PRECONDITION MISSING — a HEAD of the ${T59_SIZE_BYTES}-byte cached object left buffered_serve_peak_materialised_bytes unchanged at ${T59_PEAK_AFTER}, but the control that makes an unchanged gauge evidence did not run (${T59E[1]#T59e: }), so the reading says nothing about HEAD")
    elif [[ "${T59D[0]}" == pass && "${T59E[0]}" != pass ]]; then
        T59D=(apparatus "T59d: APPARATUS — a HEAD of the ${T59_SIZE_BYTES}-byte cached object left buffered_serve_peak_materialised_bytes unchanged at ${T59_PEAK_AFTER}, but T59e did not show the buffered path and its reader live in this run (it reads ${T59E[0]^^}), so the HEAD clause is UNVERIFIED; product verdict UNKNOWN")
    fi
    "${T59D[@]}"
    "${T59E[@]}"
    rm -f "${WORKDIR}/t59-"*
fi
echo "  T59 elapsed: $(( $(date +%s) - T59_START_EPOCH ))s (fixture ${T59_SIZE_BYTES} bytes; record this so the next run budgets from a measurement, not the banner's estimate)"

