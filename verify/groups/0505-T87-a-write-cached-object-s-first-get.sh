# DV_GROUP=T87 DV_ORDER=0505 DV_LINES=1 DV_PLACEMENT=core
DV_GROUP=T87
DV_ORDER=0505
DV_LINES=1
# >>> GROUP T87 (selectable alone: DV_ONLY_GROUP=T87)
# ── T87: a write-cached object's first GET debits the write-cache counter ─────
#
# WHAT IT VERIFIES. An object PUT through the proxy is stored in the write cache: its
# ranges are staged, and `cache_size.write_cache_size`, the event-maintained write-cache
# counter, is credited by their compressed bytes. Its first GET through the proxy moves it
# to the read cache (graduation, counted by `write_cache.graduations_total`). That GET must
# also take the staged bytes back out of the counter, at once and at every value of
# `write_cache.staged_authority_epoch`: the proxy that graduates the object subtracts the
# .meta's staged compressed bytes under the key's metadata lock
# (`CacheManager::debit_graduation`, src/cache.rs), and the next consolidation cycle
# applies the delta to the shared size state. Without it the counter keeps every
# graduated object's bytes until a validation scan re-grounds it.
#
# WHY THIS FIGURE AND NOT `cache.write_cache_size`. At epoch 1 `cache.write_cache_size`
# and `write_cache.resident_bytes` are recomputed from the .meta files by the staged fold,
# which sees the graduated .meta whether or not anything debited, so they fall either way
# (the layer's T51g asserts that fall). The counter is the figure the debit moves, and at
# epoch 0 it is the same figure as `cache.write_cache_size`.
#
# PREDICATE. After the PUT's credit has reached the counter and the counter has stayed
# quiet for one consolidation cycle, a GET that graduated the object (graduations_total
# rose on the pinned proxy and the body is the PUT's) is followed, within the bound, by
# the counter falling to at most (quiet reading - S + S/4), S being the object's staged
# compressed bytes summed from its .meta before the GET with the proxy's own predicate (a
# range counts when `staged` is true, or when it has no `staged` field and the object
# `is_write_cached` or the range is under mpus_in_progress/). The fall is also bounded
# above: over two more consolidation cycles the counter's lowest reading stays within
# S + S/4 of the quiet reading, so a graduation debited twice fails too. The S/4 margin
# absorbs unrelated movement of a fleet-wide counter; a missing debit leaves the fall at 0,
# a double debit makes it 2S.
#
# THE WAITS are positive conditions, bounded, polled every 2 s: the credit (the counter
# rose by at least S from its pre-PUT reading) and the debit (the fall above). Each bound
# is 4 consolidation intervals + 30 s: a delta is flushed by the proxy that took it on its
# next cycle and applied by the cycle that wins the consolidation lock.
#
# NOT A FALL FOR ANOTHER REASON. A validation scan that installs figures re-grounds the
# counter, so `cache_size.last_validation` is read before the GET and at the verdict, and
# a change makes the verdict APPARATUS. A counter that moves by more than S/4 with no
# request in flight is APPARATUS too: a fall could then not be attributed to this GET.
#
# PINNING. Every request goes through one proxy (HTTP_PROXY with the AWS CLI, which
# botocore honours) and graduations_total is read from that proxy's own metrics port,
# because it is per-proxy. The GET is `aws s3api get-object`, which sends no If-Match: a
# client that signs If-Match (the CRT `aws s3 cp`) is forwarded and never graduates.
#
# LINE COUNT: exactly one line in every state.
echo ""
echo "T87: a write-cached object's first GET debits cache_size.write_cache_size by its staged bytes"
echo "  GROUP_START_EPOCH T87 $(date +%s)"
T87_PROXY="${T87_PROXY:-${T51_PROXY:-${DV_P1}}}"
T87_KEY="$(dv_key t87/graduate.bin)"
T87_SIZE=4194304
T87_CI=$(dv_ci_secs)
T87_BOUND=$(( 4 * T87_CI + 30 ))
T87_SEED="${WORKDIR}/t87-seed.bin"
T87_BODY="${WORKDIR}/t87-put.bin"
T87_OUT="${WORKDIR}/t87-get.bin"
T87_V=""
# t87_metric SECTION FIELD — one figure from the pinned proxy's /metrics, or UNREADABLE.
# Parsed with python3, never grep. The sentinel is not arithmetic-safe: every caller's
# string guard comes before its arithmetic.
t87_metric() {
    metric_sentinel "$(curl -sf --connect-timeout 2 --max-time 10 "$(dv_metrics_url "${T87_PROXY}")" 2>/dev/null \
        | python3 -c "
import sys, json
try:
    v = json.load(sys.stdin)[sys.argv[1]][sys.argv[2]]
    print('UNREADABLE' if v is None or isinstance(v, bool) else v)
except Exception:
    print('UNREADABLE')
" "$1" "$2" 2>/dev/null || echo UNREADABLE)"
}
t87_wc() { t87_metric cache_size write_cache_size; }
t87_isnum() { [[ "$1" =~ ^[0-9]+$ ]]; }
# t87_staged META — the object's staged compressed bytes from its .meta, or UNREADABLE.
t87_staged() {
    metric_sentinel "$(python3 -c '
import json, sys
try:
    m = json.load(open(sys.argv[1]))
    wc = bool(m.get("object_metadata", {}).get("is_write_cached", False))
    total = 0
    for r in m.get("ranges", []):
        s = r.get("staged")
        staged = s if s is not None else (wc or "mpus_in_progress/" in r.get("file_path", ""))
        if staged:
            total += int(r["compressed_size"])
    print(total)
except Exception:
    print("UNREADABLE")
' "$1" 2>/dev/null || echo UNREADABLE)"
}
t87_cli() {
    HTTP_PROXY="$(dv_px "${T87_PROXY}")" NO_PROXY="169.254.169.254" aws "$@" \
        --endpoint-url "$ENDPOINT" --region "${DV_S3_REGION}" --no-cli-pager
}
T87_EPOCH=$(t87_metric write_cache staged_authority_epoch)
T87_W0=$(t87_wc)
if [[ -n "$(dv_cache_volume_why)" ]]; then
    T87_V="notrun|$(dv_cache_volume_why), so the object's staged bytes cannot be read from its .meta"
elif [[ ! -r "$CACHE_DIR/metadata" ]]; then
    T87_V="notrun|PRECONDITION MISSING — ${CACHE_DIR}/metadata is not readable here, so the object's staged bytes cannot be read from its .meta"
elif ! t87_isnum "$T87_W0"; then
    T87_V="apparatus|cache_size.write_cache_size is UNREADABLE on ${T87_PROXY} (read '${T87_W0}'), so no credit or debit can be observed; the verdict is UNKNOWN. CAUSE: $(metrics_cause "${T87_PROXY}" cache_size write_cache_size)"
else
    head -c "$T87_SIZE" /dev/urandom > "$T87_SEED"
    head -c "$T87_SIZE" /dev/urandom > "$T87_BODY"
    # Seed DIRECT to S3 first so no cached entry can pre-exist for the key, then PUT through the proxy.
    if ! HTTP_PROXY= HTTPS_PROXY= NO_PROXY="*" aws s3api put-object --bucket "$BUCKET" --key "$T87_KEY" \
            --body "$T87_SEED" --endpoint-url "${DV_DIRECT_EP}" --region "${DV_S3_REGION}" --no-cli-pager >/dev/null 2>&1; then
        T87_V="apparatus|the direct seed of ${T87_KEY} failed, so the cold-entry precondition was never established; the verdict is UNKNOWN"
    elif ! t87_cli s3api put-object --bucket "$BUCKET" --key "$T87_KEY" --body "$T87_BODY" >/dev/null 2>&1; then
        T87_V="apparatus|the PUT of ${T87_KEY} through ${T87_PROXY} failed, so nothing was write-cached; the verdict is UNKNOWN"
    fi
fi
if [[ -z "$T87_V" ]]; then
    t87_m=$(dv_wait_meta "t87/graduate.bin" 40)
    T87_META="${t87_m%%|*}"
    T87_S="UNREADABLE"
    [[ -n "$T87_META" ]] && T87_S=$(t87_staged "$T87_META")
    if [[ -z "$T87_META" ]]; then
        T87_V="notrun|PRECONDITION MISSING — no .meta for ${T87_KEY} appeared within 40 s of the write-through PUT, so the object was not write-cached"
    elif ! t87_isnum "$T87_S" || (( T87_S <= 0 )); then
        T87_V="notrun|PRECONDITION MISSING — the .meta after the write-through PUT records ${T87_S} staged bytes, so the object is not in the write cache and there is no debit to observe"
    fi
fi
if [[ -z "$T87_V" ]]; then
    # The credit: a positive wait for the counter to rise by at least S from its pre-PUT reading.
    t87_t0=$(date +%s); T87_W1="UNREADABLE"
    while :; do
        T87_W1=$(t87_wc)
        if t87_isnum "$T87_W1" && (( T87_W1 >= T87_W0 + T87_S )); then break; fi
        (( $(date +%s) - t87_t0 >= T87_BOUND )) && break
        sleep 2
    done
    T87_CREDIT_SECS=$(( $(date +%s) - t87_t0 ))
    if ! t87_isnum "$T87_W1"; then
        T87_V="apparatus|cache_size.write_cache_size became UNREADABLE while waiting for the PUT's credit; the verdict is UNKNOWN. CAUSE: $(metrics_cause "${T87_PROXY}" cache_size write_cache_size)"
    elif (( T87_W1 < T87_W0 + T87_S )); then
        T87_V="notrun|PRECONDITION MISSING — the PUT's credit of ${T87_S} staged bytes did not reach cache_size.write_cache_size within ${T87_BOUND}s (${T87_W0} -> ${T87_W1}), so a later fall could not be told from the credit arriving"
    else
        # Quiet for one consolidation cycle with no request in flight, then the baseline.
        sleep $(( T87_CI + 2 ))
        T87_WQ=$(t87_wc)
        T87_LV0=$(t87_metric cache_size last_validation)
        T87_TOL=$(( T87_S / 4 ))
        if ! t87_isnum "$T87_WQ"; then
            T87_V="apparatus|cache_size.write_cache_size became UNREADABLE before the GET; the verdict is UNKNOWN. CAUSE: $(metrics_cause "${T87_PROXY}" cache_size write_cache_size)"
        elif (( T87_WQ - T87_W1 > T87_TOL || T87_W1 - T87_WQ > T87_TOL )); then
            T87_V="apparatus|cache_size.write_cache_size moved from ${T87_W1} to ${T87_WQ} over $(( T87_CI + 2 ))s with no request in flight, more than S/4 (${T87_TOL}) of the ${T87_S} staged bytes, so a fall after the GET could not be attributed to it; the verdict is UNKNOWN"
        fi
    fi
fi
if [[ -z "$T87_V" ]]; then
    T87_G0=$(t87_metric write_cache graduations_total)
    rm -f "$T87_OUT"
    t87_cli s3api get-object --bucket "$BUCKET" --key "$T87_KEY" "$T87_OUT" >/dev/null 2>&1 || true
    T87_G1=$(t87_metric write_cache graduations_total)
    T87_S_AFTER=$(t87_staged "$T87_META")
    if ! cmp -s "$T87_OUT" "$T87_BODY"; then
        T87_V="notrun|PRECONDITION MISSING — the GET through ${T87_PROXY} did not return the bytes the PUT wrote, so it cannot be the object's graduating read"
    elif ! t87_isnum "$T87_G0" || ! t87_isnum "$T87_G1"; then
        T87_V="apparatus|write_cache.graduations_total is UNREADABLE on ${T87_PROXY} (${T87_G0} -> ${T87_G1}), so whether the GET graduated the object is UNKNOWN. CAUSE: $(metrics_cause "${T87_PROXY}" write_cache graduations_total)"
    elif (( T87_G1 <= T87_G0 )); then
        T87_V="notrun|PRECONDITION MISSING — write_cache.graduations_total on ${T87_PROXY} did not move across the GET (${T87_G0} -> ${T87_G1}; the .meta now records ${T87_S_AFTER} staged bytes), so the object did not graduate and no debit is owed"
    else
        # The debit: a positive wait for the counter to fall by at least S - S/4 from the quiet reading.
        T87_TARGET=$(( T87_WQ - T87_S + T87_TOL ))
        t87_t0=$(date +%s); T87_W2="UNREADABLE"
        while :; do
            T87_W2=$(t87_wc)
            if t87_isnum "$T87_W2" && (( T87_W2 <= T87_TARGET )); then break; fi
            (( $(date +%s) - t87_t0 >= T87_BOUND )) && break
            sleep 2
        done
        T87_DEBIT_SECS=$(( $(date +%s) - t87_t0 ))
        # The settle window: once the fall is seen, the counter is read every 2 s for two
        # more consolidation cycles, and its lowest reading must not be more than S + S/4
        # below the quiet reading. A second debit of the same object (by the event path and
        # a journal entry both) lands on a later cycle, so it shows here.
        T87_WMIN="$T87_W2"
        T87_SETTLE=$(( 2 * T87_CI + 2 ))
        if t87_isnum "$T87_W2" && (( T87_W2 <= T87_TARGET )); then
            t87_t0=$(date +%s)
            while (( $(date +%s) - t87_t0 < T87_SETTLE )); do
                sleep 2
                t87_w=$(t87_wc)
                if t87_isnum "$t87_w" && (( t87_w < T87_WMIN )); then T87_WMIN="$t87_w"; fi
            done
        fi
        T87_CEIL=$(( T87_S + T87_TOL ))
        T87_LV1=$(t87_metric cache_size last_validation)
        T87_FIG="pre-PUT ${T87_W0}, credited ${T87_W1} after ${T87_CREDIT_SECS}s, quiet ${T87_WQ}, after the GET ${T87_W2} after ${T87_DEBIT_SECS}s (bound ${T87_BOUND}s), lowest ${T87_WMIN} over the next ${T87_SETTLE}s; staged bytes S=${T87_S} before the GET and ${T87_S_AFTER} after; graduations_total ${T87_G0} -> ${T87_G1}; staged_authority_epoch ${T87_EPOCH}; last_validation ${T87_LV0} -> ${T87_LV1}"
        if ! t87_isnum "$T87_W2"; then
            T87_V="apparatus|cache_size.write_cache_size became UNREADABLE while waiting for the debit; the verdict is UNKNOWN (${T87_FIG}). CAUSE: $(metrics_cause "${T87_PROXY}" cache_size write_cache_size)"
        elif [[ "$T87_LV0" != "$T87_LV1" ]]; then
            T87_V="apparatus|a validation scan installed figures inside the window (cache_size.last_validation ${T87_LV0} -> ${T87_LV1}), which re-grounds the counter, so its movement says nothing about the debit; the verdict is UNKNOWN (${T87_FIG})"
        elif (( T87_W2 > T87_TARGET )); then
            T87_V="fail|NOTDEBITED: the object's first GET through ${T87_PROXY} graduated it, but cache_size.write_cache_size fell by only $(( T87_WQ - T87_W2 )) bytes of its ${T87_S} staged bytes within ${T87_BOUND}s, so the graduation was not debited from the write-cache counter (${T87_FIG})"
        elif (( T87_WQ - T87_WMIN > T87_CEIL )); then
            T87_V="fail|OVERDEBITED: the object's first GET through ${T87_PROXY} graduated it, and cache_size.write_cache_size fell by $(( T87_WQ - T87_WMIN )) bytes, more than its ${T87_S} staged bytes plus S/4 (${T87_CEIL}), so the graduation was debited more than once (${T87_FIG})"
        else
            T87_V="pass|the object's first GET through ${T87_PROXY} graduated it and cache_size.write_cache_size fell by $(( T87_WQ - T87_W2 )) bytes, and by at most $(( T87_WQ - T87_WMIN )) over the next ${T87_SETTLE}s, against its ${T87_S} staged bytes (${T87_FIG})"
        fi
    fi
fi
rm -f "$T87_SEED" "$T87_BODY" "$T87_OUT"
case "${T87_V%%|*}" in
    pass)      pass "T87: ${T87_V#*|}" ;;
    fail)      fail "T87: ${T87_V#*|}" ;;
    apparatus) apparatus "T87: ${T87_V#*|}" ;;
    *)         notrun "T87: ${T87_V#*|}" ;;
esac
# <<< GROUP T87
