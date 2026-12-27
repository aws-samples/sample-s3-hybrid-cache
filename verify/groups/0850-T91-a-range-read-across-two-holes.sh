# DV_GROUP=T91 DV_ORDER=0850 DV_LINES=2 DV_PLACEMENT=core
DV_GROUP=T91
DV_ORDER=0850
DV_LINES=2
if [[ " ${DV_LIBS_LOADED} " != *" ledger "* ]]; then DV_LIBS_LOADED+=" ledger"; [[ -f "${DV_ROOT}/lib/ledger.sh" ]] && source "${DV_ROOT}/lib/ledger.sh"; [[ -n "${DV_LAYER_DIR}" && -f "${DV_LAYER_DIR}/lib/ledger.sh" ]] && source "${DV_LAYER_DIR}/lib/ledger.sh"; fi
# >>> GROUP T91 (selectable alone: DV_ONLY_GROUP=T91)
# ── T91: a range read across two cached extents and three holes of a partly cached object ──
echo ""
echo "T91: a range read across two cached extents and three holes returns the object's bytes, and the hole fetches share the read's in-flight reservation"
echo "  GROUP_START_EPOCH T91 $(date +%s)"
# PREDICATE. A range GET whose Range is not signed (a presigned URL: the signature covers the host only), within the
#   buffered-operation bound (8 MiB, BUFFERED_OPERATION_BOUND in src/http_proxy.rs), over an object whose cache entry holds
#   some of the range, reaches forward_range_request_to_s3's merge arm (src/http_proxy.rs). That arm reserves the requested
#   length R once (try_reserve(merge_bytes)), consolidates the holes with cache.range_merge_gap_threshold, and hands R to
#   RangeHandler::fetch_missing_ranges (src/range_handler.rs) as caller_reserved. Each hole's sub-fetch is covered by its share
#   of R (body_reserved_by_caller), so the shares never sum past R and no sub-fetch reserves again (collect_buffered_body,
#   src/s3_client.rs). Each fetched hole is merged at its own offset with the cached extents, served as one 206, and stored
#   as its own extent.
# FIXTURE. An 8 MiB random object PUT direct to S3 (no write-cache entry). Two disjoint 2 MiB extents A (1-3 MiB) and B
#   (5-7 MiB) are warmed by presigned range GETs through the pinned proxy T91_PROXY, and the object's .meta must claim both
#   (journal consolidation publishes it; waited for, bounded). Then one presigned GET of bytes 512 KiB-7.5 MiB (R = 7 MiB)
#   through the same proxy: three holes (512 KiB, 2 MiB, 512 KiB; H = 3 MiB) around A and B. The holes are 2 MiB apart, so
#   they stay three sub-fetches while cache.range_merge_gap_threshold is below 2 MiB (1 MiB by default).
# EVIDENCE THE ARM RAN (both lines need it): afterwards the .meta claims each hole as its own extent (three stores, one per
#   sub-fetch), and inflight_memory.granted_bytes_total on the proxy rose by at least R (the merge's reservation).
# T91a PASS: the 206 carries exactly the source's bytes at 512 KiB-7.5 MiB and Content-Range bytes 524288-7864319/8388608.
#   FAIL WRONGBYTES otherwise.
# T91b PASS: granted_bytes_total rose by at least R and by less than R plus the smallest hole, 512 KiB (the holes were
#   covered by R and none was reserved again; a release that shares grants exactly R), and inflight_memory.reserved_bytes
#   is back at or under its pre-read value within 10 s. FAIL UNSHARED when the rise is R plus the smallest hole or more
#   (at least one hole fetch reserved its bytes again); FAIL HELD when reserved_bytes stays above its pre-read value.
# NOT-RUN: the ledger is disabled (ceiling 0, so nothing is granted or counted), the cache volume cannot be read, or the
#   configured gap threshold would merge the holes into one fetch. APPARATUS: the fixture or the evidence above is missing.
# WHAT WOULD MAKE IT PASS FOR THE WRONG REASON. T91a: a read that never took the multi-hole arm (a whole-range refetch or a
#   streamed miss returns the right bytes on any binary), so it needs the three hole extents and the merge's grant. T91b: the
#   same, plus a ledger figure that cannot move (disabled, unreadable), so it needs the rise of at least R.
# RED SIDES. A sub-fetch's bytes at the wrong offset (the second and later holes rotated by one byte) reads T91a FAIL
#   WRONGBYTES; every hole's share 0, or only the last hole's (it alone reserves its 512 KiB again), reads T91b FAIL
#   UNSHARED.
# FIXED LINE COUNT: two (T91a, T91b) in every state.
T91_PROXY="${T91_PROXY:-${DV_P1}}"
T91_OBJ=8388608
T91_A="1048576-3145727"
T91_B="5242880-7340031"
T91_QS=524288; T91_QE=7864319
T91_R=$(( T91_QE - T91_QS + 1 ))
T91_HOLES="524288-1048575 3145728-5242879 7340032-7864319"
T91_H=3145728
T91_HMIN=524288
T91_KEY="$(dv_key t91-two-holes.bin)"
T91_SRC="${WORKDIR}/t91-src.bin"
T91_WHY=""; T91_WHY_CLASS=notrun
T91_CEIL=$(ledger_metric "$T91_PROXY" inflight_memory ceiling_bytes)
T91_GAP=$(dv_proxy_cfg_u64 cache.range_merge_gap_threshold 1048576)
if [[ -n "$(dv_cache_volume_why)" ]]; then
    T91_WHY="$(dv_cache_volume_why), so the extents the read needs cannot be seen published"
elif [[ "$T91_CEIL" == UNREADABLE || ! "$T91_CEIL" =~ ^[0-9]+$ ]]; then
    T91_WHY="inflight_memory.ceiling_bytes on ${T91_PROXY} read '${T91_CEIL}'; $(metrics_cause "$T91_PROXY" inflight_memory ceiling_bytes)"; T91_WHY_CLASS=apparatus
elif (( T91_CEIL == 0 )); then
    T91_WHY="server.max_inflight_buffer_bytes is 0 on ${T91_PROXY} (the ledger is disabled), so no reservation is granted or counted"
elif (( T91_CEIL < T91_R + T91_H + 1048576 )); then
    T91_WHY="the in-flight ceiling ${T91_CEIL} on ${T91_PROXY} is under R + H + 1 MiB ($(( T91_R + T91_H + 1048576 ))), so the read could be shed"
elif [[ "$T91_GAP" == UNSET || "$T91_GAP" == UNREADABLE ]]; then
    T91_WHY="cache.range_merge_gap_threshold could not be read from proxy_config.file (${T91_GAP}), so whether the three holes stay apart is unknown"
elif (( T91_GAP >= 2097152 )); then
    T91_WHY="cache.range_merge_gap_threshold is ${T91_GAP}, at or over the 2 MiB between the holes, so they would be fetched as one range"
fi
if [[ -n "$T91_WHY" ]]; then
    "$T91_WHY_CLASS" "T91a: PRECONDITION MISSING: ${T91_WHY}"
    "$T91_WHY_CLASS" "T91b: PRECONDITION MISSING: ${T91_WHY}"
else
    head -c "$T91_OBJ" /dev/urandom > "$T91_SRC"
    dd if="$T91_SRC" of="${WORKDIR}/t91-expect.bin" bs=1M iflag=skip_bytes,count_bytes skip="$T91_QS" count="$T91_R" 2>/dev/null
    T91_FIX=""
    HTTP_PROXY= HTTPS_PROXY= NO_PROXY="*" aws s3 cp "$T91_SRC" "s3://${BUCKET}/$(dv_scope "$T91_KEY")" \
        --endpoint-url "${DV_DIRECT_EP}" --region "${DV_S3_REGION}" --quiet --no-cli-pager 2>/dev/null || T91_FIX="the direct seed PUT failed"
    T91_URL=""
    [[ -z "$T91_FIX" ]] && T91_URL=$(HTTP_PROXY= HTTPS_PROXY= NO_PROXY="*" aws s3 presign "s3://${BUCKET}/$(dv_scope "$T91_KEY")" \
        --endpoint-url "$ENDPOINT" --region "${DV_S3_REGION}" --expires-in 900 --no-cli-pager 2>/dev/null)
    [[ -z "$T91_FIX" && -z "$T91_URL" ]] && T91_FIX="the presign failed"
    # t91_get START-END OUT: one presigned range GET through the pinned proxy; prints the HTTP status.
    t91_get() {
        curl -sS --connect-timeout 5 --max-time 120 --proxy "$(dv_px "$T91_PROXY")" --range "$1" \
            --dump-header "${2}.hdr" --output "$2" --write-out '%{http_code}' "$T91_URL" 2>/dev/null || true
    }
    for t91_x in "$T91_A" "$T91_B"; do
        [[ -n "$T91_FIX" ]] && break
        t91_st=$(t91_get "$t91_x" "${WORKDIR}/t91-warm.bin")
        [[ "$t91_st" == 206 ]] || T91_FIX="the warm GET of ${t91_x} answered '${t91_st}'"
    done
    # t91_claims EXTENT...: yes when the object's .meta lists every START-END under ranges.
    t91_claims() {
        local m
        m=$(find_cache_meta "t91-two-holes.bin" | head -1)
        [[ -n "$m" && -f "$m" ]] || { echo no; return 0; }
        python3 - "$m" "$@" <<'T91PY' 2>/dev/null || echo no
import json, sys
try:
    m = json.load(open(sys.argv[1]))
    have = {(int(r["start"]), int(r["end"])) for r in m.get("ranges", [])}
    want = [tuple(int(x) for x in a.split("-")) for a in sys.argv[2:]]
    print("yes" if all(w in have for w in want) else "no")
except Exception:
    print("no")
T91PY
    }
    t91_w=0
    if [[ -z "$T91_FIX" ]]; then
        while [[ "$(t91_claims "$T91_A" "$T91_B")" != yes ]] && (( t91_w < 150 )); do sleep 2; t91_w=$(( t91_w + 2 )); done
        [[ "$(t91_claims "$T91_A" "$T91_B")" == yes ]] || T91_FIX="the .meta did not claim both ${T91_A} and ${T91_B} within 150 s"
    fi
    if [[ -n "$T91_FIX" ]]; then
        apparatus "T91a: APPARATUS, the fixture was not built (${T91_FIX}); the verdict is UNKNOWN"
        apparatus "T91b: APPARATUS, the fixture was not built (${T91_FIX}); the verdict is UNKNOWN"
    else
        sleep 7   # the proxy's metadata cache refreshes its copy of the .meta every few seconds (cache.metadata_cache.refresh_interval)
        t91_g0=$(ledger_metric "$T91_PROXY" inflight_memory granted_bytes_total)
        t91_r0=$(ledger_metric "$T91_PROXY" inflight_memory reserved_bytes)
        t91_st=$(t91_get "${T91_QS}-${T91_QE}" "${WORKDIR}/t91-read.bin")
        t91_g1=$(ledger_metric "$T91_PROXY" inflight_memory granted_bytes_total)
        t91_r1=UNREADABLE
        for _ in $(seq 1 10); do
            t91_r1=$(ledger_metric "$T91_PROXY" inflight_memory reserved_bytes)
            [[ "$t91_r1" =~ ^[0-9]+$ && "$t91_r0" =~ ^[0-9]+$ ]] && (( t91_r1 <= t91_r0 )) && break
            sleep 1
        done
        t91_cr=$(tr -d '\r' < "${WORKDIR}/t91-read.bin.hdr" 2>/dev/null | awk 'tolower($1)=="content-range:"{print $2" "$3}' | tail -1)
        t91_holes_ok=no
        for _ in $(seq 1 30); do
            # shellcheck disable=SC2086
            t91_holes_ok=$(t91_claims $T91_HOLES)
            [[ "$t91_holes_ok" == yes ]] && break
            sleep 2
        done
        t91_ctx="read ${T91_QS}-${T91_QE} through ${T91_PROXY}: status ${t91_st}, Content-Range '${t91_cr:-none}'; granted_bytes_total ${t91_g0} -> ${t91_g1}; reserved_bytes ${t91_r0} -> ${t91_r1}; holes stored as extents: ${t91_holes_ok}"
        t91_arm=""
        if ! [[ "$t91_g0" =~ ^[0-9]+$ && "$t91_g1" =~ ^[0-9]+$ ]]; then
            t91_arm="granted_bytes_total is unreadable on ${T91_PROXY}"
        elif (( t91_g1 - t91_g0 < T91_R )); then
            t91_arm="granted_bytes_total rose by $(( t91_g1 - t91_g0 )), under R ${T91_R}, so the merge's reservation was not taken"
        elif [[ "$t91_holes_ok" != yes ]]; then
            t91_arm="the .meta did not claim the three holes ${T91_HOLES} as extents within 60 s, so the read was not served by three hole fetches"
        fi
        if [[ -n "$t91_arm" ]]; then
            apparatus "T91a: APPARATUS, the read did not show it took the multi-hole merge (${t91_arm}; ${t91_ctx}); the verdict is UNKNOWN"
            apparatus "T91b: APPARATUS, the read did not show it took the multi-hole merge (${t91_arm}; ${t91_ctx}); the verdict is UNKNOWN"
        else
            if [[ "$t91_st" == 206 && "$t91_cr" == "bytes ${T91_QS}-${T91_QE}/${T91_OBJ}" ]] && cmp -s "${WORKDIR}/t91-expect.bin" "${WORKDIR}/t91-read.bin"; then
                pass "T91a: the range across extents ${T91_A} and ${T91_B} and holes ${T91_HOLES} returned the object's bytes (${t91_ctx})"
            else
                t91_diff=$(cmp "${WORKDIR}/t91-expect.bin" "${WORKDIR}/t91-read.bin" 2>&1 | head -1)
                fail "T91a: WRONGBYTES: the range across extents ${T91_A} and ${T91_B} and holes ${T91_HOLES} did not return the object's bytes (${t91_diff:-same bytes}, $(wc -c < "${WORKDIR}/t91-read.bin" 2>/dev/null || echo 0) bytes; ${t91_ctx})"
            fi
            if (( t91_g1 - t91_g0 >= T91_R + T91_HMIN )); then
                fail "T91b: UNSHARED: granted_bytes_total rose by $(( t91_g1 - t91_g0 )), at least R ${T91_R} + the smallest hole ${T91_HMIN}: at least one hole fetch reserved its bytes again instead of sharing the read's reservation (${t91_ctx})"
            elif ! [[ "$t91_r1" =~ ^[0-9]+$ && "$t91_r0" =~ ^[0-9]+$ ]]; then
                apparatus "T91b: APPARATUS, reserved_bytes is unreadable on ${T91_PROXY} (${t91_ctx}); the verdict is UNKNOWN"
            elif (( t91_r1 > t91_r0 )); then
                fail "T91b: HELD: reserved_bytes is ${t91_r1}, above its pre-read ${t91_r0}, 10 s after the read ended (${t91_ctx})"
            else
                pass "T91b: granted_bytes_total rose by $(( t91_g1 - t91_g0 )), at least R ${T91_R} and under R + the smallest hole $(( T91_R + T91_HMIN )): the three hole fetches shared the read's reservation, and reserved_bytes is back (${t91_ctx})"
            fi
        fi
    fi
    rm -f "$T91_SRC" "${WORKDIR}/t91-expect.bin" "${WORKDIR}"/t91-warm.bin* "${WORKDIR}"/t91-read.bin*
fi
# <<< GROUP T91
