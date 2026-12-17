# DV_GROUP=T45 DV_ORDER=0400 DV_LINES=6 DV_PLACEMENT=core-destructive (header written by split.py)
DV_GROUP=T45
DV_ORDER=0400
DV_LINES=6
if [[ " ${DV_LIBS_LOADED} " != *" ledger "* ]]; then DV_LIBS_LOADED+=" ledger"; [[ -f "${DV_ROOT}/lib/ledger.sh" ]] && source "${DV_ROOT}/lib/ledger.sh"; [[ -n "${DV_LAYER_DIR}" && -f "${DV_LAYER_DIR}/lib/ledger.sh" ]] && source "${DV_LAYER_DIR}/lib/ledger.sh"; fi
# ── T45: gap repair under in-flight memory pressure (deliberate hole) ─────────
#
# WHAT IT GUARDS. When cached extents no longer cover a requested range, the range merge
# degrades to a complete upstream refetch whose bytes are accounted against the in-flight
# ledger. Under memory pressure a refusal must be a TRANSIENT shed response (503 SlowDown
# + Retry-After). It used to be permanent: the repair fetch took a SECOND reservation for
# bytes the request's own buffered-serve reservation already covered. Fixed 2.5.0 by
# claiming through the caller's reservation (InflightLedger::claim_overlapping).
#
# SIZED FOR THE BUFFERED-SERVE BOUND. An earlier fixture used a 60 MiB range (60% of the
# ceiling) held by a 60 MiB leg A. A range above BUFFERED_OPERATION_BOUND (8 MiB) never
# materialises or reserves, so leg A streamed and T45b-T45f failed ("reservation never
# observed live", 47 samples, max 0). The repair path itself is still reachable, but only
# within the bound: the backstop sits at the top of RangeHandler::merge_ranges_with_fallback,
# and fallback_to_complete_s3_fetch's only callers are inside it.
#
# THE PATH. Three adjacent cached extents inside the request,
# each within the bound, and the request within the bound, so `may_materialise`
# (src/http_proxy.rs:806-811) holds and serve_buffered_within_bound calls
# serve_range_from_cache_buffered, which reserves the request R (`try_reserve(
# requested_range_bytes)`, :10888-10889). get_cached_range_data's multi-extent arm then
# calls merge_ranges_with_fallback; the segment plan is gap-free (the .meta still claims
# the middle extent), loading segment 2 fails on the missing .bin, and it degrades to
# fallback_to_complete_s3_fetch for the WHOLE range, claiming X = R. On a fixed binary the
# claim goes through R (claim_overlapping) and adds nothing; on a regressed binary it is a
# fresh try_reserve of R.
#
# SIZES: R = 7,864,320 (7.5 MiB) at offset 2,621,440, three extents of 2,621,440 each;
# holey object 15 MiB (only the three warmed ranges are cached, so its size does not
# enter may_materialise). Occupant object 8,257,536 (one extent, warmed by one range GET
# 0..OBJ-1), holders of L = R = 7,864,320 at offsets k*4096 (the T40g helpers).
#
# THE RED ARITHMETIC, restated. R + X = 2R = 15 MiB, which CANNOT breach a 100 MiB ceiling
# on its own, so the old "retry with capacity free" discriminator would pass on a
# regressed binary too. Holders supply the rest. With C = 104,857,600 and L = R:
#   shed phase   N_shed  = floor((C - R) / R) + 1 = 13 holders, H = 102,236,160
#                H + R = 110,100,480 > C  -> the holey request's OWN reservation is
#                refused: 503 on any binary (T45b-T45d; contention, not the defect)
#   retry phase  one holder is killed, N_retry = 12 stay live, H = 94,371,840
#                fixed:     H + R = 102,236,160 <= C, the repair claims through R  -> 206
#                regressed: H + R + X = 110,100,480 > C, the repair is refused      -> 503
#   so T45f is the discriminator, taken WITH 12 holders live. For L = R the window
#   C - 2R < H <= C - R always contains exactly one multiple of R, so N_retry is computed
#   from the live ceiling the same way (C = 100 MiB: 85 MiB < 90 MiB <= 92.5 MiB). The
#   fixed side has 2.5 MiB of spare for a foreign reservation; the regressed side exceeds
#   the ceiling by 5 MiB.
#
# THE HOLE is the missing FILE only: the middle extent's .bin is deleted and its .meta
# entry LEFT IN PLACE, so the request still classifies as a cache hit
# (`can_serve_from_cache = missing_ranges.is_empty()`) and reaches the merge. Stripping the
# entry forwarded the request as a plain miss and once made this group prove nothing.
# The merge reads every segment from the cache volume (merge_range_segments ->
# extract_bytes_from_cached_range -> CacheManager::load_range_data); the proxy keeps no copy
# of range bytes in its own memory, so the deleted file is a hole with no rule needed.
#
# PRECONDITIONS: a non-zero server.max_inflight_buffer_bytes on the pinned proxy (startup
# config, the fleet's permanent value is 104857600) and CACHE_DIR writable here. The
# disk_streaming_threshold no longer matters: every leg is under 8 MiB, far below any
# threshold the slice rule would act on.
#
# LINE COUNT: exactly 6 lines (T45a-T45f) in EVERY state. When a precondition fails the
# cause rides on the T45a line.
#
# RED-SIDE LEVERS (not taken here):
#   - a build whose repair fetch takes a fresh reservation (claim_overlapping replaced by
#     try_reserve in the recovery site / fallback_to_complete_s3_fetch): T45f fails "the
#     retry ... with 12 holders live did not return a byte-exact 206 (http=503 ...) — the
#     double-count defect's signature";
#   - a build whose buffered serve takes no reservation: T45b fails "the 13 holders'
#     102236160 bytes of reservation were never observed live";
#   - ceiling 0: all six fail, T45a reading "LEDGER PRECONDITION MISSING".
echo ""
echo "T45: gap repair under in-flight memory pressure (deliberate cache hole)"
echo "  GROUP_START_EPOCH T45 $(date +%s)"
# Own name first, then T40_PROXY (same convention as T50_PROXY/T51_PROXY).
T45_PROXY="${T45_PROXY:-${T40_PROXY:-${DV_P1}}}"
t45_metric() { ledger_metric "$T45_PROXY" "$1" "$2"; }

T45_CEILING=$(t45_metric inflight_memory ceiling_bytes)
T45_RANGE=7864320
T45_THIRD=2621440
T45_OFFSET=$T45_THIRD
T45_OBJ_SIZE=$((T45_RANGE * 2))
T45_OCC_OBJ=8257536
T45_RATE="${T45_RATE:-128K}"
T45_PRE=""
T45_PRE_CLASS=fail
# UNREADABLE and 0 are split: 0 is a genuine ledger-disabled reading and earns the config
# remedy; UNREADABLE is an apparatus verdict and gets a cause instead.
if [[ "$T45_CEILING" == "UNREADABLE" ]]; then
    T45_PRE="METRICS UNREADABLE — /metrics returned no usable inflight_memory.ceiling_bytes from ${T45_PROXY}:${DV_PROXY_METRICS_PORT}, so the ledger precondition was NOT read. APPARATUS failure, NOT a ledger-disabled verdict: do NOT edit the shared config.yaml on the strength of this line. CAUSE: $(metrics_cause "${T45_PROXY}" inflight_memory ceiling_bytes)"
elif ! [[ "$T45_CEILING" =~ ^[0-9]+$ ]]; then
    T45_PRE="METRICS UNREADABLE — inflight_memory.ceiling_bytes on ${T45_PROXY}:${DV_PROXY_METRICS_PORT} read '${T45_CEILING}', not a non-negative integer. APPARATUS or version skew"
elif (( T45_CEILING == 0 )); then
    T45_OFF="$(dv_ledger_off "$T45_PROXY")"
    T45_PRE_CLASS="${T45_OFF%%|*}"
    T45_PRE="LEDGER PRECONDITION MISSING — ${T45_OFF#*|}; gap repair under memory pressure was not exercised"
elif (( T45_CEILING > 209715200 )); then
    T45_PRE="LEDGER PRECONDITION TOO LARGE — inflight_memory.ceiling_bytes=${T45_CEILING} exceeds this group's 200 MiB cap (above it the shed phase would need more than 26 holders); configure a smaller server.max_inflight_buffer_bytes"
elif (( T45_CEILING < T45_RANGE )); then
    T45_PRE="LEDGER PRECONDITION TOO SMALL — ceiling ${T45_CEILING} is below the ${T45_RANGE}-byte request, so the holey request can never be admitted"
elif [[ ! -w "$CACHE_DIR/metadata/$BUCKET" ]]; then
    T45_PRE="PRECONDITION MISSING — ${CACHE_DIR}/metadata/${BUCKET} is not writable here, so no deliberate hole can be built (same requirement as T21/T27/T28/T35)"
fi

if [[ -n "$T45_PRE" ]]; then
    "$T45_PRE_CLASS" "T45a: ${T45_PRE}"
    notrun "T45b: skipped — precondition not met (see T45a), no contention driven"
    notrun "T45c: skipped — precondition not met (see T45a), no contention driven"
    notrun "T45d: skipped — precondition not met (see T45a), no contention driven"
    notrun "T45e: skipped — precondition not met (see T45a), no holders driven"
    notrun "T45f: skipped — precondition not met (see T45a), no repair retried"
else
    T45_N_RETRY=$(((T45_CEILING - T45_RANGE) / T45_RANGE))
    T45_N_SHED=$((T45_N_RETRY + 1))
    T45_H_SHED=$((T45_N_SHED * T45_RANGE))
    T45_H_RETRY=$((T45_N_RETRY * T45_RANGE))
    echo "  Ledger precondition OK: ceiling=${T45_CEILING}, range=${T45_RANGE} as three ${T45_THIRD}-byte extents; shed phase ${T45_N_SHED} holders (${T45_H_SHED} + ${T45_RANGE} > ceiling), retry phase ${T45_N_RETRY} holders (fixed ${T45_H_RETRY} + ${T45_RANGE} <= ceiling; double count ${T45_H_RETRY} + $((2 * T45_RANGE)) > ceiling)"


    T45_OCC_KEY="$(dv_key t45-gap-repair/occupant.bin)"
    T45_HOLE_KEY="$(dv_key t45-gap-repair/holey.bin)"
    T45_OCC_SRC="${WORKDIR}/t45-occupant.bin"
    T45_HOLE_SRC="${WORKDIR}/t45-holey.bin"
    T45_HOLE_EXPECT="${WORKDIR}/t45-holey-expect.bin"
    head -c "$T45_OCC_OBJ" /dev/urandom > "$T45_OCC_SRC"
    head -c "$T45_OBJ_SIZE" /dev/urandom > "$T45_HOLE_SRC"
    dd if="$T45_HOLE_SRC" of="$T45_HOLE_EXPECT" bs=1M iflag=skip_bytes,count_bytes \
        skip="$T45_OFFSET" count="$T45_RANGE" 2>/dev/null

    # Seed DIRECT to S3 so proxy write-through cannot pre-populate the cache.
    T45_SETUP_FAILED=false
    for fixture in "$T45_OCC_KEY:$T45_OCC_SRC" "$T45_HOLE_KEY:$T45_HOLE_SRC"; do
        [[ "$T45_SETUP_FAILED" == "true" ]] && break
        if ! T45_SEED_OUT=$(HTTP_PROXY= HTTPS_PROXY= NO_PROXY="*" \
            aws s3 cp "${fixture#*:}" "s3://${BUCKET}/$(dv_scope "${fixture%%:*}")" \
            --endpoint-url "${DV_DIRECT_EP}" \
            --region "${DV_S3_REGION}" --quiet --no-cli-pager 2>&1); then
            T45_SETUP_FAILED=true
            echo "  T45 direct seed failed for ${fixture%%:*}: ${T45_SEED_OUT}"
            break
        fi
    done

    T45_OCC_URL=""
    T45_HOLE_URL=""
    if [[ "$T45_SETUP_FAILED" != "true" ]]; then
        T45_OCC_URL=$(HTTP_PROXY= HTTPS_PROXY= NO_PROXY="*" aws s3 presign "s3://${BUCKET}/${T45_OCC_KEY}" \
            --endpoint-url "$ENDPOINT" --region "${DV_S3_REGION}" --expires-in 900 --no-cli-pager 2>/dev/null)
        T45_HOLE_URL=$(HTTP_PROXY= HTTPS_PROXY= NO_PROXY="*" aws s3 presign "s3://${BUCKET}/${T45_HOLE_KEY}" \
            --endpoint-url "$ENDPOINT" --region "${DV_S3_REGION}" --expires-in 900 --no-cli-pager 2>/dev/null)
        if [[ -z "$T45_OCC_URL" || -z "$T45_HOLE_URL" ]]; then
            T45_SETUP_FAILED=true
            echo "  T45 presign failed for one of the fixture keys"
        fi
    fi

    # t45_warm_range URL START END LABEL — fetch one range through the pinned proxy so it
    # is cached as exactly that extent. Bounded, retried, reports the status.
    t45_warm_range() {
        local url="$1" start="$2" end="$3" label="$4" attempt status
        for attempt in 1 2 3; do
            status=$(curl -sS --connect-timeout 5 --max-time 300 \
                --proxy "$(dv_px "${T45_PROXY}")" --range "${start}-${end}" \
                --output "${WORKDIR}/t45-warm-${label}.bin" \
                --write-out '%{http_code}' "$url" 2>/dev/null)
            if [[ "$status" == "206" ]]; then
                rm -f "${WORKDIR}/t45-warm-${label}.bin"
                return 0
            fi
            echo "  T45 warm ${label} attempt ${attempt}/3 got http=${status:-missing}"
            sleep 2
        done
        rm -f "${WORKDIR}/t45-warm-${label}.bin"
        return 1
    }

    # Three ADJACENT extents spanning the request exactly, plus the occupant as ONE extent.
    T45_SEG2_START=$((T45_OFFSET + T45_THIRD))
    T45_SEG2_END=$((T45_SEG2_START + T45_THIRD - 1))
    if [[ "$T45_SETUP_FAILED" != "true" ]]; then
        if ! t45_warm_range "$T45_HOLE_URL" "$T45_OFFSET" "$((T45_OFFSET + T45_THIRD - 1))" seg1 \
            || ! t45_warm_range "$T45_HOLE_URL" "$T45_SEG2_START" "$T45_SEG2_END" seg2 \
            || ! t45_warm_range "$T45_HOLE_URL" "$((T45_SEG2_END + 1))" "$((T45_OFFSET + T45_RANGE - 1))" seg3 \
            || ! t45_warm_range "$T45_OCC_URL" 0 "$((T45_OCC_OBJ - 1))" occ; then
            T45_SETUP_FAILED=true
            echo "  T45 warm-up failed: could not cache the fixture extents through ${T45_PROXY}"
        fi
    fi

    # Wait for the middle extent's own .bin rather than sleeping blind.
    T45_SEG2_BIN=""
    if [[ "$T45_SETUP_FAILED" != "true" ]]; then
        for _ in $(seq 1 20); do
            T45_SEG2_BIN=$(find_cache_bins "t45-gap-repair/holey.bin" \
                | grep "_${T45_SEG2_START}-${T45_SEG2_END}\.bin$" | head -1)
            [[ -n "$T45_SEG2_BIN" ]] && break
            sleep 1
        done
        if [[ -z "$T45_SEG2_BIN" ]]; then
            T45_SETUP_FAILED=true
            echo "  T45 could not find the middle extent's .bin (_${T45_SEG2_START}-${T45_SEG2_END}.bin) after 20s; extents present: $(find_cache_bins "t45-gap-repair/holey.bin" | tr '\n' ' ')"
        fi
    fi

    if [[ "$T45_SETUP_FAILED" == "true" ]]; then
        fail "T45a: FIXTURE — setup failed before a hole could be built (see the lines above)"
        notrun "T45b: skipped — fixture setup failed"
        notrun "T45c: skipped — fixture setup failed"
        notrun "T45d: skipped — fixture setup failed"
        notrun "T45e: skipped — fixture setup failed"
        notrun "T45f: skipped — fixture setup failed"
    else
        # WAIT FOR BOTH .meta FILES BEFORE BUILDING THE HOLE — a POSITIVE condition. The
        # .bin files are written by the warm-up GETs, the .meta entries by journal
        # consolidation, which lags by at least one consolidation_interval and was observed
        # to stall fleet-wide for ~103 s. The holey .meta must claim all
        # three extents (so the request still classifies as a hit) and the occupant .meta
        # its one extent (so every holder is a cache hit that reserves, not a forward).
        T45_EXT1="${T45_OFFSET}-$((T45_OFFSET + T45_THIRD - 1))"
        T45_EXT2="${T45_SEG2_START}-${T45_SEG2_END}"
        T45_EXT3="$((T45_SEG2_END + 1))-$((T45_OFFSET + T45_RANGE - 1))"
        T45_EXTO="0-$((T45_OCC_OBJ - 1))"
        T45_META_WAIT_BOUND=150
        T45_META_WAIT_START=$SECONDS
        T45_HOLE_META=""
        T45_OCC_META=""
        T45_META_CLAIMS=no
        T45_OCC_CLAIMS=no
        # t45_meta_claims META EXTENT... — yes iff META's ranges[] holds every START-END.
        t45_meta_claims() {
            python3 - "$@" <<'T45PY' 2>/dev/null || echo no
import json, sys
try:
    m = json.load(open(sys.argv[1]))
    have = {(int(r["start"]), int(r["end"])) for r in m.get("ranges", [])}
    want = [tuple(int(x) for x in a.split("-")) for a in sys.argv[2:]]
    print("yes" if all(w in have for w in want) else "no")
except Exception:
    print("no")
T45PY
        }
        while (( SECONDS - T45_META_WAIT_START < T45_META_WAIT_BOUND )); do
            T45_HOLE_META=$(find_cache_meta "t45-gap-repair/holey.bin" | head -1)
            T45_OCC_META=$(find_cache_meta "t45-gap-repair/occupant.bin" | head -1)
            T45_META_CLAIMS=no
            T45_OCC_CLAIMS=no
            if [[ -n "$T45_HOLE_META" && -f "$T45_HOLE_META" ]]; then
                T45_META_CLAIMS=$(t45_meta_claims "$T45_HOLE_META" "$T45_EXT1" "$T45_EXT2" "$T45_EXT3")
            fi
            if [[ -n "$T45_OCC_META" && -f "$T45_OCC_META" ]]; then
                T45_OCC_CLAIMS=$(t45_meta_claims "$T45_OCC_META" "$T45_EXTO")
            fi
            [[ "$T45_META_CLAIMS" == "yes" && "$T45_OCC_CLAIMS" == "yes" ]] && break
            sleep 1
        done
        T45_META_WAITED=$((SECONDS - T45_META_WAIT_START))
        echo "  T45 .meta wait: holey claims_three_extents=${T45_META_CLAIMS}, occupant claims_${T45_EXTO}=${T45_OCC_CLAIMS} after ${T45_META_WAITED}s (bound ${T45_META_WAIT_BOUND}s; extents ${T45_EXT1} ${T45_EXT2} ${T45_EXT3})"
        # The hole is the missing FILE only; the .meta keeps claiming all three extents.
        rm -f "$T45_SEG2_BIN"

        if [[ ! -e "$T45_SEG2_BIN" && "$T45_META_CLAIMS" == "yes" && "$T45_OCC_CLAIMS" == "yes" ]]; then
            pass "T45a: deliberate hole built — extent ${T45_EXT2}'s .bin removed from the shared cache while its .meta entry remains (and the occupant ${T45_EXTO} is published), so the ${T45_RANGE}-byte request still classifies as a cache hit and reaches the within-bound merge"
        else
            fail "T45a: could not build the hole (bin_removed=$([[ -e "$T45_SEG2_BIN" ]] && echo no || echo yes) holey_meta=${T45_HOLE_META:-missing} claims_three_extents=${T45_META_CLAIMS} occupant_meta=${T45_OCC_META:-missing} claims=${T45_OCC_CLAIMS} waited=${T45_META_WAITED}s of ${T45_META_WAIT_BOUND}s)"
        fi

        T45_FALLBACKS_BEFORE=$(t45_metric cache incomplete_range_fallbacks)
        T45_REJECTED_BEFORE=$(t45_metric inflight_memory rejected_total)
        T45_STREAMS_BEFORE=$(ledger_stream_count "$T45_PROXY")
        T45_H="${WORKDIR}/t45-h"
        T45_A_START=$SECONDS
        ledger_holders_start "$T45_H" "$T45_PROXY" "$T45_OCC_URL" "$T45_N_SHED" "$T45_RANGE" "$T45_RATE"
        ledger_poll_reserved "$T45_PROXY" "$T45_H_SHED" "$T45_CEILING" "$T45_H" "$T45_N_SHED" 120
        T45_POLL_END="$LEDGER_POLL_END"
        T45_RESERVED_LIVE="$LEDGER_POLL_VALUE"
        T45_POLL_SECS=$((SECONDS - T45_A_START))

        if [[ "$T45_POLL_END" != "reached" ]]; then
            ledger_holders_kill_all "$T45_H" "$T45_N_SHED"
            ledger_holders_wait "$T45_H" "$T45_N_SHED"
            T45_STREAMS_AFTER=$(ledger_stream_count "$T45_PROXY")
            if (( LEDGER_POLL_N == 0 )); then
                apparatus "T45b: APPARATUS — inflight_memory.reserved_bytes was unreadable on every poll (${LEDGER_POLL_UNREADABLE}) from ${T45_PROXY}:${DV_PROXY_METRICS_PORT}, NOT evidence about the reservation. CAUSE: $(metrics_cause "${T45_PROXY}" inflight_memory reserved_bytes)"
            else
                # >>> T45-DISCRIMINATORS, for holders: which serve path each
                # holder took. Every cache path says x-cache HIT; only the buffered serve
                # (serve_range_from_cache_buffered) reserves. A slice or chained stream
                # moves the stream counters; no x-cache is a forward to S3.
                fail "T45b: the ${T45_N_SHED} holders' ${T45_H_SHED} bytes of reservation were never observed live (gate ended ${T45_POLL_END} after ${T45_POLL_SECS}s; ${LEDGER_POLL_N} samples, max ${LEDGER_POLL_MAX}, last ${LEDGER_POLL_VALUE}). DISCRIMINATORS: holders [k:rc/http/x-cache] $(ledger_holders_summary "$T45_H" "$T45_N_SHED"); sliced+chained ${T45_STREAMS_BEFORE}->${T45_STREAMS_AFTER}. http=503 on a holder = SHED by a foreign reservation above the $((T45_CEILING - T45_H_SHED))-byte spare; no x-cache = forwarded (FIXTURE: occupant not published); stream counter moved = a within-bound leg streamed (PRODUCT); otherwise HIT with holders finishing early = kernel buffers absorbed the bodies at ${T45_RATE}/s (FIXTURE) or the buffered serve did not hold its reservation (PRODUCT)"
                # <<< T45-DISCRIMINATORS
            fi
            notrun "T45c: skipped — the holders' reservation was never observed"
            notrun "T45d: skipped — the holders' reservation was never observed"
            notrun "T45e: skipped — the holders' reservation was never observed"
            notrun "T45f: skipped — the holders' reservation was never observed"
        else
            # Shed phase: H_shed + R > C, so the holey request's own reservation is refused.
            T45_B_STATUS=$(curl -sS --proxy "$(dv_px "${T45_PROXY}")" --max-time 120 \
                --range "${T45_OFFSET}-$((T45_OFFSET + T45_RANGE - 1))" \
                --dump-header "${WORKDIR}/t45-b.headers" \
                --output "${WORKDIR}/t45-b.bin" --write-out '%{http_code}' \
                "$T45_HOLE_URL" 2> "${WORKDIR}/t45-b.err") || true
            T45_REJECTED_AFTER=$(t45_metric inflight_memory rejected_total)

            if [[ "$T45_B_STATUS" == "503" ]] \
                && grep -q 'SlowDown' "${WORKDIR}/t45-b.bin" 2>/dev/null; then
                pass "T45b: the ${T45_RANGE}-byte holey range shed 503 SlowDown while ${T45_N_SHED} holders held ${T45_RESERVED_LIVE} bytes (${T45_H_SHED} + ${T45_RANGE} > ${T45_CEILING})"
            else
                fail "T45b: expected 503 SlowDown for the holey range while ${T45_N_SHED} holders held ${T45_RESERVED_LIVE} bytes; got http=${T45_B_STATUS:-missing} x-cache=$(grep -im1 '^x-cache:' "${WORKDIR}/t45-b.headers" 2>/dev/null | tr -d '\r' || echo '<absent>') body_head=$(head -c 200 "${WORKDIR}/t45-b.bin" 2>/dev/null | tr '\n' ' ')"
            fi

            if grep -qi '^retry-after:' "${WORKDIR}/t45-b.headers" 2>/dev/null; then
                pass "T45c: the shed carried Retry-After, so a client knows to retry"
            else
                fail "T45c: the shed did not carry Retry-After (headers: $(tr '\n' ' ' < "${WORKDIR}/t45-b.headers" 2>/dev/null || echo missing))"
            fi

            if ! [[ "$T45_REJECTED_BEFORE" =~ ^[0-9]+$ && "$T45_REJECTED_AFTER" =~ ^[0-9]+$ ]]; then
                apparatus "T45d: APPARATUS — inflight_memory.rejected_total was unreadable (before=${T45_REJECTED_BEFORE} after=${T45_REJECTED_AFTER}), so the ledger's own count of the shed is UNKNOWN"
            elif (( T45_REJECTED_AFTER > T45_REJECTED_BEFORE )); then
                pass "T45d: inflight_memory.rejected_total increased across the shed (${T45_REJECTED_BEFORE}->${T45_REJECTED_AFTER})"
            else
                fail "T45d: inflight_memory.rejected_total did not increase across the shed (${T45_REJECTED_BEFORE}->${T45_REJECTED_AFTER})"
            fi

            # Retry phase: release exactly one holder, confirm N_retry are still live, then
            # retry the holey range. This is the discriminator (see the banner arithmetic).
            ledger_holder_kill "$T45_H" "$T45_N_SHED"
            ledger_poll_reserved "$T45_PROXY" "$T45_H_RETRY" "$((T45_H_SHED - 1))" "$T45_H" "$T45_N_RETRY" 40
            T45_RETRY_GATE="$LEDGER_POLL_END"
            T45_RETRY_HELD="$LEDGER_POLL_VALUE"
            T45_RETRY_STATUS=""
            if [[ "$T45_RETRY_GATE" == "reached" ]]; then
                T45_RETRY_STATUS=$(curl -sS --proxy "$(dv_px "${T45_PROXY}")" --max-time 300 \
                    --range "${T45_OFFSET}-$((T45_OFFSET + T45_RANGE - 1))" \
                    --dump-header "${WORKDIR}/t45-retry.headers" \
                    --output "${WORKDIR}/t45-retry.bin" --write-out '%{http_code}' \
                    "$T45_HOLE_URL" 2> "${WORKDIR}/t45-retry.err") || true
            fi
            T45_RETRY_FINISHED=$(ledger_holders_finished "$T45_H" "$T45_N_RETRY")
            T45_FALLBACKS_AFTER=$(t45_metric cache incomplete_range_fallbacks)
            # ECHO ONLY: that counter fires on the metadata-gap arm of
            # merge_ranges_with_fallback, not on a missing-.bin repair.
            echo "  T45 cache.incomplete_range_fallbacks ${T45_FALLBACKS_BEFORE} -> ${T45_FALLBACKS_AFTER} (echo only — a missing-file repair does not increment this counter)"

            ledger_holders_wait "$T45_H" "$T45_N_SHED"
            T45_HOLDERS_BAD=""
            for T45_K in $(seq 1 "$T45_N_RETRY"); do
                ledger_holder_ok "$T45_H" "$T45_K" "$T45_OCC_SRC" "$T45_RANGE" || T45_HOLDERS_BAD+="${T45_K} "
            done
            if [[ -z "$T45_HOLDERS_BAD" ]]; then
                pass "T45e: all ${T45_N_RETRY} holders kept through the shed and the repair completed byte-exact X-Cache:HIT (holder ${T45_N_SHED} was released deliberately)"
            else
                fail "T45e: holder(s) ${T45_HOLDERS_BAD% } did not complete byte-exact X-Cache:HIT [k:rc/http/x-cache] $(ledger_holders_summary "$T45_H" "$T45_N_SHED")"
            fi

            if [[ "$T45_RETRY_GATE" != "reached" ]]; then
                fail "T45f: FIXTURE — after releasing holder ${T45_N_SHED}, reserved_bytes did not settle in [${T45_H_RETRY}, $((T45_H_SHED - 1))] (gate ended ${T45_RETRY_GATE}; last ${T45_RETRY_HELD}, max ${LEDGER_POLL_MAX}), so the retry was not taken with exactly ${T45_N_RETRY} holders live and the double-count window was not established; NOT a repair verdict"
            elif [[ "$T45_RETRY_STATUS" == "206" && "$T45_RETRY_FINISHED" -eq 0 ]] \
                && diff -q "$T45_HOLE_EXPECT" "${WORKDIR}/t45-retry.bin" >/dev/null 2>&1; then
                pass "T45f: with ${T45_N_RETRY} holders live (${T45_RETRY_HELD} bytes held), the holey range's repair returned the ${T45_RANGE} requested bytes exactly, so the repair fetch claimed through the request's own reservation (a double count would need ${T45_RETRY_HELD} + $((2 * T45_RANGE)) > ${T45_CEILING})"
            elif [[ "$T45_RETRY_STATUS" == "206" && "$T45_RETRY_FINISHED" -ne 0 ]]; then
                fail "T45f: FIXTURE — the retry returned 206, but ${T45_RETRY_FINISHED} of the ${T45_N_RETRY} holders had already finished by then, so capacity was free and a double count would have fitted too; NOT a repair verdict (raise the holders' window: T45_RATE=${T45_RATE})"
            else
                fail "T45f: with ${T45_N_RETRY} holders live (${T45_RETRY_HELD} bytes held), the holey range's retry did not return a byte-exact 206 (http=${T45_RETRY_STATUS:-missing} bytes=$(wc -c < "${WORKDIR}/t45-retry.bin" 2>/dev/null || echo 0) x-cache=$(grep -im1 '^x-cache:' "${WORKDIR}/t45-retry.headers" 2>/dev/null | tr -d '\r' || echo '<absent>')) — http=503 is the double-count defect's signature (${T45_RETRY_HELD} + R fits, + R + X does not); check that the repair fetch claims through the request's own reservation"
            fi
        fi
        ledger_holders_cleanup "$T45_H" "$T45_N_SHED"
        rm -f "${WORKDIR}/t45-b."* "${WORKDIR}/t45-retry."*
    fi

    rm -f "$T45_OCC_SRC" "$T45_HOLE_SRC" "$T45_HOLE_EXPECT"
fi

