# DV_GROUP=T43 DV_ORDER=0430 DV_LINES=2 DV_PLACEMENT=core (header written by split.py)
DV_GROUP=T43
DV_ORDER=0430
DV_LINES=2
DV_NEEDS=boto3
# >>> GROUP T43 (selectable alone: DV_ONLY_GROUP=T43; the selector near the top extracts exactly this block)
# ── T43: Upload memory is independent of body size ────────────────────────────
# The unsigned write path used to read the whole request body into memory before
# forwarding it, so a large upload cost proxy memory proportional to the object —
# measured at 1.67x the body, paid BEFORE S3 was consulted, on an unauthenticated
# request. It now streams frame by frame and buffers nothing.
#
# ROUTE: the proxy-side metric, not RSS sampling. The suite runs on the test
# client, which cannot read proxy RSS — T25's banner records that no
# client-reachable endpoint exposes it across the load-balanced fleet, which is
# why T25 asserts a byte-exact round-trip instead of probing memory. Running a sampler
# on the pinned proxy through the fleet's command channel was considered and rejected: it needs a new
# scoped IAM grant on the PROXY instances (T38's grant covers only the test
# origin), and T38's history is that IAM gaps surface one at a time, live, each
# costing a round trip.
#
# (Superseded — the group now samples live reserved_bytes; see the "WHY LIVE reserved_bytes" block.)
# So this group reads inflight_memory.peak_reserved_bytes on the pinned proxy
# either side of one large presigned PUT. The buffered path reserved the declared
# Content-Length against the ledger before allocating, so on a buffering binary
# the high-water mark jumps by the body size. On the streaming path nothing
# reserves and the mark does not move. That is what makes the assertion capable
# of failing rather than merely green.
#
# WHY THE BODY IS SIZED FROM THE CEILING, AND WHY IT MUST EXCEED THE CURRENT PEAK.
# Three ways this assertion could pass while proving nothing, all guarded:
#   - ledger-disabled (ceiling 0): try_reserve returns a no-op reservation, so
#     even a buffering binary never moves the mark. The precondition branch below
#     fails loudly naming the missing startup field rather than skipping.
#   - A body ABOVE the ceiling: the reservation is REJECTED, and a rejection does
#     not update the peak (only a granted reservation calls fetch_max). The body
#     is therefore 90% of the ceiling, comfortably admissible.
#   - (WITHDRAWN, see below) A body BELOW the peak already reached: this was a
#     precondition while the group read peak_reserved_bytes. It no longer does.
#
# The pinned proxy's deployed config.yaml must therefore carry a non-zero
# server.max_inflight_buffer_bytes. It is a startup field, like T22's
# upstream_overrides and T37's server.tls, so this client-side suite cannot apply
# it; without it this group reports PRECONDITION MISSING on T43a (two lines, the
# same count it emits when satisfied).
#
# T43a is a gate, not decoration: a 2xx from S3 for a PUT means S3 counted the
# whole declared Content-Length, so the body genuinely traversed the proxy. Its
# absence would make T43b's flat peak attributable to no upload having happened.
#
# Two-sided evidence: run
# against the pre-fix binary the reservation reappears and T43b fails by the full
# body size; against the streaming binary both assertions pass. That evidence was
# taken on the peak_reserved_bytes form; the live form below has only a stubbed
# red side and owes a fleet one.
#
# ── WHY LIVE reserved_bytes, NOT peak_reserved_bytes ─────────────────────────────
# NAME THE BRANCH. A buffering write path fails this group by calling
# InflightLedger::try_reserve (src/inflight_ledger.rs:159) for the declared
# Content-Length; the grant is the CAS on `reserved` at src/inflight_ledger.rs:182,
# followed by `peak.fetch_max(new_total)` at :189. /metrics publishes both through
# collect_inflight_memory_metrics (src/metrics.rs:2320 reserved_bytes, :2322 peak).
#
# The old form read the PEAK. fetch_max makes it a monotonic high-water mark for the
# life of the process, so once any earlier traffic had driven it to or above this
# group's body the fixture could never move it, and the group correctly refused:
# "PEAK ALREADY ABOVE THE FIXTURE". On a back-to-back loop that was 10 of 12 runs
# (run 1, on a fresh process, passed; run 3 died at T40g before reaching T43; every
# other run read peak=100663296 >= body 94371840). A
# baseline DELTA on the peak cannot fix that — a mark that cannot rise has a delta of
# zero whether or not the write path reserves, which is a vacuous pass.
#
# So T43b now reads the figure the CAS at :182 moves and the Reservation drop at
# src/inflight_ledger.rs:202-206 moves back: live `reserved_bytes`, sampled every
# 0.25 s while the upload is in flight (the T40g/T45 poll-gate shape). A buffering
# binary holds the body-sized reservation for the whole body transfer, which the
# upload is PACED to make ~T43_UPLOAD_SECS (default 10 s) long with curl
# --limit-rate, so ~40 samples see it. (Superseded by the grant-count block below: T43b no longer
# judges these samples; it judges the granted_total delta and the samples are echoed.)
# The peak is echoed, never compared. Line count: 2 lines (T43a, T43b) in EVERY
# state; a precondition failure's cause rides on T43a.
#
# RE-CHECK against the buffered-serve bound (8 MiB). T43 reads no range serve and
# no earlier group's peak: T43b compares live reserved_bytes during its own upload
# against a live reading taken just before it, so the T40g/T45 holders (all drained
# before T43 starts) cannot move either figure. The T40 superset-probe coupling that
# once parked the peak one byte above this group's body is gone twice over: the peak is
# no longer compared, and the ledger groups' largest buffered read is now 8,257,534
# bytes (T40's readiness probe), far below this 94,371,840-byte body.
#
# ── T43b ASSERTS A GRANT-COUNT DELTA, NOT A SAMPLE ────────────────────────────────────
# The live sample above cannot see a reservation held for less than the 0.25 s gap
# between samples — a regression that reserves only after the body is read, and
# releases before the next sample, passes. So T43b now reads
# inflight_memory.granted_total, which InflightLedger::record_grant increments on every
# admitted try_reserve and every successful try_grow (src/inflight_ledger.rs), and
# asserts its delta across the upload is EXACTLY 0. A counter cannot be missed between
# reads. It is process-wide, so any ledger grant on the pinned proxy inside the window
# fails T43b; the suite runs groups one at a time and T43 drives no range serve, so an
# unrelated grant is itself worth a look. reserved_bytes is still sampled and echoed as
# a diagnostic, never compared. A binary predating granted_total publishes no such key,
# so T43a fails APPARATUS naming it and no upload is driven. RED SIDE OWED: this form has
# a unit-level red side only (src/inflight_ledger.rs grants test); a fleet one needs a
# binary whose unsigned write path reserves. Line count unchanged: 2 (T43a, T43b) in
# EVERY state.
echo ""
echo "T43: Upload memory independence (inflight_memory.granted_total delta across the upload)"
echo "  GROUP_START_EPOCH T43 $(date +%s)"
T43_PROXY="${T43_PROXY:-${DV_P1}}"

# Read one inflight_memory field. python3, never grep: /metrics is pretty-printed
# ("reserved_bytes": 0 WITH a space), which a grep -o '"field":[0-9]*' cannot
# match — it yields empty, the caller defaults it to 0, and a failed read becomes
# a confident wrong measurement. Emits UNREADABLE so "metrics unreachable" and
# "genuinely zero" stay distinguishable.
# Normalised through metric_sentinel (see its banner near pass/fail): a JSON null
# prints as `None` and an unreachable endpoint yields a TWO-LINE "UNREADABLE\nUNREADABLE",
# and the `== "UNREADABLE"` guards below match neither.
t43_inflight_metric() {
    local field="$1"
    metric_sentinel "$(curl -sf --connect-timeout 2 --max-time 10 "$(dv_metrics_url "${T43_PROXY}")" 2>/dev/null \
        | python3 -c "
import sys, json
try:
    print(json.load(sys.stdin)['inflight_memory']['${field}'])
except Exception:
    print('UNREADABLE')
" 2>/dev/null || echo UNREADABLE)"
}

T43_CEILING=$(t43_inflight_metric ceiling_bytes)
# Live reserved_bytes, echoed as a diagnostic: see the "WHY LIVE reserved_bytes" block above.
T43_RESERVED_BEFORE=$(t43_inflight_metric reserved_bytes)
# Echoed only — never compared — so a high-water mark left by an earlier group or an
# earlier run on the same process cannot decide anything any more.
T43_PEAK_BEFORE=$(t43_inflight_metric peak_reserved_bytes)
# The grant count, echoed and never compared: see the grant-count block above.
T43_GRANTED_BEFORE=$(t43_inflight_metric granted_total)
# The figure T43b JUDGES is the bytes granted, read before and after (see the granted_bytes_total block below the group).
T43_GBYTES_BEFORE=$(t43_inflight_metric granted_bytes_total)
# Exactly 2 lines (T43a, T43b) in EVERY state; the precondition cause rides on the
# T43a line.
if [[ "$T43_CEILING" == "UNREADABLE" || "$T43_RESERVED_BEFORE" == "UNREADABLE" || "$T43_GRANTED_BEFORE" == "UNREADABLE" || "$T43_GBYTES_BEFORE" == "UNREADABLE" ]]; then
    apparatus "T43a: APPARATUS — could not read inflight_memory from ${T43_PROXY}:${DV_PROXY_METRICS_PORT}/metrics (ceiling='${T43_CEILING}' reserved='${T43_RESERVED_BEFORE}' granted_total='${T43_GRANTED_BEFORE}' granted_bytes_total='${T43_GBYTES_BEFORE}'; a binary predating inflight_memory.granted_total reads UNREADABLE for that key alone) — fixture/metrics-reachability failure, NOT evidence about upload memory; no large upload driven"
    notrun "T43b: skipped — ledger metrics unreadable (see T43a)"
elif [[ "$T43_CEILING" -eq 0 ]] 2>/dev/null; then
    # A buffering binary would not reserve anything with no ledger either, so there is nothing to judge.
    T43_OFF="$(dv_ledger_off "$T43_PROXY")"
    "${T43_OFF%%|*}" "T43a: LEDGER PRECONDITION MISSING — ${T43_OFF#*|}; no large upload driven"
    notrun "T43b: skipped — ledger precondition missing (see T43a)"
elif [[ "$T43_CEILING" -gt 209715200 ]] 2>/dev/null; then
    fail "T43a: LEDGER PRECONDITION TOO LARGE — inflight_memory.ceiling_bytes=${T43_CEILING} exceeds this group's 200 MiB fixture-size cap; configure a smaller server.max_inflight_buffer_bytes; no large upload driven"
    notrun "T43b: skipped — ledger ceiling too large for this group's fixture cap (see T43a)"
else
    # 90% of the ceiling: large enough that a buffered reservation is unmistakable,
    # small enough that it is admitted rather than rejected.
    T43_SIZE=$(((T43_CEILING * 9) / 10))
    if [[ "$T43_SIZE" -lt 8388608 ]] 2>/dev/null; then
        fail "T43a: LEDGER PRECONDITION TOO SMALL — ceiling ${T43_CEILING} yields a ${T43_SIZE}-byte body, below this group's 8 MiB floor for a distinguishable reservation; no large upload driven"
        notrun "T43b: skipped — ledger ceiling too small for a large-upload fixture (see T43a)"
    else
        # Paced upload: the body takes ~T43_UPLOAD_SECS to cross the client hop, so a
        # buffering binary holds its body-sized reservation for at least that long while
        # the sampler below is reading reserved_bytes.
        T43_UPLOAD_SECS="${T43_UPLOAD_SECS:-10}"
        T43_RATE=$(( T43_SIZE / T43_UPLOAD_SECS ))
        echo "  Ledger precondition OK: ceiling_bytes=${T43_CEILING}, granted_total=${T43_GRANTED_BEFORE} (before), reserved_bytes=${T43_RESERVED_BEFORE} (live, before), peak_reserved_bytes=${T43_PEAK_BEFORE} (echoed only), fixture body=${T43_SIZE} paced at ${T43_RATE} B/s (~${T43_UPLOAD_SECS}s)"
        T43_KEY="$(dv_key t43-upload-memory/large.bin)"
        T43_SRC="${WORKDIR}/t43-large.bin"
        head -c "$T43_SIZE" /dev/urandom > "$T43_SRC"

        # The AWS CLI can only presign GetObject, so generate the PUT URL with
        # botocore. Printed to stdout rather than written as a sourceable shell
        # file: an earlier version of this group lost a run to a quoted heredoc emitting literal \n into
        # exactly such a file, which left every URL variable unbound.
        T43_URL=$(HTTP_PROXY= HTTPS_PROXY= NO_PROXY="*" python3 -c "
import boto3
from botocore.config import Config
c = boto3.client('s3', region_name='${DV_S3_REGION}', endpoint_url='${ENDPOINT}',
                 config=Config(signature_version='s3v4', s3={'addressing_style': 'path'}))
# run-scope: '${T43_KEY}' is T43_KEY, from \$(dv_key ...), expanded into this python3 -c string by the shell
print(c.generate_presigned_url('put_object',
      # run-scope: '${T43_KEY}' is T43_KEY, from \$(dv_key ...)
      Params={'Bucket': '${BUCKET}', 'Key': '${T43_KEY}'}, ExpiresIn=900))
" 2>/dev/null || echo "")

        if [[ -z "$T43_URL" ]]; then
            fail "T43a: could not generate a presigned PUT URL for the large-upload fixture"
            notrun "T43b: skipped — no upload driven, so no memory verdict"
        else
            rm -f "${WORKDIR}/t43-put-status"
            ( curl -sS --connect-timeout 10 --max-time 600 --limit-rate "$T43_RATE" \
                --proxy "$(dv_px "${T43_PROXY}")" --upload-file "$T43_SRC" \
                --output "${WORKDIR}/t43-put-response.xml" --write-out '%{http_code}' \
                "$T43_URL" > "${WORKDIR}/t43-put-status" 2>/dev/null || true ) &
            T43_PID=$!
            # Sample reserved_bytes while the upload is in flight. Every sample is
            # digit-guarded before it touches arithmetic; an unreadable one is COUNTED,
            # never defaulted to 0, so "the sampler could not see" and "nothing was
            # reserved" stay separate outcomes.
            T43_SAMPLES=0
            T43_UNREADABLE_SAMPLES=0
            T43_RESERVED_MAX="$T43_RESERVED_BEFORE"
            while kill -0 "$T43_PID" 2>/dev/null; do
                T43_S=$(t43_inflight_metric reserved_bytes)
                if [[ "$T43_S" =~ ^[0-9]+$ ]]; then
                    T43_SAMPLES=$((T43_SAMPLES + 1))
                    (( T43_S > T43_RESERVED_MAX )) && T43_RESERVED_MAX="$T43_S"
                else
                    T43_UNREADABLE_SAMPLES=$((T43_UNREADABLE_SAMPLES + 1))
                fi
                sleep 0.25
            done
            wait "$T43_PID" 2>/dev/null || true
            T43_STATUS=$(cat "${WORKDIR}/t43-put-status" 2>/dev/null || true)
            T43_STATUS="${T43_STATUS:-no-response}"
            T43_PEAK_AFTER=$(t43_inflight_metric peak_reserved_bytes)
            T43_GRANTED_AFTER=$(t43_inflight_metric granted_total)
            T43_GBYTES_AFTER=$(t43_inflight_metric granted_bytes_total)
            echo "  T43 ledger: granted_bytes_total ${T43_GBYTES_BEFORE}->${T43_GBYTES_AFTER} across the upload (judged against ${T43_SIZE}); granted_total ${T43_GRANTED_BEFORE}->${T43_GRANTED_AFTER} (echoed only); sampler ${T43_SAMPLES} readable / ${T43_UNREADABLE_SAMPLES} unreadable reserved_bytes sample(s), before=${T43_RESERVED_BEFORE} max-seen=${T43_RESERVED_MAX}; peak_reserved_bytes ${T43_PEAK_BEFORE}->${T43_PEAK_AFTER} (both echoed only)"

            if [[ "$T43_STATUS" =~ ^2[0-9][0-9]$ ]]; then
                pass "T43a: a ${T43_SIZE}-byte presigned PUT completed through the proxy (http=${T43_STATUS}), so the whole declared body traversed it"
            else
                fail "T43a: ${T43_SIZE}-byte presigned PUT through the proxy did not succeed (http=${T43_STATUS}) body_head=$(head -c 200 "${WORKDIR}/t43-put-response.xml" 2>/dev/null | tr '\n' ' ')"
            fi

            # Exact zero, on a monotonic counter read after the upload has completed (the
            # PUT's status is in hand, so the proxy has finished with the body). The
            # sampler is kept only for the echo above; it decides nothing.
            if [[ ! "$T43_GBYTES_AFTER" =~ ^[0-9]+$ ]]; then
                apparatus "T43b: APPARATUS — inflight_memory.granted_bytes_total unreadable after the upload (before=${T43_GBYTES_BEFORE} after='${T43_GBYTES_AFTER}'); NOT a memory verdict. CAUSE: $(metrics_cause "${T43_PROXY}" inflight_memory granted_bytes_total)"
            elif (( T43_GBYTES_AFTER - T43_GBYTES_BEFORE < 1048576 )); then
                pass "T43b: inflight_memory.granted_bytes_total moved $((T43_GBYTES_AFTER - T43_GBYTES_BEFORE)) bytes (${T43_GBYTES_BEFORE}->${T43_GBYTES_AFTER}; grants ${T43_GRANTED_BEFORE}->${T43_GRANTED_AFTER}) across a ${T43_SIZE}-byte paced upload, far below the body, so the write path did not reserve the request body and upload memory is independent of body size"
            else
                fail "T43b: PRODUCT — inflight_memory.granted_bytes_total moved $((T43_GBYTES_AFTER - T43_GBYTES_BEFORE)) bytes (${T43_GBYTES_BEFORE}->${T43_GBYTES_AFTER}; grants ${T43_GRANTED_BEFORE}->${T43_GRANTED_AFTER}) while a ${T43_SIZE}-byte upload was the only traffic on ${T43_PROXY}; 1 MiB or more means the ledger granted bytes on the order of the body, i.e. the write path reserved it instead of streaming; reserved_bytes max-seen=${T43_RESERVED_MAX} from ${T43_RESERVED_BEFORE}"
            fi
        fi
        rm -f "$T43_SRC" "${WORKDIR}/t43-put-response.xml" "${WORKDIR}/t43-put-status"
    fi
fi

# <<< GROUP T43
# ── T43b JUDGES granted_bytes_total, NOT THE GRANT COUNT ─────────────────────────────
# From 3.0.2 the proxy accounts every signed-write RESPONSE against the ledger (
# ResponseBuffer::new calls try_reserve(0), src/signed_request_proxy.rs:166, and each
# response read calls force_grow), so one PUT moves granted_total by a few grants of a few
# hundred bytes. A run saw +3 (134->137), and an exact-zero predicate on the count
# fails on deliberate accounting. T43b now reads granted_bytes_total
# (src/metrics.rs:2906, from InflightLedger::granted_bytes_total, incremented by record_grant
# at src/inflight_ledger.rs:172-174 with the bytes of every grant), which a body-sized
# reservation raises by about the body (94,371,840 bytes) and response accounting raises by
# well under 1 MiB. The grant count is echoed, never compared. RED SIDE: a binary that
# reserves the request body; none is at hand, so the fleet
# red side is still owed and the predicate is checked by the ledger's unit tests only.

