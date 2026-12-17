# DV_GROUP=T50 DV_ORDER=0490 DV_LINES=3 DV_PLACEMENT=core (header written by split.py)
DV_GROUP=T50
DV_ORDER=0490
DV_LINES=3
# ── T50: staging bound assertion
# ───────────────────────────────────────────────────────────────────────────────
#
# Asserts resident bytes (write_cache.resident_bytes) does not exceed the
# staging bound (write_cache.staging_bound_bytes) on one pinned proxy, and
# cross-checks that derived comparison against write_cache.over_bound, the
# boolean the code already computes from the same two figures — a disagreement
# between the two is itself informative (a stale/racing read, or a defect in
# the derivation).
#
# THIS IS EXPECTED TO FAIL against a fleet carrying the
# write-cache accounting bug: resident_bytes is inflated by the
# graduation and eviction accounting leaks, well above
# the configured bound. That is the whole point — this is the red side
# that spec exists to capture, and it is written to hold once the fix lands,
# not weakened to pass today.
#
# Pinned to ONE proxy (T40_PROXY, default P1) — the T36 counter-read
# trap: reading a per-instance-visible figure from a fleet endpoint that could
# answer from any of three proxies would make the comparison unattributable.
# Read through python3, never grep, emitting the literal UNREADABLE on failure —
# the pre-push checklist's reserved_bytes incident.
echo ""
echo "T50: staging bound assertion — resident bytes must not exceed the bound"
echo "  GROUP_START_EPOCH T50 $(date +%s)"
T50_PROXY="${T50_PROXY:-${T40_PROXY:-${DV_P1}}}"

# t50_metric SECTION FIELD — same idiom as t45_metric/t43_inflight_metric:
# python3 only, UNREADABLE sentinel on any failure, never a silent 0 default.
# Normalised through metric_sentinel (see its banner near pass/fail): a JSON null
# prints as `None` and an unreachable endpoint yields a TWO-LINE "UNREADABLE\nUNREADABLE",
# and the `== "UNREADABLE"` guards below match neither. `over_bound` is a bool and
# `True`/`False` pass through byte-identical, as does a genuine 0.
t50_metric() {
    local section="$1" field="$2"
    metric_sentinel "$(curl -sf --connect-timeout 2 --max-time 10 "$(dv_metrics_url "${T50_PROXY}")" 2>/dev/null \
        | python3 -c "
import sys, json
try:
    print(json.load(sys.stdin)['${section}']['${field}'])
except Exception:
    print('UNREADABLE')
" 2>/dev/null || echo UNREADABLE)"
}

T50_RESIDENT=$(t50_metric write_cache resident_bytes)
T50_BOUND=$(t50_metric write_cache staging_bound_bytes)
T50_OVER_BOUND=$(t50_metric write_cache over_bound)

# THREE LINES IN EVERY STATE. The unreadable branch emits T50a naming the cause plus
# T50b/T50c as skipped fails, the T57/T58 shape, so run totals stay comparable.
if [[ "$T50_RESIDENT" == "UNREADABLE" || "$T50_BOUND" == "UNREADABLE" ]]; then
    fail "T50a: could not read write_cache.resident_bytes/staging_bound_bytes from ${T50_PROXY}:${DV_PROXY_METRICS_PORT}/metrics (resident='${T50_RESIDENT}' bound='${T50_BOUND}') — metrics unreachable or fields not present, NOT a staging bound verdict. CAUSE: $(metrics_cause "${T50_PROXY}" write_cache resident_bytes)"
    notrun "T50b: skipped — resident_bytes/staging_bound_bytes unreadable, so over_bound cannot be cross-checked"
    notrun "T50c: skipped — staging_bound_bytes unreadable on this read, so inflight_bytes has nothing to be compared against"
else
    if [[ "$T50_RESIDENT" -le "$T50_BOUND" ]] 2>/dev/null; then
        pass "T50a: resident bytes (${T50_RESIDENT}) is at or below the staging bound (${T50_BOUND}) on ${T50_PROXY}"
    else
        fail "T50a: resident bytes (${T50_RESIDENT}) exceeds the staging bound (${T50_BOUND}) on ${T50_PROXY} — expected on a fleet carrying the write-cache accounting leaks; this assertion must hold once the accounting fix lands"
    fi

    # Cross-check: over_bound must agree with (resident_bytes > staging_bound_bytes).
    # NOTE: t50_metric prints Python's json.load()/print() bool repr, which is
    # "True"/"False" (capitalized), not "true"/"false" — match that shape here
    # so the comparison isn't comparing against the wrong case.
    T50_DERIVED_OVER="False"
    if [[ "$T50_RESIDENT" -gt "$T50_BOUND" ]] 2>/dev/null; then
        T50_DERIVED_OVER="True"
    fi
    if [[ "$T50_OVER_BOUND" == "UNREADABLE" ]]; then
        fail "T50b: write_cache.over_bound is UNREADABLE on ${T50_PROXY} — cannot cross-check against the derived comparison (resident=${T50_RESIDENT} bound=${T50_BOUND})"
    else
        assert_eq "T50b: write_cache.over_bound agrees with the derived resident_bytes>staging_bound_bytes comparison" \
            "$T50_DERIVED_OVER" "$T50_OVER_BOUND"
    fi

    # T50c: assert the predicate ADMISSION ACTUALLY EVALUATES.
    #
    # T50a and T50b both read resident_bytes, which comes from size state on the
    # shared volume. Write admission does not consult it. `try_cas_reserve`
    # compares its per-instance in-memory counter — exposed as
    # write_cache.inflight_bytes — against max_size, so inflight_bytes is the
    # figure that decides whether a PUT is cached or refused.
    #
    # The two are normally equal, because warm startup seeds the in-memory
    # counter FROM size state, which is exactly why substituting one for the
    # other looked harmless when T50 was written.
    #
    # They diverge, and the divergence is not hypothetical — it has been produced on
    # a fleet by cold-starting one proxy while leaving two
    # running. size state was corrected to 0 by the cold scan; the two
    # un-restarted proxies kept their inflated in-memory seed and reported:
    #
    #   resident=0  inflight=16922745347  bound=10737418240  over_bound=false
    #
    # while refusing EVERY PUT with capacity_refused. T50a and T50b both PASS
    # there, and the over_bound WARN stays silent — a fleet caching
    # nothing looks healthy on every field this group read before T50c existed.
    # Half-recovered fleets are the normal state during a rolling restart, so
    # this is a state operators will genuinely be in.
    #
    # This is the fourth instance of the vacuous-assertion failure mode in this
    # suite (T15, T36a/T36b, T44e) and the first caught before shipping. An assertion
    # reads the predicate the code evaluates.
    T50_INFLIGHT=$(t50_metric write_cache inflight_bytes)
    if [[ "$T50_INFLIGHT" == "UNREADABLE" ]]; then
        fail "T50c: write_cache.inflight_bytes is UNREADABLE on ${T50_PROXY} — cannot check the predicate admission evaluates, NOT a verdict"
    elif [[ "$T50_INFLIGHT" -le "$T50_BOUND" ]] 2>/dev/null; then
        pass "T50c: in-flight bytes (${T50_INFLIGHT}) is at or below the staging bound (${T50_BOUND}) on ${T50_PROXY} — admission can grant reservations"
    else
        fail "T50c: in-flight bytes (${T50_INFLIGHT}) exceeds the staging bound (${T50_BOUND}) on ${T50_PROXY} — this instance's in-memory counter refuses every write-cache reservation regardless of resident_bytes (${T50_RESIDENT}) or over_bound (${T50_OVER_BOUND}). Expected on a fleet carrying the write-cache accounting leaks; must hold once the accounting fix lands. If resident_bytes looks healthy and this does not, the instance has not been restarted since size state was corrected — see the size state recovery procedure, which requires restarting EVERY instance"
    fi
fi

