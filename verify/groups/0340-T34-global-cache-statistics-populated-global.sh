# DV_GROUP=T34 DV_ORDER=0340 DV_LINES=3 DV_PLACEMENT=core (header written by split.py)
DV_GROUP=T34
DV_ORDER=0340
DV_LINES=3
# ── T34: Global cache statistics populated ─────────
echo ""
echo "T34: Global cache statistics populated after cache-hit GET and HEAD"
echo "  GROUP_START_EPOCH T34 $(date +%s)"
if [[ -n "${T1_SEED_WHY:-}" ]]; then
notrun "T34a: PRECONDITION MISSING: reads T1's run-scoped copy of the seed object: ${T1_SEED_WHY}"
notrun "T34b: PRECONDITION MISSING: reads T1's run-scoped copy of the seed object: ${T1_SEED_WHY}"
notrun "T34c: PRECONDITION MISSING: reads T1's run-scoped copy of the seed object: ${T1_SEED_WHY}"
else
# Pin both requests to a single proxy instance (P1) so we can query
# the same instance's /api/cache-stats and expect non-zero counters.
# T1_KEY has been cached since T1; a fresh GET + HEAD here confirms the new
# exit-point update_statistics call fires on cache hits.
dv_aws_pinned "${DV_P1}" s3 cp "s3://${BUCKET}/${T1_KEY}" "${WORKDIR}/t34-get.bin" \
    --region "${DV_S3_REGION}" --quiet 2>/dev/null || true
dv_aws_pinned "${DV_P1}" s3api head-object --bucket "${BUCKET}" --key "${T1_KEY}" \
    --region "${DV_S3_REGION}" >/dev/null 2>&1 || true

T34_STATS=$(curl -sf --connect-timeout 5 --max-time 10 \
    "$(dv_dash_url "${DV_P1}")/api/cache-stats" 2>/dev/null || echo "UNREADABLE")
T34_STATS_CAUSE=""
if [[ -z "$T34_STATS" || "$T34_STATS" == "UNREADABLE" ]]; then
    T34_STATS_CAUSE="$(endpoint_cause ${DV_P1} "${DV_PROXY_DASHBOARD_PORT}" /api/cache-stats overall)"
fi
# THE FIELD-LEVEL CASE, which the body-level guard below cannot reach. Wave 19 made
# an unreadable BODY report the apparatus cause; a body that PARSES but does not
# publish the field is a different condition with the opposite remedy, and it was
# still rendering as `0`. `.get('overall',{}).get('get_hits',0)` cannot tell "this
# binary publishes no get_hits" from "get_hits is genuinely zero", and zero is
# exactly the value that makes T34b accuse update_statistics of not firing. This is
# not hypothetical: a version-skewed binary is the normal way a field disappears —
# the fleet binary published no `metrics_collection` at all while branch HEAD did.
#
# So each reader now yields the UNREADABLE token for absent-or-null and a genuine
# number otherwise, and its STRING GUARD PRECEDES the `-gt` below. That ordering is
# the invariant, not a nicety: under `set -u` a non-numeric token reaching `[[ -gt ]]`
# exits the shell and takes the `Results:` line with it, and the `2>/dev/null` on
# that test hides the message rather than the exit (see the metric_sentinel banner).
# A genuine 0 still passes through byte-identical, so a real "counters not populated"
# verdict is unaffected.
t34_field() {
    metric_sentinel "$(echo "$T34_STATS" | python3 -c "
import sys, json
try:
    v = json.load(sys.stdin).get('overall', {}).get('$1')
except Exception:
    v = None
print('UNREADABLE' if v is None else v)
" 2>/dev/null || echo UNREADABLE)"
}
T34_TOTAL=$(t34_field total_requests)
T34_GET_HITS=$(t34_field get_hits)
T34_HEAD_HITS=$(t34_field head_hits)

# BOTH UNREADABLE GUARDS COME FIRST, BEFORE THE ARITHMETIC, at all three: the
# body-level one (wave 19) and then the field-level one. Either condition used to
# render as `0`, and 0 is precisely the value that makes each of these fail with a
# confident product accusation ("counters not populated", "update_statistics not
# firing") on no evidence at all. The field-level guard is now also a `set -u`
# guard, not only an attribution one, because the readers yield the UNREADABLE
# token rather than a number — and `[[ "$X" -gt 0 ]] 2>/dev/null` on a non-numeric
# token exits the shell, taking the `Results:` line with it.
if [[ -z "$T34_STATS" || "$T34_STATS" == "UNREADABLE" ]]; then
    apparatus "T34a: DASHBOARD UNREADABLE — /api/cache-stats returned no usable body from ${DV_P1}:${DV_PROXY_DASHBOARD_PORT}, so total_requests was NOT read. APPARATUS failure, NOT a counter verdict: whether the global counters populate is UNKNOWN. CAUSE: ${T34_STATS_CAUSE}"
elif [[ "$T34_TOTAL" == "UNREADABLE" ]]; then
    apparatus "T34a: FIELD UNREADABLE — /api/cache-stats parsed but published no usable overall.total_requests, so the figure was NOT read and is NOT zero. APPARATUS or version skew, NOT a counter verdict: whether the global counters populate is UNKNOWN. CAUSE: $(endpoint_cause ${DV_P1} "${DV_PROXY_DASHBOARD_PORT}" /api/cache-stats overall total_requests)"
elif [[ "$T34_TOTAL" -gt 0 ]] 2>/dev/null; then
    pass "T34a: /api/cache-stats overall.total_requests > 0 (got ${T34_TOTAL})"
else
    fail "T34a: /api/cache-stats overall.total_requests still 0 — global counters not populated"
fi
if [[ -z "$T34_STATS" || "$T34_STATS" == "UNREADABLE" ]]; then
    apparatus "T34b: DASHBOARD UNREADABLE — same unusable /api/cache-stats body as T34a, so get_hits was NOT read. APPARATUS failure, NOT an exit-point verdict: whether update_statistics fires on GET cache hits is UNKNOWN. CAUSE: ${T34_STATS_CAUSE}"
elif [[ "$T34_GET_HITS" == "UNREADABLE" ]]; then
    apparatus "T34b: FIELD UNREADABLE — /api/cache-stats parsed but published no usable overall.get_hits, so the figure was NOT read and is NOT zero. APPARATUS or version skew, NOT an exit-point verdict: whether update_statistics fires on GET cache hits is UNKNOWN. CAUSE: $(endpoint_cause ${DV_P1} "${DV_PROXY_DASHBOARD_PORT}" /api/cache-stats overall get_hits)"
elif [[ "$T34_GET_HITS" -gt 0 ]] 2>/dev/null; then
    pass "T34b: /api/cache-stats overall.get_hits > 0 (got ${T34_GET_HITS})"
else
    fail "T34b: /api/cache-stats overall.get_hits still 0 — exit-point update_statistics not firing for GET cache hits"
fi
if [[ -z "$T34_STATS" || "$T34_STATS" == "UNREADABLE" ]]; then
    apparatus "T34c: DASHBOARD UNREADABLE — same unusable /api/cache-stats body as T34a, so head_hits was NOT read. APPARATUS failure, NOT an X-Cache verdict: whether the metadata HEAD hit path sets it is UNKNOWN. CAUSE: ${T34_STATS_CAUSE}"
elif [[ "$T34_HEAD_HITS" == "UNREADABLE" ]]; then
    apparatus "T34c: FIELD UNREADABLE — /api/cache-stats parsed but published no usable overall.head_hits, so the figure was NOT read and is NOT zero. APPARATUS or version skew, NOT an X-Cache verdict: whether the metadata HEAD hit path sets it is UNKNOWN. CAUSE: $(endpoint_cause ${DV_P1} "${DV_PROXY_DASHBOARD_PORT}" /api/cache-stats overall head_hits)"
elif [[ "$T34_HEAD_HITS" -gt 0 ]] 2>/dev/null; then
    pass "T34c: /api/cache-stats overall.head_hits > 0 (got ${T34_HEAD_HITS}) — X-Cache:HIT on metadata HEAD path working"
else
    fail "T34c: /api/cache-stats overall.head_hits still 0 — HEAD X-Cache:HIT header may be missing"
fi
rm -f "${WORKDIR}/t34-get.bin"

fi
