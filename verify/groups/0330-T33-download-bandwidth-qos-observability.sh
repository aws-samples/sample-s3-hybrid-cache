# DV_GROUP=T33 DV_ORDER=0330 DV_LINES=3 DV_PLACEMENT=core (header written by split.py)
DV_GROUP=T33
DV_ORDER=0330
DV_LINES=3
# ── T33: Download bandwidth QoS observability ────────────────────────────────
#
# T33a's RED SIDE IS UNCONSTRUCTIBLE, AND SO A T33a PASS IS NOT EVIDENCE ABOUT
# THE EXPORT. `/metrics` serialises the whole `SystemMetrics` struct and
# `pub download_bandwidth` carries no serde attribute, so the section has been
# published unconditionally since v2.2.2 — a disabled limiter publishes
# `enabled: false` rather than vanishing. No build on this line can produce a
# genuine absence, which means T33a can only ever fail for APPARATUS reasons.
# Read its CAUSE string; do not open an export-regression hunt on it.
#
# Both `/metrics` and `/api/bandwidth` export the section, so there is no export asymmetry.
# The two do differ in SHAPE
# though, which is why T33b/T33c grep bare field names: `/metrics` nests the
# snapshot under `download_bandwidth`, while `/api/bandwidth` returns it
# UNWRAPPED (`get_bandwidth_metrics` serialises `global_limiter().snapshot()`
# directly). A section name is therefore correct for the :9090 cause call and
# wrong for the :8081 one.
echo ""
echo "T33: Download bandwidth QoS observability"
echo "  GROUP_START_EPOCH T33 $(date +%s)"
# T33a: /metrics JSON includes the download_bandwidth section.
METRICS_BW=$(curl -sf --connect-timeout 5 --max-time 10 \
    "$(dv_metrics_url "${DV_P1}")" 2>/dev/null || echo "UNREADABLE")
if [[ -z "$METRICS_BW" || "$METRICS_BW" == "UNREADABLE" ]]; then
    apparatus "T33a: METRICS UNREADABLE — /metrics returned no usable body from ${DV_P1}:${DV_PROXY_METRICS_PORT}. APPARATUS failure, NOT an export verdict: the product verdict is UNKNOWN. Note this is the ONLY way T33a can fail — the section is unconditional since v2.2.2, so a genuine absence is unconstructible — so treat this line as a fault in the fetch, not in the export. T33b/T33c still read the same limiter state from the dashboard endpoint. CAUSE: $(endpoint_cause ${DV_P1} "${DV_PROXY_METRICS_PORT}" /metrics download_bandwidth)"
elif echo "$METRICS_BW" | grep -q '"download_bandwidth"'; then
    pass "T33a: /metrics JSON contains download_bandwidth section"
else
    fail "T33a: /metrics JSON missing download_bandwidth section — UNEXPECTED: the section is unconditional since v2.2.2, so a body that parsed and lacks it means the deployed binary predates that, or the fetch returned a TRUNCATED body that curl still exited 0 on. Check the body length before concluding an export regression."
fi
# T33b: /api/bandwidth endpoint responds with expected fields.
BW_API=$(curl -sf --connect-timeout 5 --max-time 10 \
    "$(dv_dash_url "${DV_P1}")/api/bandwidth" 2>/dev/null || echo "UNREADABLE")
T33_API_CAUSE=""
if [[ -z "$BW_API" || "$BW_API" == "UNREADABLE" ]]; then
    # No SECTION argument: /api/bandwidth is FLAT, so naming a section would
    # report SECTION_ABSENT for a document that was never meant to have one.
    T33_API_CAUSE="$(endpoint_cause ${DV_P1} "${DV_PROXY_DASHBOARD_PORT}" /api/bandwidth)"
fi
if [[ -z "$BW_API" || "$BW_API" == "UNREADABLE" ]]; then
    apparatus "T33b: DASHBOARD UNREADABLE — /api/bandwidth returned no usable body from ${DV_P1}:${DV_PROXY_DASHBOARD_PORT}. APPARATUS failure, NOT a QoS verdict: whether instance_ceiling_bps is served is UNKNOWN. T33a still carries the :9090 export evidence. CAUSE: ${T33_API_CAUSE}"
elif echo "$BW_API" | grep -q '"instance_ceiling_bps"'; then
    pass "T33b: /api/bandwidth returns instance_ceiling_bps"
else
    fail "T33b: /api/bandwidth missing instance_ceiling_bps"
fi
# T33c: bandwidth snapshot includes class_bytes and failopen_total.
if [[ -z "$BW_API" || "$BW_API" == "UNREADABLE" ]]; then
    apparatus "T33c: DASHBOARD UNREADABLE — same unusable /api/bandwidth body as T33b (one failed fetch disqualifies both). APPARATUS failure, NOT a snapshot verdict: whether class_bytes and failopen_total are served is UNKNOWN. CAUSE: ${T33_API_CAUSE}"
elif echo "$BW_API" | grep -q '"class_bytes"' && echo "$BW_API" | grep -q '"failopen_total"'; then
    pass "T33c: /api/bandwidth contains class_bytes and failopen_total"
else
    fail "T33c: /api/bandwidth missing class_bytes or failopen_total"
fi

