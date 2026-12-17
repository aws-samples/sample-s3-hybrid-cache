# DV_GROUP=T32 DV_ORDER=0320 DV_LINES=3 DV_PLACEMENT=core (header written by split.py)
DV_GROUP=T32
DV_ORDER=0320
DV_LINES=3
# ── T32: Per-bucket traffic metrics ──────────────────────
echo ""
echo "T32: Per-bucket traffic metrics"
echo "  GROUP_START_EPOCH T32 $(date +%s)"
T32_KEY="$(dv_key t32-per-bucket.txt)"
echo "per-bucket test object" > "$WORKDIR/t32.txt"

# Upload via proxy (records traffic to bucket)
aws s3 cp "$WORKDIR/t32.txt" "s3://${BUCKET}/${T32_KEY}" \
    --endpoint-url "$ENDPOINT" --quiet

# Wait briefly for the metric to be recorded (non-blocking, immediate)
sleep 1

# Query /metrics JSON from the first proxy in the fleet (port 9090 = metrics server)
#
# ON FAILURE THIS IS THE LITERAL `UNREADABLE`, NOT `{}` — and that applies to
# all nine JSON fetches in this suite (T32, T33, T34 and the four T40 reads).
# A `{}` default greps byte-identically to a genuine absence, so a timeout, an
# unreachable endpoint, a non-2xx AND a truncated body were all reported as
# "the section is missing": an APPARATUS fault printed as a product verdict,
# carrying no HTTP code, no cause and no byte count. That is how T33a read when the fetch,
# not the proxy, failed. So every assertion reading one of these
# bodies takes a STRING GUARD FIRST.
#
# No `set -u` death path is introduced: these bodies are consumed only by `grep`
# and by python readers that default on exception, so the token never reaches
# `(( ))` or `[[ -gt ]]`. See the metric_sentinel banner for why that ordering
# is the invariant rather than a style.
METRICS_JSON=$(curl -sf --connect-timeout 5 --max-time 10 \
    "$(dv_metrics_url "${DV_P1}")" 2>/dev/null || echo "UNREADABLE")
T32_METRICS_CAUSE=""
if [[ -z "$METRICS_JSON" || "$METRICS_JSON" == "UNREADABLE" ]]; then
    T32_METRICS_CAUSE="$(endpoint_cause ${DV_P1} "${DV_PROXY_METRICS_PORT}" /metrics bucket_traffic)"
fi

# Assert: bucket_traffic section exists and contains our bucket
if [[ -z "$METRICS_JSON" || "$METRICS_JSON" == "UNREADABLE" ]]; then
    apparatus "T32a: METRICS UNREADABLE — /metrics returned no usable body from ${DV_P1}:${DV_PROXY_METRICS_PORT}. APPARATUS failure, NOT a bucket_traffic verdict: whether the section is exported is UNKNOWN. T32c reads the same per-bucket state from the dashboard endpoint and still carries independent evidence. CAUSE: ${T32_METRICS_CAUSE}"
elif echo "$METRICS_JSON" | grep -q '"bucket_traffic"'; then
    pass "T32a: /metrics JSON contains bucket_traffic section"
else
    fail "T32a: /metrics JSON missing bucket_traffic section"
fi

if [[ -z "$METRICS_JSON" || "$METRICS_JSON" == "UNREADABLE" ]]; then
    apparatus "T32b: METRICS UNREADABLE — same unusable /metrics body as T32a (one failed fetch disqualifies both). APPARATUS failure, NOT an attribution verdict: whether bucket=${BUCKET} is recorded is UNKNOWN. CAUSE: ${T32_METRICS_CAUSE}"
elif echo "$METRICS_JSON" | grep -q "\"${BUCKET}\""; then
    pass "T32b: bucket_traffic contains test bucket entry"
else
    fail "T32b: bucket_traffic missing test bucket entry (bucket=${BUCKET})"
fi

# Also verify /api/bucket-traffic endpoint responds (port 8081 = dashboard server)
DASHBOARD_TRAFFIC=$(curl -sf --connect-timeout 5 --max-time 10 \
    "$(dv_dash_url "${DV_P1}")/api/bucket-traffic" 2>/dev/null || echo "UNREADABLE")
if [[ -z "$DASHBOARD_TRAFFIC" || "$DASHBOARD_TRAFFIC" == "UNREADABLE" ]]; then
    apparatus "T32c: DASHBOARD UNREADABLE — /api/bucket-traffic returned no usable body from ${DV_P1}:${DV_PROXY_DASHBOARD_PORT}. APPARATUS failure, NOT a dashboard verdict: whether the endpoint returns bucket_traffic is UNKNOWN, and this says nothing about the :9090 export T32a/T32b read. CAUSE: $(endpoint_cause ${DV_P1} "${DV_PROXY_DASHBOARD_PORT}" /api/bucket-traffic)"
elif echo "$DASHBOARD_TRAFFIC" | grep -q '"bucket_traffic"'; then
    pass "T32c: /api/bucket-traffic endpoint returns bucket_traffic field"
else
    fail "T32c: /api/bucket-traffic endpoint missing bucket_traffic field"
fi

# Clean up T32 object
aws s3 rm "s3://${BUCKET}/${T32_KEY}" --endpoint-url "$ENDPOINT" --quiet 2>/dev/null || true

