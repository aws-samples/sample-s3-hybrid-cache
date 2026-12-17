# DV_GROUP=T8 DV_ORDER=0080 DV_LINES=1 DV_PLACEMENT=core (header written by split.py)
DV_GROUP=T8
DV_ORDER=0080
DV_LINES=1
# ── T8: If-None-Match comma-separated list → 304 ─────────────────────
echo ""
echo "T8: If-None-Match comma-separated list → 304 (ETag list parsing)"
echo "  GROUP_START_EPOCH T8 $(date +%s)"
if [[ -n "${T1_SEED_WHY:-}" ]]; then
notrun "T8: PRECONDITION MISSING: reads T1's run-scoped copy of the seed object: ${T1_SEED_WHY}"
elif [[ " ${DV_S3_ORIGIN_LACKS:-} " == *" etag_lists "* ]]; then
# The proxy forwards this request, so the 304 is the origin's answer to the list.
notrun "T8: ORIGIN CAPABILITY ABSENT: s3.origin_lacks in ${DV_CONFIG_PATH} lists etag_lists, so the origin does not evaluate an If-None-Match list and its answer, which the proxy forwards, says nothing about the proxy"
else
T8_OUT=$(aws s3api get-object --bucket "$BUCKET" --key "$T1_KEY" \
    --if-none-match "\"wrong-etag-1\", ${T4_ETAG}, \"wrong-etag-2\"" "${RAMDISK}/t8.bin" \
    --endpoint-url "$ENDPOINT" 2>&1 || true)
assert_contains "T8: If-None-Match list with one matching entry → 304" "304" "$T8_OUT"
rm -f "${RAMDISK}/t8.bin"

fi
