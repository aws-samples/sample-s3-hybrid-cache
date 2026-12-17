# DV_GROUP=T7 DV_ORDER=0070 DV_LINES=1 DV_PLACEMENT=core (header written by split.py)
DV_GROUP=T7
DV_ORDER=0070
DV_LINES=1
# ── T7: If-Match with comma-separated ETag list → 200 ────────────────
echo ""
echo "T7: If-Match comma-separated list → 200 (ETag list parsing)"
echo "  GROUP_START_EPOCH T7 $(date +%s)"
if [[ -n "${T1_SEED_WHY:-}" ]]; then
notrun "T7: PRECONDITION MISSING: reads T1's run-scoped copy of the seed object: ${T1_SEED_WHY}"
else
T7_OUT=$(aws s3api get-object --bucket "$BUCKET" --key "$T1_KEY" \
    --if-match "\"wrong-etag-1\", ${T4_ETAG}, \"wrong-etag-2\"" "${RAMDISK}/t7.bin" \
    --endpoint-url "$ENDPOINT" 2>&1)
assert_contains "T7: If-Match list with one matching entry → 200" "ContentLength" "$T7_OUT"
rm -f "${RAMDISK}/t7.bin"

fi
