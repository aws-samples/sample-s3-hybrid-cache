# DV_GROUP=T4 DV_ORDER=0040 DV_LINES=1 DV_PLACEMENT=core (header written by split.py)
DV_GROUP=T4
DV_ORDER=0040
DV_LINES=1
# ── T4: If-None-Match → 304 ───────────────────────────────────────────────────
echo ""
echo "T4: If-None-Match → 304"
echo "  GROUP_START_EPOCH T4 $(date +%s)"
if [[ -n "${T1_SEED_WHY:-}" ]]; then
notrun "T4: PRECONDITION MISSING: reads T1's run-scoped copy of the seed object: ${T1_SEED_WHY}"
else
T4_ETAG=$(aws s3api head-object --bucket "$BUCKET" --key "$T1_KEY" \
    --endpoint-url "$ENDPOINT" --query ETag --output text 2>/dev/null)
T4_OUT=$(aws s3api get-object --bucket "$BUCKET" --key "$T1_KEY" \
    --if-none-match "$T4_ETAG" "${RAMDISK}/t4.bin" \
    --endpoint-url "$ENDPOINT" 2>&1 || true)
assert_contains "T4: If-None-Match matching ETag → 304" "304" "$T4_OUT"
rm -f "${RAMDISK}/t4.bin"

fi
