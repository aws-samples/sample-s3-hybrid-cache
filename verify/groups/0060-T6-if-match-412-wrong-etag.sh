# DV_GROUP=T6 DV_ORDER=0060 DV_LINES=1 DV_PLACEMENT=core (header written by split.py)
DV_GROUP=T6
DV_ORDER=0060
DV_LINES=1
# ── T6: If-Match → 412 (wrong ETag) ──────────────────────────────────────────
echo ""
echo "T6: If-Match → 412 (wrong ETag)"
echo "  GROUP_START_EPOCH T6 $(date +%s)"
if [[ -n "${T1_SEED_WHY:-}" ]]; then
notrun "T6: PRECONDITION MISSING: reads T1's run-scoped copy of the seed object: ${T1_SEED_WHY}"
else
T6_OUT=$(aws s3api get-object --bucket "$BUCKET" --key "$T1_KEY" \
    --if-match '"wrong-etag-value"' "${RAMDISK}/t6.bin" \
    --endpoint-url "$ENDPOINT" 2>&1 || true)
assert_contains "T6: If-Match wrong ETag → 412/PreconditionFailed" "412\|PreconditionFailed" "$T6_OUT"
rm -f "${RAMDISK}/t6.bin"

fi
