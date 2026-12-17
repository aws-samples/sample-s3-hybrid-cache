# DV_GROUP=T5 DV_ORDER=0050 DV_LINES=1 DV_PLACEMENT=core (header written by split.py)
DV_GROUP=T5
DV_ORDER=0050
DV_LINES=1
# ── T5: If-Match → 200 (matching) ────────────────────────────────────────────
echo ""
echo "T5: If-Match → 200 (matching ETag)"
echo "  GROUP_START_EPOCH T5 $(date +%s)"
if [[ -n "${T1_SEED_WHY:-}" ]]; then
notrun "T5: PRECONDITION MISSING: reads T1's run-scoped copy of the seed object: ${T1_SEED_WHY}"
else
T5_OUT=$(aws s3api get-object --bucket "$BUCKET" --key "$T1_KEY" \
    --if-match "$T4_ETAG" "${RAMDISK}/t5.bin" \
    --endpoint-url "$ENDPOINT" 2>&1)
assert_contains "T5: If-Match matching ETag → 200" "ContentLength" "$T5_OUT"
rm -f "${RAMDISK}/t5.bin"

fi
