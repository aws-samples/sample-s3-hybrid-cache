# DV_GROUP=T3 DV_ORDER=0030 DV_LINES=2 DV_PLACEMENT=core (header written by split.py)
DV_GROUP=T3
DV_ORDER=0030
DV_LINES=2
# ── T3: Range request ─────────────────────────────────────────────────────────
echo ""
echo "T3: Range request"
echo "  GROUP_START_EPOCH T3 $(date +%s)"
if [[ -n "${T1_SEED_WHY:-}" ]]; then
notrun "T3a: PRECONDITION MISSING: reads T1's run-scoped copy of the seed object: ${T1_SEED_WHY}"
notrun "T3b: PRECONDITION MISSING: reads T1's run-scoped copy of the seed object: ${T1_SEED_WHY}"
else
T3_OUT=$(aws s3api get-object --bucket "$BUCKET" --key "$T1_KEY" \
    --range bytes=0-1048575 "${RAMDISK}/t3.bin" \
    --endpoint-url "$ENDPOINT" 2>&1)
assert_contains "T3a: range returns ContentRange" "ContentRange" "$T3_OUT"
T3_LEN=$(wc -c < "${RAMDISK}/t3.bin")
assert_eq "T3b: range returns exactly 1 MiB" "1048576" "$T3_LEN"
rm -f "${RAMDISK}/t3.bin"

fi
