# DV_GROUP=T2 DV_ORDER=0020 DV_LINES=3 DV_PLACEMENT=core (header written by split.py)
DV_GROUP=T2
DV_ORDER=0020
DV_LINES=3
# ── T2: HEAD ─────────────────────────────────────────────────────────────────
echo ""
echo "T2: HEAD request"
echo "  GROUP_START_EPOCH T2 $(date +%s)"
if [[ -n "${T1_SEED_WHY:-}" ]]; then
notrun "T2a: PRECONDITION MISSING: reads T1's run-scoped copy of the seed object: ${T1_SEED_WHY}"
notrun "T2b: PRECONDITION MISSING: reads T1's run-scoped copy of the seed object: ${T1_SEED_WHY}"
notrun "T2c: PRECONDITION MISSING: reads T1's run-scoped copy of the seed object: ${T1_SEED_WHY}"
else
T2_OUT=$(aws s3api head-object --bucket "$BUCKET" --key "$T1_KEY" --endpoint-url "$ENDPOINT" 2>&1)
assert_contains "T2a: HEAD returns ContentLength" "ContentLength" "$T2_OUT"
assert_contains "T2b: HEAD returns ETag" "ETag" "$T2_OUT"
assert_contains "T2c: HEAD returns ContentType" "ContentType" "$T2_OUT"

fi
