# DV_GROUP=T13 DV_ORDER=0130 DV_LINES=2 DV_PLACEMENT=core (header written by split.py)
DV_GROUP=T13
DV_ORDER=0130
DV_LINES=2
# ── T13: Presigned URL ────────────────────────────────────────────────────────
echo ""
echo "T13: Presigned URL GET"
echo "  GROUP_START_EPOCH T13 $(date +%s)"
if [[ -n "${T1_SEED_WHY:-}" ]]; then
notrun "T13: PRECONDITION MISSING: reads T1's run-scoped copy of the seed object: ${T1_SEED_WHY}"
notrun "T13b: PRECONDITION MISSING: reads T1's run-scoped copy of the seed object: ${T1_SEED_WHY}"
else
T13_URL=$(aws s3 presign "s3://${BUCKET}/${T1_KEY}" --expires-in 300 \
    --endpoint-url "$ENDPOINT" 2>/dev/null)
T13_STATUS=$(dv_curl_fleet -sf --connect-timeout 10 --max-time 60 -o "${WORKDIR}/t13.bin" -w "%{http_code}" -r 0-1023 "$T13_URL" 2>/dev/null)
assert_eq "T13: presigned URL returns 206" "206" "$T13_STATUS"
T13_LEN=$(wc -c < "${WORKDIR}/t13.bin")
assert_eq "T13b: presigned URL range returns 1024 bytes" "1024" "$T13_LEN"
rm -f "${WORKDIR}/t13.bin"

fi
