# DV_GROUP=T17 DV_ORDER=0170 DV_LINES=1 DV_PLACEMENT=core (header written by split.py)
DV_GROUP=T17
DV_ORDER=0170
DV_LINES=1
# ── T17: Concurrent GETs for same key (download coordinator) ─────────────────
echo ""
echo "T17: Concurrent GETs for same key (download coordinator)"
echo "  GROUP_START_EPOCH T17 $(date +%s)"
# Upload a fresh object to guarantee a cache miss
dd if=/dev/urandom of="${WORKDIR}/t17-src.bin" bs=1M count=10 2>/dev/null
aws s3 cp "${WORKDIR}/t17-src.bin" "s3://${BUCKET}/$(dv_key t17.bin)" \
    --endpoint-url "$ENDPOINT" --quiet
# Fire 5 concurrent GETs
for i in 1 2 3 4 5; do
    aws s3 cp "s3://${BUCKET}/$(dv_key t17.bin)" "${WORKDIR}/t17-${i}.bin" \
        --endpoint-url "$ENDPOINT" --quiet &
done
wait
# All 5 should produce identical bytes
T17_OK=true
for i in 2 3 4 5; do
    if ! diff -q "${WORKDIR}/t17-1.bin" "${WORKDIR}/t17-${i}.bin" >/dev/null 2>&1; then
        T17_OK=false; break
    fi
done
if $T17_OK; then pass "T17: 5 concurrent GETs all return identical bytes"; else fail "T17: concurrent GETs returned different bytes"; fi
rm -f "${WORKDIR}/t17-src.bin" "${WORKDIR}/t17-"*.bin

