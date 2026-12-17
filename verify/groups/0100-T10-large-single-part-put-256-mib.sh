# DV_GROUP=T10 DV_ORDER=0100 DV_LINES=1 DV_PLACEMENT=core (header written by split.py)
DV_GROUP=T10
DV_ORDER=0100
DV_LINES=1
# ── T10: Large single-part PUT (256 MiB, above old 128 MiB limit) ────────────
echo ""
echo "T10: Large single-part PUT (256 MiB)"
echo "  GROUP_START_EPOCH T10 $(date +%s)"
dd if=/dev/urandom of="${WORKDIR}/t10.bin" bs=1M count=256 2>/dev/null
# bracket the seed so T49a can classify a missing .meta. $ENDPOINT is
# DNS-distributed, so this is the FLEET SUM, not one proxy.
T10_WT_BEFORE=$(wt_setup_abandoned_sum)
aws s3 cp "${WORKDIR}/t10.bin" "s3://${BUCKET}/$(dv_key t10.bin)" --endpoint-url "$ENDPOINT" --quiet
T10_WT_AFTER=$(wt_setup_abandoned_sum)
aws s3 cp "s3://${BUCKET}/$(dv_key t10.bin)" "${WORKDIR}/t10-get.bin" --endpoint-url "$ENDPOINT" --quiet
assert_file_eq "T10: 256 MiB PUT/GET round-trip (above old 128 MiB cap)" "${WORKDIR}/t10.bin" "${WORKDIR}/t10-get.bin"

