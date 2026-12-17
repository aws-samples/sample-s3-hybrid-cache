# DV_GROUP=T18 DV_ORDER=0180 DV_LINES=1 DV_PLACEMENT=core (header written by split.py)
DV_GROUP=T18
DV_ORDER=0180
DV_LINES=1
# ── T18: Partial cache + range merge ─────────────────────────────────────────
echo ""
echo "T18: Partial cache + range merge"
echo "  GROUP_START_EPOCH T18 $(date +%s)"
# Use a fresh small object so we control the content exactly
dd if=/dev/urandom of="${WORKDIR}/t18-src.bin" bs=1M count=20 2>/dev/null
aws s3 cp "${WORKDIR}/t18-src.bin" "s3://${BUCKET}/$(dv_key t18.bin)" \
    --endpoint-url "$ENDPOINT" --quiet
# Warm only the first 5 MiB via a range request
aws s3api get-object --bucket "$BUCKET" --key "$(dv_key t18.bin)" \
    --range bytes=0-5242879 "${WORKDIR}/t18-partial.bin" \
    --endpoint-url "$ENDPOINT" --quiet 2>/dev/null
# Now do a full-object GET — proxy should merge partial cache with S3 fetch
aws s3 cp "s3://${BUCKET}/$(dv_key t18.bin)" "${WORKDIR}/t18-full.bin" \
    --endpoint-url "$ENDPOINT" --quiet
# Verify the full GET matches the original source
assert_file_eq "T18: full-object GET after partial cache returns correct bytes" \
    "${WORKDIR}/t18-src.bin" "${WORKDIR}/t18-full.bin"
rm -f "${WORKDIR}/t18-src.bin" "${WORKDIR}/t18-partial.bin" "${WORKDIR}/t18-full.bin"

