# DV_GROUP=T18 DV_ORDER=0180 DV_LINES=1 DV_PLACEMENT=core (header written by split.py)
DV_GROUP=T18
DV_ORDER=0180
DV_LINES=1
# ── T18: a full GET after a range read of a write-cached object ──────────────
# The object is PUT through the proxy, so the write cache holds it whole before the range read: the full GET is a write-cache
#   hit and never reaches the merge of cached and fetched ranges, whatever the group's old name ("partial cache + range merge")
#   said. A read across holes of a partly cached object is T91.
echo ""
echo "T18: a full GET after a 5 MiB range read of a write-cached object"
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
assert_file_eq "T18: full-object GET after a range read of an object written through the proxy returns correct bytes" \
    "${WORKDIR}/t18-src.bin" "${WORKDIR}/t18-full.bin"
rm -f "${WORKDIR}/t18-src.bin" "${WORKDIR}/t18-partial.bin" "${WORKDIR}/t18-full.bin"

