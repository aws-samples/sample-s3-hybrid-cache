# DV_GROUP=T9 DV_ORDER=0090 DV_LINES=1 DV_PLACEMENT=core (header written by split.py)
DV_GROUP=T9
DV_ORDER=0090
DV_LINES=1
# ── T9: PUT/GET round-trip (small) ───────────────────────────────────────────
echo ""
echo "T9: PUT/GET round-trip (small)"
echo "  GROUP_START_EPOCH T9 $(date +%s)"
echo "hello-dvtest-$(date +%s)" > "${WORKDIR}/t9.txt"
aws s3 cp "${WORKDIR}/t9.txt" "s3://${BUCKET}/$(dv_key t9.txt)" --endpoint-url "$ENDPOINT" --quiet
aws s3 cp "s3://${BUCKET}/$(dv_key t9.txt)" "${WORKDIR}/t9-get.txt" --endpoint-url "$ENDPOINT" --quiet
assert_file_eq "T9: small PUT/GET round-trip" "${WORKDIR}/t9.txt" "${WORKDIR}/t9-get.txt"

