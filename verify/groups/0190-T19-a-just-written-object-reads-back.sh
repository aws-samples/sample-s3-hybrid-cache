# DV_GROUP=T19 DV_ORDER=0190 DV_LINES=1 DV_PLACEMENT=core (header written by split.py)
DV_GROUP=T19
DV_ORDER=0190
DV_LINES=1
# ── T19: a just-written object reads back byte-exact on a repeat GET ─────────
echo ""
echo "T19: a just-written object reads back byte-exact on a repeat GET (no restart; T46 and T81 restart a proxy)"
echo "  GROUP_START_EPOCH T19 $(date +%s)"
# Warm a small object
echo "restart-test-$(date +%s)" > "${WORKDIR}/t19.txt"
aws s3 cp "${WORKDIR}/t19.txt" "s3://${BUCKET}/$(dv_key t19.txt)" --endpoint-url "$ENDPOINT" --quiet
aws s3 cp "s3://${BUCKET}/$(dv_key t19.txt)" "${WORKDIR}/t19-warm.txt" --endpoint-url "$ENDPOINT" --quiet
# Nothing is restarted here: the endpoint name reaches any of the three proxies, so the client cannot say which one to restart.
aws s3 cp "s3://${BUCKET}/$(dv_key t19.txt)" "${WORKDIR}/t19-after.txt" --endpoint-url "$ENDPOINT" --quiet
assert_file_eq "T19: a just-written object reads back byte-exact on a repeat GET" \
    "${WORKDIR}/t19.txt" "${WORKDIR}/t19-after.txt"

