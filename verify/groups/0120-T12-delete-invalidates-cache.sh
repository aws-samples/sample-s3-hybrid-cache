# DV_GROUP=T12 DV_ORDER=0120 DV_LINES=1 DV_PLACEMENT=core (header written by split.py)
DV_GROUP=T12
DV_ORDER=0120
DV_LINES=1
# ── T12: DELETE invalidates cache ─────────────────────────────────────────────
echo ""
echo "T12: DELETE invalidates cache"
echo "  GROUP_START_EPOCH T12 $(date +%s)"
echo "delete-me-$(date +%s)" > "${WORKDIR}/t12.txt"
aws s3 cp "${WORKDIR}/t12.txt" "s3://${BUCKET}/$(dv_key t12.txt)" --endpoint-url "$ENDPOINT" --quiet
# Warm the cache
aws s3 cp "s3://${BUCKET}/$(dv_key t12.txt)" "${WORKDIR}/t12-warm.txt" --endpoint-url "$ENDPOINT" --quiet
# Delete via proxy
aws s3 rm "s3://${BUCKET}/$(dv_key t12.txt)" --endpoint-url "$ENDPOINT" --quiet
# Allow 6s for the RAM MetadataCache on other proxy instances to expire the stale
# entry. The proxy invalidates EFS files synchronously before responding to DELETE,
# but peer instances' MetadataCaches (refresh_interval default 5s) can serve a hit
# within that window if the GET lands on a different instance. 6s > 5s refresh_interval.
sleep 6
# GET after delete should return 404
T12_OUT=$(aws s3 cp "s3://${BUCKET}/$(dv_key t12.txt)" "${WORKDIR}/t12-after.txt" \
    --endpoint-url "$ENDPOINT" 2>&1 || true)
assert_contains "T12: GET after DELETE returns 404/NoSuchKey (cache invalidated)" "404\|NoSuchKey" "$T12_OUT"

