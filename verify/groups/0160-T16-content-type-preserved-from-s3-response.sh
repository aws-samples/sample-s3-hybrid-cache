# DV_GROUP=T16 DV_ORDER=0160 DV_LINES=2 DV_PLACEMENT=core (header written by split.py)
DV_GROUP=T16
DV_ORDER=0160
DV_LINES=2
# ── T16: Content-Type preserved from S3 response ────────────────────
echo ""
echo "T16: Content-Type from S3 response preserved on PUT→GET"
echo "  GROUP_START_EPOCH T16 $(date +%s)"
echo "content-type-test" > "${WORKDIR}/t16.txt"
aws s3api put-object \
    --bucket "$BUCKET" --key "$(dv_key t16.txt)" \
    --body "${WORKDIR}/t16.txt" \
    --content-type "text/plain; charset=utf-8" \
    --endpoint-url "$ENDPOINT" 2>/dev/null || true
# HEAD via proxy (may hit cache or forward to S3)
T16_CT_PROXY=$(aws s3api head-object --bucket "$BUCKET" --key "$(dv_key t16.txt)" \
    --endpoint-url "$ENDPOINT" --query ContentType --output text 2>/dev/null || echo "")
# HEAD directly to S3 (s3.direct_endpoint_url, never through a proxy) for authoritative check
T16_CT_S3=$(HTTP_PROXY= HTTPS_PROXY= NO_PROXY="*" aws s3api head-object --bucket "$BUCKET" --key "$(dv_key t16.txt)" \
    --endpoint-url "$DV_DIRECT_EP" --region "$DV_S3_REGION" --query ContentType --output text 2>/dev/null || echo "")
assert_contains "T16a: Content-Type stored in S3 is text/plain" "text/plain" "$T16_CT_S3"
assert_contains "T16b: Content-Type via proxy is text/plain" "text/plain" "$T16_CT_PROXY"

