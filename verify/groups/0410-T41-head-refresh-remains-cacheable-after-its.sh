# DV_GROUP=T41 DV_ORDER=0410 DV_LINES=3 DV_PLACEMENT=core (header written by split.py)
DV_GROUP=T41
DV_ORDER=0410
DV_LINES=3
# ── T41: HEAD refresh remains cacheable after its TTL window ─────────────────
# Seed direct to S3 so proxy write-through cannot pre-populate metadata. The first
# post-window HEAD must refresh the old entry; the next HEAD must be a cache hit.
# This group runs before T39 so T39 remains the suite's deliberate final group.
echo ""
echo "T41: HEAD refresh remains cacheable after head_ttl"
echo "  GROUP_START_EPOCH T41 $(date +%s)"
T41_KEY="$(dv_key t41-head-refresh.txt)"
T41_SOURCE="${WORKDIR}/t41-source.txt"
T41_PROXY="${T41_PROXY:-${DV_P1}}"
T41_WAIT_SECS="${T41_WAIT_SECS:-70}"
printf 'T41 direct S3 seed %s\n' "$RUN_ID" > "$T41_SOURCE"

# The dualstack HTTPS endpoint bypasses the hosts-file interception used for
# proxied test traffic. Keep proxy variables empty for this direct seed.
HTTP_PROXY= HTTPS_PROXY= NO_PROXY="*" aws s3 cp "$T41_SOURCE" "s3://${BUCKET}/${T41_KEY}" \
    --endpoint-url "${DV_DIRECT_EP}" --region "${DV_S3_REGION}" --quiet 2>/dev/null
T41_INITIAL=$(HTTP_PROXY="$(dv_px "${T41_PROXY}")" NO_PROXY="169.254.169.254" \
    aws s3api head-object --bucket "$BUCKET" --key "$T41_KEY" \
        --endpoint-url "$ENDPOINT" --region "${DV_S3_REGION}" 2>&1 || true)
assert_contains "T41a: initial proxied HEAD seeds metadata" "ContentLength" "$T41_INITIAL"
echo "  Waiting ${T41_WAIT_SECS}s to exceed head_ttl before refresh..."
sleep "$T41_WAIT_SECS"

# This request may miss and refresh metadata. It must still return a valid HEAD.
T41_REFRESH=$(HTTP_PROXY="$(dv_px "${T41_PROXY}")" NO_PROXY="169.254.169.254" \
    aws s3api head-object --bucket "$BUCKET" --key "$T41_KEY" \
        --endpoint-url "$ENDPOINT" --region "${DV_S3_REGION}" 2>&1 || true)
assert_contains "T41b: post-TTL HEAD refresh returns metadata" "ContentLength" "$T41_REFRESH"

# The AWS CLI exposes response headers in debug output. Assert the proxy's
# client-visible X-Cache signal directly; a per-instance counter is not reliable
# here because the request and dashboard query can land on different workers.
# Only the x-cache header is kept: assert_contains prints its haystack on a failure, and a --debug log carries the signed request.
T41_CACHED=$( { HTTP_PROXY="$(dv_px "${T41_PROXY}")" NO_PROXY="169.254.169.254" \
    aws s3api head-object --bucket "$BUCKET" --key "$T41_KEY" \
        --endpoint-url "$ENDPOINT" --region "${DV_S3_REGION}" --debug 2>&1 || true; } | grep -oiE "'x-cache': '[^']*'" | head -1 || true)
assert_contains "T41c: later HEAD is served from cache after refresh" "'x-cache': 'HIT'" "$T41_CACHED"
rm -f "$T41_SOURCE"

