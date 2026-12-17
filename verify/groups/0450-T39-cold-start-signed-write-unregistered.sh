# DV_GROUP=T39 DV_ORDER=0450 DV_LINES=5 DV_PLACEMENT=core (header written by split.py)
DV_GROUP=T39
DV_ORDER=0450
DV_LINES=5
# ── T39: Cold-start signed write — unregistered host (GitHub #15) ─────────────
# SECOND STATED PURPOSE: this is the
# suite's deliberate coverage of the secure-default behaviour upstream arm — a
# distributed IP plus verified TLS on 443, with NO matching
# `upstream_overrides` entry. It is the arm every production deployment
# actually uses, and per point 1 below it is otherwise unreachable by this
# suite's primary endpoint. T39a/T39d are the signed WRITE half of that
# coverage; T39c/T39e are the GET (read-back) half — both against
# eu-west-2/eu-central-1 hosts outside `upstream_overrides`. See the T22
# banner and docs/CONFIGURATION.md for the corresponding OVERRIDE-arm coverage
# and the override's blast radius (a DNS key matches both the exact and
# `.suffix` tables, so one entry captures every subdomain at that port).
#
# ORIGINAL PURPOSE — regression cover for GitHub #15 (fixed in 2.4.2). The
# signed-write path read the per-host IP distributor but nothing on that path
# ever populated it, so the first signed write to a host returned 502 "Failed
# to resolve S3 endpoint" (logging "no distributed IP available") until the
# GET path had seeded the distributor for that host as a side effect.
# Introduced in 1.9.0, when both signed-write call sites were switched from an
# active DNS resolve (`get_connection`) to a passive distributor read
# (`get_distributed_ip`). Shipped broken for five months.
#
# HOW COLD STATE IS ESTABLISHED — READ BEFORE CHANGING.
# The distributor is keyed per host, so "cold" means *this host has no
# distributor entry on this proxy*, which does not require restarting the
# process. This group therefore drives hosts that no other group touches:
# eu-west-2 for the single-part PUT and eu-central-1 for the multipart. That is
# deliberate and load-bearing in three ways:
#
#  1. No override masks them. The fleet config carries
#     `"s3.<region>.amazonaws.com:80": { scheme: http }` for T22, and a DNS key
#     populates BOTH the exact and `.suffix` match tables
#     (upstream_overrides.rs:168-169). So every <region> request on :80 —
#     path-style AND virtual-hosted — matches an override and takes the FIRST arm
#     of resolve_signed_upstream_transport, which resolves DNS itself and never
#     reads the distributor. The buggy default arm is UNREACHABLE for <region>
#     traffic on this fleet. That override is a second, independent reason this
#     bug survived five months of fleet verification, on top of the
#     T1-T8-before-T9 ordering: even a correctly ordered cold-start write against
#     $ENDPOINT would have passed. Do not "simplify" this group onto $BUCKET.
#  2. Cold state is OBSERVED, not assumed (T39b). The proxy's /health
#     connection_pool message is rendered from iterating `ip_distributors`
#     (connection_pool.rs:697-709 → health.rs:194), so the endpoint count is a
#     direct read of the map this bug depends on. Asserting the count INCREASES
#     across the write proves both that the host was genuinely unregistered
#     beforehand and that the write path registered it — the fix's mechanism.
#     Without this, a re-run on an already-warm proxy would pass vacuously.
#  3. A WRITE is the probe, not a GET. A GET can be served from the warm shared
#     EFS cache without ever resolving an upstream, so it would pass on broken
#     code. A write always goes upstream.
#
# Observed signature on broken code (verified against the 2.4.0 fleet before the
# 2.4.2 deploy, so this group is known to reproduce rather than merely assert):
# all five fail — T39a (PUT 502s), T39b (2 → 2 endpoints, so the write never
# resolved), T39c (nothing to read back), T39d with the reporter's exact error
# "(BadGateway) ... CreateMultipartUpload ... Failed to resolve S3 endpoint",
# T39e (no upload id). Note T39c fails rather than passes: the read-back GET
# would have resolved fine on its own — the GET path has the fallback the write
# path lacked, which is the asymmetry that caused the bug — but there is no
# object to fetch because the PUT never landed.
#
# Requests are pinned to ONE proxy via HTTP_PROXY, not --endpoint-url: pinning by
# endpoint URL would sign for and key on the IP literal, testing a different path
# and breaking SigV4 against real S3. Forward-proxy routing keeps the signed
# Host — the distributor key — intact. Client-side DNS for these hosts is
# irrelevant because the client dials the proxy IP directly; the proxy resolves
# the host with its own external resolver, so this group does not depend on the
# eu-west-2 / eu-central-1 Route 53 private zones.
#
# Runs LAST so the two extra registered endpoints cannot perturb earlier groups.
echo ""
echo "T39: Cold-start signed write — unregistered host (GitHub #15)"
echo "  GROUP_START_EPOCH T39 $(date +%s)"
T39_PROXY="${T39_PROXY:-${DV_P1}}"
T39_W2_BUCKET="${T39_W2_BUCKET:-${DV_COLD1_BUCKET}}"
T39_W2_REGION="${T39_W2_REGION:-${DV_COLD1_REGION}}"
T39_C1_BUCKET="${T39_C1_BUCKET:-${DV_COLD2_BUCKET}}"
T39_C1_REGION="${T39_C1_REGION:-${DV_COLD2_REGION}}"
if [[ -z "$T39_W2_BUCKET" || -z "$T39_C1_BUCKET" ]]; then
T39_NOB="PRECONDITION MISSING: buckets.cold is not set in ${DV_CONFIG_PATH}; name two buckets, as bucket@region, in two regions no other group sends requests to"
for t39_id in T39a T39b T39c T39d T39e; do notrun "${t39_id}: ${T39_NOB}"; done
else
# t39_aws REGION <aws-args...>
# Routes through the pinned proxy's forward-proxy port to an http:// endpoint for
# REGION. NO_PROXY keeps IMDS direct so instance-profile credentials still
# resolve (same as minio_aws).
t39_aws() {
    local region="$1"; shift
    HTTP_PROXY="$(dv_px "${T39_PROXY}")" \
        NO_PROXY="169.254.169.254" \
        aws --endpoint-url "$(dv_proxy_ep "${region}")" --region "$region" "$@"
}
# Number of endpoints currently present in the pinned proxy's ip_distributors
# map, parsed from the /health connection_pool component message
# ("<N> endpoints, <M> total IPs"). Echoes -1 if unavailable.
t39_endpoint_count() {
    curl -sf --connect-timeout 5 --max-time 10 "$(dv_health_url "${T39_PROXY}")" 2>/dev/null \
        | python3 -c "
import sys, json, re
try:
    d = json.load(sys.stdin)
    for c in d.get('components', []):
        if c.get('name') == 'connection_pool':
            m = re.search(r'(\d+) endpoints', c.get('message') or '')
            print(m.group(1) if m else -1)
            sys.exit(0)
    print(-1)
except Exception:
    print(-1)
" 2>/dev/null || echo "-1"
}
T39_EP_BEFORE=$(t39_endpoint_count)
echo "  Pinned proxy ${T39_PROXY}: ${T39_EP_BEFORE} endpoints registered before the cold write."
# ---- Cold single-part signed PUT (http_proxy.rs:3846 site) ----
T39_PUT_KEY="$(dv_key t39-coldstart/single.bin)"
T39_PUT_SRC="${WORKDIR}/t39-single-src.bin"
dd if=/dev/urandom of="$T39_PUT_SRC" bs=1K count=64 2>/dev/null
if t39_aws "$T39_W2_REGION" s3 cp "$T39_PUT_SRC" "s3://${T39_W2_BUCKET}/${T39_PUT_KEY}" \
        --quiet 2>"${WORKDIR}/t39-put.err"; then
    pass "T39a: cold-start single-part signed PUT to an unregistered host succeeded (no 502)"
else
    fail "T39a: cold-start single-part signed PUT failed — $(tr -d '\n' < "${WORKDIR}/t39-put.err" | tail -c 300)"
fi
# Read the endpoint count BEFORE any GET below: the read-back GET would register
# the host by itself via the GET path, destroying the evidence.
T39_EP_AFTER=$(t39_endpoint_count)
if [[ "$T39_EP_BEFORE" -ge 0 && "$T39_EP_AFTER" -gt "$T39_EP_BEFORE" ]] 2>/dev/null; then
    pass "T39b: signed write registered a new endpoint (${T39_EP_BEFORE} → ${T39_EP_AFTER}), proving the host was cold and the write path resolved it"
else
    fail "T39b: endpoint count did not increase (${T39_EP_BEFORE} → ${T39_EP_AFTER}) — either the write never resolved (broken) or ${T39_W2_REGION} was already registered, so this run was NOT cold. Restart the pinned proxy (systemctl restart s3-proxy on ${T39_PROXY}) or redeploy, then re-run."
fi
# Read back to prove the object reached S3, not merely that the client saw a 2xx.
if t39_aws "$T39_W2_REGION" s3 cp "s3://${T39_W2_BUCKET}/${T39_PUT_KEY}" \
        "${WORKDIR}/t39-single-get.bin" --quiet 2>/dev/null; then
    assert_file_eq "T39c: cold-start PUT object reads back byte-exact" \
        "$T39_PUT_SRC" "${WORKDIR}/t39-single-get.bin"
else
    fail "T39c: could not read back the cold-start PUT object"
fi
# ---- Cold multipart upload (http_proxy.rs:12492 site) ----
# A DIFFERENT region, because the PUT above registered eu-west-2. Both signed-write
# call sites regressed together in 1.9.0, so both need proving cold.
T39_MPU_KEY="$(dv_key t39-coldstart/multipart.bin)"
T39_MPU_SRC="${WORKDIR}/t39-mpu-src.bin"
dd if=/dev/urandom of="${WORKDIR}/t39-part1.bin" bs=1M count=5 2>/dev/null
dd if=/dev/urandom of="${WORKDIR}/t39-part2.bin" bs=1M count=5 2>/dev/null
cat "${WORKDIR}/t39-part1.bin" "${WORKDIR}/t39-part2.bin" > "$T39_MPU_SRC"
# CreateMultipartUpload is the first request this proxy sees for eu-central-1.
T39_UPLOAD_ID=$(t39_aws "$T39_C1_REGION" s3api create-multipart-upload \
    --bucket "$T39_C1_BUCKET" --key "$T39_MPU_KEY" \
    --query 'UploadId' --output text 2>"${WORKDIR}/t39-mpu.err" || echo "")
if [[ -n "$T39_UPLOAD_ID" && "$T39_UPLOAD_ID" != "None" ]]; then
    pass "T39d: cold-start CreateMultipartUpload to an unregistered host succeeded (no 502)"
else
    fail "T39d: cold-start CreateMultipartUpload failed — $(tr -d '\n' < "${WORKDIR}/t39-mpu.err" | tail -c 300)"
fi
if [[ -n "$T39_UPLOAD_ID" && "$T39_UPLOAD_ID" != "None" ]]; then
    T39_ETAG1=$(t39_aws "$T39_C1_REGION" s3api upload-part --bucket "$T39_C1_BUCKET" \
        --key "$T39_MPU_KEY" --part-number 1 --upload-id "$T39_UPLOAD_ID" \
        --body "${WORKDIR}/t39-part1.bin" --query 'ETag' --output text 2>/dev/null || echo "")
    T39_ETAG2=$(t39_aws "$T39_C1_REGION" s3api upload-part --bucket "$T39_C1_BUCKET" \
        --key "$T39_MPU_KEY" --part-number 2 --upload-id "$T39_UPLOAD_ID" \
        --body "${WORKDIR}/t39-part2.bin" --query 'ETag' --output text 2>/dev/null || echo "")
    if [[ -n "$T39_ETAG1" && -n "$T39_ETAG2" ]]; then
        cat > "${WORKDIR}/t39-mpu-parts.json" << T39EOF
{"Parts":[{"ETag":${T39_ETAG1},"PartNumber":1},{"ETag":${T39_ETAG2},"PartNumber":2}]}
T39EOF
        if t39_aws "$T39_C1_REGION" s3api complete-multipart-upload --bucket "$T39_C1_BUCKET" \
                --key "$T39_MPU_KEY" --upload-id "$T39_UPLOAD_ID" \
                --multipart-upload "file://${WORKDIR}/t39-mpu-parts.json" >/dev/null 2>&1 \
            && t39_aws "$T39_C1_REGION" s3 cp "s3://${T39_C1_BUCKET}/${T39_MPU_KEY}" \
                "${WORKDIR}/t39-mpu-get.bin" --quiet 2>/dev/null; then
            assert_file_eq "T39e: cold-start multipart upload reads back byte-exact" \
                "$T39_MPU_SRC" "${WORKDIR}/t39-mpu-get.bin"
        else
            fail "T39e: complete-multipart-upload or read-back failed"
        fi
    else
        fail "T39e: upload-part failed (etag1='${T39_ETAG1}' etag2='${T39_ETAG2}')"
        t39_aws "$T39_C1_REGION" s3api abort-multipart-upload --bucket "$T39_C1_BUCKET" \
            --key "$T39_MPU_KEY" --upload-id "$T39_UPLOAD_ID" 2>/dev/null || true
    fi
else
    notrun "T39e: skipped (no upload id)"
fi
# T39 writes to DIFFERENT buckets/regions than the rest of the suite, so the
# global cleanup() (which only clears s3://$BUCKET/$RUN_ID/) does not cover these
# keys. Remove them here, direct to S3 (dualstack bypasses proxy routing) so
# cleanup cannot be affected by proxy state.
rm -f "$T39_PUT_SRC" "${WORKDIR}/t39-single-get.bin" "${WORKDIR}/t39-put.err" \
    "${WORKDIR}/t39-mpu.err" "${WORKDIR}/t39-part1.bin" "${WORKDIR}/t39-part2.bin" \
    "$T39_MPU_SRC" "${WORKDIR}/t39-mpu-get.bin" "${WORKDIR}/t39-mpu-parts.json"
aws s3 rm "s3://${T39_W2_BUCKET}/$(dv_key "")" --recursive \
    --endpoint-url "$(dv_direct_ep "${T39_W2_REGION}")" \
    --region "$T39_W2_REGION" --quiet 2>/dev/null || true
aws s3 rm "s3://${T39_C1_BUCKET}/$(dv_key "")" --recursive \
    --endpoint-url "$(dv_direct_ep "${T39_C1_REGION}")" \
    --region "$T39_C1_REGION" --quiet 2>/dev/null || true
# In a versioned bucket the removals above leave noncurrent versions and delete markers under the run scope.
dv_purge_scope_direct "$T39_W2_BUCKET" "$T39_W2_REGION"
dv_purge_scope_direct "$T39_C1_BUCKET" "$T39_C1_REGION"
fi
