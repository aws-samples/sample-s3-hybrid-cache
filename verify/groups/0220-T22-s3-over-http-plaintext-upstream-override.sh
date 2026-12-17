# DV_GROUP=T22 DV_ORDER=0220 DV_LINES=2 DV_PLACEMENT=core (header written by split.py)
DV_GROUP=T22
DV_ORDER=0220
DV_LINES=2
# ── T22: S3-over-HTTP plaintext upstream override ──
# Exercises the upstream_overrides feature end-to-end against REAL S3 over
# plaintext HTTP on port 80. With the override in effect the proxy connects to
# real S3 over cleartext HTTP on :80 (valid SigV4 — SigV4 signs Host+path, not
# the scheme) instead of the default verified TLS on :443. The client still
# speaks plaintext to the proxy via the same $ENDPOINT
# (http://s3.<region>.amazonaws.com) every other group uses; the override only
# changes the proxy→S3 leg. This depends on the IP-distribution rewrite-skip so
# the s3.<region>.amazonaws.com authority survives to match the override.
#
# CONFIG MECHANISM / PRECONDITION: unlike cache_rules.json (T21) and
# _settings.json (mode-b-verification.sh) — runtime files on the shared EFS
# cache_dir that the fleet hot-reloads — upstream_overrides is a startup
# config.yaml field. This client-side suite cannot edit the fleet config or
# restart the proxies, so the override is part of the DEPLOYED release under
# test (deploy-gated). The fleet config.yaml must carry:
#
#   connection_pool:
#     upstream_overrides:
#       "s3.<region>.amazonaws.com:80": { scheme: http }   # Plaintext
#
# (<region> is s3.region, the region the rest of this suite targets via $ENDPOINT.) T22
# then drives the path; the no-regression guard is that T1–T21 (same $ENDPOINT)
# still pass with the override present, proving the additive change did not
# regress secure egress.
#
# BLAST RADIUS: a DNS-hostname key in
# `upstream_overrides` populates BOTH the exact-match and `.suffix`-match
# tables (`upstream_overrides.rs:168-169`). The single entry above therefore
# captures every subdomain at that port too, not just the literal host —
# both path-style and virtual-hosted requests to <region> on :80 match it.
# This is why the suite's primary $ENDPOINT never exercises the
# secure-default behaviour (no-override) arm on its own: T22's override
# shadows it for every <region>:80 request the rest of the suite makes.
# T39 deliberately drives eu-west-2/eu-central-1 — hosts with no override
# entry of any kind — to reach that arm; see the T39 banner.
echo ""
echo "T22: S3-over-HTTP plaintext upstream override (PUT/GET + cache hit on :80)"
echo "  GROUP_START_EPOCH T22 $(date +%s)"
T22_KEY="$(dv_key t22-plaintext.bin)"
# Fresh object under this run's prefix (isolated; removed by the cleanup trap).
dd if=/dev/urandom of="${WORKDIR}/t22-src.bin" bs=1M count=10 2>/dev/null
# (a) PUT then GET over plaintext HTTP/80 — proves a valid SigV4-over-HTTP
#     round-trip through the overridden upstream returns the exact bytes.
# FLEET SUM — the PUT goes to $ENDPOINT and is DNS-distributed.
T22_WT_BEFORE=$(wt_setup_abandoned_sum)
aws s3 cp "${WORKDIR}/t22-src.bin" "s3://${BUCKET}/${T22_KEY}" --endpoint-url "$ENDPOINT" --quiet
T22_WT_AFTER=$(wt_setup_abandoned_sum)
aws s3 cp "s3://${BUCKET}/${T22_KEY}" "${WORKDIR}/t22-get1.bin" --endpoint-url "$ENDPOINT" --quiet
assert_file_eq "T22a: PUT/GET round-trip over plaintext HTTP on :80 (valid SigV4)" \
    "${WORKDIR}/t22-src.bin" "${WORKDIR}/t22-get1.bin"
# (b) Second GET served from cache. Write-through caches on PUT and the GET above
#     warmed/transitioned it, so a .meta file MUST exist in the shared cache dir
#     for this key — deterministic proof the second GET is a cache hit (same
#     storage-based convention as T21, no timing). Requires CACHE_DIR readable
#     on this instance, as the documented canonical run already does for T21.
aws s3 cp "s3://${BUCKET}/${T22_KEY}" "${WORKDIR}/t22-get2.bin" --endpoint-url "$ENDPOINT" --quiet
T22_META=$(find_cache_meta "t22-plaintext.bin")
# ONE re-seed, fresh key, ABANDONED verdict only. Not a new line.
T22_RESEEDED=""
T22_WT_VERDICT=$(wt_setup_verdict "$T22_WT_BEFORE" "$T22_WT_AFTER")
if [[ -z "$T22_META" && "$T22_WT_VERDICT" == "ABANDONED" ]]; then
    aws s3 cp "${WORKDIR}/t22-get1.bin" "s3://${BUCKET}/$(dv_key t22-reseed/t22-plaintext-reseed.bin)" --endpoint-url "$ENDPOINT" --quiet || true
    aws s3 cp "s3://${BUCKET}/$(dv_key t22-reseed/t22-plaintext-reseed.bin)" /dev/null --endpoint-url "$ENDPOINT" --quiet || true
    aws s3 cp "s3://${BUCKET}/$(dv_key t22-reseed/t22-plaintext-reseed.bin)" /dev/null --endpoint-url "$ENDPOINT" --quiet || true
    T22_META=$(find_cache_meta "t22-reseed/t22-plaintext-reseed.bin")
    T22_RESEEDED=" [RE-SEEDED ONCE under ${RUN_ID}/t22-reseed/; this line judges the re-seeded key]"
fi
if [[ -n "$(dv_cache_volume_why)" ]]; then
    notrun "T22b: $(dv_cache_volume_why), so whether the second GET was served from cache cannot be read"
elif [[ -n "$T22_META" ]]; then
    pass "T22b: second GET served from cache — .meta present for overridden upstream${T22_RESEEDED}"
else
    fail "T22b: no .meta for ${T22_KEY} after a plaintext-override PUT and two GETs. $(wt_setup_note "$T22_WT_VERDICT" "$T22_WT_BEFORE" "$T22_WT_AFTER" "the fleet (summed)")${T22_RESEEDED}"
fi
rm -f "${WORKDIR}/t22-src.bin" "${WORKDIR}/t22-get1.bin" "${WORKDIR}/t22-get2.bin"

