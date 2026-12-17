# DV_GROUP=T21 DV_ORDER=0210 DV_LINES=10 DV_PLACEMENT=core-destructive (header written by split.py)
DV_GROUP=T21
DV_ORDER=0210
DV_LINES=10
# ── T21: cache_rules.json glob matching changes live caching behavior ─────────
# Proves end-to-end that a glob rule written to {cache_dir}/cache_rules.json is
# loaded by the fleet, matched against the full {bucket}/{object_key} cache key,
# and its resolved setting honored. Uses DETERMINISTIC STORAGE-BASED VALIDATION:
#   - no-cache key  → GET once, verify NO .meta file exists in shared cache dir
#   - control key   → GET twice, verify .meta file DOES exist in shared cache dir
#   - get_ttl:0     → upload v2 to S3, GET through proxy, receive v2 (proves revalidation)
#   - head_ttl:0    → upload new-size object to S3, HEAD through proxy, new ContentLength
#   - eager delete  → GET after rule, verify .meta AND .bin files are gone
#
# All assertions inspect the EFS cache directory or compare response content
# against known S3 state — no timing comparisons.
#
# MECHANISM / REQUIREMENT: cache_rules.json must live in the PROXIES' shared
# cache_dir (the EFS mount all 3 proxies read). This script runs on the test
# instance (an S3 *client*), so it can only write that file directly if the test
# instance mounts the same shared filesystem at $CACHE_DIR and it is writable.
# If it is not, T21 reads NOT-RUN naming cache_volume.path (no fail) — to run it in that case, place
# the rules file on the fleet out-of-band: write it to the proxies' shared cache_dir from any
# host that mounts it, for example
#   cat > "$CACHE_RULES_FILE" << EOF
#   {"rules":[{"pattern":"**/nocache/**","read_cache_enabled":false}]}
#   EOF
# then wait ~65s for the staleness window before driving the GETs, and remove the
# file afterwards.
# dv_key_absent_reason BUCKET KEY — empty when the key exists in S3 (HEAD direct), else a one-line reason. A key that never reached S3 is a fixture fault.
#   A reason that starts "APPARATUS " means the HEAD itself could not be signed: the client found no credentials, so
#   whether the key reached S3 is unknown (reading that as "never reached S3" would blame the fixture while the object was in S3).
dv_key_absent_reason() {
    local e
    if e=$(HTTP_PROXY= HTTPS_PROXY= NO_PROXY="*" aws s3api head-object --bucket "$1" --key "$(dv_scope "$2")" --endpoint-url "${DV_DIRECT_EP}" --region "${DV_S3_REGION}" 2>&1 >/dev/null); then
        return 0
    fi
    e="${e:-head-object failed with no output}"
    case "$e" in
        *"Unable to locate credentials"*|*NoCredential*|*"Partial credentials found"*|*"Error when retrieving credentials"*)
            e="APPARATUS $e" ;;
    esac
    printf '%s' "$e" | head -c 300 | tr '\n' ' '
}
# dv_key_absent_report ID NOTRUN_MESSAGE REASON — the one outcome line for a key dv_key_absent_reason did not clear:
#   APPARATUS naming the client's credential lookup when the reason says so, else the caller's NOT-RUN message.
dv_key_absent_report() {
    if [[ "$3" == "APPARATUS "* ]]; then
        apparatus "$1: the direct head-object precondition check could not sign its request on the client (${3#APPARATUS }); whether the key reached S3 is unknown, so the product verdict is UNKNOWN"
    else
        notrun "$2"
    fi
}
echo ""
echo "T21: cache_rules.json glob matching changes live caching behavior"
echo "  GROUP_START_EPOCH T21 $(date +%s)"
STALENESS_WAIT=65  # default bucket_settings_staleness_threshold is 60s; +5s margin

if [[ ! -d "$CACHE_DIR" ]] || ! { : > "${CACHE_DIR}/.dvtest-write-probe-$$" ; } 2>/dev/null; then
    rm -f "${CACHE_DIR}/.dvtest-write-probe-$$" 2>/dev/null || true
    dv_cache_volume_notrun T21 "$DV_LINES" "cache_volume.path ${CACHE_DIR:-(not set)} could not be written from this client (a write probe failed), so cache_rules.json cannot be placed in the proxies' cache_dir"
else
    rm -f "${CACHE_DIR}/.dvtest-write-probe-$$" 2>/dev/null || true

    # 1. Upload probe keys for all T21 scenarios under this run's prefix.
    #    10 MiB so the storage-based assertions have a meaningful cached artifact
    #    to detect/validate (also large enough to produce .bin range files).
    T21_NOCACHE_KEY="$(dv_key nocache/probe.bin)"
    T21_CONTROL_KEY="$(dv_key cached/probe.bin)"
    T21_GET_TTL_KEY="$(dv_key ttltest/get-probe.bin)"
    T21_HEAD_TTL_KEY="$(dv_key ttltest/head-probe.bin)"
    T21_EAGER_KEY="$(dv_key nocache/eager-probe.bin)"
    dd if=/dev/urandom of="${WORKDIR}/t21-src.bin" bs=1M count=10 2>/dev/null
    # Upload nocache/eager keys directly to S3 (HTTPS bypasses proxy write cache)
    # so T21a/T21e can test that read_cache_enabled=false prevents caching on GET.
    aws s3 cp "${WORKDIR}/t21-src.bin" "s3://${BUCKET}/${T21_NOCACHE_KEY}" --endpoint-url "${DV_DIRECT_EP}" --quiet
    # FLEET SUM — these PUTs go to $ENDPOINT and are DNS-distributed.
    T21_WT_BEFORE=$(wt_setup_abandoned_sum)
    aws s3 cp "${WORKDIR}/t21-src.bin" "s3://${BUCKET}/${T21_CONTROL_KEY}" --endpoint-url "$ENDPOINT" --quiet
    aws s3 cp "${WORKDIR}/t21-src.bin" "s3://${BUCKET}/${T21_GET_TTL_KEY}" --endpoint-url "$ENDPOINT" --quiet
    aws s3 cp "${WORKDIR}/t21-src.bin" "s3://${BUCKET}/${T21_HEAD_TTL_KEY}" --endpoint-url "$ENDPOINT" --quiet
    aws s3 cp "${WORKDIR}/t21-src.bin" "s3://${BUCKET}/${T21_EAGER_KEY}" --endpoint-url "${DV_DIRECT_EP}" --quiet
    T21_WT_AFTER=$(wt_setup_abandoned_sum)
    T21_NC_ABSENT=$(dv_key_absent_reason "$BUCKET" "$T21_NOCACHE_KEY")
    T21_EG_ABSENT=$(dv_key_absent_reason "$BUCKET" "$T21_EAGER_KEY")

    # 1b. Warm the cache for keys that need to be cached BEFORE rules are applied.
    #     - get_ttl:0 key: GET to warm the object in cache under default TTL
    #     - head_ttl:0 key: HEAD to warm HEAD metadata in cache under default TTL
    #     - eager invalidation key: GET to warm in cache (will be purged by read_cache_enabled=false)
    echo "  Warming cache for get_ttl, head_ttl, and eager-invalidation probe keys..."
    aws s3 cp "s3://${BUCKET}/${T21_GET_TTL_KEY}" "${RAMDISK}/t21-warmup.bin" --endpoint-url "$ENDPOINT" --quiet
    aws s3api head-object --bucket "$BUCKET" --key "$T21_HEAD_TTL_KEY" --endpoint-url "$ENDPOINT" >/dev/null 2>&1
    aws s3 cp "s3://${BUCKET}/${T21_EAGER_KEY}" "${RAMDISK}/t21-warmup.bin" --endpoint-url "$ENDPOINT" --quiet
    # Second GET to ensure cache is fully warm (first GET triggers the cache write,
    # second GET confirms the entry is stored and serving)
    aws s3 cp "s3://${BUCKET}/${T21_GET_TTL_KEY}" "${RAMDISK}/t21-warmup.bin" --endpoint-url "$ENDPOINT" --quiet
    aws s3 cp "s3://${BUCKET}/${T21_EAGER_KEY}" "${RAMDISK}/t21-warmup.bin" --endpoint-url "$ENDPOINT" --quiet
    rm -f "${RAMDISK}/t21-warmup.bin"

    # 2. Write the rules file: combines all T21 scenarios:
    #    - **/nocache/**  → read_cache_enabled:false (T21a original + T21e eager)
    #    - **/ttltest/**  → get_ttl:"0s", head_ttl:"0s" (T21c + T21d)
    #    - **            → pass-through (T21b control, default caching)
    cat > "$CACHE_RULES_FILE" << RULESEOF
{
  "rules": [
    { "pattern": "**/nocache/**", "read_cache_enabled": false },
    { "pattern": "**/ttltest/**", "get_ttl": "0s", "head_ttl": "0s" },
    { "pattern": "**" }
  ]
}
RULESEOF
    T21_RULES_WRITTEN=true
    echo "  Wrote ${CACHE_RULES_FILE}; waiting ${STALENESS_WAIT}s for the fleet's staleness window to hot-reload the rules..."
    sleep "$STALENESS_WAIT"

    # 3a. No-cache key: read_cache_enabled=false means the proxy MUST NOT cache
    #     the object. GET it once and verify no .meta file exists in the shared
    #     cache directory — direct proof the proxy never wrote to cache.
    aws s3 cp "s3://${BUCKET}/${T21_NOCACHE_KEY}" "${RAMDISK}/t21-nc1.bin" --endpoint-url "$ENDPOINT" --quiet
    if [[ -n "$T21_NC_ABSENT" ]]; then
        dv_key_absent_report T21a-bytes "T21a-bytes: PRECONDITION MISSING: ${T21_NOCACHE_KEY} never reached S3 (${T21_NC_ABSENT}), so there is nothing to read" "$T21_NC_ABSENT"
    else
        assert_file_eq "T21a-bytes: no-cache key returns correct bytes" "${WORKDIR}/t21-src.bin" "${RAMDISK}/t21-nc1.bin"
    fi
    T21A_META=$(find_cache_meta "nocache/probe.bin")
    if [[ -n "$T21_NC_ABSENT" ]]; then
        dv_key_absent_report T21a "T21a: PRECONDITION MISSING: ${T21_NOCACHE_KEY} never reached S3, so an empty cache proves nothing about read_cache_enabled=false" "$T21_NC_ABSENT"
    else
        assert_empty "T21a: no-cache rule honored — no .meta file in cache (read_cache_enabled=false)" "$T21A_META"
    fi
    rm -f "${RAMDISK}/t21-nc1.bin"

    # 3b. Control key (default rule): GET twice to warm and verify. The proxy
    #     MUST cache this key — a .meta file must exist in the shared cache
    #     directory. This contrast proves the glob matched only the nocache prefix.
    aws s3 cp "s3://${BUCKET}/${T21_CONTROL_KEY}" "${RAMDISK}/t21-c1.bin" --endpoint-url "$ENDPOINT" --quiet
    aws s3 cp "s3://${BUCKET}/${T21_CONTROL_KEY}" "${RAMDISK}/t21-c2.bin" --endpoint-url "$ENDPOINT" --quiet
    assert_file_eq "T21b-bytes: control key GET#1 returns correct bytes" "${WORKDIR}/t21-src.bin" "${RAMDISK}/t21-c1.bin"
    assert_file_eq "T21b-bytes: control key GET#2 returns correct bytes" "${WORKDIR}/t21-src.bin" "${RAMDISK}/t21-c2.bin"
    T21B_META=$(find_cache_meta "cached/probe.bin")
    # ONE re-seed, fresh key, only for the ABANDONED verdict. The re-seed
    # key stays under ${RUN_ID}/cached/ so it matches the same `**` default rule
    # and CANNOT match `**/nocache/**` — a re-seed under the wrong prefix would
    # invert the test. This is not a new assertion line.
    T21B_RESEEDED=""
    T21_WT_VERDICT=$(wt_setup_verdict "${T21_WT_BEFORE:-UNREADABLE}" "${T21_WT_AFTER:-UNREADABLE}")
    if [[ -z "$T21B_META" && "$T21_WT_VERDICT" == "ABANDONED" ]]; then
        aws s3 cp "${WORKDIR}/t21-src.bin" "s3://${BUCKET}/$(dv_key cached/reseed-probe.bin)" --endpoint-url "$ENDPOINT" --quiet || true
        aws s3 cp "s3://${BUCKET}/$(dv_key cached/reseed-probe.bin)" /dev/null --endpoint-url "$ENDPOINT" --quiet || true
        aws s3 cp "s3://${BUCKET}/$(dv_key cached/reseed-probe.bin)" /dev/null --endpoint-url "$ENDPOINT" --quiet || true
        T21B_META=$(find_cache_meta "cached/reseed-probe.bin")
        T21B_RESEEDED=" [RE-SEEDED ONCE under ${RUN_ID}/cached/reseed-probe.bin; this line judges the re-seeded key]"
    fi
    if [[ -n "$T21B_META" ]]; then
        pass "T21b: control key cached — .meta file exists in cache (default rule)${T21B_RESEEDED}"
    else
        fail "T21b: control key NOT cached — no .meta under ${CACHE_DIR}/metadata/${BUCKET} for ${T21_CONTROL_KEY}. $(wt_setup_note "$T21_WT_VERDICT" "${T21_WT_BEFORE:-UNREADABLE}" "${T21_WT_AFTER:-UNREADABLE}" "the fleet (summed)")${T21B_RESEEDED}"
    fi
    rm -f "${RAMDISK}/t21-c1.bin" "${RAMDISK}/t21-c2.bin"

    # 3c. get_ttl:0 GET revalidation: the key was cached under the default TTL
    #     (step 1b). Now get_ttl:"0s" is in effect — the proxy must revalidate
    #     against S3 on every GET. To prove revalidation deterministically:
    #     upload a NEW version (v2, different body) directly to S3, then GET
    #     through the proxy. If we receive v2, the proxy contacted S3 (proved
    #     revalidation). If we receive v1, stale cache was served (bug).
    dd if=/dev/urandom of="${WORKDIR}/t21-v2.bin" bs=1M count=10 2>/dev/null
    # Upload DIRECT to S3 (bypassing proxy write-through) so the proxy still holds v1 when the
    # get_ttl:0 revalidation fires. Same bypass pattern as T30. The test proves the proxy contacts
    # S3 on every GET at TTL=0 and serves the updated object.
    aws s3 cp "${WORKDIR}/t21-v2.bin" "s3://${BUCKET}/${T21_GET_TTL_KEY}" \
        --endpoint-url ${DV_DIRECT_EP} --region "${DV_S3_REGION}" --quiet
    # Small delay to ensure the PUT completes on S3 before the GET
    sleep 2
    aws s3 cp "s3://${BUCKET}/${T21_GET_TTL_KEY}" "${RAMDISK}/t21-gt1.bin" --endpoint-url "$ENDPOINT" --quiet
    assert_file_eq "T21c: get_ttl:0 forces revalidation — proxy serves new version from S3 (not stale cache)" \
        "${WORKDIR}/t21-v2.bin" "${RAMDISK}/t21-gt1.bin"
    rm -f "${RAMDISK}/t21-gt1.bin"

    # 3d. head_ttl:0 HEAD revalidation: HEAD metadata was cached (step 1b).
    #     Now head_ttl:"0s" is in effect — the proxy must revalidate HEAD against
    #     S3 on every request. To prove: upload a different-sized object to S3
    #     for this key, then HEAD through proxy. If ContentLength matches the new
    #     size, HEAD revalidated. If it returns old size (10 MiB), stale.
    dd if=/dev/urandom of="${WORKDIR}/t21-head-v2.bin" bs=1M count=5 2>/dev/null
    aws s3 cp "${WORKDIR}/t21-head-v2.bin" "s3://${BUCKET}/${T21_HEAD_TTL_KEY}" --endpoint-url "$ENDPOINT" --quiet
    sleep 2
    # A failed HEAD used to render as ContentLength=0, which is neither the old size
    # nor the new one — so the assertion reported "head_ttl:0 did not revalidate", a
    # product accusation for a call that never completed. One line in either arm.
    T21_HEAD_CL=$(aws s3api head-object --bucket "$BUCKET" --key "$T21_HEAD_TTL_KEY" \
        --endpoint-url "$ENDPOINT" --query ContentLength --output text 2>/dev/null || echo UNREADABLE)
    T21_EXPECTED_HEAD_CL=$(wc -c < "${WORKDIR}/t21-head-v2.bin" | tr -d ' ')
    if [[ -z "$T21_HEAD_CL" || "$T21_HEAD_CL" == "UNREADABLE" ]]; then
        apparatus "T21d: HEAD UNREADABLE — the head-object call against ${ENDPOINT} did not complete, so ContentLength was NOT read and is NOT 0. APPARATUS failure, NOT a revalidation verdict: whether head_ttl:0 revalidated against S3 is UNKNOWN (expected ${T21_EXPECTED_HEAD_CL})."
    else
        assert_eq "T21d: head_ttl:0 HEAD returns new ContentLength (revalidated from S3, not stale)" \
            "$T21_EXPECTED_HEAD_CL" "$T21_HEAD_CL"
    fi
    rm -f "${WORKDIR}/t21-head-v2.bin"

    # 3e. read_cache_enabled=false eager invalidation: the eager key was cached
    #     (step 1b) before the rule took effect. Now the rule resolves
    #     read_cache_enabled:false for **/nocache/**. On the first GET, the proxy
    #     must forward to S3 AND eagerly delete the cached entry (.meta + .bin).
    #     Verify by inspecting the cache directory after the GET.
    aws s3 cp "s3://${BUCKET}/${T21_EAGER_KEY}" "${RAMDISK}/t21-eg1.bin" --endpoint-url "$ENDPOINT" --quiet
    if [[ -n "$T21_EG_ABSENT" ]]; then
        dv_key_absent_report T21e-bytes "T21e-bytes: PRECONDITION MISSING: ${T21_EAGER_KEY} never reached S3 (${T21_EG_ABSENT}), so there is nothing to read" "$T21_EG_ABSENT"
    else
        assert_file_eq "T21e-bytes: eager-invalidation key returns correct bytes from S3" \
            "${WORKDIR}/t21-src.bin" "${RAMDISK}/t21-eg1.bin"
    fi
    T21E_META=$(find_cache_meta "nocache/eager-probe.bin")
    T21E_BINS=$(find_cache_bins "nocache/eager-probe.bin")
    if [[ -n "$T21_EG_ABSENT" ]]; then
        dv_key_absent_report T21e-meta "T21e-meta: PRECONDITION MISSING: ${T21_EAGER_KEY} never reached S3, so an empty cache is not an eager invalidation" "$T21_EG_ABSENT"
        dv_key_absent_report T21e-bins "T21e-bins: PRECONDITION MISSING: ${T21_EAGER_KEY} never reached S3, so an empty cache is not an eager invalidation" "$T21_EG_ABSENT"
    else
        assert_empty "T21e-meta: eager invalidation deleted .meta file" "$T21E_META"
        assert_empty "T21e-bins: eager invalidation deleted .bin range files" "$T21E_BINS"
    fi
    rm -f "${RAMDISK}/t21-eg1.bin" "${WORKDIR}/t21-v2.bin" "${WORKDIR}/t21-src.bin"

    # 4. Remove the rules file now (cleanup trap also guards this on any exit
    #    path). After removal the fleet restores defaults on the next staleness
    #    window (~60s).
    dv_rules_reset T21 || true
fi

