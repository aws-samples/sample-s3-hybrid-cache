# DV_GROUP=T28 DV_ORDER=0280 DV_LINES=2 DV_PLACEMENT=core-destructive (header written by split.py)
DV_GROUP=T28
DV_ORDER=0280
DV_LINES=2
# ── T28: Legacy inline-body .meta heal ───────────────────────────────
# Plants a legacy CacheEntry format .meta (with body array, is_put_cached, no
# object_metadata), GETs the key, and asserts: (a) GET succeeds (healed via S3),
# (b) .meta file is rewritten as valid NewCacheMetadata (not legacy format).
echo ""
echo "T28: Legacy inline-body .meta heal"
echo "  GROUP_START_EPOCH T28 $(date +%s)"
T28_KEY="$(dv_key t28-legacy-meta.bin)"

if [[ ! -d "$CACHE_DIR" ]] || ! { : > "${CACHE_DIR}/.dvtest-write-probe-t28-$$" ; } 2>/dev/null; then
    rm -f "${CACHE_DIR}/.dvtest-write-probe-t28-$$" 2>/dev/null || true
    # A write probe that fails on a path run.sh found writable (a full or quota-limited volume): every line NOT-RUN.
    dv_cache_volume_notrun T28 "$DV_LINES" "cache_volume.path ${CACHE_DIR:-(not set)} could not be written from this client (a write probe failed), so no legacy .meta could be planted"
else
    rm -f "${CACHE_DIR}/.dvtest-write-probe-t28-$$" 2>/dev/null || true

    # 1. Upload and warm the key to establish the .meta path
    dd if=/dev/urandom of="${WORKDIR}/t28-src.bin" bs=1K count=64 2>/dev/null
    # FLEET SUM — the PUT goes to $ENDPOINT and is DNS-distributed.
    T28_WT_BEFORE=$(wt_setup_abandoned_sum)
    aws s3 cp "${WORKDIR}/t28-src.bin" "s3://${BUCKET}/${T28_KEY}" --endpoint-url "$ENDPOINT" --quiet
    T28_WT_AFTER=$(wt_setup_abandoned_sum)
    aws s3 cp "s3://${BUCKET}/${T28_KEY}" "${WORKDIR}/t28-warm.bin" --endpoint-url "$ENDPOINT" --quiet
    aws s3 cp "s3://${BUCKET}/${T28_KEY}" "${WORKDIR}/t28-warm2.bin" --endpoint-url "$ENDPOINT" --quiet
    rm -f "${WORKDIR}/t28-warm.bin" "${WORKDIR}/t28-warm2.bin"

    # 2. Find the .meta path and overwrite with a legacy CacheEntry document
    T28_META_PATH=$(find_cache_meta "${RUN_ID}/t28-legacy-meta.bin")
    # ONE re-seed, fresh ${RUN_ID}-prefixed key, ABANDONED verdict ONLY —
    # T21b's shape. The plant is over the entry,
    # so the PUT and BOTH warming GETs are repeated under the new key and $T28_KEY
    # is repointed: the legacy document, the GET and T28a/T28b must all judge the
    # key the plant landed on. Same `**` default rule as the original, and a
    # fragment sharing no substring with it. No assertion line of its own; 2 stays 2.
    T28_RESEEDED=""
    T28_RESEED_NOTE=""
    T28_WT_VERDICT=$(wt_setup_verdict "${T28_WT_BEFORE:-UNREADABLE}" "${T28_WT_AFTER:-UNREADABLE}")
    if [[ -z "$T28_META_PATH" && "$T28_WT_VERDICT" == "ABANDONED" ]]; then
        T28_RESEED_KEY="$(dv_key t28-reseed/legacy-meta.bin)"
        aws s3 cp "${WORKDIR}/t28-src.bin" "s3://${BUCKET}/${T28_RESEED_KEY}" --endpoint-url "$ENDPOINT" --quiet || true
        aws s3 cp "s3://${BUCKET}/${T28_RESEED_KEY}" "${WORKDIR}/t28-warm.bin" --endpoint-url "$ENDPOINT" --quiet || true
        aws s3 cp "s3://${BUCKET}/${T28_RESEED_KEY}" "${WORKDIR}/t28-warm2.bin" --endpoint-url "$ENDPOINT" --quiet || true
        rm -f "${WORKDIR}/t28-warm.bin" "${WORKDIR}/t28-warm2.bin"
        T28_META_PATH=$(find_cache_meta "t28-reseed/legacy-meta.bin")
        T28_KEY="$T28_RESEED_KEY"
        T28_RESEED_NOTE=" RE-SEEDED ONCE and the re-seeded key had no .meta either, so the decline was not a one-off."
        T28_RESEEDED=" [RE-SEEDED ONCE under ${T28_RESEED_KEY} after the first seed was declined at the 5 s setup bound; the legacy plant and this line both judge the re-seeded key]"
    fi
    if [[ -z "$T28_META_PATH" ]]; then
        # Both lines, as fails. PRODUCT: the entry to replace does not exist.
        t26_t28_not_evaluated "no .meta for ${T28_KEY} under ${CACHE_DIR}/metadata/${BUCKET} after a write-through PUT and two GETs through the proxy, so there was no entry to replace with a legacy one and no heal to observe. A PRODUCT finding (the key was not cached, or was invalidated afterwards) unless CACHE_DIR is not the proxies' configured cache_dir — confirm against the fleet config.yaml before treating it as anything else. $(wt_setup_note "$T28_WT_VERDICT" "${T28_WT_BEFORE:-UNREADABLE}" "${T28_WT_AFTER:-UNREADABLE}" "the fleet (summed)").${T28_RESEED_NOTE}${T28_RESEEDED}" \
            "T28a" "T28b"
    else
        # Plant legacy CacheEntry: has body (int array), headers, is_put_cached, cache_key
        # but NO object_metadata field — this is what pre-upgrade .meta files looked like
        cat > "$T28_META_PATH" << 'LEGACYEOF'
{
  "cache_key": "test-bucket/legacy-object.bin",
  "headers": {"content-type": "application/octet-stream", "content-length": "64"},
  "body": [72,101,108,108,111,32,87,111,114,108,100],
  "ranges": {},
  "is_put_cached": false
}
LEGACYEOF
        echo "  Planted legacy CacheEntry .meta at: $T28_META_PATH"

        # 3. GET — should succeed (detected as legacy, healed via S3 refetch)
        aws s3 cp "s3://${BUCKET}/${T28_KEY}" "${WORKDIR}/t28-get.bin" --endpoint-url "$ENDPOINT" --quiet
        assert_file_eq "T28a: GET with legacy .meta returns correct bytes (healed via S3)${T28_RESEEDED}" \
            "${WORKDIR}/t28-src.bin" "${WORKDIR}/t28-get.bin"

        # 4. Verify the .meta file has been healed to NewCacheMetadata format
        # The GET's heal removes the legacy document and its fill's Add rebuilds the
        # .meta at the next consolidation cycle after it, which can come late behind other
        # work (10.4 s after the removal in one run). So wait, positively, for a document
        # carrying object_metadata, for two consolidation_interval periods plus 20 s of
        # slack (30 s at the 5 s default), polled every second.
        T28_CI=$(dv_ci_secs)
        T28_BOUND=$(( 2 * T28_CI + 20 ))
        T28_T0=$(date +%s)
        T28_HEALED=""
        while true; do
            T28_HEALED=$(cat "$T28_META_PATH" 2>/dev/null || echo "")
            if echo "$T28_HEALED" | python3 -c "import sys,json; d=json.load(sys.stdin); sys.exit(0 if 'object_metadata' in d else 1)" 2>/dev/null; then
                break
            fi
            (( $(date +%s) - T28_T0 >= T28_BOUND )) && break
            sleep 1
        done
        T28_WAITED=$(( $(date +%s) - T28_T0 ))
        T28_WAIT_DESC="after ${T28_WAITED}s (bound ${T28_BOUND}s = 2 x consolidation_interval ${T28_CI}s + 20)"
        T28_HAS_NEW=$(echo "$T28_HEALED" | python3 -c "import sys,json; d=json.load(sys.stdin); print('yes' if 'object_metadata' in d else 'no')" 2>/dev/null || echo "no")
        T28_HAS_LEGACY=$(echo "$T28_HEALED" | python3 -c "import sys,json; d=json.load(sys.stdin); print('yes' if 'is_put_cached' in d else 'no')" 2>/dev/null || echo "no")
        if [[ "$T28_HAS_NEW" == "yes" && "$T28_HAS_LEGACY" == "no" ]]; then
            pass "T28b: .meta healed from legacy to NewCacheMetadata (object_metadata present, is_put_cached gone) ${T28_WAIT_DESC}${T28_RESEEDED}"
        else
            fail "T28b: .meta NOT properly healed ${T28_WAIT_DESC} (has_object_metadata=$T28_HAS_NEW, has_is_put_cached=$T28_HAS_LEGACY, content: $(echo "$T28_HEALED" | head -c 200))${T28_RESEEDED}"
        fi

        rm -f "${WORKDIR}/t28-src.bin" "${WORKDIR}/t28-get.bin"
    fi
fi

