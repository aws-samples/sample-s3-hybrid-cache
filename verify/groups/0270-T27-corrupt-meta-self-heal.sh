# DV_GROUP=T27 DV_ORDER=0270 DV_LINES=3 DV_PLACEMENT=core-destructive (header written by split.py)
DV_GROUP=T27
DV_ORDER=0270
DV_LINES=3
# ── T27: Corrupt .meta self-heal ──────────────────────────────────────
# Plants a corrupt (unparseable) .meta file, GETs the key twice, and asserts:
# (a) first GET succeeds (via S3 miss path), (b) second GET is a cache hit
# (healed .meta works), (c) the .meta file on disk is valid JSON parseable as
# NewCacheMetadata (contains "object_metadata" field).
echo ""
echo "T27: Corrupt .meta self-heal"
echo "  GROUP_START_EPOCH T27 $(date +%s)"
T27_KEY="$(dv_key t27-corrupt-meta.bin)"

if [[ ! -d "$CACHE_DIR" ]] || ! { : > "${CACHE_DIR}/.dvtest-write-probe-t27-$$" ; } 2>/dev/null; then
    rm -f "${CACHE_DIR}/.dvtest-write-probe-t27-$$" 2>/dev/null || true
    # A write probe that fails on a path run.sh found writable (a full or quota-limited volume): every line NOT-RUN.
    dv_cache_volume_notrun T27 "$DV_LINES" "cache_volume.path ${CACHE_DIR:-(not set)} could not be written from this client (a write probe failed), so no corrupt .meta could be planted"
else
    rm -f "${CACHE_DIR}/.dvtest-write-probe-t27-$$" 2>/dev/null || true

    # 1. Upload and warm the key to establish the .meta path
    dd if=/dev/urandom of="${WORKDIR}/t27-src.bin" bs=1M count=2 2>/dev/null
    # FLEET SUM — the PUT goes to $ENDPOINT and is DNS-distributed.
    T27_WT_BEFORE=$(wt_setup_abandoned_sum)
    aws s3 cp "${WORKDIR}/t27-src.bin" "s3://${BUCKET}/${T27_KEY}" --endpoint-url "$ENDPOINT" --quiet
    T27_WT_AFTER=$(wt_setup_abandoned_sum)
    aws s3 cp "s3://${BUCKET}/${T27_KEY}" "${WORKDIR}/t27-warm.bin" --endpoint-url "$ENDPOINT" --quiet
    aws s3 cp "s3://${BUCKET}/${T27_KEY}" "${WORKDIR}/t27-warm2.bin" --endpoint-url "$ENDPOINT" --quiet
    rm -f "${WORKDIR}/t27-warm.bin" "${WORKDIR}/t27-warm2.bin"

    # 2. Find the .meta path and overwrite with corrupt JSON
    T27_META_PATH=$(find_cache_meta "${RUN_ID}/t27-corrupt-meta.bin")
    # ONE re-seed, fresh ${RUN_ID}-prefixed key, ABANDONED verdict ONLY —
    # T21b's shape. The plant is over the entry,
    # so the PUT and BOTH warming GETs are repeated under the new key and $T27_KEY
    # is repointed: the corrupt document, both GETs and T27a-T27c must all judge
    # the key the plant landed on. Same `**` default rule as the original, and a
    # fragment sharing no substring with it. No assertion line of its own; 3 stays 3.
    T27_RESEEDED=""
    T27_RESEED_NOTE=""
    T27_WT_VERDICT=$(wt_setup_verdict "${T27_WT_BEFORE:-UNREADABLE}" "${T27_WT_AFTER:-UNREADABLE}")
    if [[ -z "$T27_META_PATH" && "$T27_WT_VERDICT" == "ABANDONED" ]]; then
        T27_RESEED_KEY="$(dv_key t27-reseed/corrupt-meta.bin)"
        aws s3 cp "${WORKDIR}/t27-src.bin" "s3://${BUCKET}/${T27_RESEED_KEY}" --endpoint-url "$ENDPOINT" --quiet || true
        aws s3 cp "s3://${BUCKET}/${T27_RESEED_KEY}" "${WORKDIR}/t27-warm.bin" --endpoint-url "$ENDPOINT" --quiet || true
        aws s3 cp "s3://${BUCKET}/${T27_RESEED_KEY}" "${WORKDIR}/t27-warm2.bin" --endpoint-url "$ENDPOINT" --quiet || true
        rm -f "${WORKDIR}/t27-warm.bin" "${WORKDIR}/t27-warm2.bin"
        T27_META_PATH=$(find_cache_meta "t27-reseed/corrupt-meta.bin")
        T27_KEY="$T27_RESEED_KEY"
        T27_RESEED_NOTE=" RE-SEEDED ONCE and the re-seeded key had no .meta either, so the decline was not a one-off."
        T27_RESEEDED=" [RE-SEEDED ONCE under ${T27_RESEED_KEY} after the first seed was declined at the 5 s setup bound; the corrupt plant and this line both judge the re-seeded key]"
    fi
    if [[ -z "$T27_META_PATH" ]]; then
        # All three lines, as fails. PRODUCT: the entry to corrupt does not exist.
        t26_t28_not_evaluated "no .meta for ${T27_KEY} under ${CACHE_DIR}/metadata/${BUCKET} after a write-through PUT and two GETs through the proxy, so there was no entry to corrupt and no self-heal to observe. A PRODUCT finding (the key was not cached, or was invalidated afterwards) unless CACHE_DIR is not the proxies' configured cache_dir — confirm against the fleet config.yaml before treating it as anything else. $(wt_setup_note "$T27_WT_VERDICT" "${T27_WT_BEFORE:-UNREADABLE}" "${T27_WT_AFTER:-UNREADABLE}" "the fleet (summed)").${T27_RESEED_NOTE}${T27_RESEEDED}" \
            "T27a" "T27b" "T27c"
    else
        # Plant corrupt content: valid JSON but not NewCacheMetadata schema
        echo '{"corrupt": true, "not_a_valid_meta": "garbage data for T27 deployment verification"}' > "$T27_META_PATH"
        echo "  Planted corrupt .meta at: $T27_META_PATH"

        # 3. First GET — should succeed via S3 (cache miss due to parse failure)
        aws s3 cp "s3://${BUCKET}/${T27_KEY}" "${WORKDIR}/t27-get1.bin" --endpoint-url "$ENDPOINT" --quiet
        assert_file_eq "T27a: first GET with corrupt .meta returns correct bytes (served via S3)${T27_RESEEDED}" \
            "${WORKDIR}/t27-src.bin" "${WORKDIR}/t27-get1.bin"

        # 4. Second GET — should be a cache hit (healed .meta now valid)
        # Poll for healed .meta (the guard-held-until-commit change means the
        # background cache write may take a few seconds to commit)
        for i in $(seq 1 10); do
            T27_HEALED_META=$(cat "$T27_META_PATH" 2>/dev/null || echo "")
            if echo "$T27_HEALED_META" | python3 -c "import sys,json; d=json.load(sys.stdin); sys.exit(0 if 'object_metadata' in d else 1)" 2>/dev/null; then
                break
            fi
            sleep 1
        done
        aws s3 cp "s3://${BUCKET}/${T27_KEY}" "${WORKDIR}/t27-get2.bin" --endpoint-url "$ENDPOINT" --quiet
        assert_file_eq "T27b: second GET returns correct bytes (healed cache entry)${T27_RESEEDED}" \
            "${WORKDIR}/t27-src.bin" "${WORKDIR}/t27-get2.bin"

        # 5. Verify the .meta file has been healed — contains "object_metadata" (NewCacheMetadata)
        T27_HEALED_META=$(cat "$T27_META_PATH" 2>/dev/null || echo "")
        if echo "$T27_HEALED_META" | python3 -c "import sys,json; d=json.load(sys.stdin); assert 'object_metadata' in d" 2>/dev/null; then
            pass "T27c: .meta file healed — contains valid NewCacheMetadata (object_metadata field present)${T27_RESEEDED}"
        else
            fail "T27c: .meta file NOT healed — does not contain object_metadata (content: $(echo "$T27_HEALED_META" | head -c 200))${T27_RESEEDED}"
        fi

        rm -f "${WORKDIR}/t27-src.bin" "${WORKDIR}/t27-get1.bin" "${WORKDIR}/t27-get2.bin"
    fi
fi

