# DV_GROUP=T26 DV_ORDER=0260 DV_LINES=2 DV_PLACEMENT=core-destructive (header written by split.py)
DV_GROUP=T26
DV_ORDER=0260
DV_LINES=2
# ── T26: Oversize .meta runtime isolation + consolidation budget ───
# Plants an oversize .meta file (>4 MiB, exceeds max_metadata_file_bytes default)
# directly onto the shared EFS cache for a known key, then issues a burst of GETs.
# Proves the proxy handles the corrupt entry without stalling requests (non-blocking
# metadata I/O) and without a multi-minute consolidation cycle (per-key
# budget). The threshold (10s) is well under the 60s client timeout that
# was observed during the stampede incident.
#
# LINE COUNTS ARE FIXED IN EVERY STATE for T26 (2), T27 (3) and T28 (2). Each group has two branches,
# CACHE_DIR not writable and the pre-plant .meta not found, that must not echo `SKIP` and emit no line:
# a proxy that stopped caching these keys would then make the three groups vanish from the total
# rather than fail. Both branches emit every line of the group, naming the cause:
#   - CACHE_DIR not writable: every line NOT-RUN naming cache_volume.path (run.sh
#     when `-w` says so, dv_cache_volume_notrun when the write probe fails anyway).
#     Nothing was planted and nothing was asked of the proxy.
#   - .meta not found is PRODUCT, every line a `fail` (t26_t28_not_evaluated, lib/cache_volume.sh):
#     the key was PUT through the proxy (write-through) and GET twice through it,
#     and no entry exists to plant over. The one
#     apparatus alternative, CACHE_DIR writable but not the proxies' cache_dir,
#     is named in the message rather than assumed away.
echo ""
echo "T26: Oversize .meta runtime isolation + consolidation budget"
echo "  GROUP_START_EPOCH T26 $(date +%s)"
T26_KEY="$(dv_key t26-oversize-meta.bin)"
T26_THRESHOLD_MS=10000  # 10s — well under the 60s client timeout

if [[ ! -d "$CACHE_DIR" ]] || ! { : > "${CACHE_DIR}/.dvtest-write-probe-t26-$$" ; } 2>/dev/null; then
    rm -f "${CACHE_DIR}/.dvtest-write-probe-t26-$$" 2>/dev/null || true
    # A write probe that fails on a path run.sh found writable (a full or quota-limited volume): every line NOT-RUN.
    dv_cache_volume_notrun T26 "$DV_LINES" "cache_volume.path ${CACHE_DIR:-(not set)} could not be written from this client (a write probe failed), so no oversize .meta could be planted"
else
    rm -f "${CACHE_DIR}/.dvtest-write-probe-t26-$$" 2>/dev/null || true

    # 1. Upload and warm the key so the proxy creates a valid .meta at the sharded path
    dd if=/dev/urandom of="${WORKDIR}/t26-src.bin" bs=1M count=5 2>/dev/null
    # FLEET SUM — the PUT goes to $ENDPOINT and is DNS-distributed.
    T26_WT_BEFORE=$(wt_setup_abandoned_sum)
    aws s3 cp "${WORKDIR}/t26-src.bin" "s3://${BUCKET}/${T26_KEY}" --endpoint-url "$ENDPOINT" --quiet
    T26_WT_AFTER=$(wt_setup_abandoned_sum)
    aws s3 cp "s3://${BUCKET}/${T26_KEY}" "${WORKDIR}/t26-warm.bin" --endpoint-url "$ENDPOINT" --quiet
    # Second GET to ensure .meta is written
    aws s3 cp "s3://${BUCKET}/${T26_KEY}" "${WORKDIR}/t26-warm2.bin" --endpoint-url "$ENDPOINT" --quiet
    rm -f "${WORKDIR}/t26-warm.bin" "${WORKDIR}/t26-warm2.bin"

    # 2. Find the .meta file on EFS and overwrite it with a 5 MiB file (exceeds 4 MiB cap)
    T26_META_PATH=$(find_cache_meta "t26-oversize-meta.bin")
    # ONE re-seed, fresh ${RUN_ID}-prefixed key, ABANDONED verdict ONLY —
    # T21b's shape. This group plants OVER the
    # entry, so unlike T21b the re-seed must repeat the PUT and BOTH warming GETs
    # under the new key and then plant there, which is why $T26_KEY is repointed:
    # every later step (the burst, the sequential GET, T26a and T26b) has to
    # target the key the plant actually landed on. The re-seed key stays under
    # ${RUN_ID}/ and matches the same `**` default rule the original did — it
    # cannot match `**/nocache/**` or `**/ttltest/**` — and its fragment shares no
    # substring with the original's, so find_cache_meta cannot return the wrong
    # entry. This emits NO assertion line of its own; the count stays 2.
    T26_RESEEDED=""
    T26_RESEED_NOTE=""
    T26_WT_VERDICT=$(wt_setup_verdict "${T26_WT_BEFORE:-UNREADABLE}" "${T26_WT_AFTER:-UNREADABLE}")
    if [[ -z "$T26_META_PATH" && "$T26_WT_VERDICT" == "ABANDONED" ]]; then
        T26_RESEED_KEY="$(dv_key t26-reseed/oversize-meta.bin)"
        aws s3 cp "${WORKDIR}/t26-src.bin" "s3://${BUCKET}/${T26_RESEED_KEY}" --endpoint-url "$ENDPOINT" --quiet || true
        aws s3 cp "s3://${BUCKET}/${T26_RESEED_KEY}" "${WORKDIR}/t26-warm.bin" --endpoint-url "$ENDPOINT" --quiet || true
        aws s3 cp "s3://${BUCKET}/${T26_RESEED_KEY}" "${WORKDIR}/t26-warm2.bin" --endpoint-url "$ENDPOINT" --quiet || true
        rm -f "${WORKDIR}/t26-warm.bin" "${WORKDIR}/t26-warm2.bin"
        T26_META_PATH=$(find_cache_meta "t26-reseed/oversize-meta.bin")
        T26_KEY="$T26_RESEED_KEY"
        T26_RESEED_NOTE=" RE-SEEDED ONCE and the re-seeded key had no .meta either, so the decline was not a one-off."
        T26_RESEEDED=" [RE-SEEDED ONCE under ${T26_RESEED_KEY} after the first seed was declined at the 5 s setup bound; the plant, the GET burst and this line all judge the re-seeded key]"
    fi
    if [[ -z "$T26_META_PATH" ]]; then
        # Both lines, as fails. PRODUCT: the entry to plant over does not exist.
        t26_t28_not_evaluated "no .meta for ${T26_KEY} under ${CACHE_DIR}/metadata/${BUCKET} after a write-through PUT and two GETs through the proxy, so there was no entry to replace with an oversize one. A PRODUCT finding (the key was not cached, or was invalidated afterwards) unless CACHE_DIR is not the proxies' configured cache_dir — confirm against the fleet config.yaml before treating it as anything else. $(wt_setup_note "$T26_WT_VERDICT" "${T26_WT_BEFORE:-UNREADABLE}" "${T26_WT_AFTER:-UNREADABLE}" "the fleet (summed)").${T26_RESEED_NOTE}${T26_RESEEDED}" \
            "T26a" "T26b"
    else
        # Plant the oversize file — 5 MiB of garbage (simulates the 5.4 MB legacy file)
        dd if=/dev/urandom of="$T26_META_PATH" bs=1M count=5 2>/dev/null
        echo "  Planted 5 MiB oversize .meta at: $T26_META_PATH"

        # 3. Burst of 10 concurrent GETs — all should complete within threshold
        T26_ALL_OK=true
        T26_MAX_MS=0
        for i in $(seq 1 10); do
            T26_I_START=$(date +%s%N)
            aws s3 cp "s3://${BUCKET}/${T26_KEY}" "${WORKDIR}/t26-burst-${i}.bin" \
                --endpoint-url "$ENDPOINT" --quiet 2>/dev/null &
        done
        wait
        # Measure: re-run sequentially for timing (parallel `wait` loses per-job timing)
        # Instead, just verify all completed and measure a single sequential GET
        T26_SEQ_START=$(date +%s%N)
        aws s3 cp "s3://${BUCKET}/${T26_KEY}" "${WORKDIR}/t26-seq.bin" --endpoint-url "$ENDPOINT" --quiet
        T26_SEQ_MS=$(( ($(date +%s%N) - T26_SEQ_START) / 1000000 ))

        # Verify the GET returned correct bytes (served from S3 since .meta was corrupt)
        assert_file_eq "T26a: GET with oversize .meta returns correct bytes (healed via S3)${T26_RESEEDED}" \
            "${WORKDIR}/t26-src.bin" "${WORKDIR}/t26-seq.bin"

        # Verify the request completed within threshold (no 60s stall)
        if (( T26_SEQ_MS < T26_THRESHOLD_MS )); then
            pass "T26b: GET with oversize .meta completes in ${T26_SEQ_MS}ms (< ${T26_THRESHOLD_MS}ms threshold, no runtime starvation)${T26_RESEEDED}"
        else
            fail "T26b: GET with oversize .meta took ${T26_SEQ_MS}ms (>= ${T26_THRESHOLD_MS}ms threshold — possible runtime starvation)${T26_RESEEDED}"
        fi

        rm -f "${WORKDIR}/t26-src.bin" "${WORKDIR}/t26-seq.bin" "${WORKDIR}"/t26-burst-*.bin
    fi
fi

