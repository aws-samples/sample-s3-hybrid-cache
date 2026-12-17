# DV_GROUP=T35 DV_ORDER=0350 DV_LINES=10 DV_PLACEMENT=core-destructive (header written by split.py)
DV_GROUP=T35
DV_ORDER=0350
DV_LINES=10
# ── T35: Content-aware compression denylist enforced on writes ────
# Verifies the headline behavior change of this release: the built-in denylist
# now actually skips the LZ4 compressor for already-compressed extensions
# (previously every write compressed regardless of extension), and every write
# — compressed or store-mode — lands as a real checksummed LZ4 frame. There is
# no client-visible header exposing the compression decision, so this group
# reads the .meta ranges[] array on the shared EFS cache dir directly (same
# access pattern as T21/T26-28), polling up to ~15s per key since range
# entries land in the per-instance journal first and only reach the on-disk
# .meta after the consolidator's ~5s cycle (same mechanism T30 polls for),
# and compares compressed_size to uncompressed_size per range:
#   - denylisted extension (.jpg)  → ratio ≈ 1.0 (store-mode frame, no LZ4
#     compressor invoked; the only overhead is the frame envelope)
#   - compressible extension (.txt with repetitive content) → ratio well below
#     1.0 (real LZ4 compression ran)
#   - a cache_rules.json rule with compression_enabled:true forces compression
#     of an otherwise-denylisted .jpg key (rules-win)
# Both the single-part PUT path (T35a/b) and the multipart path (T35c/d, parts
# ≥ 8 MiB so the CRT client's part size exercises the same per-part
# effective_compression call as small multipart uploads — cache.rs:2657) are
# covered.
#
# LINE COUNT IS FIXED AT 10 IN EVERY STATE. A branch that echoes `SKIP` and emits nothing would make the
# suite total state-dependent and hide the failure T35c/T35d exist to catch. The red side is a run where
# the multipart keys' .meta path is not found: it would print `SKIP: could not find .meta path for
# T35 multipart keys on EFS`, drop T35c/T35d and report two lines fewer than expected. The ten lines, in order:
#    1-2  T35-precondition: single-part .jpg / .txt round trips
#    3-4  T35a, T35b
#    5-6  T35-precondition: multipart .jpg / .txt GETs
#    7-8  T35c, T35d
#    9    T35-precondition: rules-win override key GET
#    10   T35e
# Every branch that cannot evaluate a line now emits `fail` for it naming the cause
# (t35_not_evaluated below), so a missing .meta is a FAIL, never an absence. The
# CACHE_DIR-not-writable guard emits all ten as NOT-RUN naming cache_volume.path
# (dv_cache_volume_notrun), as run.sh does when `-w` reports the path not writable.
echo ""
echo "T35: Content-aware compression denylist enforced on writes"
echo "  GROUP_START_EPOCH T35 $(date +%s)"

# t35_not_evaluated CAUSE LINE...
# Emits one `fail` per named assertion line, each carrying CAUSE, so every T35
# branch contributes the same lines whether or not it could evaluate them.
t35_not_evaluated() {
    local cause="$1"; shift
    local line
    for line in "$@"; do
        fail "${line}: NOT EVALUATED — ${cause}"
    done
}
T35_LINES_SINGLE_PRE=("T35-precondition: .jpg PUT/GET round-trip bytes correct" "T35-precondition: .txt PUT/GET round-trip bytes correct")
T35_LINES_MPU_PRE=("T35-precondition: MPU .jpg GET returns correct bytes" "T35-precondition: MPU .txt GET returns correct bytes")
T35_LINE_OVERRIDE_PRE="T35-precondition: rules-win override key GET returns correct bytes"

# range_compression_ratio META_PATH
# Reads the .meta JSON at META_PATH and prints the sum(compressed_size) /
# sum(uncompressed_size) across all entries in "ranges" as a float. Prints
# "error" if the file is missing, unparseable, or the ranges array is empty
# (uncompressed_size sums to 0).
range_compression_ratio() {
    local meta_path="$1"
    python3 -c "
import json, sys
try:
    d = json.load(open(sys.argv[1]))
    ranges = d.get('ranges', [])
    comp = sum(r.get('compressed_size', 0) for r in ranges)
    uncomp = sum(r.get('uncompressed_size', 0) for r in ranges)
    print('error' if uncomp == 0 else comp / uncomp)
except Exception:
    print('error')
" "$meta_path" 2>/dev/null || echo "error"
}

# wait_for_range_ratio META_PATH
# Range entries land in the per-instance journal first; the background
# consolidator applies them to the on-disk .meta on its ~5s cycle (same
# mechanism T30 polls for). Polls up to ~15s for range_compression_ratio to
# return something other than "error" before giving up. Echoes the final
# ratio (possibly still "error" after the timeout).
wait_for_range_ratio() {
    local meta_path="$1"
    local ratio="error"
    for _ in $(seq 1 30); do
        ratio=$(range_compression_ratio "$meta_path")
        [[ "$ratio" != "error" ]] && break
        sleep 0.5
    done
    echo "$ratio"
}

if [[ ! -d "$CACHE_DIR" ]] || ! { : > "${CACHE_DIR}/.dvtest-write-probe-t35-$$" ; } 2>/dev/null; then
    rm -f "${CACHE_DIR}/.dvtest-write-probe-t35-$$" 2>/dev/null || true
    # A write probe that fails on a path run.sh found writable (a full or quota-limited volume): every line NOT-RUN.
    dv_cache_volume_notrun T35 "$DV_LINES" "cache_volume.path ${CACHE_DIR:-(not set)} could not be written from this client (a write probe failed), so no cache_rules.json can be written"
else
    rm -f "${CACHE_DIR}/.dvtest-write-probe-t35-$$" 2>/dev/null || true

    # ── T35a/b: single-part PUT — denylisted (.jpg) vs compressible (.txt) ────
    T35_JPG_KEY="$(dv_key t35-photo.jpg)"
    T35_TXT_KEY="$(dv_key t35-doc.txt)"
    # Fake JPEG bytes — content doesn't need to be a real image; the denylist
    # decision is keyed on the extension in the cache key, not sniffed content.
    dd if=/dev/urandom of="${WORKDIR}/t35-photo.jpg" bs=1M count=2 2>/dev/null
    # Highly repetitive text — compresses well under LZ4 if the compressor runs.
    python3 -c "print(('deployment-verification T35 compressible payload line. ' * 4000))" > "${WORKDIR}/t35-doc.txt"

    # The seed's own precondition, read across the WHOLE fleet because these two
    # PUTs go to $ENDPOINT and are DNS-distributed (see the write-through seed
    # banner near find_cache_meta). An abandoned setup would lose T35b and
    # be reported as "compression not applied".
    T35_ABANDONED_BEFORE=$(wt_setup_abandoned_sum)
    aws s3 cp "${WORKDIR}/t35-photo.jpg" "s3://${BUCKET}/${T35_JPG_KEY}" --endpoint-url "$ENDPOINT" --quiet
    aws s3 cp "${WORKDIR}/t35-doc.txt" "s3://${BUCKET}/${T35_TXT_KEY}" --endpoint-url "$ENDPOINT" --quiet
    T35_ABANDONED_AFTER=$(wt_setup_abandoned_sum)
    # Second GET each to ensure .meta is written (write-through may already have
    # cached on PUT; the GET both confirms and guarantees the entry exists).
    aws s3 cp "s3://${BUCKET}/${T35_JPG_KEY}" "${WORKDIR}/t35-jpg-get.bin" --endpoint-url "$ENDPOINT" --quiet
    aws s3 cp "s3://${BUCKET}/${T35_TXT_KEY}" "${WORKDIR}/t35-txt-get.bin" --endpoint-url "$ENDPOINT" --quiet
    assert_file_eq "T35-precondition: .jpg PUT/GET round-trip bytes correct" \
        "${WORKDIR}/t35-photo.jpg" "${WORKDIR}/t35-jpg-get.bin"
    assert_file_eq "T35-precondition: .txt PUT/GET round-trip bytes correct" \
        "${WORKDIR}/t35-doc.txt" "${WORKDIR}/t35-txt-get.bin"

    T35_JPG_FRAG="t35-photo.jpg"
    T35_TXT_FRAG="t35-doc.txt"
    T35_JPG_META=$(find_cache_meta "$T35_JPG_FRAG")
    T35_TXT_META=$(find_cache_meta "$T35_TXT_FRAG")

    # ── ONE re-seed when the 5 s setup bound declined the first attempt ───
    # Fresh keys, never the same ones: a re-PUT over the original key would
    # invalidate whatever the first attempt did cache and make the verdict
    # unreadable. The re-seed runs only for the ABANDONED verdict, so a PRODUCT
    # miss is never papered over by a retry.
    T35_VERDICT=$(wt_setup_verdict "$T35_ABANDONED_BEFORE" "$T35_ABANDONED_AFTER")
    T35_RESEEDED=""
    if [[ "$T35_VERDICT" == "ABANDONED" ]] && { [[ -z "$T35_JPG_META" ]] || [[ -z "$T35_TXT_META" ]]; }; then
        T35_JPG_FRAG="t35-reseed/photo.jpg"
        T35_TXT_FRAG="t35-reseed/doc.txt"
        aws s3 cp "${WORKDIR}/t35-photo.jpg" "s3://${BUCKET}/$(dv_key "${T35_JPG_FRAG}")" --endpoint-url "$ENDPOINT" --quiet || true
        aws s3 cp "${WORKDIR}/t35-doc.txt" "s3://${BUCKET}/$(dv_key "${T35_TXT_FRAG}")" --endpoint-url "$ENDPOINT" --quiet || true
        aws s3 cp "s3://${BUCKET}/$(dv_key "${T35_JPG_FRAG}")" /dev/null --endpoint-url "$ENDPOINT" --quiet || true
        aws s3 cp "s3://${BUCKET}/$(dv_key "${T35_TXT_FRAG}")" /dev/null --endpoint-url "$ENDPOINT" --quiet || true
        T35_JPG_META=$(find_cache_meta "$T35_JPG_FRAG")
        T35_TXT_META=$(find_cache_meta "$T35_TXT_FRAG")
        T35_RESEEDED=" [RE-SEEDED ONCE under ${RUN_ID}/t35-reseed/ after the first attempt's setup was abandoned (setup_abandoned_total_put ${T35_ABANDONED_BEFORE}->${T35_ABANDONED_AFTER} fleet-wide); this line judges the re-seeded key]"
    fi

    # Each key is judged on its own .meta: one missing .meta used to silence BOTH
    # lines, and now fails only the line it belongs to. Whether a missing .meta is
    # a PRODUCT finding or the 5 s setup bound declining the seed is now READ
    # rather than assumed — see wt_setup_note and the banner near find_cache_meta.
    T35_SP_NO_META="no .meta for this key under ${CACHE_DIR}/metadata/${BUCKET} after a write-through PUT and a GET through the proxy, so no compression ratio exists to judge. $(wt_setup_note "$T35_VERDICT" "$T35_ABANDONED_BEFORE" "$T35_ABANDONED_AFTER" "the fleet (summed)"). If PRODUCT, check the proxies' journals for 'ETag mismatch' or 'object changed' on this key${T35_RESEEDED}"
    if [[ -z "$T35_JPG_META" ]]; then
        t35_not_evaluated "$T35_SP_NO_META" "T35a"
    else
        T35_JPG_RATIO=$(wait_for_range_ratio "$T35_JPG_META")
        if [[ "$T35_JPG_RATIO" != "error" ]] && python3 -c "import sys; sys.exit(0 if float(sys.argv[1]) >= 0.98 else 1)" "$T35_JPG_RATIO" 2>/dev/null; then
            pass "T35a: .jpg (denylisted extension) stored store-mode — compressed/uncompressed ratio ${T35_JPG_RATIO} (≈1.0, no LZ4 compression)${T35_RESEEDED}"
        else
            fail "T35a: .jpg (denylisted extension) NOT store-mode — ratio=${T35_JPG_RATIO} (expected ≈1.0)"
        fi
    fi

    if [[ -z "$T35_TXT_META" ]]; then
        t35_not_evaluated "$T35_SP_NO_META" "T35b"
    else
        T35_TXT_RATIO=$(wait_for_range_ratio "$T35_TXT_META")
        if [[ "$T35_TXT_RATIO" != "error" ]] && python3 -c "import sys; sys.exit(0 if float(sys.argv[1]) < 0.9 else 1)" "$T35_TXT_RATIO" 2>/dev/null; then
            pass "T35b: .txt (compressible extension) LZ4-compressed — compressed/uncompressed ratio ${T35_TXT_RATIO} (< 0.9)${T35_RESEEDED}"
        else
            fail "T35b: .txt (compressible extension) NOT compressed — ratio=${T35_TXT_RATIO} (expected < 0.9)"
        fi
    fi
    rm -f "${WORKDIR}/t35-photo.jpg" "${WORKDIR}/t35-doc.txt" "${WORKDIR}/t35-jpg-get.bin" "${WORKDIR}/t35-txt-get.bin"

    # ── T35c/d: multipart upload — denylisted (.jpg) vs compressible (.txt) ──
    # 2 parts × 8 MiB — above the CLI's 8 MiB multipart threshold so both the
    # upload and any CRT-driven GET exercise the multipart/part code path,
    # matching the per-part effective_compression call at cache.rs:2657.
    T35_MPU_JPG_KEY="$(dv_key t35-mpu-photo.jpg)"
    T35_MPU_TXT_KEY="$(dv_key t35-mpu-doc.txt)"

    dd if=/dev/urandom of="${WORKDIR}/t35-mpu-p1.bin" bs=1M count=8 2>/dev/null
    dd if=/dev/urandom of="${WORKDIR}/t35-mpu-p2.bin" bs=1M count=8 2>/dev/null
    cat "${WORKDIR}/t35-mpu-p1.bin" "${WORKDIR}/t35-mpu-p2.bin" > "${WORKDIR}/t35-mpu-jpg-expected.bin"
    # Repetitive text, large enough for 2 × 8 MiB multipart parts.
    python3 -c "print(('deployment-verification T35 MPU compressible payload line. ' * 130000))" > "${WORKDIR}/t35-mpu-doc-full.txt"
    T35_MPU_TXT_SIZE=$(wc -c < "${WORKDIR}/t35-mpu-doc-full.txt" | tr -d ' ')
    if (( T35_MPU_TXT_SIZE < 16777216 )); then
        # Pad to at least 16 MiB (2 × 8 MiB parts) if the repeated text fell short.
        python3 -c "
import sys
data = open(sys.argv[1], 'rb').read()
target = 16 * 1024 * 1024
out = (data * (target // len(data) + 1))[:target]
open(sys.argv[1], 'wb').write(out)
" "${WORKDIR}/t35-mpu-doc-full.txt"
    fi
    head -c 8388608 "${WORKDIR}/t35-mpu-doc-full.txt" > "${WORKDIR}/t35-mpu-txt-p1.bin"
    tail -c +8388609 "${WORKDIR}/t35-mpu-doc-full.txt" | head -c 8388608 > "${WORKDIR}/t35-mpu-txt-p2.bin"
    cat "${WORKDIR}/t35-mpu-txt-p1.bin" "${WORKDIR}/t35-mpu-txt-p2.bin" > "${WORKDIR}/t35-mpu-txt-expected.bin"

    # Helper: run a 2-part multipart upload for KEY using PART1/PART2 files.
    # Prints "OK" on success, "FAILED" otherwise (mirrors T11's inline pattern).
    mpu_upload_2parts() {
        local key="$(dv_scope "$1")" part1="$2" part2="$3"
        local upload_id etag1 etag2 parts complete
        upload_id=$(aws s3api create-multipart-upload --bucket "$BUCKET" --key "$key" \
            --endpoint-url "$ENDPOINT" --query UploadId --output text 2>/dev/null || echo "FAILED")
        [[ "$upload_id" == "FAILED" || -z "$upload_id" ]] && { echo "FAILED"; return; }
        etag1=$(aws s3api upload-part --bucket "$BUCKET" --key "$key" --part-number 1 \
            --upload-id "$upload_id" --body "$part1" --endpoint-url "$ENDPOINT" \
            --query ETag --output text 2>/dev/null || echo "FAILED")
        etag2=$(aws s3api upload-part --bucket "$BUCKET" --key "$key" --part-number 2 \
            --upload-id "$upload_id" --body "$part2" --endpoint-url "$ENDPOINT" \
            --query ETag --output text 2>/dev/null || echo "FAILED")
        if [[ "$etag1" == "FAILED" || "$etag2" == "FAILED" ]]; then
            aws s3api abort-multipart-upload --bucket "$BUCKET" --key "$key" \
                --upload-id "$upload_id" --endpoint-url "$ENDPOINT" 2>/dev/null || true
            echo "FAILED"; return
        fi
        parts=$(python3 -c "import json,sys; print(json.dumps({'Parts':[{'PartNumber':1,'ETag':sys.argv[1]},{'PartNumber':2,'ETag':sys.argv[2]}]}))" "$etag1" "$etag2")
        complete=$(aws s3api complete-multipart-upload --bucket "$BUCKET" --key "$key" \
            --upload-id "$upload_id" --multipart-upload "$parts" --endpoint-url "$ENDPOINT" 2>&1 || echo "COMPLETE_FAILED")
        if echo "$complete" | grep -q "COMPLETE_FAILED\|Error\|error"; then
            echo "FAILED"
        else
            echo "OK"
        fi
    }

    # FLEET SUM — the parts go to $ENDPOINT and are DNS-distributed.
    T35_MPU_WT_BEFORE=$(wt_setup_abandoned_sum)
    T35_MPU_JPG_RESULT=$(mpu_upload_2parts "$T35_MPU_JPG_KEY" "${WORKDIR}/t35-mpu-p1.bin" "${WORKDIR}/t35-mpu-p2.bin")
    T35_MPU_TXT_RESULT=$(mpu_upload_2parts "$T35_MPU_TXT_KEY" "${WORKDIR}/t35-mpu-txt-p1.bin" "${WORKDIR}/t35-mpu-txt-p2.bin")
    T35_MPU_WT_AFTER=$(wt_setup_abandoned_sum)

    if [[ "$T35_MPU_JPG_RESULT" != "OK" || "$T35_MPU_TXT_RESULT" != "OK" ]]; then
        # Four lines, the same four the success arm emits. This arm used to emit ONE
        # line (`T35c/d-precondition`), collapsing four into one — the flake steering
        # records as "125 passed, 27 failed from 152 lines".
        t35_not_evaluated "multipart upload setup through the proxy failed (jpg=${T35_MPU_JPG_RESULT}, txt=${T35_MPU_TXT_RESULT}), so neither multipart object exists to read back or to judge. Signed multipart writes through ${ENDPOINT} did not complete; that is itself a product-path failure unless S3 or credentials were down" \
            "${T35_LINES_MPU_PRE[@]}" "T35c" "T35d"
    else
        aws s3 cp "s3://${BUCKET}/${T35_MPU_JPG_KEY}" "${WORKDIR}/t35-mpu-jpg-get.bin" --endpoint-url "$ENDPOINT" --quiet 2>/dev/null || true
        aws s3 cp "s3://${BUCKET}/${T35_MPU_TXT_KEY}" "${WORKDIR}/t35-mpu-txt-get.bin" --endpoint-url "$ENDPOINT" --quiet 2>/dev/null || true
        assert_file_eq "T35-precondition: MPU .jpg GET returns correct bytes" \
            "${WORKDIR}/t35-mpu-jpg-expected.bin" "${WORKDIR}/t35-mpu-jpg-get.bin"
        assert_file_eq "T35-precondition: MPU .txt GET returns correct bytes" \
            "${WORKDIR}/t35-mpu-txt-expected.bin" "${WORKDIR}/t35-mpu-txt-get.bin"

        T35_MPU_JPG_META=$(find_cache_meta "t35-mpu-photo.jpg")
        T35_MPU_TXT_META=$(find_cache_meta "t35-mpu-doc.txt")

        # THIS BRANCH MUST EMIT A LINE PER KEY. A missing
        # .meta after a SUCCESSFUL multipart write-through plus a byte-exact GET is
        # exactly what T35c/T35d exist to catch, so it is a FAIL per key. A product defect that
        # produces it: CompleteMultipartUpload caches the object with an
        # unquoted ETag, then a HEAD on another proxy compares it RAW against the
        # quoted upstream ETag and invalidates the entry. The HEAD
        # must land on a different proxy from the upload, which is DNS round-robin,
        # so such a defect would make this intermittent.
        T35_MPU_NO_META="no .meta for this key under ${CACHE_DIR}/metadata/${BUCKET} after a SUCCESSFUL multipart write-through and a byte-exact GET through the proxy. If this recurs it is the symptom of the multipart ETag quote-mismatch defect (the entry cached at CompleteMultipartUpload with an unquoted ETag, then invalidated by a HEAD on another proxy comparing it raw against the quoted upstream ETag) — grep the proxies' journals for 'ETag mismatch' on this key before treating it as anything else. $(wt_setup_note "$(wt_setup_verdict "${T35_MPU_WT_BEFORE:-UNREADABLE}" "${T35_MPU_WT_AFTER:-UNREADABLE}")" "${T35_MPU_WT_BEFORE:-UNREADABLE}" "${T35_MPU_WT_AFTER:-UNREADABLE}" "the fleet (summed)"). NOT RE-SEEDED: two 16 MiB multipart uploads is 32 MiB of fixture, and this group already has a named product cause"
        if [[ -z "$T35_MPU_JPG_META" ]]; then
            t35_not_evaluated "$T35_MPU_NO_META" "T35c"
        else
            T35_MPU_JPG_RATIO=$(wait_for_range_ratio "$T35_MPU_JPG_META")
            if [[ "$T35_MPU_JPG_RATIO" != "error" ]] && python3 -c "import sys; sys.exit(0 if float(sys.argv[1]) >= 0.98 else 1)" "$T35_MPU_JPG_RATIO" 2>/dev/null; then
                pass "T35c: multipart .jpg (denylisted extension) stored store-mode — ratio ${T35_MPU_JPG_RATIO} (≈1.0)"
            else
                fail "T35c: multipart .jpg (denylisted extension) NOT store-mode — ratio=${T35_MPU_JPG_RATIO} (expected ≈1.0)"
            fi
        fi

        if [[ -z "$T35_MPU_TXT_META" ]]; then
            t35_not_evaluated "$T35_MPU_NO_META" "T35d"
        else
            T35_MPU_TXT_RATIO=$(wait_for_range_ratio "$T35_MPU_TXT_META")
            if [[ "$T35_MPU_TXT_RATIO" != "error" ]] && python3 -c "import sys; sys.exit(0 if float(sys.argv[1]) < 0.9 else 1)" "$T35_MPU_TXT_RATIO" 2>/dev/null; then
                pass "T35d: multipart .txt (compressible extension) LZ4-compressed — ratio ${T35_MPU_TXT_RATIO} (< 0.9)"
            else
                fail "T35d: multipart .txt (compressible extension) NOT compressed — ratio=${T35_MPU_TXT_RATIO} (expected < 0.9)"
            fi
        fi
    fi
    rm -f "${WORKDIR}"/t35-mpu-*.bin "${WORKDIR}"/t35-mpu-*.txt

    # ── T35e: cache_rules.json compression_enabled:true overrides the denylist ──
    # Rules-win: an explicit per-rule compression_enabled bypasses
    # the built-in denylist. Forces compression of a .jpg key that would
    # otherwise be store-mode by default.
    T35_OVERRIDE_KEY="$(dv_key t35-override/forced.jpg)"
    python3 -c "print(('deployment-verification T35e forced-compression payload. ' * 4000))" > "${WORKDIR}/t35-override.jpg"

    if [[ -w "$CACHE_DIR" ]]; then
        cat > "$CACHE_RULES_FILE" << 'RULESEOF'
{
  "rules": [
    { "pattern": "**/t35-override/**", "compression_enabled": true }
  ]
}
RULESEOF
        T21_RULES_WRITTEN=true
        echo "  Wrote ${CACHE_RULES_FILE} with compression_enabled:true for **/t35-override/**; waiting ${STALENESS_WAIT:-65}s for hot-reload..."
        sleep "${STALENESS_WAIT:-65}"

        # FLEET SUM — the PUT goes to $ENDPOINT and is DNS-distributed.
        T35_OV_WT_BEFORE=$(wt_setup_abandoned_sum)
        aws s3 cp "${WORKDIR}/t35-override.jpg" "s3://${BUCKET}/${T35_OVERRIDE_KEY}" --endpoint-url "$ENDPOINT" --quiet
        T35_OV_WT_AFTER=$(wt_setup_abandoned_sum)
        aws s3 cp "s3://${BUCKET}/${T35_OVERRIDE_KEY}" "${WORKDIR}/t35-override-get.bin" --endpoint-url "$ENDPOINT" --quiet
        assert_file_eq "T35-precondition: rules-win override key GET returns correct bytes" \
            "${WORKDIR}/t35-override.jpg" "${WORKDIR}/t35-override-get.bin"

        T35_OVERRIDE_META=$(find_cache_meta "t35-override/forced.jpg")
        if [[ -z "$T35_OVERRIDE_META" ]]; then
            t35_not_evaluated "no .meta for ${T35_OVERRIDE_KEY} under ${CACHE_DIR}/metadata/${BUCKET} after a write-through PUT and a GET through the proxy, so whether the rule forced compression cannot be judged. A PRODUCT finding (the key was not cached, or was invalidated), unless the rule file itself did not load — T35e's rule sets only compression_enabled, so it cannot have disabled caching. $(wt_setup_note "$(wt_setup_verdict "${T35_OV_WT_BEFORE:-UNREADABLE}" "${T35_OV_WT_AFTER:-UNREADABLE}")" "${T35_OV_WT_BEFORE:-UNREADABLE}" "${T35_OV_WT_AFTER:-UNREADABLE}" "the fleet (summed)"). NOT RE-SEEDED: the key must match the compression_enabled rule already loaded and waited out over a 65 s staleness window; a re-seed under a differently-shaped key risks missing that rule and inverting the test" "T35e"
        else
            T35_OVERRIDE_RATIO=$(wait_for_range_ratio "$T35_OVERRIDE_META")
            if [[ "$T35_OVERRIDE_RATIO" != "error" ]] && python3 -c "import sys; sys.exit(0 if float(sys.argv[1]) < 0.9 else 1)" "$T35_OVERRIDE_RATIO" 2>/dev/null; then
                pass "T35e: cache_rules.json compression_enabled:true forces compression of .jpg despite denylist (ratio ${T35_OVERRIDE_RATIO} < 0.9, rules-win)"
            else
                fail "T35e: rules-win override did not force compression of .jpg — ratio=${T35_OVERRIDE_RATIO} (expected < 0.9)"
            fi
        fi

        dv_rules_reset T35e || true
    else
        # Two lines, the same two the writable arm emits, NOT-RUN naming cache_volume.path as the outer check does.
        # Reachable only if the outer probe-file write succeeded while `-w` reports false, which it has not on this fleet.
        for T35_LINE in "$T35_LINE_OVERRIDE_PRE" "T35e"; do
            notrun "${T35_LINE}: cache_volume.path ${CACHE_DIR} is not writable (-w) from this client, so no cache_rules.json could be written"
        done
    fi
    rm -f "${WORKDIR}/t35-override.jpg" "${WORKDIR}/t35-override-get.bin"
fi

