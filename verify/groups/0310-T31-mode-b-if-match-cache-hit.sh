# DV_GROUP=T31 DV_ORDER=0310 DV_LINES=2 DV_PLACEMENT=core-destructive (header written by split.py)
DV_GROUP=T31
DV_ORDER=0310
DV_LINES=2
# ── T31: Mode B If-Match cache-hit ───
# Asserts that the corrected Mode B path actually serves If-Match requests
# from cache without an S3 round trip. A 16 MiB object is uploaded DIRECT to S3
# (bypassing the proxy, so write-through caching does NOT pre-cache it). A plain
# proxied GET warms the cache. Then evaluate_conditions_from_cache:true is enabled
# for the key prefix via cache_rules.json, and an If-Match:<cached-etag> GET is
# issued. T31a asserts a byte-exact response. T31b asserts the .bin mtime did NOT
# change (Mode B served from cache — if Mode A had forwarded and re-cached it
# would have overwritten the .bin with a newer mtime). Requires CACHE_DIR writable
# on the test instance (same as T21).
echo ""
echo "T31: Mode B If-Match cache-hit (evaluate_conditions_from_cache)"
echo "  GROUP_START_EPOCH T31 $(date +%s)"
T31_KEY="$(dv_key t31-mode-b/t31.bin)"
T31_SRC="${WORKDIR}/t31-src.bin"
T31_GET="${WORKDIR}/t31-get.bin"
STALENESS_WAIT="${STALENESS_WAIT:-65}"

dd if=/dev/urandom of="$T31_SRC" bs=1M count=16 2>/dev/null

# Upload DIRECT to S3 so the proxy cache starts empty for this key.
aws s3 cp "$T31_SRC" "s3://${BUCKET}/${T31_KEY}" \
    --endpoint-url ${DV_DIRECT_EP} --region "${DV_S3_REGION}" --quiet

# Warm-up proxied GET (plain, no If-Match) to populate the cache.
aws s3 cp "s3://${BUCKET}/${T31_KEY}" "$T31_GET" --endpoint-url "$ENDPOINT" --quiet

# Sleep 1s so the .bin mtime after warm-up differs from any subsequent write.
sleep 1

# Read ETag from the warmed key via proxy.
T31_ETAG=$(aws s3api head-object --bucket "$BUCKET" --key "$T31_KEY" \
    --endpoint-url "$ENDPOINT" --query ETag --output text --no-cli-pager)

# Write a new cache_rules.json enabling Mode B for the T31 prefix.
if [[ -w "$CACHE_DIR" ]]; then
    cat > "$CACHE_RULES_FILE" << 'RULESEOF'
{
  "rules": [
    { "pattern": "**/t31-mode-b/**", "evaluate_conditions_from_cache": true }
  ]
}
RULESEOF
    T21_RULES_WRITTEN=true
    echo "  Wrote ${CACHE_RULES_FILE} with evaluate_conditions_from_cache:true; waiting ${STALENESS_WAIT}s for hot-reload..."
    sleep "$STALENESS_WAIT"

    # Locate the cached .bin for this key (poll up to 5s in case the warm-up is still committing).
    T31_BIN_PATH=""
    for _ in $(seq 1 10); do
        T31_BIN_PATH=$(find_cache_bins "t31-mode-b/t31.bin" | head -1)
        [[ -n "$T31_BIN_PATH" ]] && break
        sleep 0.5
    done

    if [[ -z "$T31_BIN_PATH" ]]; then
        # Two lines, the same two the found arm emits: one line for T31a and one for T31b, so
        # the arm is neither a vacuous pass nor a state-dependent count. S3-delivered
        # runs take the found arm, so this one is rarely reached.
        # A missing .bin here is a PRODUCT finding: the key was seeded direct to S3
        # and then GET through the proxy, which is the plain read-cache fill T1
        # covers, and it left no range file ~66s later.
        fail "T31a: NOT EVALUATED — no .bin under ${CACHE_DIR}/ranges/${BUCKET} for t31-mode-b/t31.bin ~${STALENESS_WAIT}s after a proxied warm-up GET of an object seeded direct to S3, so there is no cached entry for Mode B to serve. The warm-up GET did not populate the cache, or the entry was evicted or invalidated inside the staleness wait. Mode B (evaluate_conditions_from_cache) is UNVERIFIED on this run"
        notrun "T31b: NOT EVALUATED — no .bin to take an mtime from (see T31a); whether the If-Match GET re-fetched from S3 is UNKNOWN"
    else
        # Record .bin mtime BEFORE the conditional GET.
        #
        # THE SENTINEL MATTERS MORE HERE THAN ANYWHERE ELSE IN THIS FILE, because
        # T31b is a NEGATIVE assertion — it passes when the mtime does NOT change —
        # and `|| echo "0"` handed it the answer it wants. With `stat` failing on
        # both reads (the .bin evicted, consolidated away, or the path no longer
        # readable) the old code compared "0" with "0" and PASSED, certifying that
        # Mode B served from cache on two failed reads. That is the vacuous-pass
        # direction the suite's own steering calls the dangerous one: a spurious
        # failure is safe, a control that certifies on no evidence is not.
        #
        # An UNREADABLE here is genuinely unexpected: the enclosing branch already
        # established `$T31_BIN_PATH` is non-empty, so a failing `stat` means the
        # file went away inside the window, which is itself a finding.
        T31_MTIME_BEFORE=$(metric_sentinel "$(stat -c %Y "$T31_BIN_PATH" 2>/dev/null || echo UNREADABLE)")

        # Issue an If-Match GET through the proxy.
        T31_OUT=$(aws s3api get-object --bucket "$BUCKET" --key "$T31_KEY" \
            --if-match "$T31_ETAG" "${WORKDIR}/t31-ifmatch.bin" \
            --endpoint-url "$ENDPOINT" --no-cli-pager 2>&1 || true)

        # T31a: byte-exact response.
        assert_file_eq "T31a: If-Match (Mode B) returns byte-exact response from cache" \
            "$T31_SRC" "${WORKDIR}/t31-ifmatch.bin"

        # Record .bin mtime AFTER the conditional GET.
        T31_MTIME_AFTER=$(metric_sentinel "$(stat -c %Y "$T31_BIN_PATH" 2>/dev/null || echo UNREADABLE)")

        # T31b: .bin mtime must not have changed (Mode B served from cache, no re-fetch).
        # The UNREADABLE guard precedes the equality test, so two failed reads can no
        # longer satisfy it. One line in every arm, as before. No arithmetic is done on
        # either figure, so this is an attribution guard rather than a `set -u` one.
        if [[ "$T31_MTIME_BEFORE" == "UNREADABLE" || "$T31_MTIME_AFTER" == "UNREADABLE" ]]; then
            apparatus "T31b: MTIME UNREADABLE — could not stat ${T31_BIN_PATH} (before=${T31_MTIME_BEFORE} after=${T31_MTIME_AFTER}); the readings are NOT equal-and-unchanged, they were NOT taken. APPARATUS failure, NOT a Mode B verdict: whether the If-Match GET re-fetched from S3 is UNKNOWN. The enclosing branch already found this path non-empty, so a range file disappearing inside the window is itself worth investigating."
        elif [[ "$T31_MTIME_BEFORE" == "$T31_MTIME_AFTER" ]]; then
            pass "T31b: .bin mtime unchanged after If-Match GET (Mode B served from cache, no S3 re-fetch)"
        else
            fail "T31b: .bin mtime changed after If-Match GET (expected no change — Mode B should serve from cache, not re-fetch from S3; mtime before=${T31_MTIME_BEFORE} after=${T31_MTIME_AFTER})"
        fi
        rm -f "${WORKDIR}/t31-ifmatch.bin"
    fi
    dv_rules_reset T31 || true
else
    # Two lines, as fails: a fixable fixture precondition, not a pass. Not reached
    # on this fleet (CACHE_DIR is writable in every recorded run).
    notrun "T31a: PRECONDITION MISSING — ${CACHE_DIR} not writable on this instance, so the evaluate_conditions_from_cache rule could not be written. APPARATUS, not product: Mode B is UNVERIFIED on this run"
    notrun "T31b: skipped — T31's rule fixture could not be written (see T31a)"
fi
rm -f "$T31_SRC" "$T31_GET"

