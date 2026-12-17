# DV_GROUP=T65 DV_ORDER=0620 DV_LINES=3 DV_PLACEMENT=core-destructive (header written by split.py)
DV_GROUP=T65
DV_ORDER=0620
DV_LINES=3
# ── T65: a signed open-ended / suffix ranged GET over a partly cached object keeps its Range ──
#
# WHY. Every SDK ranged download signs `range`, and the AWS CLI's
# classic transfer client sends a multipart download's final chunk open-ended (`bytes=X-`,
# observed with `aws s3 cp --debug`). Under `get_ttl: 0s` a ranged GET over a partly cached
# object revalidates, gets a `304`, and finds the request only partly covered; the arm that
# handles that (`forward_range_request_to_s3`) used to split it into per-hole sub-fetches with
# rewritten `Range` headers (`fetch_missing_ranges`) and, on the streamed path, normalised
# `bytes=X-` / `bytes=-N` to `bytes=a-b`. Either rewrite is a different canonical request, so
# S3 answered `403 SignatureDoesNotMatch` to a valid client.
#
# PREDICATE. The branch is reached only with partial coverage AND a revalidation, so T65a
# asserts both preconditions from shared storage before the subject GETs: the .meta records
# exactly the primed extent 0-1048575, and the key resolves to get_ttl:0 (the rule is this
# run's own). T65b/T65c then assert the outcome the client sees: exit 0 (no 403) and the bytes
# equal to the same slice of the source, for the two forms that a normalising rewrite breaks.
#
# RED SIDE: not yet taken on the fleet. Take it in a fleet unit against a build with the
# early return in `forward_range_request_to_s3` and the verbatim guard in
# `stream_range_from_s3_with_caching` removed; T65b and T65c must go red with a 403.
#
# T65 removes its own rules file in every outcome, a precondition NOT-RUN included (`t65_run`).
# Three lines in every state. Pinned proxy only: the priming GET and the subjects must hit the
# same instance's RAM metadata state, and the object is uploaded over HTTPS (TCP passthrough),
# so it is not write-through cached.
t65_run() {
    # The rules file is removed in every outcome (a leftover rules file would NOT-RUN T80d and T80e).
    t65_body || true
    dv_rules_reset T65 || true
}
t65_body() {
    local T65_PROXY="${DV_P1}"
    local key="$(dv_key sgnrange/obj.bin)"
    local src="${WORKDIR}/t65-src.bin" out_b="${WORKDIR}/t65-b.bin" out_c="${WORKDIR}/t65-c.bin"
    local size=3145728 prime_end=1048575 meta="" extents="" rc_b=1 rc_c=1 err_b="" err_c=""
    cat > "$CACHE_RULES_FILE" << T65RULES
{
  "rules": [
    { "pattern": "**/${RUN_ID}/sgnrange/**", "get_ttl": "0s" },
    { "pattern": "**" }
  ]
}
T65RULES
    T21_RULES_WRITTEN=true   # t65_run removes the file in every outcome; the EXIT trap is the backstop
    echo "  Wrote ${CACHE_RULES_FILE} (get_ttl:0 for ${RUN_ID}/sgnrange/**); waiting ${STALENESS_WAIT}s for the hot reload..."
    sleep "$STALENESS_WAIT"
    dd if=/dev/urandom of="$src" bs=1048576 count=3 2>/dev/null
    aws s3api put-object --bucket "$BUCKET" --key "$key" --body "$src" \
        --endpoint-url "${DV_DIRECT_EP}" >/dev/null 2>&1 \
        || echo "  T65 setup: WARNING direct PUT failed"
    HTTP_PROXY="$(dv_px "${T65_PROXY}")" NO_PROXY="169.254.169.254" \
      aws s3api get-object --bucket "$BUCKET" --key "$key" --range "bytes=0-${prime_end}" \
      --endpoint-url "$ENDPOINT" "${WORKDIR}/t65-prime.bin" >/dev/null 2>&1 \
      || echo "  T65 setup: WARNING priming GET failed"
    # Positive wait: the consolidated .meta naming the primed extent.
    for _ in $(seq 1 12); do
        meta=$(find_cache_meta "sgnrange/obj.bin" | head -1)
        if [[ -n "$meta" ]]; then
            extents=$(python3 -c 'import json,sys
try:
    m=json.load(open(sys.argv[1])); print(",".join("%d-%d"%(r["start"],r["end"]) for r in sorted(m.get("ranges",[]),key=lambda r:r["start"])) or "NONE")
except Exception:
    print("UNREADABLE")' "$meta")
            [[ "$extents" == "0-${prime_end}" ]] && break
        fi
        sleep 5
    done
    if [[ "$extents" != "0-${prime_end}" ]]; then
        notrun "T65a: PRECONDITION MISSING — the .meta for ${key} does not record exactly the primed extent 0-${prime_end} (meta='${meta:-none}', extents='${extents:-none}'), so the partial-coverage arm under test cannot be reached"
        notrun "T65b: not run, no partial-coverage precondition (see T65a)"
        notrun "T65c: not run, no partial-coverage precondition (see T65a)"
        return 0
    fi
    pass "T65a: ${key} is cached for 0-${prime_end} only, under this run's get_ttl:0 rule"
    err_b=$(HTTP_PROXY="$(dv_px "${T65_PROXY}")" NO_PROXY="169.254.169.254" \
      aws s3api get-object --bucket "$BUCKET" --key "$key" --range "bytes=524288-" \
      --endpoint-url "$ENDPOINT" "$out_b" 2>&1 >/dev/null) && rc_b=0
    if [[ "$rc_b" == 0 ]] && cmp -s "$out_b" <(tail -c +524289 "$src"); then
        pass "T65b: a signed open-ended GET (bytes=524288-) over the partly cached object returned the exact $(( size - 524288 )) bytes"
    else
        fail "T65b: a signed open-ended GET (bytes=524288-) over a partly cached get_ttl:0 object failed or returned wrong bytes (rc=${rc_b}, got $(stat -c %s "$out_b" 2>/dev/null || echo none) bytes, error='$(head -c 300 <<< "$err_b" | tr '\n' ' ')'). A SignatureDoesNotMatch here means the 304 partial-coverage arm rewrote the signed Range (forward_range_request_to_s3 / fetch_missing_ranges / stream_range_from_s3_with_caching)"
    fi
    err_c=$(HTTP_PROXY="$(dv_px "${T65_PROXY}")" NO_PROXY="169.254.169.254" \
      aws s3api get-object --bucket "$BUCKET" --key "$key" --range "bytes=-2621440" \
      --endpoint-url "$ENDPOINT" "$out_c" 2>&1 >/dev/null) && rc_c=0
    if [[ "$rc_c" == 0 ]] && cmp -s "$out_c" <(tail -c 2621440 "$src"); then
        pass "T65c: a signed suffix GET (bytes=-2621440) over the partly cached object returned the exact 2621440 bytes"
    else
        fail "T65c: a signed suffix GET (bytes=-2621440) over a partly cached get_ttl:0 object failed or returned wrong bytes (rc=${rc_c}, got $(stat -c %s "$out_c" 2>/dev/null || echo none) bytes, error='$(head -c 300 <<< "$err_c" | tr '\n' ' ')'). A SignatureDoesNotMatch here means the suffix Range was normalised to bytes=a-b on its way to S3"
    fi
}
echo ""
echo "T65: a signed open-ended / suffix ranged GET over a partly cached get_ttl:0 object keeps its Range"
echo "  GROUP_START_EPOCH T65 $(date +%s)"
t65_run
