# DV_GROUP=T93 DV_ORDER=0870 DV_LINES=3 DV_PLACEMENT=core
DV_GROUP=T93
DV_ORDER=0870
DV_LINES=3
# >>> GROUP T93 (selectable alone: DV_ONLY_GROUP=T93)
# ── T93: an origin answer to an uncached range that shows the cached version is gone removes it at once ──
echo ""
echo "T93: when S3's answer to a range the proxy has not cached shows the cached version was replaced or deleted, the cached range is not served again"
echo "  GROUP_START_EPOCH T93 $(date +%s)"
# PREDICATE. A presigned range GET (the signature covers the host only) of an extent the proxy has not cached is fetched from
#   S3 by stream_range_from_s3_with_caching (src/http_proxy.rs). Before any store decision, act_on_origin_answer_at_headers
#   hands S3's status and headers to CacheManager::act_on_origin_answer (src/cache.rs), which compares them with the cached
#   document the request loaded:
#   - a 416 whose range starts inside the cached length (OriginAnswer::RangeNotSatisfiable) removes the cached version;
#   - a 404 (OriginAnswer::Gone) removes it;
#   - a 2xx naming another ETag goes to the version rule (answer_is_newer_version): a strictly later Last-Modified makes S3's
#     version current, so the cached version is removed and the fill is published under the new version
#     (apply_version_rule_locked, VersionRuleOutcome::AnswerCurrent).
#   Each removal goes through invalidate_after_origin_change, which stamps the write-order marker and drops RAM copies, so the
#   next read of an extent the old version had cached is sent to S3. 3.1.0 removes the cached version only when a 2xx fill
#   reaches the publish gate, after the answer's body, and declines the new version's fill there; a 404 or a 416 to a
#   range read leaves the entry.
# FIXTURE, per line. An 8 MiB random object v1 PUT direct to S3 (no write-cache entry). Extent A (0-1 MiB) is warmed by a
#   presigned range GET through the pinned proxy T93_PROXY, the .meta must claim A (journal consolidation publishes it; waited
#   for, bounded), and a second GET of A must be X-Cache: HIT with v1's bytes. After a 2 s pause (so Last-Modified moves) the
#   object is changed direct at S3, then one presigned GET of extent B (4-5 MiB), which nothing has cached, goes through the
#   same proxy, and then one GET of A.
# LINES.
#   T93a: v1 replaced by a 2 MiB object v2, so S3 answers B with 416. PASS: the GET of A is not X-Cache: HIT and returns v2's
#     bytes for A. FAIL SERVEDOLD: it is a HIT or returns v1's bytes.
#   T93b: v1 deleted, so S3 answers B with 404. PASS: the GET of A is not X-Cache: HIT and answers 404. FAIL SERVEDOLD: it is
#     served from the cache.
#   T93c: v1 replaced by another 8 MiB object v2 with a later Last-Modified, so S3 answers B with 206 and v2's bytes. PASS: the
#     GET of A is not X-Cache: HIT and returns v2's bytes, and one GET of B after the .meta claims it (bounded wait) is
#     X-Cache: HIT with v2's bytes. FAIL SERVEDOLD when A is served from the cache or with v1's bytes; FAIL NOTKEPT when B
#     is not a HIT with v2's bytes (the newer version's fill was declined, as on 3.1.0).
# APPARATUS: the fixture was not built (seed, warm, the claim of A, the HIT on A, the change at S3), or S3's answer to B was
#   not the one the line needs (416, 404, or 206 with an ETag other than v1's), so the arm under test was not reached.
# RED SIDES: 3.1.0 serves A from the cache after the 416 (T93a), the 404 (T93b) and the later version's 206 (T93c), each
#   FAIL SERVEDOLD. A build whose version rule never adopts the later answer reads T93c FAIL NOTKEPT.
# WHAT WOULD MAKE A LINE PASS FOR THE WRONG REASON. A read of A that reaches S3 on any binary because A was never cached, so
#   every line needs the HIT on A before the change; and a read of B that never reached the arm (S3 still answering for v1,
#   or a 412 to a pin), so every line needs S3's answer to B and the direct HEAD after the change.
# FIXED LINE COUNT: three (T93a-T93c) in every state. TEARDOWN: the keys are in the run scope, which the run purges.
# RUN ALONE: DV_ONLY_GROUP=T93
T93_PROXY="${T93_PROXY:-${DV_P1}}"
T93_OBJ=8388608
T93_A="0-1048575"
T93_B="4194304-5242879"
T93_WHY="$(dv_cache_volume_why)"
# t93_get URL START-END OUT: one presigned range GET through the pinned proxy; prints "STATUS XCACHE" (XCACHE - when absent).
t93_get() {
    local st xc
    st=$(curl -sS --connect-timeout 5 --max-time 120 --proxy "$(dv_px "$T93_PROXY")" --range "$2" \
        --dump-header "${3}.hdr" --output "$3" --write-out '%{http_code}' "$1" 2>/dev/null || true)
    xc=$(tr -d '\r' < "${3}.hdr" 2>/dev/null | awk 'tolower($1)=="x-cache:"{print $2}' | tail -1)
    echo "${st:-000} ${xc:--}"
}
# t93_claims NAME START-END: yes when the object's .meta lists START-END under ranges.
t93_claims() {
    local m
    m=$(find_cache_meta "t93/$1" | head -1)
    [[ -n "$m" && -f "$m" ]] || { echo no; return 0; }
    python3 - "$m" "$2" <<'T93PY' 2>/dev/null || echo no
import json, sys
try:
    m = json.load(open(sys.argv[1]))
    have = {(int(r["start"]), int(r["end"])) for r in m.get("ranges", [])}
    s, e = (int(x) for x in sys.argv[2].split("-"))
    print("yes" if (s, e) in have else "no")
except Exception:
    print("no")
T93PY
}
t93_wait_claim() {
    local w=0
    while [[ "$(t93_claims "$1" "$2")" != yes ]] && (( w < 150 )); do sleep 2; w=$(( w + 2 )); done
    t93_claims "$1" "$2"
}
# t93_slice SRC START-END OUT
t93_slice() {
    local s="${2%-*}" e="${2#*-}"
    dd if="$1" of="$3" bs=1M iflag=skip_bytes,count_bytes skip="$s" count=$(( e - s + 1 )) 2>/dev/null
}
t93_head() {
    HTTP_PROXY= HTTPS_PROXY= NO_PROXY="*" aws s3api head-object --bucket "$BUCKET" --key "$(dv_scope "$1")" \
        --endpoint-url "${DV_DIRECT_EP}" --region "${DV_S3_REGION}" --query '[ContentLength,ETag,LastModified]' \
        --output text --no-cli-pager 2>/dev/null | tr '\t' ' ' || true
}
# t93_case ID NAME KIND: builds the fixture, changes the object at S3 (KIND shrink, delete or replace), reads B then A,
#   and prints one "class|message" verdict.
t93_case() {
    local id="$1" name="$2" kind="$3" key url v1 v2 w r st xc h1 h2 bst bxc ast axc ctx
    key="$(dv_key "t93/${name}")"; v1="${WORKDIR}/t93-${name}-v1"; v2="${WORKDIR}/t93-${name}-v2"; w="${WORKDIR}/t93-${name}-r"
    head -c "$T93_OBJ" /dev/urandom > "$v1"
    if ! HTTP_PROXY= HTTPS_PROXY= NO_PROXY="*" aws s3 cp "$v1" "s3://${BUCKET}/$(dv_scope "$key")" \
            --endpoint-url "${DV_DIRECT_EP}" --region "${DV_S3_REGION}" --quiet --no-cli-pager 2>/dev/null; then
        echo "apparatus|${id}: APPARATUS, the direct seed PUT of ${key} failed; the verdict is UNKNOWN"; return
    fi
    url=$(HTTP_PROXY= HTTPS_PROXY= NO_PROXY="*" aws s3 presign "s3://${BUCKET}/$(dv_scope "$key")" \
        --endpoint-url "$ENDPOINT" --region "${DV_S3_REGION}" --expires-in 1800 --no-cli-pager 2>/dev/null)
    [[ -n "$url" ]] || { echo "apparatus|${id}: APPARATUS, the presign of ${key} failed; the verdict is UNKNOWN"; return; }
    read -r st xc <<< "$(t93_get "$url" "$T93_A" "$w")"
    [[ "$st" == 206 ]] || { echo "apparatus|${id}: APPARATUS, the warm GET of A ${T93_A} answered ${st}; the verdict is UNKNOWN"; return; }
    [[ "$(t93_wait_claim "$name" "$T93_A")" == yes ]] \
        || { echo "apparatus|${id}: APPARATUS, the .meta did not claim A ${T93_A} within 150 s, so A was never cached; the verdict is UNKNOWN"; return; }
    sleep 7   # the proxy's metadata cache refreshes its copy of the .meta every few seconds (cache.metadata_cache.refresh_interval)
    t93_slice "$v1" "$T93_A" "${w}-v1a"
    read -r st xc <<< "$(t93_get "$url" "$T93_A" "$w")"
    if [[ "$st" != 206 || "$xc" != HIT ]] || ! cmp -s "$w" "${w}-v1a"; then
        echo "apparatus|${id}: APPARATUS, the second GET of A through ${T93_PROXY} was ${st} X-Cache '${xc}', not a HIT with v1's bytes, so the cached state was not reached; the verdict is UNKNOWN"; return
    fi
    h1="$(t93_head "$key")"
    sleep 2
    case "$kind" in
        shrink)  head -c 2097152 /dev/urandom > "$v2" ;;
        replace) head -c "$T93_OBJ" /dev/urandom > "$v2" ;;
    esac
    if [[ "$kind" == delete ]]; then
        HTTP_PROXY= HTTPS_PROXY= NO_PROXY="*" aws s3 rm "s3://${BUCKET}/$(dv_scope "$key")" \
            --endpoint-url "${DV_DIRECT_EP}" --region "${DV_S3_REGION}" --quiet --no-cli-pager 2>/dev/null \
            || { echo "apparatus|${id}: APPARATUS, the direct DELETE of ${key} failed; the verdict is UNKNOWN"; return; }
    else
        HTTP_PROXY= HTTPS_PROXY= NO_PROXY="*" aws s3 cp "$v2" "s3://${BUCKET}/$(dv_scope "$key")" \
            --endpoint-url "${DV_DIRECT_EP}" --region "${DV_S3_REGION}" --quiet --no-cli-pager 2>/dev/null \
            || { echo "apparatus|${id}: APPARATUS, the direct overwrite PUT of ${key} failed; the verdict is UNKNOWN"; return; }
    fi
    h2="$(t93_head "$key")"
    read -r bst bxc <<< "$(t93_get "$url" "$T93_B" "${w}-b")"
    read -r ast axc <<< "$(t93_get "$url" "$T93_A" "$w")"
    ctx="v1 '${h1}', after the change '${h2:-absent}'; B ${T93_B}: ${bst} X-Cache '${bxc}'; then A ${T93_A}: ${ast} X-Cache '${axc}'; through ${T93_PROXY}"
    case "$kind" in
        shrink)
            [[ "$bst" == 416 && "$h2" == 2097152\ * ]] \
                || { echo "apparatus|${id}: APPARATUS, S3 did not answer B with 416 after the 2 MiB overwrite, so the arm was not reached (${ctx}); the verdict is UNKNOWN"; return; }
            t93_slice "$v2" "$T93_A" "${w}-v2a"
            if [[ "$axc" != HIT && "$ast" == 206 ]] && cmp -s "$w" "${w}-v2a"; then
                echo "pass|${id}: after S3 answered B with 416, A was read from S3 with v2's bytes (${ctx})"
            elif [[ "$axc" == HIT ]] || cmp -s "$w" "${w}-v1a"; then
                echo "fail|${id}: SERVEDOLD: after S3 answered a range inside the cached length with 416, A was served from the cache or with the replaced version's bytes (${ctx})"
            else
                echo "fail|${id}: after S3 answered B with 416, A was neither v2's bytes from S3 nor the old version (${ctx})"
            fi ;;
        delete)
            [[ "$bst" == 404 && -z "$h2" ]] \
                || { echo "apparatus|${id}: APPARATUS, S3 did not answer B with 404 after the direct delete, so the arm was not reached (${ctx}); the verdict is UNKNOWN"; return; }
            if [[ "$axc" != HIT && "$ast" == 404 ]]; then
                echo "pass|${id}: after S3 answered B with 404, A was answered 404 by S3 (${ctx})"
            elif [[ "$axc" == HIT ]] || cmp -s "$w" "${w}-v1a"; then
                echo "fail|${id}: SERVEDOLD: after S3 answered a range of the object with 404, A was served from the cache (${ctx})"
            else
                echo "fail|${id}: after S3 answered B with 404, A answered ${ast}, not S3's 404 (${ctx})"
            fi ;;
        replace)
            t93_slice "$v2" "$T93_B" "${w}-v2b"; t93_slice "$v2" "$T93_A" "${w}-v2a"
            [[ "$bst" == 206 && "$h2" == "$T93_OBJ "* && "${h2#* }" != "${h1#* }" ]] && cmp -s "${w}-b" "${w}-v2b" \
                || { echo "apparatus|${id}: APPARATUS, S3 did not answer B with 206 and v2's bytes under another ETag, so the arm was not reached (${ctx}); the verdict is UNKNOWN"; return; }
            if [[ "$axc" == HIT ]] || ! cmp -s "$w" "${w}-v2a"; then
                echo "fail|${id}: SERVEDOLD: after S3 answered B with a later version, A was not v2's bytes from S3 (${ctx})"; return
            fi
            r="$(t93_wait_claim "$name" "$T93_B")"
            sleep 7
            read -r st xc <<< "$(t93_get "$url" "$T93_B" "${w}-b")"
            ctx="${ctx}; .meta claims B: ${r}; B again: ${st} X-Cache '${xc}'"
            if [[ "$xc" == HIT && "$st" == 206 ]] && cmp -s "${w}-b" "${w}-v2b"; then
                echo "pass|${id}: after S3 answered B with a later version, A was read from S3 with v2's bytes and B was kept as v2 (${ctx})"
            else
                echo "fail|${id}: NOTKEPT: after S3 answered B with a version whose Last-Modified is later, B was not served from the cache as v2 on the next read, so the newer version's fill was declined (${ctx})"
            fi ;;
    esac
}
if [[ -n "$T93_WHY" ]]; then
    for t93_id in T93a T93b T93c; do notrun "${t93_id}: PRECONDITION MISSING: ${T93_WHY}, so A cannot be seen cached"; done
else
    for t93_spec in "T93a a-shrunk.bin shrink" "T93b b-deleted.bin delete" "T93c c-replaced.bin replace"; do
        read -r t93_id t93_name t93_kind <<< "$t93_spec"
        t93_v="$(t93_case "$t93_id" "$t93_name" "$t93_kind")"
        case "${t93_v%%|*}" in
            pass) pass "${t93_v#*|}" ;;
            fail) fail "${t93_v#*|}" ;;
            *)    apparatus "${t93_v#*|}" ;;
        esac
    done
fi
rm -f "${WORKDIR}"/t93-*
# <<< GROUP T93
