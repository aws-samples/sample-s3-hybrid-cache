# DV_GROUP=T94 DV_ORDER=0880 DV_LINES=6 DV_PLACEMENT=core
DV_GROUP=T94
DV_ORDER=0880
DV_LINES=6
DV_NEEDS=boto3
# >>> GROUP T94 (selectable alone: DV_ONLY_GROUP=T94)
# ── T94: a read an S3-compatible store may answer differently from Amazon S3 goes to it uncached ──
echo ""
echo "T94: to the S3-compatible origin, a GET carrying a client's own x- query name, a header outside the allowlist, a literal + or a . segment goes uncached; plain SDK reads, and a literal + to Amazon S3, are still cached"
echo "  GROUP_START_EPOCH T94 $(date +%s)"
# PREDICATE. handle_get_head_request (src/http_proxy.rs) sends a GET or HEAD to a host origin_identity::is_aws_s3_endpoint
#   rejects to the origin uncached, counted in cache.cache_bypasses_by_reason on a spawned task (so every read of a counter is
#   polled), when:
#   - its query carries a name outside the object-read list: an x- name other than x-id counts, because
#     is_object_read_query_param admits the x- family on Amazon S3 hosts only (reason unrecognised_query);
#   - it carries a request header outside NON_AWS_CACHEABLE_REQUEST_HEADERS, or an Accept-Encoding admitting a coding other
#     than identity (has_nonstandard_request_headers; reason nonstandard_header);
#   - its path holds a literal +, or a . or .. segment once decoded (CacheManager::is_uncacheable_request_spelling,
#     src/cache.rs; reason uncacheable_path_spelling). Amazon S3 reads + as a space and keeps dot segments in the key; an
#     origin that follows RFC 3986 reads + as itself and may resolve the segments, so one cache key would name two objects.
#   On an Amazon S3 host none of these sends the read uncached: a literal + is keyed as the space S3 reads.
#   A bypassed GET never carries X-Cache; a response served from the cache always carries X-Cache: HIT. Every proxied
#   request is pinned to T94_PROXY, because the counters are per instance.
# LINES. Each fixture object is seeded direct (no write-through entry), each GET is a raw SigV4 request (lib/sigreq.py) whose
#   request-target is read back, so a client that re-encoded the path or dropped the parameter is caught. The target
#   does not carry headers: a GET that lost T94c's header is caught by the counter's rise alone.
#   T94a: CONTROL. GETs of an origin object carrying only the headers an SDK sends (User-Agent, amz-sdk-invocation-id,
#     amz-sdk-request, x-amz-date, x-amz-content-sha256, Authorization, Accept-Encoding: identity), up to 10, 1 s apart.
#     PASS: one is a 200 with X-Cache: HIT and the object's bytes; the GET count N it took, plus 2, is how many GETs each of
#     T94b-T94e sends, so each gives a fill time to be seen. FAIL: none is a HIT.
#   T94b: N GETs with x-corr=<fresh value>. PASS: none is a HIT and unrecognised_query rose by at least N.
#   T94c: N GETs with the header x-dv-note. PASS: none is a HIT and nonstandard_header rose by at least N.
#   T94d: N GETs of an object whose key holds a literal +, sent with the + raw. PASS: each is a 200 with the object's bytes,
#     none is a HIT, and uncacheable_path_spelling rose by at least N.
#   T94e: N GETs whose path holds a . segment (/<key-prefix>/./<name>), sent raw. PASS: none is a HIT and
#     uncacheable_path_spelling rose by at least N, whatever the origin answers (the test MinIO refuses such names with 400).
#   T94f: Amazon S3: GETs, up to 10, of an object whose key holds a space, sent with a literal + in its place (signed for the
#     %20 spelling, which is how Amazon S3 reads the +). PASS: one is a 200 with X-Cache: HIT and the object's bytes, and
#     uncacheable_path_spelling never rose. FAIL: the counter rose, or no GET was a HIT.
#   T94b-T94e FAIL when a GET is a HIT or the counter rose by less than N; they are APPARATUS when T94a saw no HIT (a proxy
#   that never caches this origin passes them for the wrong reason) or a counter cannot be read.
# RED SIDES. 3.1.0 caches T94c's header, T94d's + and T94e's segment (a HIT, and no counter moves). 3.1.0 already sent every x-
#   name uncached, so T94b's red side is a build that admits the x- family on every host; T94f's is a build that sends a
#   literal + uncached on every host. T94a passes on 3.1.0; its red side is a build that drops one SDK name
#   (amz-sdk-request) from NON_AWS_CACHEABLE_REQUEST_HEADERS, so every SDK-header GET to the origin goes uncached.
# WHAT WOULD MAKE A LINE PASS FOR THE WRONG REASON. T94b-T94e: a proxy that caches nothing from this origin, so they need
#   T94a's HIT; and a request that lost its parameter, header or spelling, so the request-target (parameter, spelling) and
#   the counter's rise (all three) are read. T94f: a + that the client re-encoded as %2B or %20 is a canonical key, which hits on any build, so the target must
#   carry the raw +; and a counter that cannot move, so it must be read before and after.
# NOT-RUN: T94a-T94e when dv_origin_bucket_absent names a reason. FIXED LINE COUNT: six (T94a-T94f) in every state.
# TEARDOWN: the origin's objects are removed direct at the end; the S3 key is in the run scope, which the run purges.
# RUN ALONE: DV_ONLY_GROUP=T94
T94_PROXY="${T94_PROXY:-${MINIO_PROXY:-${DV_P1}}}"
T94_VIA="$(dv_hostport "$T94_PROXY" "$DV_PROXY_PORT")"
T94_SIG="${DV_ROOT}/lib/sigreq.py"
T94_TAG="${RUN_ID//[^A-Za-z0-9]/-}"
T94_SRC="${WORKDIR}/t94-src.bin"
# t94_reason REASON: cache.cache_bypasses_by_reason[REASON] on the pinned proxy; 0 when the map lacks it (the map lists only
#   reasons recorded); UNREADABLE when /metrics or the map cannot be read.
t94_reason() {
    metric_sentinel "$(curl -s --connect-timeout 2 --max-time 10 "$(dv_metrics_url "${T94_PROXY}")" 2>/dev/null | python3 -c '
import json, sys
try:
    m = json.load(sys.stdin)["cache"]["cache_bypasses_by_reason"]
    print(int(m.get(sys.argv[1], 0)))
except Exception:
    print("UNREADABLE")
' "$1" 2>/dev/null || echo UNREADABLE)"
}
t94_num() { [[ "$1" =~ ^[0-9]+$ ]]; }
# t94_rise_wait REASON BEFORE WANT: poll for up to 10 s until the reason's count reaches BEFORE + WANT; prints the last reading.
t94_rise_wait() {
    local now i
    t94_num "$2" || { echo UNREADABLE; return 0; }
    now=$(t94_reason "$1")
    for (( i = 0; i < 10; i++ )); do
        if t94_num "$now" && (( now >= $2 + $3 )); then break; fi
        sleep 1
        now=$(t94_reason "$1")
    done
    echo "$now"
}
# t94_m PATH QUERY [EXTRA...]: one signed GET through the pinned proxy to the S3-compatible origin.
t94_m() {
    env -u AWS_SESSION_TOKEN -u AWS_PROFILE AWS_ACCESS_KEY_ID="$MINIO_USER" AWS_SECRET_ACCESS_KEY="$MINIO_PASS" \
        AWS_REGION="$MINIO_REGION" HTTP_PROXY= HTTPS_PROXY= NO_PROXY="*" python3 "$T94_SIG" req GET "$T94_VIA" \
        "http://$(dv_hostport "$MINIO_IP" "$MINIO_PORT")" "$MINIO_REGION" "$@" 2>/dev/null || echo "ERR - - 0 - sigreq.py exited non-zero"
}
# t94_s PATH QUERY [EXTRA...]: one signed GET through the pinned proxy to Amazon S3.
t94_s() {
    HTTP_PROXY= HTTPS_PROXY= NO_PROXY="*" python3 "$T94_SIG" req GET "$T94_VIA" "$ENDPOINT" "$DV_S3_REGION" "$@" 2>/dev/null \
        || echo "ERR - - 0 - sigreq.py exited non-zero"
}
T94_SDK=("User-Agent: aws-cli/2 dv-suite" "amz-sdk-invocation-id: ${T94_TAG}" "amz-sdk-request: attempt=1; max=3")
# t94_bypass ID REASON N SHAPE WANT_SHA PATH QUERY [EXTRA...]: N GETs that must all go uncached under REASON. SHAPE is a
#   substring every request-target must hold; QUERY's "@" is replaced by the GET's number; WANT_SHA, when not "-", is the
#   body every GET must return with a 200. Prints one "class|message" verdict.
t94_bypass() {
    local id="$1" reason="$2" n="$3" shape="$4" want="$5" path="$6" q="$7" before after i st xc sha nb tgt log="" hit="" bad=""
    shift 7
    before=$(t94_reason "$reason")
    t94_num "$before" || { echo "apparatus|${id}: APPARATUS, ${reason} on ${T94_PROXY} read '${before}' before the first GET, so no GET was sent; the verdict is UNKNOWN. CAUSE: $(metrics_cause "${T94_PROXY}" cache cache_bypasses_by_reason)"; return; }
    for (( i = 1; i <= n; i++ )); do
        read -r st xc sha nb tgt _ <<< "$(t94_m "$path" "${q//@/$i}" "$@")"
        log+="${log:+, }#${i} ${st}/x-cache:${xc}"
        if [[ "$tgt" != *"$shape"* ]]; then
            echo "apparatus|${id}: APPARATUS, GET #${i} was sent as '${tgt}', without '${shape}', so it tests nothing; the verdict is UNKNOWN (responses: ${log})"; return
        fi
        [[ "$xc" == HIT && -z "$hit" ]] && hit="$i"
        [[ "$want" != - && ( "$st" != 200 || "$sha" != "$want" ) && -z "$bad" ]] && bad="GET #${i} answered ${st} with body sha256 ${sha:0:16}, not the object's"
        sleep 1
    done
    after=$(t94_rise_wait "$reason" "$before" "$n")
    if [[ -n "$hit" ]]; then
        echo "fail|${id}: GET #${hit} through ${T94_PROXY} was served from the cache (X-Cache: HIT); ${reason} ${before}->${after} (responses: ${log})"
    elif ! t94_num "$after"; then
        echo "apparatus|${id}: APPARATUS, ${reason} on ${T94_PROXY} read '${after}' after the GETs; the verdict is UNKNOWN (responses: ${log})"
    elif (( after < before + n )); then
        echo "fail|${id}: ${reason} on ${T94_PROXY} rose ${before}->${after}, less than the ${n} GETs sent, so the reads were not sent uncached under that reason (responses: ${log})"
    elif [[ -n "$bad" ]]; then
        echo "fail|${id}: ${bad} (responses: ${log})"
    elif [[ "$T94_CTL_HIT" != yes ]]; then
        echo "apparatus|${id}: APPARATUS, no GET was a HIT and ${reason} rose ${before}->${after}, but the control T94a saw no HIT from this origin, so a proxy caching nothing would read the same; the verdict is UNKNOWN (responses: ${log})"
    else
        echo "pass|${id}: ${n} GETs through ${T94_PROXY} went uncached (none X-Cache: HIT) and ${reason} rose ${before}->${after} (responses: ${log})"
    fi
}
T94_V=("" "" "" "" "" "")
T94_IDS=(T94a T94b T94c T94d T94e)
T94_CTL_HIT=no
T94_WHY="$(dv_origin_bucket_absent "${MINIO_PORT:-}")"
head -c 65536 /dev/urandom > "$T94_SRC"
T94_SHA="$(sha256sum "$T94_SRC" | cut -c1-64)"
T94_MKEYS=()
if [[ -n "$T94_WHY" ]]; then
    for i in 0 1 2 3 4; do T94_V[i]="notrun|${T94_IDS[i]}: PRECONDITION MISSING, ${T94_WHY}"; done
else
    T94_SEED_OK=yes
    for t94_n in sdk.bin xcorr.bin hdr.bin "a+b.bin" d/dot.bin; do
        t94_k="$(dv_key "t94/${t94_n}")"
        minio_aws_direct "$MINIO_PORT" s3 cp "$T94_SRC" "s3://${MINIO_BUCKET}/${t94_k}" --quiet > /dev/null 2>&1 || T94_SEED_OK="no (${t94_n})"
        T94_MKEYS+=("$t94_k")
    done
    T94_MP="/${MINIO_BUCKET}/$(dv_scope "$(dv_key t94)")"
    if [[ "$T94_SEED_OK" != yes ]]; then
        for i in 0 1 2 3 4; do T94_V[i]="apparatus|${T94_IDS[i]}: APPARATUS, the direct seed of the origin's objects failed: ${T94_SEED_OK}; the verdict is UNKNOWN"; done
    else
        # ── T94a: the control ──
        t94_log=""; t94_hit=""
        for (( t94_i = 1; t94_i <= 10; t94_i++ )); do
            read -r t94_st t94_xc t94_sha _ t94_tgt _ <<< "$(t94_m "${T94_MP}/sdk.bin" - "${T94_SDK[@]}")"
            t94_log+="${t94_log:+, }#${t94_i} ${t94_st}/x-cache:${t94_xc}"
            if [[ "$t94_st" == 200 && "$t94_xc" == HIT && "$t94_sha" == "$T94_SHA" ]]; then t94_hit="$t94_i"; break; fi
            sleep 1
        done
        if [[ -n "$t94_hit" ]]; then
            T94_CTL_HIT=yes
            T94_V[0]="pass|T94a: control, SDK-header GET #${t94_hit} of the origin's object through ${T94_PROXY} was a 200 with X-Cache: HIT and its bytes (responses: ${t94_log})"
        else
            T94_V[0]="fail|T94a: control, no SDK-header GET of the origin's object through ${T94_PROXY} was a HIT within 10 GETs, so reads carrying only SDK headers are not cached (responses: ${t94_log})"
        fi
        T94_N=$(( ${t94_hit:-3} + 2 ))
        T94_V[1]="$(t94_bypass T94b unrecognised_query "$T94_N" "?x-corr=${T94_TAG}-" - "${T94_MP}/xcorr.bin" "x-corr=${T94_TAG}-@")"
        T94_V[2]="$(t94_bypass T94c nonstandard_header "$T94_N" "/hdr.bin" - "${T94_MP}/hdr.bin" - "${T94_SDK[@]}" "x-dv-note: ${T94_TAG}")"
        T94_V[3]="$(t94_bypass T94d uncacheable_path_spelling "$T94_N" "/a+b.bin" "$T94_SHA" "${T94_MP}/a+b.bin" - "sign-path=${T94_MP}/a%2Bb.bin")"
        T94_V[4]="$(t94_bypass T94e uncacheable_path_spelling "$T94_N" "/d/./dot.bin" - "${T94_MP}/d/./dot.bin" -)"
    fi
fi
# ── T94f: a literal + to Amazon S3 ──
T94_SKEY="$(dv_key "t94/a b.bin")"
T94_SP="/${BUCKET}/$(dv_scope "$(dv_key t94)")"
if ! HTTP_PROXY= HTTPS_PROXY= NO_PROXY="*" aws s3api put-object --bucket "$BUCKET" --key "$(dv_scope "$T94_SKEY")" --body "$T94_SRC" \
        --endpoint-url "$DV_DIRECT_EP" --region "$DV_S3_REGION" --no-cli-pager > /dev/null 2>&1; then
    T94_V[5]="apparatus|T94f: APPARATUS, the direct seed PUT of '${T94_SKEY}' to ${DV_DIRECT_EP} failed; the verdict is UNKNOWN"
else
    t94_b=$(t94_reason uncacheable_path_spelling); t94_log=""; t94_hit=""; t94_shape=""
    if t94_num "$t94_b"; then
        for (( t94_i = 1; t94_i <= 10; t94_i++ )); do
            read -r t94_st t94_xc t94_sha _ t94_tgt _ <<< "$(t94_s "${T94_SP}/a+b.bin" - "sign-path=${T94_SP}/a%20b.bin")"
            t94_log+="${t94_log:+, }#${t94_i} ${t94_st}/x-cache:${t94_xc}"
            [[ "$t94_tgt" == *"/a+b.bin" ]] || { t94_shape="GET #${t94_i} was sent as '${t94_tgt}', without the raw +"; break; }
            if [[ "$t94_st" == 200 && "$t94_xc" == HIT && "$t94_sha" == "$T94_SHA" ]]; then t94_hit="$t94_i"; break; fi
            sleep 1
        done
    fi
    t94_a=$(t94_reason uncacheable_path_spelling)
    if ! t94_num "$t94_b" || ! t94_num "$t94_a"; then
        T94_V[5]="apparatus|T94f: APPARATUS, uncacheable_path_spelling on ${T94_PROXY} read '${t94_b}' before and '${t94_a}' after; the verdict is UNKNOWN. CAUSE: $(metrics_cause "${T94_PROXY}" cache cache_bypasses_by_reason)"
    elif [[ -n "$t94_shape" ]]; then
        T94_V[5]="apparatus|T94f: APPARATUS, ${t94_shape}; the verdict is UNKNOWN (responses: ${t94_log})"
    elif (( t94_a > t94_b )); then
        T94_V[5]="fail|T94f: uncacheable_path_spelling on ${T94_PROXY} rose ${t94_b}->${t94_a} while GETs with a literal + went to Amazon S3, which reads + as a space, so they were sent uncached (responses: ${t94_log})"
    elif [[ -z "$t94_hit" ]]; then
        T94_V[5]="fail|T94f: no GET with a literal + to Amazon S3 through ${T94_PROXY} was a 200 HIT with the object's bytes within 10 GETs (responses: ${t94_log})"
    else
        T94_V[5]="pass|T94f: GET #${t94_hit} with a literal + to Amazon S3 through ${T94_PROXY} was a 200 HIT with the bytes of the key S3 reads (a space), and uncacheable_path_spelling stayed ${t94_b} (responses: ${t94_log})"
    fi
fi
for t94_v in "${T94_V[@]}"; do
    case "${t94_v%%|*}" in
        pass)      pass "${t94_v#*|}" ;;
        fail)      fail "${t94_v#*|}" ;;
        apparatus) apparatus "${t94_v#*|}" ;;
        *)         notrun "${t94_v#*|}" ;;
    esac
done
for t94_k in "${T94_MKEYS[@]}"; do
    minio_aws_direct "$MINIO_PORT" s3 rm "s3://${MINIO_BUCKET}/$(dv_scope "$t94_k")" --quiet > /dev/null 2>&1 \
        || echo "  T94 teardown: WARNING the direct removal of s3://${MINIO_BUCKET}/$(dv_scope "$t94_k") failed"
done
rm -f "$T94_SRC"
# <<< GROUP T94
