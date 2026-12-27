# DV_GROUP=T90 DV_ORDER=0840 DV_LINES=5 DV_PLACEMENT=core
DV_GROUP=T90
DV_ORDER=0840
DV_LINES=5
DV_NEEDS=boto3
# >>> GROUP T90 (selectable alone: DV_ONLY_GROUP=T90)
# ── T90: a GET whose query adds a client's own x- name is answered from the cache like the plain GET ──
echo ""
echo "T90: a GET carrying a client's own x- query parameter reads and fills the cache; S3 and the S3-compatible origin answer it as they answer the plain GET"
echo "  GROUP_START_EPOCH T90 $(date +%s)"
# PREMISE. S3 ignores query parameters whose names begin with x- (its server access log documentation, custom access log
#   information), so a client may add one, x-corr=<id> here, to find its own request in S3's log. S3 reserves x-amz-.
# PREDICATE. A GET or HEAD whose query carries a name outside the proxy's object-read list is forwarded uncached and counted
#   in cache.cache_bypasses_by_reason.unrecognised_query (should_bypass_cache, its UnrecognisedQuery arm, and the bypass
#   branch of the GET/HEAD path in src/http_proxy.rs, which counts it on a spawned task, so every read of the counter is
#   polled). A release that serves the x- family from the cache answers such a GET from the entry of the plain key and
#   counts no bypass. A bypassed GET never carries X-Cache; a response served from the cache always carries X-Cache: HIT.
#   The counter is per-instance, so every proxied request is pinned to T90_PROXY.
# LINES.
#   T90a: GETs of one key seeded direct to S3 (so no write-through entry exists), each with a fresh x-corr value, through the
#     pinned proxy, up to 15, 1 s apart, until a response carries X-Cache: HIT; after each one unrecognised_query is polled
#     for up to 5 s. PASS: a 200 with X-Cache: HIT and the fixture's bytes, the counter never rose, and T90b saw it rise.
#     FAIL: the counter rose after one of them (the proxy bypassed an x- name). APPARATUS: no response carried
#     X-Cache: HIT and the counter did not rise (the fill was not observed); or the counter could not be read; or T90b did
#     not see the counter rise, so its not rising here proves nothing.
#   T90b: CONTROL. A GET of the same key with x-amz-corr, a name in the reserved family, carries no X-Cache and raises
#     unrecognised_query within 10 s. Expected PASS on every release.
#   T90c, T90d: S3, direct (not through any proxy): GET (T90c) and HEAD (T90d) of T90a's key, plain (P1), with x-corr (X),
#     plain (P2), compared by lib/sigreq.py's compare: headers by lowercased name; Date, and any header whose value
#     differs between P1 and P2, are per-response and listed, not compared. FAIL when X's status or (GET) body SHA-256
#     differs from P1's, a header equal in P1 and P2 is missing from X or has another value there, or X carries a header
#     neither plain response has; each such header is named. APPARATUS when the plain responses are not one 200 of one
#     object, or X was sent without the parameter.
#   T90e: the same three GETs, direct to the S3-compatible origin (origins.s3_compatible_endpoint) with its credentials,
#     path style, on an object seeded and removed there with the AWS CLI direct. NOT-RUN with the reason
#     dv_origin_bucket_absent gives. A FAIL means that origin varies its answer by a parameter S3 documents as ignored.
# RED SIDE: on a release that forwards the x- family uncached, T90a FAILs on the first x-corr GET (the counter rises by 1).
#   T90b to T90e send nothing that release treats differently from the one after it, so they pass on both.
# WHAT WOULD MAKE A LINE PASS FOR THE WRONG REASON. T90a: a GET that lost its parameter is a plain GET, which hits on any
#   release, so each response is accepted only when the request-target sent carries x-corr=<that GET's value> (read back
#   from the request, not assumed); and a counter that cannot move reads "never rose", so the PASS needs T90b's rise.
#   T90c-T90e: three error answers compare equal, so P1 must be a 200, and P2 must match P1.
# FIXED LINE COUNT: five (T90a-T90e) in every state. TEARDOWN: the S3 key is in the run scope, which the run purges; the
#   S3-compatible origin's object is removed direct at the end of the group.
# RUN ALONE: DV_ONLY_GROUP=T90
T90_PROXY="${T90_PROXY:-${DV_P1}}"
T90_KEY="$(dv_key t90/xcorr.bin)"
T90_MKEY="$(dv_key t90/s3compat-xcorr.bin)"
T90_TAG="${RUN_ID//[^A-Za-z0-9]/-}"
T90_VIA="$(dv_hostport "$T90_PROXY" "$DV_PROXY_PORT")"
T90_SIG="${DV_ROOT}/lib/sigreq.py"
T90_SRC="${WORKDIR}/t90-src.bin"
# t90_uq: cache.cache_bypasses_by_reason['unrecognised_query'] on the pinned proxy. 0 when the map is published without that
#   reason (the map lists only reasons recorded); UNREADABLE when /metrics or the map itself cannot be read.
t90_uq() {
    metric_sentinel "$(curl -s --connect-timeout 2 --max-time 10 "$(dv_metrics_url "${T90_PROXY}")" 2>/dev/null | python3 -c '
import json, sys
try:
    m = json.load(sys.stdin)["cache"]["cache_bypasses_by_reason"]
    print(int(m.get("unrecognised_query", 0)))
except Exception:
    print("UNREADABLE")
' 2>/dev/null || echo UNREADABLE)"
}
t90_num() { [[ "$1" =~ ^[0-9]+$ ]]; }
# t90_rise_wait BEFORE SECS: poll the counter once a second for up to SECS until it exceeds BEFORE; prints the last reading.
t90_rise_wait() {
    local before="$1" secs="$2" now i
    t90_num "$before" || { echo UNREADABLE; return 0; }
    now=$(t90_uq)
    for (( i = 0; i < secs; i++ )); do
        if t90_num "$now" && (( now > before )); then break; fi
        sleep 1
        now=$(t90_uq)
    done
    echo "$now"
}
# t90_req METHOD VIA KEY QUERY: one signed path-style request for KEY in the suite bucket; prints sigreq.py's req line.
t90_req() {
    HTTP_PROXY= HTTPS_PROXY= NO_PROXY="*" python3 "$T90_SIG" req "$1" "$2" "$ENDPOINT" "$DV_S3_REGION" \
        "/${BUCKET}/$(dv_scope "$3")" "$4" 2>/dev/null || echo "ERR - - 0 - sigreq.py exited non-zero"
}
T90_V_A=""; T90_V_B=""; T90_V_C=""; T90_V_D=""; T90_V_E=""
T90_SEEDED=no
head -c 262144 /dev/urandom > "$T90_SRC"
T90_SRC_SHA="$(sha256sum "$T90_SRC" | cut -c1-64)"
if HTTP_PROXY= HTTPS_PROXY= NO_PROXY="*" aws s3api put-object --bucket "$BUCKET" --key "$T90_KEY" --body "$T90_SRC" \
        --endpoint-url "$DV_DIRECT_EP" --region "$DV_S3_REGION" --no-cli-pager > /dev/null 2>&1; then
    T90_SEEDED=yes
fi
if [[ "$T90_SEEDED" != yes ]]; then
    T90_V_A="apparatus|T90a: APPARATUS, the direct seed PUT of ${T90_KEY} to ${DV_DIRECT_EP} failed, so no GET was sent; the verdict is UNKNOWN"
    T90_V_B="apparatus|T90b: APPARATUS, not run: the direct seed PUT failed (see T90a)"
    T90_V_C="apparatus|T90c: APPARATUS, not run: the direct seed PUT failed (see T90a)"
    T90_V_D="apparatus|T90d: APPARATUS, not run: the direct seed PUT failed (see T90a)"
else
    # ── Step 1: x-corr GETs through the pinned proxy ──
    T90_UQ0=$(t90_uq)
    T90_A_HIT=""; T90_A_ROSE=""; T90_A_LOG=""; T90_A_SHAPE=""; T90_A_RISE=""
    if t90_num "$T90_UQ0"; then
        t90_before="$T90_UQ0"
        for t90_i in $(seq 1 15); do
            t90_q="x-corr=${T90_TAG}-${t90_i}"
            read -r t90_st t90_xc t90_sha t90_n t90_tgt _ <<< "$(t90_req GET "$T90_VIA" "$T90_KEY" "$t90_q")"
            t90_after=$(t90_rise_wait "$t90_before" 5)
            T90_A_LOG+="${T90_A_LOG:+, }#${t90_i} ${t90_st}/x-cache:${t90_xc}/uq ${t90_before}->${t90_after}"
            if [[ "$t90_tgt" != *"?${t90_q}" ]]; then
                T90_A_SHAPE="GET #${t90_i} was sent as '${t90_tgt}', without ${t90_q}"
                break
            fi
            if t90_num "$t90_after" && (( t90_after > t90_before )); then
                T90_A_ROSE="${t90_i}"; T90_A_RISE="${t90_before}->${t90_after}"
                break
            fi
            if [[ "$t90_st" == 200 && "$t90_xc" == HIT && "$t90_sha" == "$T90_SRC_SHA" ]]; then
                T90_A_HIT="${t90_i}"
                break
            fi
            t90_num "$t90_after" && t90_before="$t90_after"
            sleep 1
        done
    fi
    # ── Step 2: the x-amz- control ──
    T90_B0=$(t90_uq)
    read -r t90_st t90_xc t90_sha t90_n t90_tgt _ <<< "$(t90_req GET "$T90_VIA" "$T90_KEY" "x-amz-corr=${T90_TAG}")"
    T90_B1=$(t90_rise_wait "$T90_B0" 10)
    T90_B_OK=no
    if ! t90_num "$T90_B0" || ! t90_num "$T90_B1"; then
        T90_V_B="apparatus|T90b: APPARATUS, unrecognised_query on ${T90_PROXY} read '${T90_B0}' before and '${T90_B1}' after the x-amz-corr GET; the control's verdict is UNKNOWN. CAUSE: $(metrics_cause "${T90_PROXY}" cache cache_bypasses_by_reason)"
    elif [[ "$t90_tgt" != *"?x-amz-corr=${T90_TAG}" ]]; then
        T90_V_B="apparatus|T90b: APPARATUS, the control GET was sent as '${t90_tgt}', without x-amz-corr, so it tests nothing"
    elif (( T90_B1 > T90_B0 )) && [[ "$t90_xc" == "-" ]]; then
        T90_B_OK=yes
        T90_V_B="pass|T90b: control, a GET with x-amz-corr through ${T90_PROXY} (status ${t90_st}) carried no X-Cache and unrecognised_query rose ${T90_B0}->${T90_B1}"
    else
        T90_V_B="fail|T90b: a GET with x-amz-corr through ${T90_PROXY} (status ${t90_st}, X-Cache '${t90_xc}') should be forwarded uncached and counted; unrecognised_query read ${T90_B0}->${T90_B1} within 10 s"
    fi
    # ── T90a's verdict, with the control's ──
    if ! t90_num "$T90_UQ0"; then
        T90_V_A="apparatus|T90a: APPARATUS, unrecognised_query on ${T90_PROXY} could not be read before the first GET ('${T90_UQ0}'), so no GET was sent; the verdict is UNKNOWN. CAUSE: $(metrics_cause "${T90_PROXY}" cache cache_bypasses_by_reason)"
    elif [[ -n "$T90_A_SHAPE" ]]; then
        T90_V_A="apparatus|T90a: APPARATUS, ${T90_A_SHAPE}; the verdict is UNKNOWN (responses: ${T90_A_LOG})"
    elif [[ -n "$T90_A_ROSE" ]]; then
        T90_V_A="fail|T90a: unrecognised_query on ${T90_PROXY} rose ${T90_A_RISE} after GET #${T90_A_ROSE} with x-corr=${T90_TAG}-${T90_A_ROSE}, so the proxy forwarded a GET carrying a client's own x- parameter uncached instead of serving it from the cache (responses: ${T90_A_LOG})"
    elif [[ -z "$T90_A_HIT" ]]; then
        T90_V_A="apparatus|T90a: APPARATUS, no x-corr GET through ${T90_PROXY} was a 200 with X-Cache: HIT and the fixture's bytes, and unrecognised_query did not rise, so the fill was not observed; the verdict is UNKNOWN (responses: ${T90_A_LOG})"
    elif [[ "$T90_B_OK" != yes ]]; then
        T90_V_A="apparatus|T90a: APPARATUS, x-corr GET #${T90_A_HIT} was a hit and unrecognised_query did not rise, but the control T90b did not see the counter rise, so a counter that did not move proves nothing; the verdict is UNKNOWN (responses: ${T90_A_LOG})"
    else
        T90_V_A="pass|T90a: x-corr GET #${T90_A_HIT} through ${T90_PROXY} was a 200 with X-Cache: HIT and the fixture's bytes, and unrecognised_query never rose (responses: ${T90_A_LOG})"
    fi
    # ── Step 3: S3, direct ──
    for t90_m in GET HEAD; do
        t90_out=$(HTTP_PROXY= HTTPS_PROXY= NO_PROXY="*" python3 "$T90_SIG" compare "$t90_m" "$DV_DIRECT_EP" "$DV_S3_REGION" \
            "/${BUCKET}/$(dv_scope "$T90_KEY")" x-corr "${T90_TAG}-s3" 2>/dev/null || echo "PRECOND sigreq.py exited non-zero")
        t90_id=T90c; [[ "$t90_m" == HEAD ]] && t90_id=T90d
        case "${t90_out%% *}" in
            OK)   t90_v="pass|${t90_id}: S3 direct (${DV_DIRECT_EP}) answers ${t90_m} with x-corr as it answers the plain ${t90_m}: ${t90_out#OK }" ;;
            DIFF) t90_v="fail|${t90_id}: S3 direct (${DV_DIRECT_EP}) answers ${t90_m} with x-corr differently from the plain ${t90_m}, a parameter it documents as ignored: ${t90_out#DIFF }" ;;
            *)    t90_v="apparatus|${t90_id}: APPARATUS, the S3 comparison could not be made: ${t90_out#PRECOND }; the verdict is UNKNOWN" ;;
        esac
        if [[ "$t90_id" == T90c ]]; then T90_V_C="$t90_v"; else T90_V_D="$t90_v"; fi
    done
fi
# ── Step 5: the S3-compatible origin, direct ──
T90_WHY="$(dv_origin_bucket_absent "${MINIO_PORT:-}")"
if [[ -n "$T90_WHY" ]]; then
    T90_V_E="notrun|T90e: PRECONDITION MISSING, ${T90_WHY}"
elif ! minio_aws_direct "$MINIO_PORT" s3 cp "$T90_SRC" "s3://${MINIO_BUCKET}/${T90_MKEY}" --quiet > /dev/null 2>&1; then
    T90_V_E="apparatus|T90e: APPARATUS, the direct seed of s3://${MINIO_BUCKET}/${T90_MKEY} on the S3-compatible origin failed; the verdict is UNKNOWN"
else
    t90_mep="http://$(dv_hostport "$MINIO_IP" "$MINIO_PORT")"
    t90_out=$(env -u AWS_SESSION_TOKEN -u AWS_PROFILE AWS_ACCESS_KEY_ID="$MINIO_USER" AWS_SECRET_ACCESS_KEY="$MINIO_PASS" \
        AWS_REGION="$MINIO_REGION" HTTP_PROXY= HTTPS_PROXY= NO_PROXY="*" python3 "$T90_SIG" compare GET "$t90_mep" "$MINIO_REGION" \
        "/${MINIO_BUCKET}/$(dv_scope "$T90_MKEY")" x-corr "${T90_TAG}-s3compat" 2>/dev/null || echo "PRECOND sigreq.py exited non-zero")
    case "${t90_out%% *}" in
        OK)   T90_V_E="pass|T90e: the S3-compatible origin (${t90_mep}) answers GET with x-corr as it answers the plain GET: ${t90_out#OK }" ;;
        DIFF) T90_V_E="fail|T90e: the S3-compatible origin (${t90_mep}) answers GET with x-corr differently from the plain GET, a parameter S3 documents as ignored, so a cache answering both from one entry could serve that origin's clients a response it would not have sent: ${t90_out#DIFF }" ;;
        *)    T90_V_E="apparatus|T90e: APPARATUS, the S3-compatible origin's comparison could not be made: ${t90_out#PRECOND }; the verdict is UNKNOWN" ;;
    esac
    minio_aws_direct "$MINIO_PORT" s3 rm "s3://${MINIO_BUCKET}/${T90_MKEY}" --quiet > /dev/null 2>&1 \
        || echo "  T90 teardown: WARNING the direct removal of s3://${MINIO_BUCKET}/${T90_MKEY} failed"
fi
for t90_v in "$T90_V_A" "$T90_V_B" "$T90_V_C" "$T90_V_D" "$T90_V_E"; do
    case "${t90_v%%|*}" in
        pass)      pass "${t90_v#*|}" ;;
        fail)      fail "${t90_v#*|}" ;;
        apparatus) apparatus "${t90_v#*|}" ;;
        *)         notrun "${t90_v#*|}" ;;
    esac
done
rm -f "$T90_SRC"
# <<< GROUP T90
