# DV_GROUP=T73 DV_ORDER=0680 DV_LINES=10 DV_PLACEMENT=core (header written by split.py)
DV_GROUP=T73
DV_ORDER=0680
DV_LINES=10
# >>> GROUP T73 (selectable alone: DV_ONLY_GROUP=T73; the selector near the top extracts exactly this block)
# ── T73: a streamed write to an origin that never answers ends in a 504 at the configured bound ──
echo ""
echo "T73: stalled upstream write ends in 504 within connection_pool.upstream_write_idle_timeout"
echo "  GROUP_START_EPOCH T73 $(date +%s)"
# PREDICATE. A signed PutObject through the pinned proxy (minio_aws, forward-proxy mode) reaches forward_signed_request_streaming
#   (src/signed_request_proxy.rs:785, entered from handle_signed_put, src/signed_put_handler.rs:1273). Before 3.0.2 that function has NO
#   idle bound (the connect has one, connect_upstream_with_retry :167); 3.0.2 adds upstream_write_idle_timeout (T) around the head
#   wait and the response-body wait and maps a timeout before any response byte to GATEWAY_TIMEOUT (the GET-path mapping is
#   src/http_proxy.rs:15316). Listener t73-blackhole on the origin :9101 (a fixture script on the origin host): /t73/head/ never
#   answers; /t73/body/ sends a 200 head with Transfer-Encoding: chunked, then nothing; any other path answers 200 at once.
#   T = the deployed upstream_write_idle_timeout (120 s fallback); the client waits T+60 s and makes ONE attempt.
# T73c/T73d match GatewayTimeout, (504) or Gateway Timeout only, never a bare 504: the stderr carries RUN_ID, which holds the epoch.
# T73c-T73e on the unfixed binary: the proxy never answers, the client times out at T+60 s with no status and no 504 is logged.
# T73h-T73j (3.0.8): the body stall for the three operations 3.0.8 passes through after the head (CopyObject,
#   UploadPartCopy, CompleteMultipartUpload; src/signed_request_proxy.rs). The stalled origin's 200 head now
#   reaches the client at once and the idle bound T ends the body: an abort after the head, not a 504. Each arm reads the status the
#   client received from botocore's own debug line (urllib3 '"PUT|POST <path>" <status>'), its exit status and its elapsed time.
#   PASS ABORTAFTERHEAD: status 200, a non-zero exit, elapsed inside [T-1, T+15] s. FAIL HEADHELD: status 504 (3.0.7 and earlier buffer
#   the response, so the bound fires before any byte reaches the client). Any other outcome FAILs with its figures.
# FIXED LINE COUNT: ten (T73a-T73j) in every state.
# RUN ALONE: DV_ONLY_GROUP=T73 bash deployment-verification.sh
T73_CONFIG="${T73_CONFIG:-${DV_FLEET_CONFIG}}"
T73_AUTH="${DV_ORIGINS_SILENT_ENDPOINT}"; T73_HOST="${T73_AUTH%:*}"; T73_PORT="${T73_AUTH##*:}"
T73_PROXY="${T73_PROXY:-${MINIO_PROXY}}"
T73_ACCESS_DIR="${T73_ACCESS_DIR:-${DV_ACCESS_LOG_DIR}}"
T73_BODY="${WORKDIR}/t73-body.bin"
head -c 1048576 /dev/zero > "$T73_BODY"
T73_T=$(grep -E '^[[:space:]]*upstream_write_idle_timeout:' "$T73_CONFIG" 2>/dev/null | head -1 \
    | sed -E 's/^[^:]*:[[:space:]]*"?([^" #]*)"?.*/\1/')
[[ "$T73_T" =~ ^[0-9]+s?$ ]] || T73_T=120s
T73_T="${T73_T%s}"
t73_put() {
    # t73_put KEY: one PutObject attempt of 1 MiB; sets T73_RC, T73_MS (elapsed) and T73_ERR (stderr).
    local t0 t1
    t0=$(date +%s%N)
    # run-scope: origins.silent_endpoint stores nothing; bucket t73 and the head/ or body/ key prefix select the listener's stall, so the key is the fixture
    T73_ERR=$(AWS_MAX_ATTEMPTS=1 minio_aws "$T73_AUTH" s3api put-object --bucket t73 --key "$1" --body "$T73_BODY" \
        --cli-read-timeout $((T73_T + 60)) --cli-connect-timeout 10 --no-cli-pager 2>&1) && T73_RC=0 || T73_RC=$?
    t1=$(date +%s%N)
    T73_MS=$(( (t1 - t0) / 1000000 ))
}
t73_nudge() {
    # A harmless raw GET to the pinned proxy: a buffered access-log record is written when a later request arrives (see T72).
    local fd
    { exec {fd}<>"/dev/tcp/${T73_PROXY}/${DV_PROXY_PORT}"; } 2>/dev/null || return 0
    printf 'GET /%s/%s/t73-nudge HTTP/1.1\r\nHost: %s\r\nConnection: close\r\n\r\n' "$BUCKET" "$RUN_ID" "$DV_ENDPOINT_HOST" >&${fd} 2>/dev/null
    timeout 10 head -n1 <&${fd} >/dev/null 2>&1
    exec {fd}>&-
}
t73_permits() {
    metric_sentinel "$(curl -sf --connect-timeout 2 --max-time 10 "$(dv_metrics_url "${T73_PROXY}")" 2>/dev/null \
        | python3 -c "
import sys, json
try:
    print(json.load(sys.stdin)['request_metrics']['permits_held'])
except Exception:
    print('UNREADABLE')
" 2>/dev/null || echo UNREADABLE)"
}
T73_PRE_MSG="$(dv_minio_creds_missing)"
if [[ -n "$T73_PRE_MSG" ]]; then
    :  # no origin credentials: the precondition message names the unset variables
elif ! timeout 3 bash -c "exec 3<>/dev/tcp/${T73_HOST}/${T73_PORT}" 2>/dev/null; then
    T73_PRE_MSG="the listener ${T73_HOST}:${T73_PORT} does not answer a TCP connect (is t73-blackhole active on the S3-compatible origin?)"
elif ! grep -qF "\"${T73_HOST}:${T73_PORT}\"" "$T73_CONFIG" 2>/dev/null; then
    T73_PRE_MSG="no upstream_overrides entry for ${T73_HOST}:${T73_PORT} in ${T73_CONFIG}"
elif grep -qE '^[[:space:]]*connect_allowlist:' "$T73_CONFIG" 2>/dev/null; then
    T73_PRE_MSG="${T73_CONFIG} sets connect_allowlist, which would refuse the private origin"
fi
if [[ -n "$T73_PRE_MSG" ]]; then
    notrun "T73a: PRECONDITION MISSING: ${T73_PRE_MSG}"
    for t73_id in T73b T73c T73d T73e T73f T73g T73h T73i T73j; do notrun "${t73_id}: skipped, T73a precondition missing"; done
else
    pass "T73a: precondition: listener ${T73_HOST}:${T73_PORT} answers, the override entry is deployed, no connect_allowlist; T=${T73_T}s (client read timeout $((T73_T + 60))s)"
    T73_LO=$(( (T73_T - 1) * 1000 )); T73_HI=$(( (T73_T + 15) * 1000 ))
    # T73b: control. The route works, so red and green are about the stall.
    t73_put "ok/${RUN_ID}"
    if (( T73_RC == 0 && T73_MS < 10000 )); then
        pass "T73b: control: a PutObject to the answering path succeeds in ${T73_MS} ms"
    else
        fail "T73b: control: a PutObject to the answering path exited ${T73_RC} after ${T73_MS} ms (want 0 within 10000 ms): ${T73_ERR:0:300}"
    fi
    T73_PERMITS_BEFORE=$(t73_permits)
    t73_put "head/${RUN_ID}"
    T73C_RC=$T73_RC; T73C_MS=$T73_MS; T73C_ERR="$T73_ERR"
    t73_put "body/${RUN_ID}"
    T73D_RC=$T73_RC; T73D_MS=$T73_MS; T73D_ERR="$T73_ERR"
    # T73c / T73d: the status is 504 and the elapsed time brackets T: the lower bound proves the configured bound fired.
    for t73_pair in "T73c:head:${T73C_RC}:${T73C_MS}:${T73C_ERR}" "T73d:body:${T73D_RC}:${T73D_MS}:${T73D_ERR}"; do
        IFS=: read -r t73_id t73_kind t73_rc t73_ms t73_err <<< "$t73_pair"
        t73_err="${T73C_ERR}"; [[ "$t73_id" == "T73d" ]] && t73_err="$T73D_ERR"
        if (( t73_rc != 0 )) && [[ "$t73_err" == *GatewayTimeout* || "$t73_err" == *"(504)"* || "$t73_err" == *"Gateway Timeout"* ]]; then
            if (( t73_ms >= T73_LO && t73_ms <= T73_HI )); then
                pass "${t73_id}: ${t73_kind} stall ended in 504 after ${t73_ms} ms, inside [$((T73_T - 1)), $((T73_T + 15))] s (upstream_write_idle_timeout fired)"
            else
                fail "${t73_id}: ${t73_kind} stall ended in 504 after ${t73_ms} ms, OUTSIDE [$((T73_T - 1)), $((T73_T + 15))] s; the configured bound did not fire when expected"
            fi
        else
            fail "${t73_id}: ${t73_kind} stall NO504: did not end in a 504: exit ${t73_rc} after ${t73_ms} ms (client read timeout $((T73_T + 60)) s), stderr: ${t73_err:0:200}"
        fi
    done
    # T73e: the access log has a 504 record for both keys (flushed every few seconds: poll, T46b pattern).
    T73E_HEAD=""; T73E_BODY=""
    for t73_i in $(seq 1 60); do
        T73E_HEAD=$(grep -rhF "t73/head/${RUN_ID}" "$T73_ACCESS_DIR" 2>/dev/null | python3 -c "
import re, sys
for line in sys.stdin:
    f = re.findall(r'\[[^\]]*\]|\"(?:\\\\.|[^\"\\\\])*\"|\S+', line)
    if len(f) >= 9 and f[8] == '504':
        print(f[8]); break
" 2>/dev/null)
        T73E_BODY=$(grep -rhF "t73/body/${RUN_ID}" "$T73_ACCESS_DIR" 2>/dev/null | python3 -c "
import re, sys
for line in sys.stdin:
    f = re.findall(r'\[[^\]]*\]|\"(?:\\\\.|[^\"\\\\])*\"|\S+', line)
    if len(f) >= 9 and f[8] == '504':
        print(f[8]); break
" 2>/dev/null)
        [[ -n "$T73E_HEAD" && -n "$T73E_BODY" ]] && break
        (( t73_i % 7 == 0 )) && t73_nudge
        sleep 1
    done
    if [[ -n "$T73E_HEAD" && -n "$T73E_BODY" ]]; then
        pass "T73e: the access log holds an HTTP 504 record for both the head-stall and the body-stall key (logical field 9)"
    else
        fail "T73e: NO504RECORD: no 504 access-log record within 60 s (head key: '${T73E_HEAD:-none}', body key: '${T73E_BODY:-none}'); the proxy logged no timeout for the stalled write"
    fi
    # T73f: nothing cached for the stalled keys (a guard for the green side).
    T73_META_DIR="${CACHE_DIR}/metadata/t73"
    if [[ -n "$(dv_cache_volume_why)" ]]; then
        notrun "T73f: $(dv_cache_volume_why), so the absence of a .meta for the stalled keys cannot be checked"
    elif [[ ! -d "${CACHE_DIR}/metadata" ]]; then
        apparatus "T73f: ${CACHE_DIR}/metadata is not readable from this client; the product verdict is UNKNOWN"
    else
        T73F_N=$(find "$T73_META_DIR" -name '*.meta' 2>/dev/null | grep -F "$RUN_ID" | grep -cE 'head|body' || true)
        if [[ "$T73F_N" == "0" ]]; then
            pass "T73f: no .meta exists for the stalled head/ or body/ key of this run"
        else
            fail "T73f: ${T73F_N} .meta file(s) exist for the stalled keys under ${T73_META_DIR}; a failed write must cache nothing"
        fi
    fi
    # T73g: control. permits_held is back to its pre-group value within 5 s of T73d (whether hyper drops the service future on a client
    #   disconnect is unresolved, so this is a control, not a discriminator).
    T73G_NOW="$T73_PERMITS_BEFORE"
    if [[ "$T73_PERMITS_BEFORE" == "UNREADABLE" ]]; then
        apparatus "T73g: request_metrics.permits_held on ${T73_PROXY} was unreadable before the stall; the product verdict is UNKNOWN"
    else
        for _ in 1 2 3 4 5 6; do
            T73G_NOW=$(t73_permits)
            [[ "$T73G_NOW" == "UNREADABLE" || "$T73G_NOW" -le "$T73_PERMITS_BEFORE" ]] && break
            sleep 1
        done
        if [[ "$T73G_NOW" == "UNREADABLE" ]]; then
            apparatus "T73g: request_metrics.permits_held on ${T73_PROXY} was unreadable after the stall; the product verdict is UNKNOWN"
        elif (( T73G_NOW <= T73_PERMITS_BEFORE )); then
            pass "T73g: control: permits_held on ${T73_PROXY} is back to ${T73G_NOW} (before: ${T73_PERMITS_BEFORE}) within 5 s of the stalled writes"
        else
            fail "T73g: control: permits_held on ${T73_PROXY} is ${T73G_NOW}, above its pre-group value ${T73_PERMITS_BEFORE}, 5 s after the stalled writes; a permit is held by a stalled request"
        fi
    fi
    # T73h-T73j: the body stall for the three passed-through operations (see the banner).
    for t73_op in "T73h:CopyObject:copy" "T73i:UploadPartCopy:upc" "T73j:CompleteMultipartUpload:cmpu"; do
        IFS=: read -r t73_id t73_name t73_kind <<< "$t73_op"
        t73_k="body/${t73_kind}-${RUN_ID}"
        t73_t0=$(date +%s%N)
        case "$t73_kind" in
            # run-scope: origins.silent_endpoint stores nothing; bucket t73 and the head/ or body/ key prefix select the listener's stall, so the key is the fixture
            copy) AWS_MAX_ATTEMPTS=1 minio_aws "$T73_AUTH" s3api copy-object --bucket t73 --key "$t73_k" --copy-source "t73/src-${RUN_ID}" \
                      --cli-read-timeout $((T73_T + 60)) --cli-connect-timeout 10 --debug --no-cli-pager > /dev/null 2> "${WORKDIR}/t73-${t73_kind}.err" && t73_rc=0 || t73_rc=$? ;;
            # run-scope: origins.silent_endpoint stores nothing; bucket t73 and the head/ or body/ key prefix select the listener's stall, so the key is the fixture
            upc) AWS_MAX_ATTEMPTS=1 minio_aws "$T73_AUTH" s3api upload-part-copy --bucket t73 --key "$t73_k" --copy-source "t73/src-${RUN_ID}" \
                      --part-number 1 --upload-id "t73-${RUN_ID}" \
                      --cli-read-timeout $((T73_T + 60)) --cli-connect-timeout 10 --debug --no-cli-pager > /dev/null 2> "${WORKDIR}/t73-${t73_kind}.err" && t73_rc=0 || t73_rc=$? ;;
            # run-scope: origins.silent_endpoint stores nothing; bucket t73 and the head/ or body/ key prefix select the listener's stall, so the key is the fixture
            cmpu) AWS_MAX_ATTEMPTS=1 minio_aws "$T73_AUTH" s3api complete-multipart-upload --bucket t73 --key "$t73_k" --upload-id "t73-${RUN_ID}" \
                      --multipart-upload '{"Parts":[{"ETag":"\"d41d8cd98f00b204e9800998ecf8427e\"","PartNumber":1}]}' \
                      --cli-read-timeout $((T73_T + 60)) --cli-connect-timeout 10 --debug --no-cli-pager > /dev/null 2> "${WORKDIR}/t73-${t73_kind}.err" && t73_rc=0 || t73_rc=$? ;;
        esac
        t73_ms=$(( ($(date +%s%N) - t73_t0) / 1000000 ))
        t73_st=$(grep -oE '"(PUT|POST) [^"]*/t73/body/[^"]*" [0-9]{3}' "${WORKDIR}/t73-${t73_kind}.err" 2>/dev/null | tail -1 | grep -oE '[0-9]{3}$' || true)
        t73_err=$(grep -vE 'DEBUG|^[[:space:]]*$' "${WORKDIR}/t73-${t73_kind}.err" 2>/dev/null | tail -3 | tr '\n' ' ' | head -c 240)
        if [[ "$t73_st" == 200 ]] && (( t73_rc != 0 && t73_ms >= T73_LO && t73_ms <= T73_HI )); then
            pass "${t73_id}: ABORTAFTERHEAD: a ${t73_name} whose origin sent a 200 head and then stalled: the client received the 200 head and the body ended after ${t73_ms} ms, inside [$((T73_T - 1)), $((T73_T + 15))] s (exit ${t73_rc}, no 504)"
        elif [[ "$t73_st" == 504 ]]; then
            fail "${t73_id}: HEADHELD: a ${t73_name} whose origin sent a 200 head and then stalled was answered 504 after ${t73_ms} ms: the proxy held the origin's 200 head until the idle bound fired instead of passing it through (exit ${t73_rc})"
        else
            fail "${t73_id}: a ${t73_name} whose origin sent a 200 head and then stalled: client status '${t73_st:-none}', exit ${t73_rc}, ${t73_ms} ms (want 200, a non-zero exit, inside [$((T73_T - 1)), $((T73_T + 15))] s): ${t73_err}"
        fi
    done
fi
# <<< GROUP T73
