# DV_GROUP=T74 DV_ORDER=0690 DV_LINES=3 DV_PLACEMENT=core (header written by split.py)
DV_GROUP=T74
DV_ORDER=0690
DV_LINES=3
# >>> GROUP T74 (selectable alone: DV_ONLY_GROUP=T74; the selector near the top extracts exactly this block)
# ── T74: SelectObjectContent is refused with 501 NotImplemented, and other POSTs still work ──
echo ""
echo "T74: SelectObjectContent is refused with 501 NotImplemented; a control POST still succeeds"
echo "  GROUP_START_EPOCH T74 $(date +%s)"
# PREDICATE. handle_request routes `Method::POST if Self::is_select_object_content(&uri)` (src/http_proxy.rs:2504;
#   is_select_object_content, src/http_proxy.rs:7523, matches the `select` query parameter) to build_error_response with
#   StatusCode::NOT_IMPLEMENTED and the code "NotImplemented" (src/http_proxy.rs:2506-2508), before any cache or origin work. 3.0.1 has no
#   such arm: the request is forwarded. A signed `aws s3api select-object-content` through the pinned proxy (minio_aws pins HTTP_PROXY to
#   MINIO_PROXY) must fail with (NotImplemented) in stderr, and the proxy's access log must hold a record for it with status 501
#   (logical field 9) and a request URI (field 8) naming select. The control, create-multipart-upload then abort-multipart-upload on a
#   run-unique key, is a POST that must still pass (the arm matches only the `select` query parameter, src/http_proxy.rs:7523).
# FIXED LINE COUNT: three (T74a-T74c) in every state.
# RUN ALONE: DV_ONLY_GROUP=T74 bash deployment-verification.sh
T74_PROXY="${T74_PROXY:-${MINIO_PROXY}}"
T74_ACCESS_DIR="${T74_ACCESS_DIR:-${DV_ACCESS_LOG_DIR}}"
t74_nudge() {
    local fd
    { exec {fd}<>"/dev/tcp/${T74_PROXY}/${DV_PROXY_PORT}"; } 2>/dev/null || return 0
    printf 'GET /%s/%s/t74-nudge HTTP/1.1\r\nHost: %s\r\nConnection: close\r\n\r\n' "$BUCKET" "$RUN_ID" "$DV_ENDPOINT_HOST" >&${fd} 2>/dev/null
    timeout 10 head -n1 <&${fd} >/dev/null 2>&1
    exec {fd}>&-
}
T74_KEY="$(dv_key t74/sel.csv)"
T74_MPU_KEY="$(dv_key t74/mpu.bin)"
# Precondition: a HEAD of origins.s3_compatible_bucket DIRECT to the plaintext server (lib/env.sh), not through the proxy.
T74_WHY="$(dv_origin_bucket_absent "${MINIO_PORT}")"
if [[ -n "$T74_WHY" ]]; then
    notrun "T74a: PRECONDITION MISSING: ${T74_WHY}"
    notrun "T74b: PRECONDITION MISSING: ${T74_WHY}"
    notrun "T74c: PRECONDITION MISSING: ${T74_WHY}"
else
T74_UP=$(AWS_MAX_ATTEMPTS=1 minio_aws "${MINIO_PORT}" s3api create-multipart-upload --bucket "$MINIO_BUCKET" --key "$T74_MPU_KEY" \
    --query UploadId --output text --no-cli-pager 2>&1) && T74_UP_RC=0 || T74_UP_RC=$?
T74_AB_RC=1
if (( T74_UP_RC == 0 )) && [[ -n "$T74_UP" && "$T74_UP" != "None" ]]; then
    AWS_MAX_ATTEMPTS=1 minio_aws "${MINIO_PORT}" s3api abort-multipart-upload --bucket "$MINIO_BUCKET" --key "$T74_MPU_KEY" \
        --upload-id "$T74_UP" --no-cli-pager >/dev/null 2>&1 && T74_AB_RC=0 || T74_AB_RC=$?
fi
if (( T74_UP_RC == 0 && T74_AB_RC == 0 )); then
    T74_CTL=yes
    pass "T74a: control: create-multipart-upload and abort-multipart-upload (POST and DELETE without the select parameter) succeed through ${T74_PROXY}:${DV_PROXY_PORT} (src/http_proxy.rs:7523 matches only select)"
else
    T74_CTL=no
    apparatus "T74a: control: create-multipart-upload exited ${T74_UP_RC} and abort exited ${T74_AB_RC} through ${T74_PROXY}:${DV_PROXY_PORT} (${T74_UP:0:200}); the product verdict for T74 is UNKNOWN"
fi
if [[ "$T74_CTL" != "yes" ]]; then
    apparatus "T74b: T74a control failed; the product verdict is UNKNOWN"
    apparatus "T74c: T74a control failed; the product verdict is UNKNOWN"
else
    T74_SEL_ERR=$(AWS_MAX_ATTEMPTS=1 minio_aws "${MINIO_PORT}" s3api select-object-content --bucket "$MINIO_BUCKET" --key "$T74_KEY" \
        --expression "select * from s3object" --expression-type SQL \
        --input-serialization '{"CSV":{}}' --output-serialization '{"CSV":{}}' \
        --cli-read-timeout 30 --cli-connect-timeout 10 --no-cli-pager "${WORKDIR}/t74-select.out" 2>&1) && T74_SEL_RC=0 || T74_SEL_RC=$?
    if (( T74_SEL_RC != 0 )) && [[ "$T74_SEL_ERR" == *"(NotImplemented)"* && "$T74_SEL_ERR" == *"SelectObjectContent is not supported through this proxy"* ]]; then
        pass "T74b: select-object-content is refused with NotImplemented (src/http_proxy.rs:2504-2508) [${T74_SEL_ERR:0:160}]"
    else
        fail "T74b: select-object-content was NOT refused with the proxy's own NotImplemented (needs both '(NotImplemented)' and 'SelectObjectContent is not supported through this proxy', so an origin's 501 cannot pass): exit ${T74_SEL_RC}, stderr: ${T74_SEL_ERR:0:300} (src/http_proxy.rs:2504 should answer 501)"
    fi
    T74_REC=""
    for t74_i in $(seq 1 60); do
        T74_REC=$(grep -rhF "${RUN_ID}/t74/sel.csv" "$T74_ACCESS_DIR" 2>/dev/null | python3 -c "
import re, sys
for line in sys.stdin:
    f = re.findall(r'\[[^\]]*\]|\"(?:\\\\.|[^\"\\\\])*\"|\S+', line)
    if len(f) >= 9 and 'select' in f[7]:
        print(f[8]); break
" 2>/dev/null)
        [[ -n "$T74_REC" ]] && break
        (( t74_i % 7 == 0 )) && t74_nudge
        sleep 1
    done
    if [[ "$T74_REC" == "501" ]]; then
        pass "T74c: the access log holds a 501 record (logical field 9) for the select request (src/http_proxy.rs:2504)"
    elif [[ -z "$T74_REC" ]]; then
        fail "T74c: NO501RECORD: no access-log record for ${T74_KEY} naming select appeared within 60 s under ${T74_ACCESS_DIR}"
    else
        fail "T74c: the access-log record for the select request has status '${T74_REC}', not 501 (src/http_proxy.rs:2504)"
    fi
fi
fi
rm -f "${WORKDIR}/t74-select.out"
# <<< GROUP T74
