# DV_GROUP=T92 DV_ORDER=0860 DV_LINES=1 DV_PLACEMENT=core
DV_GROUP=T92
DV_ORDER=0860
DV_LINES=1
DV_NEEDS=boto3
# >>> GROUP T92 (selectable alone: DV_ONLY_GROUP=T92)
# ── T92: botocore's default upload over https:// through the TLS listener, an aws-chunked body inside chunked framing ──
echo ""
echo "T92: an https:// PutObject forwarded through the TLS listener (aws-chunked inside Transfer-Encoding: chunked) is stored byte-exact and then served from the cache"
echo "  GROUP_START_EPOCH T92 $(date +%s)"
# PREDICATE. Over an https:// endpoint, botocore puts a PutObject's checksum in a trailer: Transfer-Encoding: chunked,
#   Content-Encoding: aws-chunked, x-amz-content-sha256 STREAMING-UNSIGNED-PAYLOAD-TRAILER, x-amz-decoded-content-length, and no
#   Content-Length. With proxies={'https': 'https://<proxy>:<tls port>'} and proxies_config proxy_use_forwarding_for_https, it
#   sends that request in absolute form (https://s3.<region>.amazonaws.com/...) inside TLS to the TLS listener, which hands it
#   to HttpProxy::handle_request (src/tls_proxy_listener.rs), so it reaches the signed PUT path. hyper removes the outer chunked
#   framing; the upstream leg forwards the signed bytes and re-chunks them (forward_signed_request_streaming,
#   src/signed_request_proxy.rs); the cache branch decodes the inner aws-chunked layer with IncrementalAwsChunkedDecoder
#   (src/aws_chunked_decoder.rs) and writes the object's bytes to the write cache.
# FIXTURE. One random object of 3 MiB + 12345 bytes (four aws-chunked chunks of botocore's 1 MiB), PUT by boto3 direct to S3 over
#   https (the control: S3 accepts the shape) and then, under another key, through the TLS listener of the pinned proxy
#   TLS_PROXY; a before-send hook records both requests' headers. Then the stored object is read direct from S3, and read once
#   through TLS_PROXY (plain HTTP, a presigned GET) after its .meta appears.
# PASS: the proxied PUT had the shape above, S3 answered 200, signed_put.cached_puts_total on TLS_PROXY rose (the request went
#   through the caching pipeline, not a CONNECT tunnel), S3 holds exactly the bytes sent, and the GET through TLS_PROXY is
#   X-Cache: HIT with exactly those bytes.
# FAIL: the proxied PUT was refused (PUTREFUSED), S3 holds other bytes (WRONGSTORED), the GET was not a hit (NOTHIT), or the
#   hit's bytes differ (WRONGBYTES).
# NOT-RUN: tls.enabled is not true, tls.ca_file is unset or unreadable, python3 cannot import boto3, or its urllib3 is older
#   than 1.26 (no https:// proxy support).
# APPARATUS: the direct control failed, the shape was not aws-chunked inside chunked framing (botocore older than 1.36), or
#   cached_puts_total did not move or could not be read.
# WHAT WOULD MAKE IT PASS FOR THE WRONG REASON: a PUT that never carried the shape (an http:// endpoint sends Content-Length and
#   a header checksum), so the shape is asserted from the request botocore sent; a GET served from a read fill of S3's
#   correct bytes rather than from the write cache, so the GET must be the first read after the PUT and a hit.
# RED SIDE: a decoder that alters an object byte writes those bytes to the write cache while S3 stores the right ones: T92a
#   FAIL WRONGBYTES.
# FIXED LINE COUNT: one (T92a) in every state.
T92_WHY=""
if [[ "${DV_TLS_ENABLED:-false}" != true ]]; then
    T92_WHY="tls.enabled is not true in ${DV_CONFIG_PATH}, so the configuration declares no TLS proxy listener"
elif [[ -z "${DV_TLS_CA_FILE:-}" || ! -r "${DV_TLS_CA_FILE}" ]]; then
    T92_WHY="tls.ca_file is not set or not readable ('${DV_TLS_CA_FILE:-}'), so the listener's certificate cannot be verified"
else
    T92_WHY="$(dv_boto3_missing)"
fi
# urllib3 1.26 added HTTPS proxies (and with them forwarding over one); an older urllib3 cannot send this request at all.
if [[ -z "$T92_WHY" ]] && ! T92_U3=$(python3 -c 'import sys, urllib3; v = urllib3.__version__; print(v); sys.exit(0 if tuple(int(x) for x in v.split(".")[:2]) >= (1, 26) else 1)' 2>/dev/null); then
    T92_WHY="python3's urllib3 is ${T92_U3:-unreadable}, older than 1.26, which first sends a request through an https:// proxy (install a newer one for this python3, for example python3 -m pip install --user 'urllib3>=1.26,<1.27'; botocore, which boto3 uses, declares its own urllib3 range: its releases for Python below 3.10 require urllib3 below 1.27, and newer releases also accept 1.26, so this range fits both)"
fi
if [[ -n "$T92_WHY" ]]; then
    notrun "T92a: PRECONDITION MISSING: ${T92_WHY}"
else
    T92_KEY="$(dv_key t92-chunked-tls.bin)"
    T92_CTL="$(dv_key t92-chunked-direct.bin)"
    T92_SRC="${WORKDIR}/t92-src.bin"
    head -c $(( 3 * 1048576 + 12345 )) /dev/urandom > "$T92_SRC"
    T92_SHA=$(sha256sum "$T92_SRC" | cut -c1-64)
    # t92_field JSON FIELD: one field of a chunkput.py line.
    t92_field() { python3 -c 'import json,sys; print(json.loads(sys.argv[1]).get(sys.argv[2], ""))' "$1" "$2" 2>/dev/null; }
    t92_cached_puts() {
        metric_sentinel "$(curl -sf --connect-timeout 2 --max-time 10 "$(dv_metrics_url "$TLS_PROXY")" 2>/dev/null | python3 -c "
import sys, json
try:
    print(int((json.load(sys.stdin).get('signed_put') or {}).get('cached_puts_total', 0)))
except Exception:
    print('UNREADABLE')
" 2>/dev/null || echo UNREADABLE)"
    }
    T92_D=$(HTTP_PROXY= HTTPS_PROXY= NO_PROXY="*" python3 "${DV_ROOT}/lib/chunkput.py" direct "$DV_S3_REGION" "$BUCKET" "$(dv_scope "$T92_CTL")" "$T92_SRC" 2>/dev/null)
    T92_C0=$(t92_cached_puts)
    T92_P=$(HTTP_PROXY= HTTPS_PROXY= NO_PROXY="169.254.169.254" python3 "${DV_ROOT}/lib/chunkput.py" proxy "$DV_S3_REGION" "$BUCKET" "$(dv_scope "$T92_KEY")" "$T92_SRC" \
        "https://$(dv_hostport "$TLS_PROXY" "$TLS_PORT")" "$DV_TLS_CA_FILE" 2>/dev/null)
    T92_C1=$(t92_cached_puts)
    echo "    T92 direct PUT: ${T92_D:-none}"
    echo "    T92 PUT through ${TLS_PROXY}:${TLS_PORT}: ${T92_P:-none}; signed_put.cached_puts_total ${T92_C0} -> ${T92_C1}"
    T92_SHAPE="te=$(t92_field "$T92_P" te) ce=$(t92_field "$T92_P" ce) sha=$(t92_field "$T92_P" sha) dcl=$(t92_field "$T92_P" dcl) cl=$(t92_field "$T92_P" cl) https=$(t92_field "$T92_P" url_https) botocore=$(t92_field "$T92_P" botocore)"
    T92_SIZE=$(wc -c < "$T92_SRC")
    if [[ "$(t92_field "$T92_D" status)" != 200 ]]; then
        apparatus "T92a: APPARATUS, S3 did not accept the PUT sent direct over https (${T92_D:-no output}), so the proxied one says nothing; the verdict is UNKNOWN"
    elif [[ "$(t92_field "$T92_P" te)" != chunked || "$(t92_field "$T92_P" ce)" != *aws-chunked* || "$(t92_field "$T92_P" sha)" != STREAMING-UNSIGNED-PAYLOAD-TRAILER \
            || "$(t92_field "$T92_P" dcl)" != "$T92_SIZE" || -n "$(t92_field "$T92_P" cl)" || "$(t92_field "$T92_P" url_https)" != True ]]; then
        apparatus "T92a: APPARATUS, the PUT boto3 sent through ${TLS_PROXY} was not an aws-chunked body inside chunked framing (${T92_SHAPE}, status $(t92_field "$T92_P" status) $(t92_field "$T92_P" error)); the verdict is UNKNOWN"
    elif [[ "$(t92_field "$T92_P" status)" != 200 ]]; then
        fail "T92a: PUTREFUSED: the aws-chunked PUT S3 accepts direct was answered '$(t92_field "$T92_P" status)' through ${TLS_PROXY}:${TLS_PORT} ($(t92_field "$T92_P" error); ${T92_SHAPE})"
    elif ! [[ "$T92_C0" =~ ^[0-9]+$ && "$T92_C1" =~ ^[0-9]+$ ]] || (( T92_C1 <= T92_C0 )); then
        apparatus "T92a: APPARATUS, signed_put.cached_puts_total on ${TLS_PROXY} went ${T92_C0} -> ${T92_C1}, so the PUT was not seen in the caching pipeline (a CONNECT tunnel, or a write-cache skip); the verdict is UNKNOWN"
    else
        HTTP_PROXY= HTTPS_PROXY= NO_PROXY="*" aws s3 cp "s3://${BUCKET}/$(dv_scope "$T92_KEY")" "${WORKDIR}/t92-s3.bin" \
            --endpoint-url "${DV_DIRECT_EP}" --region "${DV_S3_REGION}" --quiet --no-cli-pager 2>/dev/null || true
        T92_S3SHA=$(sha256sum "${WORKDIR}/t92-s3.bin" 2>/dev/null | cut -c1-64)
        T92_META=""
        if [[ -z "$(dv_cache_volume_why)" ]]; then
            for _ in $(seq 1 30); do T92_META=$(dv_meta_seen "t92-chunked-tls.bin"); [[ -n "$T92_META" ]] && break; sleep 1; done
        else
            sleep 5
        fi
        T92_URL=$(HTTP_PROXY= HTTPS_PROXY= NO_PROXY="*" aws s3 presign "s3://${BUCKET}/$(dv_scope "$T92_KEY")" \
            --endpoint-url "$ENDPOINT" --region "${DV_S3_REGION}" --expires-in 900 --no-cli-pager 2>/dev/null)
        T92_GST=$(curl -sS --connect-timeout 5 --max-time 120 --proxy "$(dv_px "$TLS_PROXY")" --dump-header "${WORKDIR}/t92-get.hdr" \
            --output "${WORKDIR}/t92-get.bin" --write-out '%{http_code}' "$T92_URL" 2>/dev/null || true)
        T92_XC=$(tr -d '\r' < "${WORKDIR}/t92-get.hdr" 2>/dev/null | awk 'tolower($1)=="x-cache:"{print $2}' | tail -1)
        T92_GSHA=$(sha256sum "${WORKDIR}/t92-get.bin" 2>/dev/null | cut -c1-64)
        T92_CTX="${T92_SHAPE}; cached_puts_total ${T92_C0} -> ${T92_C1}; .meta $([[ -n "$T92_META" ]] && echo seen || echo 'not seen'); sha256 sent ${T92_SHA:0:16}, S3 ${T92_S3SHA:0:16}, hit ${T92_GSHA:0:16}"
        if [[ "$T92_S3SHA" != "$T92_SHA" ]]; then
            fail "T92a: WRONGSTORED: S3 holds other bytes than the aws-chunked PUT through ${TLS_PROXY}:${TLS_PORT} sent (${T92_CTX})"
        elif [[ "$T92_GST" != 200 || "$T92_XC" != HIT ]]; then
            fail "T92a: NOTHIT: the first GET through ${TLS_PROXY} after the aws-chunked PUT answered ${T92_GST:-none} with X-Cache '${T92_XC:-none}', so the write cache did not serve it (${T92_CTX})"
        elif [[ "$T92_GSHA" != "$T92_SHA" ]]; then
            fail "T92a: WRONGBYTES: the write-cache hit through ${TLS_PROXY} after the aws-chunked PUT returned other bytes than were sent, while S3 holds the right ones: the cache branch decoded the body wrongly (${T92_CTX})"
        else
            pass "T92a: botocore's https:// PutObject through the TLS listener ${TLS_PROXY}:${TLS_PORT} was stored byte-exact by S3 and then served from the write cache byte-exact (${T92_CTX})"
        fi
    fi
    rm -f "$T92_SRC" "${WORKDIR}/t92-s3.bin" "${WORKDIR}/t92-get.bin" "${WORKDIR}/t92-get.hdr"
fi
# <<< GROUP T92
