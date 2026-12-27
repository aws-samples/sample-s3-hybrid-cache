# DV_GROUP=T88 DV_ORDER=0820 DV_LINES=7 DV_PLACEMENT=core-destructive
DV_GROUP=T88
DV_ORDER=0820
DV_LINES=7
# >>> GROUP T88 (selectable alone: DV_ONLY_GROUP=T88)
# ── T88: a Multi-Region Access Point request is cached like a request to any other S3 hostname ──
echo ""
echo "T88: a Multi-Region Access Point request is cached like any other origin: hits, a range hit, revalidation signed both ways, a SigV4A aws-chunked PUT"
echo "  GROUP_START_EPOCH T88 $(date +%s)"
# PREDICATE. The four-label MRAP hostname <alias>.mrap.accesspoint.s3-global.amazonaws.com is a cacheable S3 host
#   (is_cacheable_s3_host, src/origin_identity.rs), keyed under the <alias>.mrap namespace. A host the classifier does not accept
#   is forwarded uncached and counts cache.uncacheable_aws_host_bypasses_total (OriginVerdict::UncacheableHost::record_bypass,
#   src/origin_identity.rs). A GET served from the cache counts cache.cache_hits (the once-per-request accounting at the end of the
#   GET path in src/http_proxy.rs, CacheManager::update_statistics in src/cache.rs). A revalidation of an expired entry adds the
#   cached If-None-Match and If-Modified-Since when the client sent no conditional and neither header is signed, and counts
#   cache.ttl_revalidations_total and, by S3's status, ttl_revalidations_304_total or ttl_revalidations_200_total (src/http_proxy.rs,
#   src/metrics.rs). Every counter is per-instance, so every request is pinned to T88_PROXY.
# LINES. T88a: the positive control, a repeat GET on the bucket behind the MRAP through its regional hostname is a hit (if it is not,
#   the hit detector reads nothing on this configuration and T88b, T88c and T88g read APPARATUS). T88b: a repeat virtual-hosted GET
#   through the MRAP is a hit and counts no bypass. T88c: a repeat ranged GET through the MRAP is a hit. T88b, T88c and T88g also
#   need the fill's .meta under metadata/<alias>.mrap when the cache volume can be read. T88g: a SigV4A-signed
#   aws-chunked PUT through the MRAP (STREAMING-UNSIGNED-PAYLOAD-TRAILER framing, the same PUT first sent direct as the control for
#   S3 accepting the shape), then a GET through the MRAP is a hit whose body is byte-identical to what was PUT. Under a get_ttl "0s"
#   rule for this run's t88/rv/ keys: T88d, the repeat GET (HMAC SigV4, the AWS CLI with addressing_style virtual) is revalidated and
#   S3 answers 304; T88e, the same with SigV4A (signed by awscrt, region set *); T88f, a SigV4A GET of the T88e key whose signature
#   is broken after signing is answered 403 SignatureDoesNotMatch, so S3 evaluated the signature the proxy forwarded and T88e's 304
#   is S3's answer to a valid SigV4A request. The proxy counts a revalidation and its outcome from spawned tasks, so T88d and T88e
#   re-read the counters for up to 15 s until the outcome has caught up.
# NOT-RUN, all seven lines: mrap.alias is not set; mrap.account_id is set and S3 Control lists no MRAP with that alias or one whose
#   status is not READY; proxy_config.expect declares mrap_endpoint_override and the endpoint_overrides mapping in proxy_config.file
#   has no key for the MRAP hostname; mrap.account_id is not set, so the direct probe cannot name the MRAP by its ARN; a HEAD of an
#   absent key direct to the MRAP endpoint, or through the pinned proxy, is not answered 404. T88e, T88f and T88g also: python3
#   cannot import awscrt. T88d, T88e and T88f also: the cache volume is not writable, so the rule cannot be placed.
# ADDRESSING. The alias contains a dot, so the AWS CLI sends a request with the alias as its bucket over HTTPS path style
#   (https://accesspoint.s3-global.amazonaws.com/<alias>/<key>), because a dotted name does not match the endpoint's wildcard
#   certificate, and the MRAP endpoint never answers path style. Over HTTP it sends virtual-hosted, which is how every request
#   through the proxy goes. The direct probe therefore names the MRAP by its ARN (arn:aws:s3::<account>:accesspoint/<alias>),
#   which the CLI resolves to https://<alias>.accesspoint.s3-global.amazonaws.com and signs with SigV4A, whatever the endpoint
#   option says. The direct SigV4A requests (t88_v4a) connect to the MRAP hostname itself, and the seeds and deletes go to the
#   bucket's regional endpoint, so neither is path style.
# FIXED LINE COUNT: seven (T88a-T88g) in every state. TEARDOWN: every key is deleted direct from mrap.bucket; the rules file is removed
#   at the end of the group (cleanup() is the backstop for both).
# RUN ALONE: DV_ONLY_GROUP=T88 bash deployment-verification.sh --allow-destructive
T88_PROXY="${T88_PROXY:-${DV_P1}}"
T88_ALIAS="${DV_MRAP_ALIAS:-}"
T88_MBUCKET="${DV_MRAP_BUCKET%@*}"
T88_MREGION="${DV_MRAP_BUCKET#*@}"
T88_MHOST="${T88_ALIAS}.accesspoint.s3-global.amazonaws.com"
T88_GLOBAL_EP="http://accesspoint.s3-global.amazonaws.com"
T88_GLOBAL_EPS="https://accesspoint.s3-global.amazonaws.com"
T88_KCTL="$(dv_key t88/ctl.bin)"
T88_KMRAP="$(dv_key t88/mrap.bin)"
T88_KRANGE="$(dv_key t88/range.bin)"
T88_KPUT="$(dv_key t88/put.bin)"
T88_KPUTD="$(dv_key t88/put-direct.bin)"
T88_KRVH="$(dv_key t88/rv/hmac.bin)"
T88_KRVA="$(dv_key t88/rv/v4a.bin)"
T88_KPROBE="$(dv_key t88/probe-absent.bin)"
T88_RANGE="bytes=0-262143"
T88_ALL="T88a T88b T88c T88d T88e T88f T88g"
# t88_cnt FIELD: cache.FIELD on the pinned proxy, a number, ABSENT (not published) or UNREADABLE.
t88_cnt() {
    curl -s --connect-timeout 2 --max-time 10 "$(dv_metrics_url "${T88_PROXY}")" 2>/dev/null | python3 -c '
import json, sys
try:
    c = json.load(sys.stdin)["cache"]
except Exception:
    print("UNREADABLE"); sys.exit(0)
v = c.get(sys.argv[1], "ABSENT")
print(v if (isinstance(v, int) and not isinstance(v, bool)) or v == "ABSENT" else "UNREADABLE")
' "$1" 2>/dev/null || echo UNREADABLE
}
# t88_snap: the five counters the lines read, space-separated: hits bypasses revalidations 304s 200s.
t88_snap() {
    printf '%s %s %s %s %s' "$(t88_cnt cache_hits)" "$(t88_cnt uncacheable_aws_host_bypasses_total)" \
        "$(t88_cnt ttl_revalidations_total)" "$(t88_cnt ttl_revalidations_304_total)" "$(t88_cnt ttl_revalidations_200_total)"
}
# t88_mget KEY OUTFILE [RANGE]: a GET through the MRAP hostname on the pinned proxy (HMAC SigV4, virtual-hosted); prints its exit status.
t88_mget() {
    HTTP_PROXY="$(dv_px "${T88_PROXY}")" NO_PROXY="169.254.169.254,169.254.170.2" AWS_CONFIG_FILE="$T88_CLI_CFG" \
        aws s3api get-object --bucket "$T88_ALIAS" --key "$(dv_scope "$1")" ${3:+--range "$3"} --endpoint-url "$T88_GLOBAL_EP" \
        --region "$T88_MREGION" --no-cli-pager "$2" > /dev/null 2>&1 && echo 0 || echo $?
}
# t88_rget KEY OUTFILE: a GET of the bucket behind the MRAP through its regional hostname on the pinned proxy (the control).
t88_rget() {
    HTTP_PROXY="$(dv_px "${T88_PROXY}")" NO_PROXY="169.254.169.254,169.254.170.2" aws s3api get-object --bucket "$T88_MBUCKET" \
        --key "$(dv_scope "$1")" --endpoint-url "$(dv_proxy_ep "$T88_MREGION")" --region "$T88_MREGION" --no-cli-pager "$2" \
        > /dev/null 2>&1 && echo 0 || echo $?
}
# t88_seed KEY FILE: write FILE to mrap.bucket direct, ledgered first.
t88_seed() {
    dv_ledger_add s3obj "$T88_MBUCKET" "$1" || return 1
    HTTP_PROXY= HTTPS_PROXY= NO_PROXY="*" aws s3api put-object --bucket "$T88_MBUCKET" --key "$(dv_scope "$1")" --body "$2" \
        --endpoint-url "$(dv_direct_ep "$T88_MREGION")" --region "$T88_MREGION" --no-cli-pager > /dev/null 2>&1 \
        || echo "  T88 setup: WARNING the direct seed PUT of ${1} failed"
}
# t88_wait_meta KEY: wait up to 60 s for the key's .meta under the MRAP's namespace, or the bucket's when the second argument is
#   regional, looking its exact path up every 5 s (dv_meta_seen; a walk can read a listing the client cached before the shard
#   directory existed); prints yes, no, or novolume when the cache volume cannot be read (the line's verdict then rests on the
#   counters alone).
t88_wait_meta() {
    local ns="$T88_ALIAS" i
    [[ "${2:-}" == regional ]] && ns="$T88_MBUCKET"
    [[ -d "$CACHE_DIR/metadata" ]] || { sleep "$(( $(dv_ci_secs) + 2 ))"; echo novolume; return 0; }
    for i in $(seq 1 12); do
        [[ -n "$(dv_meta_seen "$1" "$ns")" ]] && { echo yes; return 0; }
        sleep 5
    done
    echo no
}
# t88_v4a MODE KEY OUTFILE [VIA] [EXTRA]: one SigV4A request to the MRAP hostname, signed by awscrt (region set *). MODE get, getbad
#   (the signature's last hex digit changed after signing) or put (aws-chunked, STREAMING-UNSIGNED-PAYLOAD-TRAILER, a CRC32 trailer;
#   EXTRA is the body file). VIA is the pinned proxy (the default) or direct (HTTPS to the MRAP hostname). Prints
#   "status=<code> code=<S3 error code or -> bytes=<n>"; status=NOAWSCRT when python3 cannot import awscrt, status=ERR on a client error.
t88_v4a() {
    local via
    via="$(dv_hostport "$T88_PROXY" "$DV_PROXY_PORT")"
    [[ "${4:-}" == direct ]] && via="-"
    python3 "${WORKDIR}/t88-v4a.py" "$1" "$T88_MHOST" "$(dv_scope "$2")" "$via" "$3" "${5:-}" 2>/dev/null \
        || echo "status=ERR code=- bytes=0"
}
cat > "${WORKDIR}/t88-v4a.py" << 'T88PY'
import base64, http.client, re, sys, urllib.parse, zlib
mode, host, key, via, out = sys.argv[1:6]
extra = sys.argv[6] if len(sys.argv) > 6 else ""
try:
    from awscrt import auth, io
    from awscrt import http as chttp
except Exception as e:
    print("status=NOAWSCRT code=%s bytes=0" % type(e).__name__)
    sys.exit(0)
try:
    path = "/" + urllib.parse.quote(key)
    hdrs = [("Host", host)]
    body, method, body_value = None, "GET", auth.AwsSignedBodyValue.UNSIGNED_PAYLOAD
    if mode == "put":
        data = open(extra, "rb").read()
        crc = base64.b64encode(zlib.crc32(data).to_bytes(4, "big"))
        body = b"%x\r\n" % len(data) + data + b"\r\n0\r\nx-amz-checksum-crc32:" + crc + b"\r\n\r\n"
        hdrs += [("Content-Encoding", "aws-chunked"), ("x-amz-decoded-content-length", str(len(data))),
                 ("x-amz-trailer", "x-amz-checksum-crc32"), ("Content-Length", str(len(body)))]
        method, body_value = "PUT", "STREAMING-UNSIGNED-PAYLOAD-TRAILER"
    elg = io.EventLoopGroup(1)
    boot = io.ClientBootstrap(elg, io.DefaultHostResolver(elg))
    prov = auth.AwsCredentialsProvider.new_default_chain(boot)
    req = chttp.HttpRequest(method, path, chttp.HttpHeaders(hdrs))
    cfg = auth.AwsSigningConfig(
        algorithm=auth.AwsSigningAlgorithm.V4_ASYMMETRIC, signature_type=auth.AwsSignatureType.HTTP_REQUEST_HEADERS,
        credentials_provider=prov, region="*", service="s3", signed_body_value=body_value,
        signed_body_header_type=auth.AwsSignedBodyHeaderType.X_AMZ_CONTENT_SHA_256)
    auth.aws_sign_request(req, cfg).result(timeout=30)
    h = {k: v for k, v in req.headers}
    if mode == "getbad":
        a = h["Authorization"]
        i = a.rindex("Signature=") + len("Signature=")
        h["Authorization"] = a[:-1] + ("0" if a[-1] != "0" else "1") if len(a) > i else a
    if via == "-":
        c = http.client.HTTPSConnection(host, 443, timeout=60)
    else:
        ph, pp = via.rsplit(":", 1)
        c = http.client.HTTPConnection(ph.strip("[]"), int(pp), timeout=60)
    c.request(method, path, body=body, headers=h)
    r = c.getresponse()
    got = r.read()
    c.close()
    m = re.search(rb"<Code>(.*?)</Code>", got) if r.status >= 300 else None
    with open(out, "wb") as f:
        f.write(got if r.status in (200, 206) else b"")
    print("status=%d code=%s bytes=%d" % (r.status, m.group(1).decode() if m else "-", len(got)))
except Exception as e:
    print("status=ERR code=%s bytes=0" % type(e).__name__)
T88PY
# t88_status LINE: the status=<n> field of a t88_v4a line.
t88_status() { local s="${1#status=}"; printf '%s' "${s%% *}"; }
# t88_settle BEFORE AFTER: the proxy counts a revalidation and its outcome from spawned tasks, so a snapshot taken as the response
#   arrives can precede them. Re-read for up to 15 s until ttl_revalidations_total has moved and the two outcome counters have
#   moved as far, or a bypass was counted, or a counter is not a number; prints the last snapshot.
t88_settle() {
    local s="$2" i bb tb b304 b200 ba ta a304 a200
    read -r _ bb tb b304 b200 <<< "$1"
    for i in $(seq 1 15); do
        read -r _ ba ta a304 a200 <<< "$s"
        [[ "$bb$ba$tb$ta$b304$a304$b200$a200" =~ ^[0-9]+$ ]] || break
        (( ba > bb )) && break
        (( ta > tb && a304 + a200 - b304 - b200 >= ta - tb )) && break
        sleep 1
        s="$(t88_snap)"
    done
    printf '%s' "$s"
}
# t88_hit_line ID WHAT BEFORE AFTER BODY_OK META [ns]: a hit line from two t88_snap readings around the repeat request. With ns, a
#   hit also needs the fill's .meta under the MRAP's namespace (mrap.alias) when the cache volume can be read.
t88_hit_line() {
    local id="$1" what="$2" hb bb ha ba
    read -r hb bb _ _ _ <<< "$3"
    read -r ha ba _ _ _ <<< "$4"
    if [[ "$5" != yes ]]; then
        fail "${id}: WRONGBYTES: the ${what} through ${T88_PROXY} (${5})"
    elif ! [[ "$hb" =~ ^[0-9]+$ && "$ha" =~ ^[0-9]+$ && "$bb" =~ ^[0-9]+$ && "$ba" =~ ^[0-9]+$ ]]; then
        apparatus "${id}: cache.cache_hits ${hb} -> ${ha} or cache.uncacheable_aws_host_bypasses_total ${bb} -> ${ba} unreadable on ${T88_PROXY}; product verdict UNKNOWN"
    elif (( ba > bb )); then
        fail "${id}: UNCACHEABLE: the ${what} was forwarded uncached as an unrecognised AWS host: cache.uncacheable_aws_host_bypasses_total ${bb} -> ${ba}, cache.cache_hits ${hb} -> ${ha} on ${T88_PROXY} (fill .meta: ${6})"
    elif (( ha > hb )) && [[ "${7:-}" == ns && "$6" == no ]]; then
        fail "${id}: NAMESPACE: the ${what} was a hit (cache.cache_hits ${hb} -> ${ha} on ${T88_PROXY}) but no .meta for the key appeared under ${CACHE_DIR}/metadata/${T88_ALIAS} within 60 s: the entry is not filed under the MRAP's namespace"
    elif (( ha > hb )); then
        pass "${id}: the ${what} was a hit: cache.cache_hits ${hb} -> ${ha}, cache.uncacheable_aws_host_bypasses_total unmoved (${bb}) on ${T88_PROXY}, body matches (fill .meta under the namespace: ${6})"
    else
        fail "${id}: NOHIT: the ${what} was not a hit: cache.cache_hits ${hb} -> ${ha}, no bypass counted (${bb} -> ${ba}) on ${T88_PROXY} (fill .meta: ${6})"
    fi
}
# t88_rv_line ID WHAT BEFORE AFTER BODY_OK: a revalidation line from two t88_snap readings around the repeat GET.
t88_rv_line() {
    local id="$1" what="$2" bb tb b304 b200 ba ta a304 a200
    read -r _ bb tb b304 b200 <<< "$3"
    read -r _ ba ta a304 a200 <<< "$4"
    if [[ "$5" != yes ]]; then
        fail "${id}: WRONGBYTES: after the ${what} revalidation the body from ${T88_PROXY} does not match the object (${5})"
    elif [[ "$b304" == ABSENT || "$a304" == ABSENT || "$b200" == ABSENT || "$a200" == ABSENT ]]; then
        fail "${id}: NOCOUNTER: ${T88_PROXY} publishes no cache.ttl_revalidations_304_total or _200_total (${b304} -> ${a304}, ${b200} -> ${a200})"
    elif ! [[ "$bb$ba$tb$ta$b304$a304$b200$a200" =~ ^[0-9]+$ ]]; then
        apparatus "${id}: a counter is unreadable on ${T88_PROXY} (bypasses ${bb} -> ${ba}, revalidations ${tb} -> ${ta}, 304 ${b304} -> ${a304}, 200 ${b200} -> ${a200}); product verdict UNKNOWN"
    elif (( ba > bb )); then
        fail "${id}: UNCACHEABLE: the ${what} GET was forwarded uncached as an unrecognised AWS host: cache.uncacheable_aws_host_bypasses_total ${bb} -> ${ba}, ttl_revalidations_total ${tb} -> ${ta} on ${T88_PROXY}"
    elif (( ta <= tb )); then
        apparatus "${id}: NOREVALIDATION: cache.ttl_revalidations_total on ${T88_PROXY} did not move on the ${what} GET (${tb} -> ${ta}) and no bypass was counted: the get_ttl rule did not load or the request missed the pinned proxy; product verdict UNKNOWN"
    elif (( a304 > b304 && a200 == b200 )); then
        pass "${id}: the ${what} revalidation was answered 304: ttl_revalidations_304_total ${b304} -> ${a304}, _200_total unmoved (${b200}), ttl_revalidations_total ${tb} -> ${ta} on ${T88_PROXY}, body matches"
    elif (( a200 > b200 )); then
        fail "${id}: NOVALIDATOR: S3 answered the ${what} revalidation of an unchanged object with data, so the request carried no validator S3 matched: ttl_revalidations_200_total ${b200} -> ${a200}, _304_total ${b304} -> ${a304} on ${T88_PROXY}"
    else
        fail "${id}: the ${what} revalidation happened (ttl_revalidations_total ${tb} -> ${ta}) but neither outcome counter moved (304 ${b304} -> ${a304}, 200 ${b200} -> ${a200}) on ${T88_PROXY}"
    fi
}
# t88_cmp GOT WANT [START LEN]: yes when GOT holds WANT (or LEN bytes of it from START), else what differs.
t88_cmp() {
    if [[ -n "${3:-}" ]]; then
        cmp -s "$1" <(tail -c +"$(( $3 + 1 ))" "$2" | head -c "$4") && { echo yes; return; }
    else
        cmp -s "$1" "$2" && { echo yes; return; }
    fi
    echo "body of $(wc -c < "$1" 2>/dev/null || echo 0) bytes differs from the object"
}
# t88_override_block FILE: the endpoint_overrides mapping of the proxy config FILE, block or flow style: the rest of the key's
#   own line, then every following line indented deeper than the key (comment lines dropped).
t88_override_block() {
    awk '
        /^[[:space:]]*#/ { next }
        inb && /^[[:space:]]*$/ { next }
        inb { match($0, /^[[:space:]]*/); if (RLENGTH > ind) { print; next } inb = 0 }
        /^[[:space:]]*endpoint_overrides[[:space:]]*:/ {
            match($0, /^[[:space:]]*/); ind = RLENGTH; inb = 1
            sub(/^[[:space:]]*endpoint_overrides[[:space:]]*:/, ""); print
        }
    ' "$1" 2>/dev/null
}
# ── preconditions: every line NOT-RUN with the first cause found ──
T88_PRE=""
T88_CLI_CFG=""
if [[ -z "$T88_ALIAS" ]]; then
    T88_PRE="mrap.alias is not set in ${DV_CONFIG_PATH}: the group needs a Multi-Region Access Point over one bucket, made beforehand"
fi
if [[ -z "$T88_PRE" ]]; then
    dv_cli_config_scoped t88
    aws configure set default.s3.addressing_style virtual > /dev/null 2>&1 || true
    T88_CLI_CFG="$AWS_CONFIG_FILE"
    dv_cli_config_restore
fi
if [[ -z "$T88_PRE" && -n "${DV_MRAP_ACCOUNT_ID:-}" ]]; then
    # The MRAP's status from S3 Control. A listing that fails (no permission, or a region that does not answer the
    #   control plane) decides nothing; the endpoint probes below still run.
    T88_LIST="$(HTTP_PROXY= HTTPS_PROXY= NO_PROXY="*" aws s3control list-multi-region-access-points --account-id "$DV_MRAP_ACCOUNT_ID" \
        --region "$T88_MREGION" --output json --no-cli-pager 2>&1)" && T88_LRC=0 || T88_LRC=$?
    if [[ "$T88_LRC" == 0 ]]; then
        T88_STATE="$(printf '%s' "$T88_LIST" | python3 -c '
import json, sys
a = sys.argv[1]
try:
    aps = json.load(sys.stdin).get("AccessPoints", [])
except Exception:
    print("UNREADABLE"); sys.exit(0)
m = [p for p in aps if p.get("Alias") in (a, a[:-5])]
print(m[0].get("Status", "UNKNOWN") if m else "ABSENT")
' "$T88_ALIAS" 2>/dev/null || echo UNREADABLE)"
        case "$T88_STATE" in
            READY) echo "  T88: S3 Control lists ${T88_ALIAS} as READY" ;;
            ABSENT) T88_PRE="S3 Control in account ${DV_MRAP_ACCOUNT_ID} lists no Multi-Region Access Point with the alias ${T88_ALIAS} (mrap.alias): it is absent" ;;
            UNREADABLE) echo "  T88: the S3 Control listing could not be parsed; the endpoint probes decide" ;;
            *) T88_PRE="the Multi-Region Access Point ${T88_ALIAS} is not READY (S3 Control status ${T88_STATE})" ;;
        esac
    else
        echo "  T88: S3 Control list-multi-region-access-points failed ($(printf '%s' "$T88_LIST" | grep -v '^[[:space:]]*$' | tail -1 | cut -c1-160)); the endpoint probes decide"
    fi
fi
if [[ -z "$T88_PRE" && " ${DV_PROXY_CONFIG_EXPECT:-} " == *" mrap_endpoint_override "* ]]; then
    if [[ ! -r "${DV_FLEET_CONFIG:-}" ]]; then
        T88_PRE="proxy_config.expect declares mrap_endpoint_override but proxy_config.file (${DV_FLEET_CONFIG:-unset}) cannot be read to confirm it"
    elif ! t88_override_block "$DV_FLEET_CONFIG" | grep -qE "(^|[{,[:space:]])[\"']?(\*\.accesspoint\.s3-global\.amazonaws\.com|${T88_MHOST//./\\.})[\"']?[[:space:]]*:"; then
        T88_PRE="proxy_config.expect declares mrap_endpoint_override but ${DV_FLEET_CONFIG} holds no endpoint_overrides entry for *.accesspoint.s3-global.amazonaws.com or ${T88_MHOST}"
    fi
fi
if [[ -z "$T88_PRE" && -z "${DV_MRAP_ACCOUNT_ID:-}" ]]; then
    T88_PRE="mrap.account_id is not set in ${DV_CONFIG_PATH}: the direct probe names the MRAP by its ARN, which needs the account that owns it"
fi
if [[ -z "$T88_PRE" ]]; then
    # S3 answers a HEAD of an absent key 404 when the MRAP endpoint is reachable and the MRAP serves requests. Direct first,
    #   by the MRAP's ARN (see ADDRESSING above), then through the pinned proxy (the proxy's own route to the endpoint).
    T88_PD="$(HTTP_PROXY= HTTPS_PROXY= NO_PROXY="*" AWS_MAX_ATTEMPTS=1 AWS_CONFIG_FILE="$T88_CLI_CFG" aws s3api head-object \
        --bucket "arn:aws:s3::${DV_MRAP_ACCOUNT_ID}:accesspoint/${T88_ALIAS}" --key "$T88_KPROBE" --endpoint-url "$T88_GLOBAL_EPS" \
        --region "$T88_MREGION" --cli-connect-timeout 10 --cli-read-timeout 20 --no-cli-pager 2>&1 >/dev/null)" \
        && T88_PD="200 for an absent key"
    T88_PP="$(HTTP_PROXY="$(dv_px "${T88_PROXY}")" NO_PROXY="169.254.169.254,169.254.170.2" AWS_MAX_ATTEMPTS=1 AWS_CONFIG_FILE="$T88_CLI_CFG" \
        aws s3api head-object --bucket "$T88_ALIAS" --key "$T88_KPROBE" --endpoint-url "$T88_GLOBAL_EP" --region "$T88_MREGION" \
        --cli-connect-timeout 10 --cli-read-timeout 40 --no-cli-pager 2>&1 >/dev/null)" && T88_PP="200 for an absent key"
    if [[ "$T88_PD" != *"(404)"* ]]; then
        T88_PRE="the MRAP endpoint for ${T88_MHOST} does not answer a direct HEAD of an absent key with 404 ($(printf '%s' "$T88_PD" | grep -v '^[[:space:]]*$' | tail -1 | cut -c1-160))"
    elif [[ "$T88_PP" != *"(404)"* ]]; then
        T88_PRE="the MRAP endpoint answers direct, but a HEAD of an absent key through ${T88_PROXY} is not answered 404 ($(printf '%s' "$T88_PP" | grep -v '^[[:space:]]*$' | tail -1 | cut -c1-160)); check the proxy's route to the endpoint (endpoint_overrides, the endpoint's security group)"
    fi
fi
if [[ -n "$T88_PRE" ]]; then
    for T88_ID in $T88_ALL; do notrun "${T88_ID}: PRECONDITION MISSING: ${T88_PRE}"; done
else
    T88_CRT=""
    python3 -c 'import awscrt.auth' > /dev/null 2>&1 || T88_CRT="python3 cannot import awscrt, which signs the SigV4A requests (install it for the python3 the suite runs, for example python3 -m pip install awscrt)"
    head -c 1048576 /dev/urandom > "${WORKDIR}/t88-obj.bin"
    head -c 262144 /dev/urandom > "${WORKDIR}/t88-put.bin"
    for T88_K in "$T88_KCTL" "$T88_KMRAP" "$T88_KRANGE" "$T88_KRVH" "$T88_KRVA"; do t88_seed "$T88_K" "${WORKDIR}/t88-obj.bin"; done
    # T88a, the control: the bucket behind the MRAP, through its regional hostname.
    T88_G=$(t88_rget "$T88_KCTL" "${WORKDIR}/t88-a1.bin"); T88_M=$(t88_wait_meta "$T88_KCTL" regional)
    T88_S1="$(t88_snap)"; T88_G=$(t88_rget "$T88_KCTL" "${WORKDIR}/t88-a2.bin"); T88_S2="$(t88_snap)"
    T88_OK=$( [[ "$T88_G" == 0 ]] && t88_cmp "${WORKDIR}/t88-a2.bin" "${WORKDIR}/t88-obj.bin" || echo "GET exit ${T88_G}")
    echo "    T88a counters (hits bypasses revalidations 304 200) on ${T88_PROXY}: ${T88_S1} -> ${T88_S2}"
    T88_CTL_BEFORE=$(( PASS ))
    t88_hit_line T88a "repeat GET of the bucket behind the MRAP through its regional hostname (control)" "$T88_S1" "$T88_S2" "$T88_OK" "$T88_M"
    if (( PASS > T88_CTL_BEFORE )); then T88_CTL=pass; else T88_CTL=""; fi
    T88_NOCTL="the regional control T88a was not a hit, so a hit or its absence through the MRAP says nothing on this configuration; product verdict UNKNOWN"
    # T88b: the same pair through the MRAP hostname.
    T88_G=$(t88_mget "$T88_KMRAP" "${WORKDIR}/t88-b1.bin"); T88_M=$(t88_wait_meta "$T88_KMRAP")
    T88_S1="$(t88_snap)"; T88_G=$(t88_mget "$T88_KMRAP" "${WORKDIR}/t88-b2.bin"); T88_S2="$(t88_snap)"
    T88_OK=$( [[ "$T88_G" == 0 ]] && t88_cmp "${WORKDIR}/t88-b2.bin" "${WORKDIR}/t88-obj.bin" || echo "GET exit ${T88_G}")
    echo "    T88b counters on ${T88_PROXY}: ${T88_S1} -> ${T88_S2}"
    if [[ -z "$T88_CTL" ]]; then apparatus "T88b: ${T88_NOCTL}"
    else t88_hit_line T88b "repeat virtual-hosted GET through ${T88_MHOST}" "$T88_S1" "$T88_S2" "$T88_OK" "$T88_M" ns; fi
    # T88c: a repeat ranged GET through the MRAP hostname.
    T88_G=$(t88_mget "$T88_KRANGE" "${WORKDIR}/t88-c1.bin" "$T88_RANGE"); T88_M=$(t88_wait_meta "$T88_KRANGE")
    T88_S1="$(t88_snap)"; T88_G=$(t88_mget "$T88_KRANGE" "${WORKDIR}/t88-c2.bin" "$T88_RANGE"); T88_S2="$(t88_snap)"
    T88_OK=$( [[ "$T88_G" == 0 ]] && t88_cmp "${WORKDIR}/t88-c2.bin" "${WORKDIR}/t88-obj.bin" 0 262144 || echo "GET exit ${T88_G}")
    echo "    T88c counters on ${T88_PROXY}: ${T88_S1} -> ${T88_S2}"
    if [[ -z "$T88_CTL" ]]; then apparatus "T88c: ${T88_NOCTL}"
    else t88_hit_line T88c "repeat ranged GET (${T88_RANGE}) through ${T88_MHOST}" "$T88_S1" "$T88_S2" "$T88_OK" "$T88_M" ns; fi
    # T88g: a SigV4A aws-chunked PUT through the MRAP hostname, then a GET hit byte-compared with what was PUT.
    if [[ -n "$T88_CRT" ]]; then
        notrun "T88g: PRECONDITION MISSING: ${T88_CRT}"
    else
        dv_ledger_add s3obj "$T88_MBUCKET" "$T88_KPUTD" || true
        dv_ledger_add s3obj "$T88_MBUCKET" "$T88_KPUT" || true
        T88_PDIR="$(t88_v4a put "$T88_KPUTD" "${WORKDIR}/t88-gd.bin" direct "${WORKDIR}/t88-put.bin")"
        T88_PPX="$(t88_v4a put "$T88_KPUT" "${WORKDIR}/t88-gp.bin" proxy "${WORKDIR}/t88-put.bin")"
        echo "    T88g PUT direct: ${T88_PDIR}; through ${T88_PROXY}: ${T88_PPX}"
        if [[ "$(t88_status "$T88_PDIR")" != 200 ]]; then
            apparatus "T88g: S3 did not accept the SigV4A aws-chunked PUT sent direct to ${T88_MHOST} (${T88_PDIR}), so the proxied one says nothing; product verdict UNKNOWN"
        elif [[ "$(t88_status "$T88_PPX")" != 200 ]]; then
            fail "T88g: PUTREFUSED: the SigV4A aws-chunked PUT that S3 accepts direct was not accepted through ${T88_PROXY} (${T88_PPX})"
        elif [[ -z "$T88_CTL" ]]; then
            apparatus "T88g: ${T88_NOCTL}"
        else
            T88_M=$(t88_wait_meta "$T88_KPUT")
            T88_S1="$(t88_snap)"; T88_G=$(t88_mget "$T88_KPUT" "${WORKDIR}/t88-g2.bin"); T88_S2="$(t88_snap)"
            T88_OK=$( [[ "$T88_G" == 0 ]] && t88_cmp "${WORKDIR}/t88-g2.bin" "${WORKDIR}/t88-put.bin" || echo "GET exit ${T88_G}")
            echo "    T88g counters on ${T88_PROXY}: ${T88_S1} -> ${T88_S2}"
            t88_hit_line T88g "GET after a SigV4A aws-chunked PUT through ${T88_MHOST}" "$T88_S1" "$T88_S2" "$T88_OK" "$T88_M" ns
        fi
    fi
    # T88d-T88f: under a get_ttl "0s" rule for this run's t88/rv/ keys.
    if [[ ! -d "$CACHE_DIR" ]] || ! { : > "${CACHE_DIR}/.dvtest-t88-probe-$$" ; } 2>/dev/null; then
        rm -f "${CACHE_DIR}/.dvtest-t88-probe-$$" 2>/dev/null || true
        for T88_ID in T88d T88e T88f; do
            notrun "${T88_ID}: PRECONDITION MISSING: ${CACHE_DIR} is not a writable mount on this test instance, so the get_ttl:0 rule cannot be placed"
        done
    else
        rm -f "${CACHE_DIR}/.dvtest-t88-probe-$$" 2>/dev/null || true
        cat > "$CACHE_RULES_FILE" << T88RULES
{
  "rules": [
    { "pattern": "**/${RUN_ID}/t88/rv/**", "get_ttl": "0s" },
    { "pattern": "**" }
  ]
}
T88RULES
        T21_RULES_WRITTEN=true   # cleanup() removes the file
        echo "  Wrote ${CACHE_RULES_FILE} (get_ttl:0 for ${RUN_ID}/t88/rv/**); waiting ${STALENESS_WAIT:-65}s for the hot reload..."
        sleep "${STALENESS_WAIT:-65}"
        # T88d: HMAC SigV4 through the AWS CLI.
        T88_G=$(t88_mget "$T88_KRVH" "${WORKDIR}/t88-d1.bin"); T88_M=$(t88_wait_meta "$T88_KRVH")
        T88_S1="$(t88_snap)"; T88_G=$(t88_mget "$T88_KRVH" "${WORKDIR}/t88-d2.bin"); T88_S2="$(t88_settle "$T88_S1" "$(t88_snap)")"
        T88_OK=$( [[ "$T88_G" == 0 ]] && t88_cmp "${WORKDIR}/t88-d2.bin" "${WORKDIR}/t88-obj.bin" || echo "GET exit ${T88_G}")
        echo "    T88d counters on ${T88_PROXY}: ${T88_S1} -> ${T88_S2} (fill .meta: ${T88_M})"
        t88_rv_line T88d "HMAC SigV4" "$T88_S1" "$T88_S2" "$T88_OK"
        if [[ -n "$T88_CRT" ]]; then
            notrun "T88e: PRECONDITION MISSING: ${T88_CRT}"
            notrun "T88f: PRECONDITION MISSING: ${T88_CRT}"
        else
            # T88e: SigV4A.
            T88_R1="$(t88_v4a get "$T88_KRVA" "${WORKDIR}/t88-e1.bin")"; T88_M=$(t88_wait_meta "$T88_KRVA")
            T88_S1="$(t88_snap)"; T88_R2="$(t88_v4a get "$T88_KRVA" "${WORKDIR}/t88-e2.bin")"; T88_S2="$(t88_settle "$T88_S1" "$(t88_snap)")"
            T88_OK=$( [[ "$(t88_status "$T88_R2")" == 200 ]] && t88_cmp "${WORKDIR}/t88-e2.bin" "${WORKDIR}/t88-obj.bin" || echo "GET ${T88_R2}")
            echo "    T88e fill ${T88_R1}, repeat ${T88_R2}; counters on ${T88_PROXY}: ${T88_S1} -> ${T88_S2} (fill .meta: ${T88_M})"
            t88_rv_line T88e "SigV4A" "$T88_S1" "$T88_S2" "$T88_OK"
            # T88f: the T88e key with a broken SigV4A signature.
            T88_R3="$(t88_v4a getbad "$T88_KRVA" "${WORKDIR}/t88-f.bin")"
            echo "    T88f broken-signature GET through ${T88_PROXY}: ${T88_R3}"
            if [[ "$T88_M" == no ]]; then
                apparatus "T88f: no .meta for ${T88_KRVA} under ${T88_ALIAS}, so there is no cached entry a request with a broken signature could be served from (${T88_R3}); the control is vacuous, product verdict UNKNOWN"
            elif [[ "$(t88_status "$T88_R3")" == 403 && "$T88_R3" == *" code=SignatureDoesNotMatch "* ]]; then
                pass "T88f: a SigV4A GET whose signature was broken after signing was answered 403 SignatureDoesNotMatch through ${T88_PROXY} (${T88_R3}): S3 evaluated the forwarded signature on the revalidation"
            elif [[ "$(t88_status "$T88_R3")" == 403 ]]; then
                fail "T88f: WRONG403: a SigV4A GET with a broken signature was refused through ${T88_PROXY} for a reason other than the signature (${T88_R3}, not code=SignatureDoesNotMatch), so the refusal is not S3's verdict on the forwarded signature"
            elif [[ "$(t88_status "$T88_R3")" == 200 ]]; then
                fail "T88f: SERVEDUNASKED: a SigV4A GET with a broken signature for a get_ttl:0 key got 200 through ${T88_PROXY} (${T88_R3}): the cached entry was served without S3 evaluating the request"
            else
                fail "T88f: a SigV4A GET with a broken signature was answered ${T88_R3} through ${T88_PROXY}, not 403"
            fi
        fi
        dv_rules_reset T88 || true
    fi
    for T88_K in "$T88_KCTL" "$T88_KMRAP" "$T88_KRANGE" "$T88_KRVH" "$T88_KRVA" "$T88_KPUT" "$T88_KPUTD"; do
        dv_s3_delete "$T88_MBUCKET" "$T88_K" > /dev/null 2>&1 || true
    done
    echo "    T88 teardown: deleted the group's keys from ${T88_MBUCKET} direct"
fi
# <<< GROUP T88
