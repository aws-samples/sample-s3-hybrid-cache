# minio_aws PORT <aws-args...>
# Runs the AWS CLI against the S3-compatible origin THROUGH the proxy fleet. The override
# (env scoped to this one invocation, so it never affects the S3 tests above):
#   - HTTP_PROXY routes the request through the proxy forward-proxy on :80,
#   - the endpoint authority MINIO_IP:PORT matches the fleet upstream_overrides
#     entry, so the proxy connects to the origin over the configured transport,
#   - The origin's credentials replace the instance-profile creds used for real S3.
# PORT may also be HOST:PORT, for an origin on another host (T73's silent listener, origins.silent_endpoint).
minio_aws() {
    local port="$1" auth; shift
    if [[ "$port" == *:* ]]; then auth="$port"; else auth="$(dv_hostport "$MINIO_IP" "$port")"; fi
    HTTP_PROXY="$(dv_px "$MINIO_PROXY")" HTTPS_PROXY="$(dv_px "$MINIO_PROXY")" \
        NO_PROXY="169.254.169.254" \
        AWS_ACCESS_KEY_ID="$MINIO_USER" AWS_SECRET_ACCESS_KEY="$MINIO_PASS" AWS_REGION="${MINIO_REGION}" \
        aws --endpoint-url "http://${auth}" "$@"
}
# dv_proxy_cfg SECTION.KEY — the field's value in the proxies' config.yaml (proxy_config.file) on stdout. Returns 0 when
# it is set, 1 when the file does not set it (the proxy uses its default), 2 when proxy_config.file is not set or cannot
# be read, 3 when the file holds the field in a form lib/proxycfg.py does not read (so its value is unknown).
dv_proxy_cfg() {
    [[ -n "${DV_FLEET_CONFIG:-}" && -r "${DV_FLEET_CONFIG}" ]] || return 2
    python3 "${DV_ROOT}/lib/proxycfg.py" get "$DV_FLEET_CONFIG" "$1" 2>/dev/null
}
# dv_proxy_cfg_u64 SECTION.KEY DEFAULT — the field as a whole number: its value, DEFAULT when the file leaves it out,
# UNSET when proxy_config.file is not set or unreadable, UNREADABLE when the value is not a whole number or is written in
# a form lib/proxycfg.py does not read. A size the
# proxy reads as a plain integer of bytes (cache.max_cache_size, cache.disk_streaming_threshold,
# server.max_inflight_buffer_bytes).
dv_proxy_cfg_u64() {
    local v rc=0
    v="$(dv_proxy_cfg "$1")" || rc=$?
    case "$rc" in
        0) [[ "$v" =~ ^[0-9]+$ ]] && printf '%s' "$v" || printf 'UNREADABLE' ;;
        1) printf '%s' "$2" ;;
        3) printf 'UNREADABLE' ;;
        *) printf 'UNSET' ;;
    esac
}
# dv_access_log_enabled — logging.access_log_enabled as the proxies run it: the file's value, true (the proxy's default)
# when the file leaves the field out, UNREADABLE when proxy_config.file is not set or unreadable or holds the field in a
# form lib/proxycfg.py does not read (T46a, T81a).
dv_access_log_enabled() {
    local v rc=0
    v="$(dv_proxy_cfg logging.access_log_enabled)" || rc=$?
    case "$rc" in
        0) printf '%s' "$v" ;;
        1) printf 'true' ;;
        *) printf 'UNREADABLE' ;;
    esac
}
# dv_ledger_off PROXY — for a group that needs the in-flight ledger, when PROXY reports inflight_memory.ceiling_bytes=0:
# prints "notrun|<why>" when nothing says the proxy should have one (server.max_inflight_buffer_bytes is not set in
# proxy_config.file, or that file is not set, and proxy_config.expect does not declare ledger_ceiling), else
# "fail|<why>", because the configuration says a ceiling is set and the proxy reports none.
dv_ledger_off() {
    local cfg; cfg="$(dv_proxy_cfg_u64 server.max_inflight_buffer_bytes 0)"
    if [[ "$cfg" =~ ^[0-9]+$ ]] && (( cfg > 0 )); then
        echo "fail|${DV_FLEET_CONFIG} sets server.max_inflight_buffer_bytes to ${cfg} but proxy ${1} reports inflight_memory.ceiling_bytes=0, so the proxy is not running with that setting (restarted since it changed?)"
    elif [[ " ${DV_PROXY_CONFIG_EXPECT:-} " == *" ledger_ceiling "* ]]; then
        echo "fail|proxy_config.expect in ${DV_CONFIG_PATH} declares ledger_ceiling but proxy ${1} reports inflight_memory.ceiling_bytes=0 (ledger-disabled); configure a non-zero server.max_inflight_buffer_bytes on it"
    elif [[ "$cfg" == UNREADABLE ]]; then
        echo "notrun|server.max_inflight_buffer_bytes in ${DV_FLEET_CONFIG} could not be read as a whole number of bytes, so whether proxy ${1} should have an in-flight ledger is unknown (it reports inflight_memory.ceiling_bytes=0); write it as a plain integer, or declare ledger_ceiling in proxy_config.expect"
    else
        echo "notrun|server.max_inflight_buffer_bytes is not set in ${DV_FLEET_CONFIG:-proxy_config.file (not set in ${DV_CONFIG_PATH})} and proxy ${1} reports inflight_memory.ceiling_bytes=0, so there is no in-flight ledger to measure; set server.max_inflight_buffer_bytes (for example 104857600) on the proxy, restart it, and declare ledger_ceiling in proxy_config.expect"
    fi
}
# dv_part_head_absent — true when s3.origin_lacks lists part_head: the origin answers a HEAD with partNumber as a plain
# HEAD, with no part count. A group then reads a fixture's part count with dv_etag_parts from a plain HEAD's ETag, and
# dv_direct_parts_how names which way it was read, for the assertion's message.
# dv_etag_parts ETAG — the "-N" part-count suffix of a multipart ETag, or "none (ETag ...)".
dv_part_head_absent() { [[ " ${DV_S3_ORIGIN_LACKS:-} " == *" part_head "* ]]; }
dv_etag_parts() { if [[ "$1" =~ -([0-9]+)\"?$ ]]; then echo "${BASH_REMATCH[1]}"; else echo "none (ETag ${1})"; fi; }
dv_direct_parts_how() {
    if dv_part_head_absent; then echo "read direct from the multipart ETag's part-count suffix"; else echo "read direct from S3"; fi
}
# dv_boto3_missing — why python3 cannot run the groups' boto3 helpers, or nothing. boto3 is a client prerequisite of
# the groups whose file header says DV_NEEDS=boto3; run.sh reads those groups as NOT-RUN naming it.
dv_boto3_missing() {
    if [[ -z "${DV_BOTO3_WHY+set}" ]]; then
        DV_BOTO3_WHY=""
        python3 -c 'import boto3' >/dev/null 2>&1 \
            || DV_BOTO3_WHY="python3 ($(command -v python3 || echo 'not on PATH')) cannot import boto3, a client prerequisite of this group; install it for that python3 (for example python3 -m pip install boto3)"
    fi
    [[ -z "$DV_BOTO3_WHY" ]] || echo "$DV_BOTO3_WHY"
    return 0
}
# dv_minio_creds_missing: why the S3-compatible origin cannot be used because its credentials are not set, or nothing. There is
# no default credential (the suite is published, and a server's well-known default must never be sent to a customer's
# origin): origins.s3_compatible_credentials_env must name two environment variables, and both must be set and not empty.
dv_minio_creds_missing() {
    local names=""
    if [[ -z "${DV_ORIGINS_S3_COMPATIBLE_CREDENTIALS_ENV:-}" ]]; then
        echo "origins.s3_compatible_credentials_env is not set in ${DV_CONFIG_PATH}, so the suite has no credentials for the S3-compatible origin (it uses no default)"
        return 0
    fi
    [[ -n "${MINIO_USER:-}" ]] || names="${DV_MINIO_USER_ENV}"
    [[ -n "${MINIO_PASS:-}" ]] || names="${names:+${names}, }${DV_MINIO_PASS_ENV}"
    [[ -z "$names" ]] || echo "the environment variable(s) origins.s3_compatible_credentials_env names are unset or empty: ${names}; set them to the S3-compatible server's credentials (the suite uses no default)"
    return 0
}
# dv_origin_bucket_absent PORT|HOST:PORT [tls] — why origins.s3_compatible_bucket cannot be used on the S3-compatible server there, or
# nothing. The bucket is created beforehand by the operator on every S3-compatible server:
# the suite never creates or deletes one. The HEAD of the bucket goes DIRECT to the server, never through the proxy
# under test, so a proxy that wrongly answered 404 or 403 still fails the group instead of hiding as NOT-RUN. With
# tls the probe speaks HTTPS and verifies the server's certificate: against the CA bundle origins.s3_compatible_ca_bundle names
# (passed as --ca-bundle), or against the system trust store. Only origins.s3_compatible_skip_tls_verify = true (with no CA bundle)
# skips the verification, for a server with a self-signed certificate. The probe asks only whether the server
# answers and holds the bucket, and the verdict on the certificate is the group's, through the proxy. It names the
# cause for a 404 (absent), a 403 (the credentials are refused), a server that does not answer and a certificate
# the probe cannot verify (the group is NOT-RUN until origins.s3_compatible_ca_bundle or origins.s3_compatible_skip_tls_verify is set); any other failure
# prints nothing, so the group runs and its own lines report what the origin answered. A 400
# (HeadBucket carries no body, so an S3-compatible server's AuthorizationHeaderMalformed reads as a bare 400) means the server expects requests signed for another region than origins.s3_compatible_region
# (default s3.region), and is named too. origins.s3_compatible_endpoint is required only for a plaintext probe: a tls probe
# names its server as HOST:PORT from origins.s3_compatible_tls_endpoints.
dv_origin_bucket_absent() {
    local hp="$1" ep out first tlsopt=()
    if [[ -n "${DV_ORIGINS_S3_COMPATIBLE_CA_BUNDLE:-}" ]]; then tlsopt=(--ca-bundle "$DV_ORIGINS_S3_COMPATIBLE_CA_BUNDLE")
    elif [[ "${DV_ORIGINS_S3_COMPATIBLE_SKIP_TLS_VERIFY:-false}" == true ]]; then tlsopt=(--no-verify-ssl); fi
    [[ "${2:-}" == tls || -n "${DV_ORIGINS_S3_COMPATIBLE_ENDPOINT:-}" ]] || { echo "origins.s3_compatible_endpoint is not set in ${DV_CONFIG_PATH}"; return 0; }
    [[ -n "${MINIO_BUCKET:-}" ]] || { echo "origins.s3_compatible_bucket is not set in ${DV_CONFIG_PATH}"; return 0; }
    out="$(dv_minio_creds_missing)"; [[ -z "$out" ]] || { echo "$out"; return 0; }
    [[ "$hp" == *:* ]] || hp="$(dv_hostport "$MINIO_IP" "$hp")"
    ep="http://${hp}"; [[ "${2:-}" == tls ]] && ep="https://${hp}"
    out=$(AWS_MAX_ATTEMPTS=1 AWS_ACCESS_KEY_ID="$MINIO_USER" AWS_SECRET_ACCESS_KEY="$MINIO_PASS" AWS_REGION="${MINIO_REGION}" \
        HTTP_PROXY= HTTPS_PROXY= NO_PROXY="*" aws --endpoint-url "$ep" ${2:+${tlsopt[@]+"${tlsopt[@]}"}} --cli-connect-timeout 10 \
        --cli-read-timeout 20 s3api head-bucket --bucket "$MINIO_BUCKET" --no-cli-pager 2>&1 >/dev/null) && return 0
    first="$(grep -v -e '^[[:space:]]*$' -e InsecureRequestWarning -e 'warnings.warn' <<< "$out" | head -1 | cut -c1-200)"
    case "$out" in
        *"(404)"*|*NoSuchBucket*|*"Not Found"*)
            echo "origins.s3_compatible_bucket ${MINIO_BUCKET} does not exist on the S3-compatible server at ${hp}; create it there beforehand (the suite never creates a bucket)" ;;
        *"(403)"*|*Forbidden*|*AccessDenied*|*InvalidAccessKeyId*|*SignatureDoesNotMatch*)
            echo "the S3-compatible server at ${hp} answers 403 for origins.s3_compatible_bucket ${MINIO_BUCKET} with the credentials origins.s3_compatible_credentials_env names (${DV_ORIGINS_S3_COMPATIBLE_CREDENTIALS_ENV// /,}): ${first}" ;;
        *"(400)"*|*AuthorizationHeaderMalformed*|*"region '"*"' is wrong"*)
            echo "the S3-compatible server at ${hp} answers 400 to a HEAD signed for region ${MINIO_REGION}, which it gives for a server configured with another region; set origins.s3_compatible_region to the server's region (${first})" ;;
        *CERTIFICATE_VERIFY_FAILED*|*"certificate verify failed"*)
            echo "the probe could not verify the certificate of the S3-compatible server at ${hp} (${first}); set origins.s3_compatible_ca_bundle to the CA bundle that signed it, or origins.s3_compatible_skip_tls_verify to true for a self-signed certificate" ;;
        *"Could not connect"*|*"Connect timeout"*|*"onnection refused"*|*EndpointConnectionError*|*"Read timeout"*|*"Failed to connect"*|*"timed out"*)
            echo "the S3-compatible server at ${hp} does not answer this client (${first})" ;;
    esac
    return 0
}

# minio_aws_direct PORT <aws-args...>
# Runs the AWS CLI against the S3-compatible origin WITHOUT going through the proxy.
# Identical to minio_aws minus the HTTP_PROXY/HTTPS_PROXY env, which is the only
# thing that routes these requests through the fleet — MINIO_IP is a plain private
# address with no hosts-file or Route 53 interception, unlike
# s3.<region>.amazonaws.com.
#
# This is the origin equivalent of T30's dualstack-endpoint bypass, and exists for
# the same reason: a PUT through the proxy is WRITE-THROUGH CACHED, so a
# subsequent GET of that key is a cache hit that never contacts the origin. Any
# group asserting on upstream-fetch behaviour (hedging, cache population, TTFB)
# must seed its objects with this helper, or it silently asserts nothing.
minio_aws_direct() {
    local port="$1"; shift
    AWS_ACCESS_KEY_ID="$MINIO_USER" AWS_SECRET_ACCESS_KEY="$MINIO_PASS" AWS_REGION="${MINIO_REGION}" \
        HTTP_PROXY= HTTPS_PROXY= NO_PROXY="*" \
        aws --endpoint-url "http://$(dv_hostport "$MINIO_IP" "$port")" "$@"
}

# tls_aws <aws-args...>
# Runs the AWS CLI against real S3 through the proxy's TLS-terminating listener
# (T37). Env is scoped to the single invocation so it never affects the plaintext
# groups above. Three details are load-bearing:
#   - HTTP_PROXY uses the https:// scheme, so the client opens a TLS connection
#     to the proxy and sends plaintext HTTP *inside* it (see GETTING_STARTED
#     "Why HTTP_PROXY, not HTTPS_PROXY").
#   - HTTP_PROXY (not HTTPS_PROXY) is what the client consults, because $ENDPOINT
#     is http://…. That is what makes the client emit an absolute-form request the
#     proxy can read and cache, rather than an opaque CONNECT tunnel.
#   - The proxy's self-signed cert must be in the SYSTEM trust store on this
#     instance (AWS_CA_BUNDLE applies only to the S3 endpoint, not the proxy
#     hop). See the TLS_PROXY comment above for the install command.
tls_aws() {
    HTTP_PROXY="https://$(dv_hostport "$TLS_PROXY" "$TLS_PORT")" \
        NO_PROXY="169.254.169.254" \
        aws --endpoint-url "$ENDPOINT" "$@"
}

# dv_cli_config_scoped NAME — point AWS_CONFIG_FILE at a run-scoped copy, ${WORKDIR}/NAME-aws-config, for a group that
# changes CLI settings with `aws configure set`. The copy is seeded from the operator's own config (AWS_CONFIG_FILE when
# set, else ~/.aws/config) when one exists, so profiles, regions and credential sources still resolve; the operator's
# file is never written. dv_cli_config_restore puts AWS_CONFIG_FILE back as it was before the call.
dv_cli_config_scoped() {
    local src="${AWS_CONFIG_FILE:-${HOME}/.aws/config}" dst="${WORKDIR}/${1}-aws-config"
    DV_CLI_CONFIG_HAD="${AWS_CONFIG_FILE+set}"; DV_CLI_CONFIG_WAS="${AWS_CONFIG_FILE:-}"
    if [[ -f "$src" ]]; then cp "$src" "$dst"; else : > "$dst"; fi
    export AWS_CONFIG_FILE="$dst"
}
dv_cli_config_restore() {
    if [[ "${DV_CLI_CONFIG_HAD:-}" == set ]]; then export AWS_CONFIG_FILE="$DV_CLI_CONFIG_WAS"; else unset AWS_CONFIG_FILE; fi
    DV_CLI_CONFIG_HAD=""; DV_CLI_CONFIG_WAS=""
}
