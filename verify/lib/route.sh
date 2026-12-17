# Routing: where a request goes, built from the configuration file and nowhere else.
# Sourced by run.sh right after the configuration is read, before any other library, so DV_* from lib/config.py are set.
# A group never writes an address, a port or an S3 endpoint name: it calls one of these, or reads one of the variables
# run.sh sets from them (ENDPOINT, DV_P1..DV_P3, DV_DIRECT_EP, DV_ENDPOINT_HOST, DV_PROXY_PORT, MINIO_IP, MINIO_PORT).
#
#   dv_hostport HOST PORT       HOST:PORT, with an IPv6 literal in brackets
#   dv_px HOST                  http://HOST:PORT, the proxy's HTTP listener on HOST (the port of proxy.endpoint_url): the
#                               value for curl --proxy and for HTTP_PROXY to pin a request to one proxy
#   dv_health_url HOST          that proxy's /health (proxy.health_port)
#   dv_metrics_url HOST         that proxy's /metrics (proxy.metrics_port)
#   dv_dash_url HOST            that proxy's dashboard root, no trailing / (proxy.dashboard_port)
#   dv_proxy_ep REGION          proxy.endpoint_url for a bucket in REGION: its region replaced when it is the AWS regional
#                               name http://s3.<s3.region>.amazonaws.com[:port], otherwise as written
#   dv_direct_ep REGION         the direct endpoint for REGION (lib/runscope.sh)
#   dv_aws_pinned HOST ARGS...  the AWS CLI through the one proxy on HOST, at proxy.endpoint_url
#   dv_aws_fleet ARGS...        the AWS CLI the way clients reach the fleet: proxy.endpoint_url, and for proxy.route
#                               http_proxy also HTTP_PROXY=proxy.http_proxy_url
#   dv_aws_direct REGION ARGS...  the AWS CLI direct to S3 in REGION, never through a proxy
#   dv_curl_fleet ARGS...       curl the way clients reach the fleet, for a URL at proxy.endpoint_url (a presigned URL):
#                               for proxy.route http_proxy also --proxy proxy.http_proxy_url, because curl ignores the
#                               uppercase HTTP_PROXY that run.sh exports
#   dv_need_proxies N HOST...   why a verdict that needs N distinct proxies cannot be reached, or nothing: prints a
#                               PRECONDITION MISSING message naming N and proxy.hosts' count when fewer than N of the
#                               HOSTs differ (DV_P2 and DV_P3 fall back to the one before when proxy.hosts lists fewer)
#   dv_restart_start HOST       start a restart of the proxy on HOST; prints a token and returns 0, or prints the cause and
#                               returns 1. Returns once the restart is requested, not when it is done. First it reads the
#                               proxy's run counters for the block printed beside Leftovers (lib/metrics.sh)
#   dv_restart_wait TOKEN [SECS]  wait up to SECS (default restart.healthy_within) for that restart to finish; prints
#                               Success, or the state it ended in
# The restart is restart.command with {host} replaced by HOST, run by bash in the background. A private layer may define
# dv_hook_restart_start and dv_hook_restart_wait with the same contract; when it does, they run instead.
dv_need_proxies() {
    local n="$1" h seen=" " d=0; shift
    for h in "$@"; do [[ -n "$h" && "$seen" != *" $h "* ]] && { seen+="$h "; d=$((d + 1)); }; done
    (( d >= n )) && return 0
    echo "PRECONDITION MISSING: needs ${n} distinct proxies and has ${d} (proxy.hosts in ${DV_CONFIG_PATH} lists ${DV_PROXY_COUNT:-?})"
}
dv_url_authority() { local a="${1#*://}"; printf '%s' "${a%%/*}"; }
dv_url_host() {
    local a
    a="$(dv_url_authority "$1")"
    if [[ "$a" == \[* ]]; then a="${a#[}"; printf '%s' "${a%%]*}"; else printf '%s' "${a%%:*}"; fi
}
dv_url_port() {
    local a d=80
    [[ "$1" == https://* ]] && d=443
    a="$(dv_url_authority "$1")"
    a="${a##*]}"
    if [[ "$a" == *:* ]]; then printf '%s' "${a##*:}"; else printf '%s' "$d"; fi
}
dv_hostport() { if [[ "$1" == *:* ]]; then printf '[%s]:%s' "$1" "$2"; else printf '%s:%s' "$1" "$2"; fi; }
# dv_is_ip_literal HOST — true when HOST is an IPv4 address or an IPv6 address (with or without brackets).
dv_is_ip_literal() { [[ "$1" =~ ^[0-9]{1,3}(\.[0-9]{1,3}){3}$ || "$1" == *:* ]]; }
dv_px() { printf 'http://%s' "$(dv_hostport "$1" "$DV_PROXY_PORT")"; }
dv_health_url() { printf 'http://%s/health' "$(dv_hostport "$1" "$DV_PROXY_HEALTH_PORT")"; }
dv_metrics_url() { printf 'http://%s/metrics' "$(dv_hostport "$1" "$DV_PROXY_METRICS_PORT")"; }
dv_dash_url() { printf 'http://%s' "$(dv_hostport "$1" "$DV_PROXY_DASHBOARD_PORT")"; }
dv_proxy_ep() {
    local ep="$DV_PROXY_ENDPOINT_URL" r="$DV_S3_REGION"
    if [[ "$ep" =~ ^http://s3\.${r//./\\.}\.amazonaws\.com(:[0-9]+)?$ ]]; then
        printf '%s' "${ep/.${r}./.${1}.}"
    else
        printf '%s' "$ep"
    fi
}
dv_aws_pinned() {
    local h="$1"; shift
    HTTP_PROXY="$(dv_px "$h")" NO_PROXY="169.254.169.254,169.254.170.2" aws --endpoint-url "$ENDPOINT" "$@"
}
dv_aws_fleet() {
    if [[ "$DV_PROXY_ROUTE" == http_proxy ]]; then
        HTTP_PROXY="$DV_PROXY_HTTP_PROXY_URL" NO_PROXY="169.254.169.254,169.254.170.2" aws --endpoint-url "$ENDPOINT" "$@"
    else
        aws --endpoint-url "$ENDPOINT" "$@"
    fi
}
dv_aws_direct() {
    local r="$1"; shift
    HTTP_PROXY= HTTPS_PROXY= NO_PROXY="*" aws --endpoint-url "$(dv_direct_ep "$r")" --region "$r" "$@"
}
dv_curl_fleet() {
    if [[ "$DV_PROXY_ROUTE" == http_proxy ]]; then
        curl --proxy "$DV_PROXY_HTTP_PROXY_URL" "$@"
    else
        curl "$@"
    fi
}
dv_restart_start() {
    # The counters block (lib/metrics.sh) keeps what this process counted: read the proxy before it is restarted.
    if declare -F dv_counters_note >/dev/null; then dv_counters_note "$1" || true; fi
    if declare -F dv_hook_restart_start >/dev/null; then dv_hook_restart_start "$1"; return; fi
    if [[ -z "${DV_RESTART_COMMAND:-}" ]]; then echo "restart.command is not set"; return 1; fi
    local out="${WORKDIR}/restart.${BASHPID}.${RANDOM}"
    # Its own output goes to files, so a caller's $( ) does not wait for it.
    ( bash -c "${DV_RESTART_COMMAND//\{host\}/$1}" > "${out}.log" 2>&1 < /dev/null; echo "$?" > "${out}.rc" ) > /dev/null 2>&1 &
    echo "cmd:${out}"
}
dv_restart_wait() {
    if declare -F dv_hook_restart_wait >/dev/null; then dv_hook_restart_wait "$@"; return; fi
    local t="$1" secs="${2:-${DV_RESTART_HEALTHY_WITHIN:-120}}" out i
    [[ "$t" == cmd:/* ]] || { echo "not a restart token: ${t}"; return 1; }
    out="${t#cmd:}"
    for (( i = 0; i < secs && ! -s "${out}.rc"; i++ )); do sleep 1; done
    [[ -s "${out}.rc" ]] || { echo "TimedOut"; return 1; }
    if [[ "$(cat "${out}.rc")" == 0 ]]; then echo Success; return 0; fi
    echo "Failed (exit $(cat "${out}.rc")): $(head -c 200 "${out}.log" 2>/dev/null | tr '\n' ' ')"
    return 1
}
