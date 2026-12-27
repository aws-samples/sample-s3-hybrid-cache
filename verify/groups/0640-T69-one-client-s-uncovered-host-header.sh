# DV_GROUP=T69 DV_ORDER=0640 DV_LINES=5 DV_PLACEMENT=core-destructive (header written by split.py)
DV_GROUP=T69
DV_ORDER=0640
DV_LINES=5
# ── T69: one client's uncovered Host header must not make another client's correct S3 request fail ──
#
# WHY. For a request whose authority the proxy rewrites to a round-robin S3 address
# (connection_pool.ip_distribution_enabled, default true), the upstream connector used to recover the TLS
# name by a reverse lookup: the lexicographically smallest registered endpoint holding that address.
# Endpoints are registered from the client's Host header with no validation, and every virtual-hosted
# bucket hostname in a region CNAMEs to one target and shares one address set. So one registered name the
# upstream certificate does not cover (a dotted bucket name, or any multi-label name such as
# aa.<x>.s3.<region>.amazonaws.com) became the SNI and verification name for OTHER clients' requests,
# which got a 502 with no retry. The fix carries the request's own host to the connector.
#
# THE GROUP, pinned to one proxy (T69_PROXY, the proxy T46 restarts):
#   1. one request for a made-up, low-sorting, run-unique virtual-hosted hostname,
#      aa.t69-<RUN_ID>.s3.<region>.amazonaws.com, sent BY HAND with curl --proxy (the AWS CLI keeps a
#      dotted bucket path-style even with addressing_style=virtual, and path-style has a disjoint address
#      set, so the CLI cannot make this registration). The proxy registers the hostname as an endpoint.
#   2. T69_COUNT sequential, signed, virtual-hosted GETs of a REAL bucket in the same region through the
#      same proxy. Every one must be 200 with the bytes uploaded DIRECT to S3.
#
# REGION. eu-west-2 (victim) and eu-central-1 (addressing control). The fleet config carries an
# upstream_overrides entry for s3.<region>.amazonaws.com:80, which takes every <region> request down the
# override arm and never reaches the lookup, so this group would pass on broken code in <region>. The
# poisoning name and the victim bucket's virtual-hosted name share addresses only when they are resolved
# in the same DNS window: every name under s3.eu-west-2.amazonaws.com CNAMEs to
# s3-r-w.eu-west-2.amazonaws.com, whose A record carries 8 addresses with a TTL of about 5 s, and the
# next window's 8 share 0 to 3 of them (dig from a workstation: 8 of 8 shared within one window,
# 0-3 across a boundary). The proxy resolves each endpoint once, when it registers it, so the overlap
# depends on how far apart the two registrations are. An earlier fixture registered the victim on series
# request 1, tens of seconds after the poison, and T69e read 0 shared in 2 of 6 recorded runs
# and 1-2 shared in the other 4.
#
# THE PAIRED REGISTRATION. The fixture registers the victim and the poison in the same window:
# one presigned GET of an extra fixture (k0) for the victim's virtual-hosted name and the poisoning
# request, both sent with curl --proxy at the same moment. The presigned GET takes the hostname path
# (the host is unseen), so it opens no connection under a rewritten address and the series still makes
# every handshake. T69e then judges the two address sets read from one /health snapshot before the
# series. If the presign or the warm-up does not register the victim, the group falls back to the
# registration on series request 1, as before.
#
# ADDRESSING. The CLI config sets s3 addressing_style = virtual, and the request goes to the proxy as a
# forward-proxy request (HTTP_PROXY, NOT --endpoint-url, so the signed Host stays the bucket's
# virtual-hosted name, as in T39). T69b reads the prepared URL from --debug and fails closed if the
# bucket is not in the host. retries are off (max_attempts = 1) so the CLI cannot mask a 502 by retrying.
#
# WHY T69_COUNT = 32. When the paired warm-up registered the victim, every series request takes the IP
# path. When it did not, the first one or two victim requests take the hostname path, because
# S3Client::forward_request registers an unseen host in a spawned task and forwards that request
# unrewritten, and every later request takes the IP path. Hyper pools per rewritten address, so the first
# request to each of the eight addresses opens a new connection, which is where the TLS name is chosen:
# at least eight handshakes whether the distributor round-robins or draws at random (and one is enough to
# fail). Each key is distinct, uploaded just now and never fetched, so no request is a proxy cache hit.
#
# LINES (five in EVERY state; a precondition failure emits the same five):
#   T69a  precondition: ip_distribution_enabled is not false in the deployed config, the pinned proxy's
#         /health answers, and the fixtures (T69_COUNT objects in eu-west-2, one in eu-central-1) were
#         uploaded DIRECT to S3 over HTTPS. Anything else is NOT-RUN naming the cause.
#   T69b  CONTROL (apparatus): a signed GET in eu-central-1 through the pin is virtual-hosted (bucket in
#         the host of the prepared URL), is 200 and returns the direct-uploaded bytes. eu-central-1 has
#         no poisoning name, so this holds on every build. Failure is APPARATUS: the victim verdict is
#         UNKNOWN. Done BEFORE the poisoning request and in another region, so it neither warms the
#         victim region's connections (which would let a pre-fix build pass on pooled connections) nor
#         depends on the fix.
#   T69c  CONTROL (the poisoning registration happened): the pinned proxy's /health ip_distribution lists
#         an endpoint named exactly the poisoning hostname within 30 s, with at least one address. NOT-RUN
#         if not, naming the cause, because T69d would prove nothing.
#   T69d  THE PREDICATE: all T69_COUNT victim requests were 200 with the direct-uploaded bytes. A request
#         that failed in the CLI's own credential lookup (T69_PRESEND_RE, with no "An error occurred (")
#         was never sent, because the instance-profile fetch goes direct (NO_PROXY), so when every failure
#         is of that kind T69d reads APPARATUS, its verdict UNKNOWN, not FAIL. Any other failure is a FAIL:
#         a status, wrong bytes, and also a connect or read timeout, a reset or a truncated body, because
#         with HTTP_PROXY set the only hop those can happen on is the one to the proxy. The failure
#         message carries the failed count, how many were 502, and the first error.
#   T69e  CONTROL (the victim used the IP path against a poisoned address set): before the series, in
#         the /health snapshot that lists the poison (else right after the first victim request,
#         else after the series, and the after-series state is printed) the victim
#         hostname is a registered endpoint on the pinned proxy (the only condition under which
#         forward_request rewrites to an address) and shares at least one address with the poisoning
#         endpoint's address set read BEFORE the series. The early read exists because a series on a
#         pre-fix build, every handshake failing, can outlast the victim's DNS refresh.
#         Failure is APPARATUS: T69d is UNKNOWN. The
#         message also prints the growth of connection_pool.connections_created under the poisoning
#         name (informational: the metric key is the smallest endpoint holding the address, and a
#         connection is recorded only after a successful handshake, so it grows on the fixed build and
#         not on a build whose handshakes all fail).
#
# WHAT WOULD MAKE A LINE PASS FOR THE WRONG REASON. T69d: the victim never used the IP path (T69e); the
# poison was never registered (T69c); the request shape is path-style (T69b); the CLI retried a 502
# away (max_attempts = 1); a request was a cache hit (distinct fresh keys); a proxy that never contacts S3
# cannot return the direct-uploaded bytes (byte comparison).
#
# RED SIDE (owed at the fleet window). Deploy a build from before the fix to the pinned proxy only and run
# T69 with T69_PROXY set to that proxy's IP; then the fixed build. A build that predates both fixes serves
# both T68's and T69's red sides: s3_client.rs, connection_pool.rs and https_connector.rs are
# unchanged between it and the last build before T69's fix.
# Declare it with EXPECT_FAIL='T69d=non-200' (with T68's entries in the same run).
#   old build: T69d RED ("... non-200 ... N were 502 ...", N >= 1). T69a, T69b, T69c, T69e GREEN (they hold
#     on both builds).
#   fixed build: all five GREEN.
# Confirm the deployed build first (s3-proxy --version and the commit). WHAT THE GROUP CANNOT SHOW: which
# name went out as SNI (not observable from a client), the pool-key change, and whether the fix is
# carrying the request's host or refusing the registration (both pass).
#
# PLACEMENT. After T68 and before T46. T46 MUST stay last: it restarts the proxy at T46_RESTART_PROXY_IP
# (default P1, proxy.hosts' first, which is T69_PROXY's default), and that restart is what clears the
# poisoning registration this group leaves behind (the distributors are in memory). Nothing between T39 and
# this group sends eu-west-2 or eu-central-1 traffic (grep of the script for those names after T39 finds
# none). Needs from the suite scope: RUN_ID, WORKDIR, pass/fail/notrun/apparatus, and python3, curl, cmp,
# timeout, aws (v2). Pin curl with --proxy, never HTTP_PROXY.
T69_PROXY="${T69_PROXY:-${DV_P1}}"
T69_REGION="${T69_REGION:-${DV_COLD1_REGION}}"
T69_BUCKET="${T69_BUCKET:-${DV_COLD1_BUCKET}}"
T69_CTL_REGION="${T69_CTL_REGION:-${DV_COLD2_REGION}}"
T69_CTL_BUCKET="${T69_CTL_BUCKET:-${DV_COLD2_BUCKET}}"
T69_COUNT="${T69_COUNT:-32}"
T69_CONFIG_FILE="${T69_CONFIG_FILE:-${DV_FLEET_CONFIG}}"
T69_PREFIX="$(dv_key t69-tlsname)"
T69_POISON_HOST="aa.t69-${RUN_ID}.s3.${T69_REGION}.amazonaws.com"
T69_VICTIM_HOST="${T69_BUCKET}.s3.${T69_REGION}.amazonaws.com"
T69_CFG="${WORKDIR}/t69-aws-config"
T69_SRC_DIR="${WORKDIR}/t69-src"

# T69_PRESEND_RE — the CLI's errors raised before a request is sent (botocore's NoCredentialsError,
# PartialCredentialsError and CredentialRetrievalError). Only these make a failed victim request UNKNOWN.
T69_PRESEND_RE='Unable to locate credentials|Partial credentials found|Error when retrieving credentials from'
# t69_aws REGION <aws-args...> — a signed request through the pinned proxy as a forward-proxy request,
# virtual-hosted, one attempt only.
t69_aws() {
    local region="$1"; shift
    env -u AWS_PROFILE AWS_CONFIG_FILE="$T69_CFG" AWS_RETRY_MODE=standard AWS_MAX_ATTEMPTS=1 \
        HTTP_PROXY="$(dv_px "${T69_PROXY}")" NO_PROXY="169.254.169.254" \
        timeout 120 aws --endpoint-url "$(dv_proxy_ep "${region}")" --region "$region" \
        --cli-connect-timeout 10 --cli-read-timeout 60 "$@"
}
# t69_fetch URL FILE — body into FILE; FILE is empty on any curl failure.
t69_fetch() {
    curl -sf --connect-timeout 3 --max-time 10 "$1" -o "$2" 2>/dev/null || : > "$2"
}
# t69_ips FILE ENDPOINT — the addresses /health lists for ENDPOINT, comma-joined and sorted; the single
# token ABSENT (not listed), EMPTY (listed with none) or UNREADABLE. Callers test the token FIRST.
t69_ips() {
    python3 - "$1" "$2" <<'T69PY' 2>/dev/null || echo UNREADABLE
import json, sys
try:
    d = json.load(open(sys.argv[1]))
    for e in ((d.get("ip_distribution") or {}).get("endpoints") or []):
        if e.get("endpoint") == sys.argv[2]:
            ips = sorted(i["ip"] for i in (e.get("ips") or []))
            print(",".join(ips) if ips else "EMPTY")
            sys.exit(0)
    print("ABSENT")
except Exception:
    print("UNREADABLE")
T69PY
}
# t69_overlap CSV_A CSV_B — how many addresses the two comma-joined lists share, or UNREADABLE.
t69_overlap() {
    python3 - "$1" "$2" <<'T69PY' 2>/dev/null || echo UNREADABLE
import sys
try:
    print(len(set(sys.argv[1].split(",")) & set(sys.argv[2].split(","))))
except Exception:
    print("UNREADABLE")
T69PY
}
# t69_poison_conns FILE — the sum of connection_pool.connections_created over keys starting aa.t69-, or
# UNREADABLE. FILE is a /metrics body.
t69_poison_conns() {
    python3 - "$1" <<'T69PY' 2>/dev/null || echo UNREADABLE
import json, sys
try:
    m = json.load(open(sys.argv[1]))["connection_pool"]["connections_created"]
    print(sum(int(v) for k, v in m.items() if k.startswith("aa.t69-")))
except Exception:
    print("UNREADABLE")
T69PY
}
t69_run() {
    local px="$(dv_px "${T69_PROXY}")" cause="" cfg_val="" i=0 code="" url=""
    local health_before="${WORKDIR}/t69-health-before.json" health_after="${WORKDIR}/t69-health-after.json"
    local metrics_before="${WORKDIR}/t69-metrics-before.json" metrics_after="${WORKDIR}/t69-metrics-after.json"
    local dbg="${WORKDIR}/t69-dbg.txt" err="${WORKDIR}/t69-err.txt" out="${WORKDIR}/t69-out.bin"
    local poison_ips="" victim_ips="" shared="" conns_before="" conns_after="" conns_msg=""
    local health_early="${WORKDIR}/t69-health-early.json" victim_ips_early="UNREADABLE" victim_ips_after="" victim_read=""
    local warm_url="" warm_code="" victim_ips_pre="UNREADABLE" p_pid="" w_pid=""
    local bad=0 bad502=0 diff_n=0 sample="" ctl_ok=0 b_ok=0 presend=0 ps_sample=""
    local direct_ep_w="$(dv_direct_ep "${T69_REGION}")"
    local direct_ep_c="$(dv_direct_ep "${T69_CTL_REGION}")"

    printf '[default]\nregion = %s\nretry_mode = standard\nmax_attempts = 1\ns3 =\n    addressing_style = virtual\n' \
        "$T69_REGION" > "$T69_CFG"

    # ── T69a: preconditions ──
    if [[ ! -r "$T69_CONFIG_FILE" ]]; then
        cause="the deployed config ${T69_CONFIG_FILE} is not readable from this client, so connection_pool.ip_distribution_enabled is UNKNOWN"
    else
        cfg_val=$(grep -E '^[[:space:]]*ip_distribution_enabled:' "$T69_CONFIG_FILE" 2>/dev/null \
            | head -1 | sed -E 's/.*ip_distribution_enabled:[[:space:]]*([A-Za-z]+).*/\1/')
        if [[ "$cfg_val" == "false" ]]; then
            cause="connection_pool.ip_distribution_enabled is false in ${T69_CONFIG_FILE}; no request is rewritten to an address, so there is no lookup to poison"
        fi
    fi
    if [[ -z "$cause" ]]; then
        t69_fetch "$(dv_health_url "${T69_PROXY}")" "$health_before"
        if [[ "$(t69_ips "$health_before" "$T69_VICTIM_HOST")" == "UNREADABLE" ]]; then
            cause="the pinned proxy ${T69_PROXY} did not answer /health on :${DV_PROXY_HEALTH_PORT} with JSON"
        fi
    fi
    if [[ -z "$cause" ]]; then
        rm -rf "$T69_SRC_DIR"; mkdir -p "$T69_SRC_DIR"
        for i in $(seq 0 "$T69_COUNT"); do
            head -c 4096 /dev/urandom > "${T69_SRC_DIR}/k${i}.bin"
        done
        if ! HTTP_PROXY= HTTPS_PROXY= NO_PROXY="*" timeout 300 aws s3 sync "$T69_SRC_DIR" "s3://${T69_BUCKET}/$(dv_key t69-tlsname/)" \
                --endpoint-url "$direct_ep_w" --region "$T69_REGION" --quiet >/dev/null 2>&1; then
            cause="the direct upload of ${T69_COUNT} fixtures to s3://${T69_BUCKET}/$(dv_key t69-tlsname/) failed"
        elif ! head -c 4096 /dev/urandom > "${WORKDIR}/t69-ctl-src.bin" \
              || ! HTTP_PROXY= HTTPS_PROXY= NO_PROXY="*" timeout 60 aws s3 cp "${WORKDIR}/t69-ctl-src.bin" \
                "s3://${T69_CTL_BUCKET}/$(dv_key t69-tlsname/ctl.bin)" --endpoint-url "$direct_ep_c" \
                --region "$T69_CTL_REGION" --quiet >/dev/null 2>&1; then
            cause="the direct upload of the control fixture to s3://${T69_CTL_BUCKET}/$(dv_key t69-tlsname/ctl.bin) failed"
        fi
    fi
    if [[ -n "$cause" ]]; then
        notrun "T69a: PRECONDITION MISSING — ${cause}"
        notrun "T69b: not run, no precondition (see T69a)"
        notrun "T69c: not run, no precondition (see T69a)"
        notrun "T69d: not run, no precondition (see T69a)"
        notrun "T69e: not run, no precondition (see T69a)"
        return 0
    fi
    pass "T69a: ip_distribution_enabled is '${cfg_val:-unset (default true)}', ${T69_PROXY} answers /health, and ${T69_COUNT}+2 fixtures were uploaded direct to S3"

    # ── T69b: control, virtual-hosted signed GET through the pin works (other region, before the poison) ──
    if t69_aws "$T69_CTL_REGION" --debug s3api get-object --bucket "$T69_CTL_BUCKET" \
            --key "$(dv_key t69-tlsname/ctl.bin)" "$out" > /dev/null 2> "$dbg"; then
        ctl_ok=1
    fi
    url=$(grep -oE 'url=http://[^,]+' "$dbg" 2>/dev/null | head -1 | sed 's/^url=//')
    if [[ "$ctl_ok" == 1 && "$url" == "http://${T69_CTL_BUCKET}.s3.${T69_CTL_REGION}.amazonaws.com${DV_ENDPOINT_PORT_SUFFIX}/"* ]] \
            && cmp -s "$out" "${WORKDIR}/t69-ctl-src.bin"; then
        b_ok=1
        pass "T69b: control, a signed GET through ${T69_PROXY} in ${T69_CTL_REGION} is virtual-hosted (${url%%\?*}), 200 and byte-exact"
    else
        apparatus "T69b: APPARATUS, not product — the control GET through ${T69_PROXY} in ${T69_CTL_REGION} should be virtual-hosted, succeed and match the direct upload (client ok=${ctl_ok}, url='${url%%\?*}'); whether the victim requests are virtual-hosted and reach S3 is UNKNOWN, so T69c-T69e are not run"
    fi
    rm -f "$dbg" "$out"
    if [[ "$b_ok" != 1 ]]; then
        notrun "T69c: not run, the addressing control failed (see T69b)"
        notrun "T69d: not run, the addressing control failed (see T69b)"
        notrun "T69e: not run, the addressing control failed (see T69b)"
        return 0
    fi

    # ── The paired registration: the poisoning request and a presigned victim warm-up, sent
    # together so the proxy resolves both names in one DNS window. Outcomes printed, NOT asserted. ──
    # Presign against the https regional endpoint under addressing_style = virtual (the host
    # becomes <bucket>.s3.<region>), then send it as http. A SigV4 query signature covers host, path and
    # query but not the scheme, and the proxy forwards upstream over TLS. The http endpoint form gave a
    # path-style URL on some CLI builds, which the guard below then dropped.
    warm_url=$(env -u AWS_PROFILE AWS_CONFIG_FILE="$T69_CFG" timeout 30 aws s3 presign \
        "s3://${T69_BUCKET}/$(dv_key t69-tlsname/k0.bin)" --endpoint-url "$(dv_direct_ep "${T69_REGION}")" \
        --region "$T69_REGION" --expires-in 600 2>/dev/null || true)
    [[ "$warm_url" == "https://${T69_VICTIM_HOST}/"* ]] && warm_url="http://${warm_url#https://}"
    [[ "$warm_url" == "http://${T69_VICTIM_HOST}/"* ]] || warm_url=""
    curl -s --proxy "$px" --connect-timeout 5 --max-time 30 -o /dev/null -w '%{http_code}' \
        "http://${T69_POISON_HOST}/t69-${RUN_ID}" > "${WORKDIR}/t69-poison.code" 2>/dev/null &
    p_pid=$!
    if [[ -n "$warm_url" ]]; then
        curl -s --proxy "$px" --connect-timeout 5 --max-time 30 -o /dev/null -w '%{http_code}' \
            "$warm_url" > "${WORKDIR}/t69-warm.code" 2>/dev/null &
        w_pid=$!
        wait "$w_pid" || true
        warm_code=$(cat "${WORKDIR}/t69-warm.code" 2>/dev/null)
    fi
    wait "$p_pid" || true
    code=$(cat "${WORKDIR}/t69-poison.code" 2>/dev/null)
    rm -f "${WORKDIR}/t69-poison.code" "${WORKDIR}/t69-warm.code"
    echo "  T69 poisoning request http://${T69_POISON_HOST}/ through ${T69_PROXY}: HTTP ${code:-none} (not asserted)"
    if [[ -n "$warm_url" ]]; then
        echo "  T69 victim warm-up, presigned GET of k0 via http://${T69_VICTIM_HOST}/ through ${T69_PROXY}, sent with it: HTTP ${warm_code:-none} (not asserted)"
    else
        echo "  T69 victim warm-up not sent: the presigned URL was not virtual-hosted on ${T69_VICTIM_HOST}; the victim registers on series request 1"
    fi

    # ── T69c: control, the poisoning hostname is now a registered endpoint ──
    for i in $(seq 1 15); do
        t69_fetch "$(dv_health_url "${T69_PROXY}")" "$health_before"
        poison_ips=$(t69_ips "$health_before" "$T69_POISON_HOST")
        victim_ips_pre=$(t69_ips "$health_before" "$T69_VICTIM_HOST")
        case "$poison_ips" in
            ABSENT|EMPTY|UNREADABLE) sleep 2 ;;
            *)
                [[ -z "$warm_url" ]] && break
                case "$victim_ips_pre" in ABSENT|EMPTY|UNREADABLE) sleep 2 ;; *) break ;; esac
                ;;
        esac
    done
    case "$poison_ips" in
        ABSENT|EMPTY|UNREADABLE)
            notrun "T69c: PRECONDITION MISSING — ${T69_PROXY}'s /health ip_distribution does not list ${T69_POISON_HOST} with addresses after 30s (state: ${poison_ips}), so the proxy did not register the poisoning name; a T69d pass would prove nothing"
            notrun "T69d: not run, the poisoning name was not registered (see T69c)"
            notrun "T69e: not run, the poisoning name was not registered (see T69c)"
            return 0
            ;;
    esac
    pass "T69c: control, ${T69_PROXY} registered the poisoning name ${T69_POISON_HOST} with $(awk -F, '{print NF}' <<< "$poison_ips") addresses"

    # ── The victim series ──
    t69_fetch "$(dv_metrics_url "${T69_PROXY}")" "$metrics_before"
    conns_before=$(t69_poison_conns "$metrics_before")
    for i in $(seq 1 "$T69_COUNT"); do
        if t69_aws "$T69_REGION" s3api get-object --bucket "$T69_BUCKET" \
                --key "$(dv_key "t69-tlsname/k${i}.bin")" "$out" > /dev/null 2> "$err"; then
            cmp -s "$out" "${T69_SRC_DIR}/k${i}.bin" || diff_n=$(( diff_n + 1 ))
        elif grep -qE "$T69_PRESEND_RE" "$err" && ! grep -q 'An error occurred (' "$err"; then
            # The CLI's credential lookup failed: the request was never sent to the proxy.
            presend=$(( presend + 1 ))
            if [[ -z "$ps_sample" ]]; then
                ps_sample="request ${i}: $(tr -d '\n' < "$err" | tail -c 200)"
            fi
        else
            bad=$(( bad + 1 ))
            if grep -qE '502|Bad Gateway' "$err"; then bad502=$(( bad502 + 1 )); fi
            if [[ -z "$sample" ]]; then
                sample="request ${i}: $(tr -d '\n' < "$err" | tail -c 200)"
            fi
        fi
        rm -f "$out"
        # T69e's read, taken EARLY: right after the first victim request registers the victim
        # endpoint. A series on a pre-fix build (every handshake failing, each request waiting out
        # its timeout) can outlast the victim's DNS refresh, so an after-series read alone could
        # find the registration gone and report APPARATUS where the red side is real.
        if [[ "$i" == 1 ]]; then
            t69_fetch "$(dv_health_url "${T69_PROXY}")" "$health_early"
            victim_ips_early=$(t69_ips "$health_early" "$T69_VICTIM_HOST")
        fi
    done
    t69_fetch "$(dv_metrics_url "${T69_PROXY}")" "$metrics_after"
    conns_after=$(t69_poison_conns "$metrics_after")
    if [[ "$conns_before" == "UNREADABLE" || "$conns_after" == "UNREADABLE" ]]; then
        conns_msg="connections_created under the poisoning name unreadable"
    else
        conns_msg="connections_created under the poisoning name grew by $(( conns_after - conns_before ))"
    fi

    # ── T69d: the predicate ──
    if [[ "$bad" == 0 && "$diff_n" == 0 && "$presend" != 0 ]]; then
        apparatus "T69d: APPARATUS, not product: of ${T69_COUNT} signed virtual-hosted GETs of ${T69_BUCKET} through ${T69_PROXY} after ${T69_POISON_HOST} was registered, ${presend} failed in the CLI's credential lookup before a request was sent (first: ${ps_sample}) and the rest were 200 and byte-exact, so T69d is UNKNOWN"
    elif [[ "$bad" == 0 && "$diff_n" == 0 ]]; then
        pass "T69d: all ${T69_COUNT} signed virtual-hosted GETs of ${T69_BUCKET} through ${T69_PROXY}, sent after ${T69_POISON_HOST} was registered, were 200 and byte-exact"
    else
        fail "T69d: of ${T69_COUNT} signed virtual-hosted GETs of ${T69_BUCKET} through ${T69_PROXY} after ${T69_POISON_HOST} was registered, ${bad} were non-200 or ended without a status (${bad502} were 502), ${diff_n} returned wrong bytes and ${presend} failed in the CLI's credential lookup; first error: ${sample:-none}. A correct request failing because another client's name was registered is the defect"
    fi

    # ── T69e: control, the victim used the IP path against a poisoned address set ──
    # The pre-series read (taken with the poison, after the paired warm-up) is judged first; the
    # after-request-1 read is the fallback when the warm-up did not register the victim, then the
    # after-series read, and the states are printed.
    t69_fetch "$(dv_health_url "${T69_PROXY}")" "$health_after"
    victim_ips_after=$(t69_ips "$health_after" "$T69_VICTIM_HOST")
    case "$victim_ips_pre" in
        ABSENT|EMPTY|UNREADABLE)
            case "$victim_ips_early" in
                ABSENT|EMPTY|UNREADABLE) victim_ips="$victim_ips_after"; victim_read="after the series" ;;
                *) victim_ips="$victim_ips_early"; victim_read="after request 1" ;;
            esac
            ;;
        *) victim_ips="$victim_ips_pre"; victim_read="before the series, with the poison" ;;
    esac
    case "$victim_ips" in
        ABSENT|EMPTY|UNREADABLE)
            apparatus "T69e: APPARATUS, not product — ${T69_VICTIM_HOST} is not a registered endpoint with addresses on ${T69_PROXY} before the series (state: ${victim_ips_pre}), after request 1 (state: ${victim_ips_early}) or after the series (state: ${victim_ips_after}), so its requests never took the IP path and T69d is UNKNOWN"
            ;;
        *)
            shared=$(t69_overlap "$poison_ips" "$victim_ips")
            if [[ "$shared" == "UNREADABLE" ]]; then
                apparatus "T69e: APPARATUS, not product — the overlap of ${T69_VICTIM_HOST}'s and ${T69_POISON_HOST}'s addresses could not be read (victim read ${victim_read}), so T69d is UNKNOWN"
            elif [[ "$shared" == "0" ]]; then
                apparatus "T69e: DISJOINTDNS: APPARATUS, not product — in this run S3's DNS answered the two eu-west-2 names ${T69_VICTIM_HOST} and ${T69_POISON_HOST} with disjoint address sets (victim read ${victim_read}; poisoning name ${poison_ips:0:200}), so the poisoning name cannot be selected for the victim's addresses and T69d is UNKNOWN; this depends on S3's DNS that day, not on the proxy"
            else
                pass "T69e: control, ${T69_VICTIM_HOST} is a registered endpoint (read ${victim_read}; after the series: ${victim_ips_after}) and shares ${shared} address(es) with ${T69_POISON_HOST}; ${conns_msg}"
            fi
            ;;
    esac
}
echo ""
echo "T69: a client's uncovered Host header must not make another client's correct request fail"
echo "  GROUP_START_EPOCH T69 $(date +%s)"
T69_START_EPOCH=$(date +%s)
t69_run
# The registration is in the pinned proxy's memory and is cleared by T46's restart of that proxy.
HTTP_PROXY= HTTPS_PROXY= NO_PROXY="*" aws s3 rm "s3://${T69_BUCKET}/$(dv_key t69-tlsname/)" --recursive \
    --endpoint-url "$(dv_direct_ep "${T69_REGION}")" --region "$T69_REGION" --quiet >/dev/null 2>&1 || true
HTTP_PROXY= HTTPS_PROXY= NO_PROXY="*" aws s3 rm "s3://${T69_CTL_BUCKET}/$(dv_key t69-tlsname/)" --recursive \
    --endpoint-url "$(dv_direct_ep "${T69_CTL_REGION}")" --region "$T69_CTL_REGION" --quiet >/dev/null 2>&1 || true
# In a versioned bucket the removals above leave noncurrent versions and delete markers under the run scope.
[[ -n "$T69_BUCKET" ]] && dv_purge_scope_direct "$T69_BUCKET" "$T69_REGION"
[[ -n "$T69_CTL_BUCKET" ]] && dv_purge_scope_direct "$T69_CTL_BUCKET" "$T69_CTL_REGION"
rm -rf "$T69_SRC_DIR" "$T69_CFG" "${WORKDIR}/t69-ctl-src.bin"
echo "  T69 elapsed: $(( $(date +%s) - T69_START_EPOCH ))s (no restart; /health poll bounded at 30s, series of ${T69_COUNT} requests)"
