# DV_GROUP=T62 DV_ORDER=0600 DV_LINES=9 DV_PLACEMENT=core (header written by split.py)
DV_GROUP=T62
DV_ALSO=T63
DV_ORDER=0600
DV_LINES=9
# ── T62: connection_pool.connections_created is keyed by ENDPOINT NAME, never an IP ──
# ── T63: the ADAPT scanner fields the proxy publishes are present and in their domain ──
#
# ╔══════════════════════════════════════════════════════════════════════════════╗
# ║ NEITHER GROUP HAS RUN ON THE FLEET. Written with no fleet access; a stub     ║
# ║ harness took PASS, FAIL and APPARATUS on hand-built /metrics bodies.         ║
# ║ The fleet red sides are owed (levers below).                                 ║
# ╚══════════════════════════════════════════════════════════════════════════════╝
#
# T62 — WHY. `/metrics` publishes `connection_pool.connections_created`, a map
# endpoint -> count (field src/metrics.rs:627, filled at :3740 from
# ConnectionKeepaliveStats, serialised under `connection_pool` at :1093). Its key is
# written by MetricsManager::record_connection_created (src/metrics.rs:4925), and the
# string it is handed comes from the two connector call sites in
# src/https_connector.rs (:681 plaintext, :754 TLS) via
# record_connection_created_if_keyable (:472), which file NOTHING on a None key. The
# key is `metrics_endpoint_key` (ConnectionPoolManager::get_metrics_endpoint_key,
# src/connection_pool.rs:871), deliberately NOT `tls_hostname`: when the URI host is
# an IP with no hostname mapping, `tls_hostname` falls back to the IP literal
# (src/https_connector.rs:610). A revert of either call site to `&tls_hostname`
# brings back an IP-literal key, which the unit test cannot see (it exercises the
# key derivation, not the call). T62a/b/c assert, per proxy, that no key parses as
# an IPv4 or IPv6 address (python3 ipaddress.ip_address, also tried with brackets
# and a `:port` suffix stripped), naming the offending keys.
#   Precondition: the map is non-empty (the suite has driven traffic through every
#   proxy by here) — empty is NOT-RUN. An unreachable endpoint, a non-JSON body, a
#   null `connection_pool` or a missing/non-object map is APPARATUS: this is a
#   negative assertion, so an unreadable map must never read as PASS.
#   Discrimination is PARTIAL: the revert yields an IP key only when an IP has no
#   hostname mapping (src/https_connector.rs:605-611, e.g. after remove_ip). The
#   other divergence route (an IP owned by more than one endpoint) yields a wrong
#   HOSTNAME, which T62 cannot call an IP; for that the message echoes the keys in
#   connections_created that are absent from connections_reused, the subset
#   invariant src/metrics.rs:4970 states. It is echoed, not asserted
#   (request recording is gated on keepalive_enabled, src/s3_client.rs:478).
#
# T63 — WHY. The proxy publishes three ADAPT fields inside `write_cache` (serde-flattened, so
# they sit directly under `write_cache`):
#   * `ledger_repair_rotation_remedy` (src/ledger_repair.rs:2597), selected by
#     rotation_remedy_for (src/ledger_repair.rs:2629) and set at assembly from the
#     same response's volume fields and the repair limiter (src/metrics.rs:2928).
#     Domain: "" | the population text (:2601, selected when
#     ledger_repair_rotation_reachable is false, :2637) | the limiter text (:2612,
#     selected when reachable is true and ledger_repair_stalest_age_secs >
#     2 x max(ledger_repair_projected_rotation_secs, 300), :2644). T63a/b/c assert the
#     string is the one rotation_remedy_for selects FROM THE PUBLISHED INPUTS beside
#     it, and that its embedded figures match them (projected seconds and the 86400s
#     window for population; k = scanner_concurrency_k_repair and deferred =
#     scan_deferred_total_repair for limiter). Same response, same values, so this is
#     an identity, not a timing comparison.
#   * `scanner_aggregate_estimate_by_level_{fold,repair}` (src/metrics.rs:2040/:2042),
#     built in ScannerGauges::from_limiters (:2058-2063) from
#     ScannerLimiter::aggregate_estimate (src/scanner_limiter.rs:220): level j ->
#     j x rate[j] for levels with samples >= N_MIN_SAMPLES (3,
#     src/scanner_limiter.rs:38). It is a BTreeMap, so the wire shape is always an
#     object (empty when no level is judged); there is no documented null. A
#     non-finite f64 serialises as null and is outside the domain. T63d/e/f assert,
#     per proxy and per kind: an object; integer keys >= 1; finite non-negative
#     numbers; each key also in scanner_rate_by_level_* with samples >= 3; value ==
#     j x rate[j]; and every published rate level with samples >= 3 present.
#   Missing field on a parseable body is FAIL (a binary that predates the fields); an unreadable
#   endpoint is APPARATUS.
#   Deferral/bypass is NOT constructed here: it needs n >= k concurrent scanners
#   held long enough for a deferred cycle, which the test client cannot drive.
#
# Levers for the fleet red sides: T62_PROXY_LIST=127.0.0.1 (APPARATUS on all nine
# lines); a binary that predates the fields (T63 FAIL, FIELD ABSENT); for T62, a build with the TLS
# call site reverted to `Some(&tls_hostname)` PLUS a removed IP (needs a fault on
# one S3 IP), which is why its fleet red side is owed rather than taken.
#
# Line count: T62 3 lines, T63 6 lines, in every state. Reads /metrics directly by
# instance IP on :9090 (no HTTP_PROXY). No S3 keys, no fixture: nothing to scope by
# RUN_ID. T46 stays last.
# >>> T62 HELPERS (a stub harness sources exactly this block)
read -r -a T62_PROXIES <<< "${T62_PROXY_LIST:-${DV_PROXY_HOSTS}}"
# t62_fetch HOST FILE — the raw /metrics body into FILE; empty FILE on any curl failure.
t62_fetch() {
    curl -sf --connect-timeout 2 --max-time 10 "$(dv_metrics_url "${1}")" -o "$2" 2>/dev/null || : > "$2"
}
# t62_judge ID HOST FILE — one `CLASS|T62x: ...` line. Pure.
t62_judge() {
    python3 - "$@" <<'PY' 2>/dev/null || echo "apparatus|$1: APPARATUS, not product — the T62 judge itself failed on $2, so the verdict is UNKNOWN"
import sys, json, ipaddress
tid, host, path = sys.argv[1], sys.argv[2], sys.argv[3]
def app(why):
    print('apparatus|%s: APPARATUS, not product — %s on %s, so whether any connections_created key is an IP is UNKNOWN' % (tid, why, host))
    sys.exit(0)
try:
    j = json.load(open(path))
except Exception:
    app('/metrics unreachable or not JSON')
cp = j.get('connection_pool') if isinstance(j, dict) else None
if not isinstance(cp, dict):
    app('connection_pool is %s' % ('null' if cp is None else type(cp).__name__))
m = cp.get('connections_created')
if not isinstance(m, dict):
    app('connection_pool.connections_created is %s' % ('absent' if m is None else type(m).__name__))
if not m:
    print('notrun|%s: connection_pool.connections_created is empty on %s — no upstream connection recorded since start, so there is no key to judge' % (tid, host))
    sys.exit(0)
import os
def ipof(k):
    c = [k, k.strip('[]')]
    if k.startswith('[') and ']:' in k:
        c.append(k[1:k.index(']')])
    if k.count(':') == 1:
        c.append(k.rsplit(':', 1)[0])
    for x in c:
        try:
            return ipaddress.ip_address(x)
        except ValueError:
            pass
    return None
# An upstream the configuration names by IP address (an origin, or an endpoint) has no name to file under, so its key
# is that address; such a key is the configuration's, not a call site's.
cfg = set()
for x in os.environ.get('T62_IP_UPSTREAMS', '').split():
    try:
        cfg.add(ipaddress.ip_address(x.strip('[]')))
    except ValueError:
        pass
exempt = sorted(k for k in m if ipof(k) is not None and ipof(k) in cfg)
bad = sorted(k for k in m if ipof(k) is not None and ipof(k) not in cfg)
reused = cp.get('connections_reused')
extra = sorted(set(m) - set(reused)) if isinstance(reused, dict) else 'connections_reused unreadable'
diag = 'keys=%s; created-not-in-reused (diagnostic, src/metrics.rs:4970)=%s' % (sorted(m), extra)
if exempt:
    diag += '; IP-address keys of configured IP-address upstreams, not judged=%s' % exempt
if bad:
    print('fail|%s: connection_pool.connections_created on %s has IP-literal key(s) %s — a connector call site (src/https_connector.rs:681/:754) is filing under the TLS hostname/IP instead of metrics_endpoint_key (%s)' % (tid, host, bad, diag))
else:
    print('pass|%s: no connection_pool.connections_created key on %s parses as an IP address (%s)' % (tid, host, diag))
PY
}
# t63_judge RID EID HOST FILE — two lines: `CLASS|T63<remedy>: ...` then `CLASS|T63<estimate>: ...`. Pure.
t63_judge() {
    python3 - "$@" <<'PY' 2>/dev/null || printf 'apparatus|%s: APPARATUS, not product — the T63 judge itself failed on %s, verdict UNKNOWN\napparatus|%s: APPARATUS, not product — the T63 judge itself failed on %s, verdict UNKNOWN\n' "$1" "$3" "$2" "$3"
import sys, json, math
rid, eid, host, path = sys.argv[1:5]
try:
    j = json.load(open(path))
    if not isinstance(j, dict):
        raise ValueError
except Exception:
    for t in (rid, eid):
        print('apparatus|%s: APPARATUS, not product — /metrics unreachable or not JSON on %s, so the ADAPT fields verdict is UNKNOWN' % (t, host))
    sys.exit(0)
wc = j.get('write_cache')
if not isinstance(wc, dict):
    for t in (rid, eid):
        print('fail|%s: FIELD ABSENT — write_cache is %s on %s (always present since src/metrics.rs:1142)' % (t, 'absent' if wc is None else type(wc).__name__, host))
    sys.exit(0)
def isint(v):
    return isinstance(v, int) and not isinstance(v, bool)
# ── remedy ──
POP = 'Repair rotation projected at '
LIM = 'Rotation progress is behind schedule while scheduling headroom remains: scanner concurrency is limited to k='
keys = ('ledger_repair_rotation_remedy', 'ledger_repair_rotation_reachable', 'ledger_repair_projected_rotation_secs',
        'ledger_repair_stalest_age_secs', 'scanner_concurrency_k_repair', 'scan_deferred_total_repair')
missing = [k for k in keys if k not in wc]
def remedy():
    if missing:
        return 'fail', 'FIELD ABSENT — write_cache lacks %s on %s' % (','.join(missing), host)
    rem, r, p, s, k, d = (wc[x] for x in keys)
    if not isinstance(rem, str):
        return 'fail', 'ledger_repair_rotation_remedy is %s, not a string, on %s' % (type(rem).__name__, host)
    if not (r is None or isinstance(r, bool)) or not all(v is None or (isint(v) and v >= 0) for v in (p, s)) \
            or not (isint(k) and k >= 0 and isint(d) and d >= 0):
        return 'fail', 'remedy inputs outside their types on %s: reachable=%r projected=%r stalest=%r k=%r deferred=%r' % (host, r, p, s, k, d)
    # rotation_remedy_for, src/ledger_repair.rs:2629-2650
    if r is False:
        want = 'population'
    elif r is True and p is not None and s is not None and s > max(p, 300) * 2:
        want = 'limiter'
    else:
        want = 'empty'
    got = 'population' if rem.startswith(POP) else 'limiter' if rem.startswith(LIM) else 'empty' if rem == '' else 'other'
    ins = 'reachable=%r projected=%r stalest=%r k=%r deferred=%r' % (r, p, s, k, d)
    if got != want:
        return 'fail', 'ledger_repair_rotation_remedy on %s is the %s text but rotation_remedy_for selects %s from the published inputs (%s; remedy=%r)' % (host, got, want, ins, rem[:160])
    if got == 'population':
        frag = '%s%ss against a 86400s window' % (POP, 'unknown' if p is None else p)
        if not rem.startswith(frag):
            return 'fail', 'population remedy on %s does not embed the published figures (want prefix %r; %s; remedy=%r)' % (host, frag, ins, rem[:160])
    if got == 'limiter':
        frag = '%s%d and the limiter deferred %d consolidation cycles' % (LIM, k, d)
        if not rem.startswith(frag):
            return 'fail', 'limiter remedy on %s does not embed scanner_concurrency_k_repair/scan_deferred_total_repair (want prefix %r; remedy=%r)' % (host, frag, rem[:200])
    return 'pass', 'ledger_repair_rotation_remedy on %s is the %s case, as rotation_remedy_for selects from %s' % (host, got, ins)
c, msg = remedy()
print('%s|%s: %s' % (c, rid, msg))
# ── aggregate estimates ──
def estimate():
    out = []
    for kind in ('fold', 'repair'):
        names = ['scanner_aggregate_estimate_by_level_' + kind, 'scanner_rate_by_level_' + kind, 'scanner_samples_by_level_' + kind]
        absent = [n for n in names if n not in wc]
        if absent:
            return 'fail', 'FIELD ABSENT — write_cache lacks %s on %s' % (','.join(absent), host)
        est, rate, smp = (wc[n] for n in names)
        if not all(isinstance(x, dict) for x in (est, rate, smp)):
            return 'fail', '%s: estimate/rate/samples are %s, not objects, on %s' % (kind, [type(x).__name__ for x in (est, rate, smp)], host)
        errs = []
        for key, v in est.items():
            try:
                lv = int(key)
            except ValueError:
                errs.append('key %r not an integer level' % key)
                continue
            if lv < 1:
                errs.append('level %d < 1' % lv)
            if isinstance(v, bool) or not isinstance(v, (int, float)) or not math.isfinite(v) or v < 0:
                errs.append('level %s value %r not a finite non-negative number' % (key, v))
                continue
            rv, sv = rate.get(key), smp.get(key)
            if key not in rate or isinstance(rv, bool) or not isinstance(rv, (int, float)):
                errs.append('level %s not in scanner_rate_by_level_%s' % (key, kind))
                continue
            if not isint(sv) or sv < 3:
                errs.append('level %s published with samples=%r < 3' % (key, sv))
            if abs(v - lv * rv) > 1e-9 * max(1.0, abs(v)):
                errs.append('level %s: %r != %d x %r' % (key, v, lv, rv))
        judged = sorted(k for k, sv in smp.items() if isint(sv) and sv >= 3 and k in rate)
        lost = [k for k in judged if k not in est]
        if lost:
            errs.append('judged level(s) %s (samples >= 3) missing from the estimate' % lost)
        if errs:
            return 'fail', 'scanner_aggregate_estimate_by_level_%s on %s outside its domain: %s' % (kind, host, '; '.join(errs))
        out.append('%s levels=%s' % (kind, sorted(est, key=lambda x: int(x)) if est else 'none judged'))
    return 'pass', 'scanner_aggregate_estimate_by_level_{fold,repair} on %s are objects of finite non-negative j x rate[j] over exactly the levels with >= 3 samples (%s)' % (host, '; '.join(out))
c, msg = estimate()
print('%s|%s: %s' % (c, eid, msg))
PY
}
# t62_t63_run — fetch each proxy once and emit T62a-c then T63a-c (remedy) and T63d-f
# (estimates), nine lines in every state.
t62_t63_run() {
    local i host f r62='' r63a='' r63b='' out x y z
    local ids62=(T62a T62b T62c) idsr=(T63a T63b T63c) idse=(T63d T63e T63f)
    local none='APPARATUS, not product — the judge printed nothing for'
    for i in 0 1 2; do
        host="${T62_PROXIES[$i]:-unset}"
        f="${WORKDIR}/t62-${i}.json"
        # Line i reads the (i+1)th proxy of proxy.hosts: NOT-RUN, not a judge of nothing, when fewer are listed.
        if [[ "$host" == unset ]]; then
            x="PRECONDITION MISSING: reads proxy $((i + 1)) of proxy.hosts, so needs $((i + 1)) distinct proxies; ${DV_CONFIG_PATH} lists ${#T62_PROXIES[@]}"
            r62+="notrun|${ids62[$i]}: ${x}"$'\n'; r63a+="notrun|${idsr[$i]}: ${x}"$'\n'; r63b+="notrun|${idse[$i]}: ${x}"$'\n'
            continue
        fi
        if [[ "$host" == unset ]]; then : > "$f"; else t62_fetch "$host" "$f"; fi
        # Exactly one line per id whatever the judge printed (count invariance).
        x=$(T62_IP_UPSTREAMS="$T62_IP_UPSTREAMS" t62_judge "${ids62[$i]}" "$host" "$f" | sed -n 1p)
        out=$(t63_judge "${idsr[$i]}" "${idse[$i]}" "$host" "$f")
        y=$(sed -n 1p <<< "$out"); z=$(sed -n 2p <<< "$out")
        [[ -n "$x" ]] || x="apparatus|${ids62[$i]}: $none $host"
        [[ -n "$y" ]] || y="apparatus|${idsr[$i]}: $none $host"
        [[ -n "$z" ]] || z="apparatus|${idse[$i]}: $none $host"
        r62+="$x"$'\n'; r63a+="$y"$'\n'; r63b+="$z"$'\n'
    done
    printf '%s%s%s' "$r62" "$r63a" "$r63b"
}
# t62_emit LINES — CLASS|message lines to the outcome helpers.
t62_emit() {
    local line t63_marked=0
    while IFS= read -r line; do
        [[ -n "$line" ]] || continue
        if (( t63_marked == 0 )) && [[ "${line#*|}" == T63* ]]; then
            t63_marked=1
            echo ""
            echo "T63: the ADAPT scanner fields are present and in their domain"
            echo "  GROUP_START_EPOCH T63 $(date +%s)"
        fi
        case "${line%%|*}" in
            pass) pass "${line#*|}" ;;
            apparatus) apparatus "${line#*|}" ;;
            notrun) notrun "${line#*|}" ;;
            *) fail "${line#*|}" ;;
        esac
    done <<< "$1"
}
# <<< T62 HELPERS
echo ""
echo "T62/T63: connections_created keys are endpoint names; ADAPT fields present and in domain"
echo "  GROUP_START_EPOCH T62 $(date +%s)"
# The configuration's upstreams written as IP addresses: proxy.endpoint_url and the origins.
T62_IP_UPSTREAMS=""
dv_is_ip_literal "$DV_ENDPOINT_HOST" && T62_IP_UPSTREAMS+="${DV_ENDPOINT_HOST} "
for t62_u in ${DV_ORIGINS_S3_COMPATIBLE_ENDPOINT:-} ${DV_ORIGINS_S3_COMPATIBLE_TLS_ENDPOINTS:-} ${DV_ORIGINS_SILENT_ENDPOINT:-}; do
    t62_u="$(dv_url_host "http://${t62_u#*://}")"
    [[ -n "$t62_u" ]] && dv_is_ip_literal "$t62_u" && T62_IP_UPSTREAMS+="${t62_u} "
done
t62_emit "$(t62_t63_run)"
