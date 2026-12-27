# DV_GROUP=T85 DV_ORDER=0810 DV_LINES=5 DV_PLACEMENT=core-destructive (header written by split.py)
DV_GROUP=T85
DV_ORDER=0810
DV_LINES=5
# >>> GROUP T85 (selectable alone: DV_ONLY_GROUP=T85; the selector near the top extracts exactly this block)
# ── T85: the listener connection cap, the header-read timeout and a held tunnel, through a checkpoint on the pinned proxy ──
echo ""
echo "T85: the listener connection cap, the header-read timeout and a held CONNECT tunnel on the pinned proxy (checkpoint, restored)"
echo "  GROUP_START_EPOCH T85 $(date +%s)"
# PREDICATE. One ConnectionLimiter (src/accept_policy.rs) counts the connections of
#   port 80, the 443 passthrough and the TLS listener; past server.max_connections (default 10000) an accepted connection is closed at
#   accept with no byte read and refused_connection_cap_total moves. server.header_read_timeout (default 75 s) closes a connection whose
#   first request head has not arrived and moves header_read_timeouts_total. A CONNECT tunnel keeps its connection's slot while it is
#   held (the PermitIo case, which no unit-test fixture could build). /metrics publishes all of it under connection_limits.
# CHECKPOINT (the T40 pattern, on the pinned proxy only). The shared config is backed up, server.max_connections: T85_CAP (4) and
#   server.header_read_timeout: "T85_HRT s" (5) are inserted under server:, P1 is restarted through the restart hook, and once its uptime shows the
#   restart the file is restored and compared with the backup (cmp), so P1 alone runs the small values. After the arms P1 is restarted
#   again on the restored file. 3.0.7 ignores both fields (no deny_unknown_fields), so the restart works on it too.
# T85a: P1 reports connection_limits.max_connections = 4 after the restart. T85b: sockets opened one at a time to port 80 (each checked
#   0.5 s after its connect) until one is closed by the proxy with no byte; PASS when one was and refused_connection_cap_total rose.
#   T85c: one silent socket closes within [T85_HRT - 1, T85_HRT + 10] s and header_read_timeouts_total rose. T85d: a CONNECT tunnel to
#   S3 (s3.dualstack.<region>.amazonaws.com:443) through the TLS listener (TLS_PORT, 3129: the only listener that handles CONNECT,
#   src/tls_proxy_listener.rs:323; port 80 answers 405) is held; open_connections during it is at least one above the reading before
#   it, the cap refuses a port-80 socket after at most (cap - before) more (so the tunnel holds a slot of the shared cap), and
#   open_connections falls below the during reading within 10 s of closing it. T85e: the shared config is cmp-identical to its backup and P1 was restarted on it and no longer
#   reports max_connections 4.
# RED ON 3.0.7: T85a FAIL NOCAP (no connection_limits), T85b FAIL (no socket closed), T85c FAIL (the silent socket stays open 30 s),
#   T85d FAIL NOCAP; T85e PASS (the restore works on any binary).
# Runs before T46, after every other group: its two restarts reset P1's per-process counters and consume T39b's cold state.
# FIXED LINE COUNT: five (T85a-T85e) in every state.
# RUN ALONE: DV_ONLY_GROUP=T85 bash deployment-verification.sh --allow-destructive
T85_PROXY="${T85_PROXY:-${DV_P1}}"
T85_CFG="${T85_CFG:-${DV_FLEET_CONFIG}}"
T85_CAP=4
T85_HRT=5
T85_BAK="${WORKDIR}/t85-config.bak"
# t85_lim FIELD — connection_limits.FIELD on the pinned proxy (or "uptime": uptime_seconds): a number, ABSENT or UNREADABLE.
t85_lim() {
    curl -s --connect-timeout 2 --max-time 10 "$(dv_metrics_url "${T85_PROXY}")" 2>/dev/null | python3 -c '
import json, sys
try:
    d = json.load(sys.stdin)
except Exception:
    print("UNREADABLE"); sys.exit(0)
f = sys.argv[1]
if f == "uptime":
    v = d.get("uptime_seconds")
elif not isinstance(d.get("connection_limits"), dict):
    v = "ABSENT"
else:
    v = d["connection_limits"].get(f, "ABSENT")
print(v if (isinstance(v, int) and not isinstance(v, bool)) or v == "ABSENT" else "UNREADABLE")
' "$1" 2>/dev/null || echo UNREADABLE
}
# t85_restart — restart the pinned proxy through the restart hook and wait for its uptime to show it; prints "OK <s>" or the cause.
t85_restart() {
    local cmd t0 up=""
    t0=$(date +%s)
    if ! cmd=$(dv_restart_start "$T85_PROXY" 2>"${WORKDIR}/t85-restart.err"); then
        echo "send-command rejected: ${cmd} $(head -c 200 "${WORKDIR}/t85-restart.err" 2>/dev/null | tr '\n' ' ')"; return 0
    fi
    for _ in $(seq 1 60); do
        sleep 3
        up=$(t85_lim uptime)
        if [[ "$up" =~ ^[0-9]+$ ]] && (( up <= $(date +%s) - t0 + 2 )); then echo "OK $(( $(date +%s) - t0 ))"; return 0; fi
    done
    echo "no restart of ${T85_PROXY} seen within 180 s of command ${cmd} (uptime ${up})"
}
# t85_edit — insert the checkpoint fields under the top-level server: block; prints OK or why it refused.
t85_edit() {
    python3 - "$T85_CFG" "$T85_CAP" "$T85_HRT" <<'T85EDIT' 2>&1 | tail -1
import re, sys
p, cap, hrt = sys.argv[1], sys.argv[2], sys.argv[3]
lines = open(p).read().split("\n")
idx = [i for i, l in enumerate(lines) if re.match(r"^server:\s*(#.*)?$", l)]
if len(idx) != 1:
    print("want exactly one top-level 'server:' line in %s, found %d" % (p, len(idx))); sys.exit(0)
i = idx[0]
j = i + 1
while j < len(lines) and (lines[j].startswith((" ", "\t")) or not lines[j].strip()):
    j += 1
block = lines[i + 1:j]
for k in ("max_connections", "header_read_timeout"):
    if any(re.match(r"^\s+%s:" % k, l) for l in block):
        print("server.%s is already set in %s, so the checkpoint would not be the only change" % (k, p)); sys.exit(0)
ind = next((re.match(r"^(\s+)", l).group(1) for l in block if l.strip() and not l.strip().startswith("#")), "  ")
lines[i + 1:i + 1] = ["%smax_connections: %s" % (ind, cap), '%sheader_read_timeout: "%ss"' % (ind, hrt)]
open(p, "w").write("\n".join(lines))
print("OK")
T85EDIT
}
# t85_sock MODE — a socket probe against port 80 of the pinned proxy (cap | hrt | tunnel); one summary line.
t85_sock() {
    python3 - "$T85_PROXY" "$1" "$T85_CAP" "${TLS_PORT:-3129}" <<'T85PY' 2>&1 | tail -1
import json, os, select, socket, ssl, sys, time, urllib.request
host, mode, cap, tls_port = sys.argv[1], sys.argv[2], int(sys.argv[3]), int(sys.argv[4])
nop = urllib.request.build_opener(urllib.request.ProxyHandler({}))
def metric(f):
    try:
        d = json.load(nop.open("http://%s:%s/metrics" % (host, os.environ["DV_PROXY_METRICS_PORT"]), timeout=5))
    except Exception:
        return "UNREADABLE"
    if not isinstance(d.get("connection_limits"), dict):
        return "ABSENT"
    v = d["connection_limits"].get(f)
    return v if isinstance(v, int) else "UNREADABLE"
def opn():
    return socket.create_connection((host, int(os.environ["DV_PROXY_PORT"])), timeout=2)
def closed(s, wait):
    r, _, _ = select.select([s], [], [], wait)
    if not r:
        return False
    try:
        return s.recv(1, socket.MSG_PEEK) == b""
    except OSError:
        return True
def fill(limit):
    socks = []
    for k in range(1, limit + 1):
        s = opn()
        socks.append(s)
        if closed(s, 0.5):
            return k, socks
    return 0, socks
try:
    if mode == "cap":
        k, socks = fill(2 * cap)
        still = sum(1 for o in socks[:-1] if not closed(o, 0)) if k else len(socks)
        print("REFUSED %d %d" % (k, still) if k else "NONE %d %d" % (2 * cap, still))
        for o in socks:
            o.close()
    elif mode == "hrt":
        s = opn()
        t0 = time.monotonic()
        print("CLOSED %.1f" % (time.monotonic() - t0) if closed(s, 30) else "OPEN 30")
        s.close()
    elif mode == "tunnel":
        before = metric("open_connections")
        ctx = ssl.create_default_context()
        ctx.check_hostname = False
        ctx.verify_mode = ssl.CERT_NONE
        t = ctx.wrap_socket(socket.create_connection((host, tls_port), timeout=5))
        t.sendall(("CONNECT %s:443 HTTP/1.1\r\nHost: %s:443\r\n\r\n" % (os.environ["DV_DIRECT_HOST"], os.environ["DV_DIRECT_HOST"])).encode())
        t.settimeout(10)
        head = b""
        while b"\r\n\r\n" not in head:
            ch = t.recv(1024)
            if not ch:
                break
            head += ch
        status = head.split(b"\r\n", 1)[0].decode("latin-1", "replace").replace(" ", "_") or "none"
        time.sleep(1)
        during = metric("open_connections")
        k, socks = fill(cap)
        for o in socks:
            o.close()
        t.close()
        after = during
        for _ in range(10):
            time.sleep(1)
            after = metric("open_connections")
            if isinstance(after, int) and isinstance(during, int) and after < during:
                break
        print("TUNNEL %s %s %s %s %d" % (status, before, during, after, k))
except OSError as e:
    print("CONNECTFAIL %s" % str(e).replace(" ", "_"))
T85PY
}
T85_RS1="not attempted"; T85_RS2="not attempted"; T85_RESTORE="not needed"; T85_E=""
# The checkpoint needs a proxy configuration to change (a restart is always there: run.sh runs this group only when
# opt_in.destructive lists restart, and the configuration then requires restart.command).
if [[ -z "$T85_CFG" ]]; then
    T85_PRE="proxy_config.file is not set in ${DV_CONFIG_PATH}, so there is no proxy configuration to put the checkpoint in"
elif ! cp -p "$T85_CFG" "$T85_BAK" 2>/dev/null || ! cmp -s "$T85_CFG" "$T85_BAK"; then
    T85_PRE="the shared config ${T85_CFG} could not be backed up from this client"
else
    T85_E=$(t85_edit)
    if [[ "$T85_E" != OK ]]; then
        cp -p "$T85_BAK" "$T85_CFG" 2>/dev/null
        T85_PRE="the checkpoint edit refused: ${T85_E}"
    else
        T85_RS1=$(t85_restart)
        cp -p "$T85_BAK" "$T85_CFG" && cmp -s "$T85_CFG" "$T85_BAK" && T85_RESTORE="restored" || T85_RESTORE="RESTORE FAILED"
        echo "    T85 checkpoint: restart ${T85_RS1}; shared config ${T85_RESTORE} (cmp against ${T85_BAK})"
        if [[ "$T85_RS1" == OK* ]]; then T85_PRE=""; else T85_PRE="the restart of ${T85_PROXY} with the checkpoint was not seen: ${T85_RS1}"; fi
    fi
fi
if [[ -n "$T85_PRE" ]]; then
    for t85_id in T85a T85b T85c T85d; do notrun "${t85_id}: PRECONDITION MISSING: ${T85_PRE}"; done
else
    T85_MAX=$(t85_lim max_connections)
    if [[ "$T85_MAX" == "$T85_CAP" ]]; then
        pass "T85a: ${T85_PROXY} restarted on the checkpoint and reports connection_limits.max_connections ${T85_MAX}"
    elif [[ "$T85_MAX" == ABSENT ]]; then
        fail "T85a: NOCAP: ${T85_PROXY} restarted with server.max_connections ${T85_CAP} but publishes no connection_limits: this binary has no listener connection cap (3.0.7 and earlier ignore the field)"
    elif [[ "$T85_MAX" == UNREADABLE ]]; then
        apparatus "T85a: /metrics on ${T85_PROXY} was unreadable after the restart; product verdict UNKNOWN"
    else
        fail "T85a: ${T85_PROXY} restarted with server.max_connections ${T85_CAP} but reports connection_limits.max_connections ${T85_MAX}"
    fi
    # T85b: the connection cap.
    T85_R0=$(t85_lim refused_connection_cap_total); T85_B=$(t85_sock cap); sleep 1; T85_R1=$(t85_lim refused_connection_cap_total)
    read -r _ T85_BK T85_BS <<< "$T85_B"
    if [[ "$T85_B" == CONNECTFAIL* ]]; then
        apparatus "T85b: a connection to ${T85_PROXY}:${DV_PROXY_PORT} failed (${T85_B}); product verdict UNKNOWN"
    elif [[ "$T85_B" == REFUSED* && "$T85_R0" =~ ^[0-9]+$ && "$T85_R1" =~ ^[0-9]+$ ]] && (( T85_R1 > T85_R0 )); then
        pass "T85b: with max_connections ${T85_CAP}, connection ${T85_BK} was closed at accept with no byte (${T85_BS} earlier ones still open), and refused_connection_cap_total rose ${T85_R0} -> ${T85_R1}"
    elif [[ "$T85_B" == NONE* ]]; then
        fail "T85b: with server.max_connections ${T85_CAP} set, none of $(( 2 * T85_CAP )) connections to ${T85_PROXY}:${DV_PROXY_PORT} was closed at accept (${T85_B}; refused_connection_cap_total ${T85_R0} -> ${T85_R1}): no connection cap applies"
    else
        fail "T85b: the connection cap: probe '${T85_B}', refused_connection_cap_total ${T85_R0} -> ${T85_R1} (want a connection closed at accept and the counter risen)"
    fi
    # T85c: the header-read timeout.
    T85_H0=$(t85_lim header_read_timeouts_total); T85_C=$(t85_sock hrt); sleep 1; T85_H1=$(t85_lim header_read_timeouts_total)
    T85_CS="${T85_C#CLOSED }"; T85_CS="${T85_CS%%.*}"
    if [[ "$T85_C" == CONNECTFAIL* ]]; then
        apparatus "T85c: a connection to ${T85_PROXY}:${DV_PROXY_PORT} failed (${T85_C}); product verdict UNKNOWN"
    elif [[ "$T85_C" == CLOSED* && "$T85_CS" =~ ^[0-9]+$ && "$T85_H0" =~ ^[0-9]+$ && "$T85_H1" =~ ^[0-9]+$ ]] && (( T85_CS >= T85_HRT - 1 && T85_CS <= T85_HRT + 10 && T85_H1 > T85_H0 )); then
        pass "T85c: a connection that sent nothing was closed after ${T85_C#CLOSED } s with header_read_timeout ${T85_HRT}s, and header_read_timeouts_total rose ${T85_H0} -> ${T85_H1}"
    elif [[ "$T85_C" == OPEN* ]]; then
        fail "T85c: a connection that sent nothing was still open after 30 s with server.header_read_timeout ${T85_HRT}s set (header_read_timeouts_total ${T85_H0} -> ${T85_H1}): no header-read timeout applies"
    else
        fail "T85c: the header-read timeout: probe '${T85_C}' (want closed within [$(( T85_HRT - 1 )), $(( T85_HRT + 10 ))] s), header_read_timeouts_total ${T85_H0} -> ${T85_H1}"
    fi
    # T85d: a held CONNECT tunnel keeps its slot.
    # The TLS listener is the only one that handles CONNECT, so without it no tunnel can be held.
    if [[ "${DV_TLS_ENABLED:-false}" == true ]]; then T85_D=$(t85_sock tunnel); else T85_D="NOTLS"; fi
    read -r _ T85_DS T85_DB T85_DD T85_DA T85_DK <<< "$T85_D"
    if [[ "$T85_D" == NOTLS ]]; then
        notrun "T85d: PRECONDITION MISSING: tls.enabled is not true in ${DV_CONFIG_PATH}, so the proxy has no TLS listener, the only listener that handles CONNECT, and no tunnel can be held; enable the TLS listener and set tls.enabled to run it"
    elif [[ "$T85_D" == CONNECTFAIL* || "$T85_D" != TUNNEL* ]]; then
        apparatus "T85d: the tunnel probe to ${T85_PROXY}:${TLS_PORT:-3129} failed (${T85_D}); product verdict UNKNOWN"
    elif [[ "$T85_DS" != *_200* ]]; then
        apparatus "T85d: the CONNECT to ${DV_DIRECT_HOST}:443 through ${T85_PROXY}:${TLS_PORT:-3129} was answered '${T85_DS//_/ }', not 200, so no tunnel was held; product verdict UNKNOWN"
    elif [[ "$T85_DB" == ABSENT || "$T85_DD" == ABSENT ]]; then
        fail "T85d: NOCAP: a CONNECT tunnel through ${T85_PROXY} was held but it publishes no connection_limits.open_connections (3.0.7 and earlier), so the tunnel's slot cannot be shown"
    elif ! [[ "$T85_DB" =~ ^[0-9]+$ && "$T85_DD" =~ ^[0-9]+$ && "$T85_DA" =~ ^[0-9]+$ ]]; then
        apparatus "T85d: open_connections unreadable around the tunnel (before ${T85_DB}, during ${T85_DD}, after ${T85_DA}); product verdict UNKNOWN"
    elif (( T85_DD >= T85_DB + 1 && T85_DK >= 1 && T85_DK <= T85_CAP - T85_DB && T85_DA < T85_DD )); then
        pass "T85d: a held CONNECT tunnel to S3 through ${T85_PROXY}:${TLS_PORT:-3129} kept its slot: open_connections ${T85_DB} before, ${T85_DD} during, ${T85_DA} after; with it held the cap refused connection ${T85_DK} (at most cap - before = $(( T85_CAP - T85_DB )))"
    else
        fail "T85d: a held CONNECT tunnel to S3: open_connections ${T85_DB} before, ${T85_DD} during, ${T85_DA} after, the cap refused connection ${T85_DK} with it held (want during >= before + 1, a refusal at 1..$(( T85_CAP - T85_DB )), after < during): the tunnel did not hold its slot, or kept it after it closed"
    fi
fi
# T85e: the restore. The file was restored right after the first restart; restart P1 again so it runs the deployed config.
if [[ "$T85_E" == OK ]]; then
    T85_RS2=$(t85_restart)
    T85_MAX2=$(t85_lim max_connections)
    if [[ "$T85_RESTORE" != restored ]] || ! cmp -s "$T85_CFG" "$T85_BAK"; then
        fail "T85e: RESTOREFAILED: the shared config ${T85_CFG} is not cmp-identical to its backup ${T85_BAK} (copy it back by hand before any restart); restart ${T85_RS2}"
    elif [[ "$T85_RS2" != OK* ]]; then
        apparatus "T85e: the shared config is cmp-identical to its backup, but the second restart of ${T85_PROXY} was not seen (${T85_RS2}), so it may still run the checkpoint; restart it by hand"
    elif [[ "$T85_MAX2" == "$T85_CAP" ]]; then
        fail "T85e: ${T85_PROXY} restarted on the restored config but still reports max_connections ${T85_MAX2}"
    else
        pass "T85e: the shared config is cmp-identical to its backup and ${T85_PROXY} restarted on it (${T85_RS2}; max_connections now ${T85_MAX2})"
    fi
else
    notrun "T85e: no checkpoint was taken (${T85_PRE}), so there is nothing to restore; the shared config is $(cmp -s "$T85_CFG" "$T85_BAK" 2>/dev/null && echo "cmp-identical to its backup" || echo "UNCHECKED")"
fi
# <<< GROUP T85
