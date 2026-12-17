# DV_GROUP=T81 DV_ORDER=0760 DV_LINES=2 DV_PLACEMENT=core-destructive (header written by split.py)
DV_GROUP=T81
DV_ORDER=0760
DV_LINES=2
if [[ " ${DV_LIBS_LOADED} " != *" staging "* ]]; then DV_LIBS_LOADED+=" staging"; [[ -f "${DV_ROOT}/lib/staging.sh" ]] && source "${DV_ROOT}/lib/staging.sh"; [[ -n "${DV_LAYER_DIR}" && -f "${DV_LAYER_DIR}/lib/staging.sh" ]] && source "${DV_LAYER_DIR}/lib/staging.sh"; fi
if [[ " ${DV_LIBS_LOADED} " != *" acct "* ]]; then DV_LIBS_LOADED+=" acct"; [[ -f "${DV_ROOT}/lib/acct.sh" ]] && source "${DV_ROOT}/lib/acct.sh"; [[ -n "${DV_LAYER_DIR}" && -f "${DV_LAYER_DIR}/lib/acct.sh" ]] && source "${DV_LAYER_DIR}/lib/acct.sh"; fi
# >>> GROUP T81 (selectable alone: DV_ONLY_GROUP=T81; the selector near the top evaluates HELPERS STAGING and HELPERS ACCT first)
echo ""
echo "T81: requests answered while a proxy shuts down are in its access log after the restart"
echo "  GROUP_START_EPOCH T81 $(date +%s)"
# ── T81: requests answered while a proxy shuts down are in its access log after the restart ──
#
# PREDICATE. The shutdown coordinator flushes the access-log buffer at the start of its teardown and stops the flush timer; connections that are
#   already open keep serving until the runtime stops, and their records stayed in the buffer and were lost. 3.0.6 adds
#   shutdown::flush_access_log_at_exit (src/shutdown.rs:343, called last in async_main, src/main.rs:1125).
# FIXTURE. Eight keep-alive connections to the pinned proxy (P1, T46_RESTART_PROXY_IP's default) each send GETs of one cached presigned object
#   in a loop with a unique User-Agent per request, recorded client-side only when the response is 200. `systemctl restart s3-proxy` is sent through the restart hook
#   (as T46 does) ten seconds in. After the proxy is healthy again and the flush interval has passed, every answered User-Agent is looked up
#   in the access log directory. LOST = answered and not logged.
# THRESHOLD. T81b passes at LOST <= 50 with no record lost after the restart. 3.0.6's own residual (responses completed after the exit flush) is a few records, while the
#   unfixed binary loses everything answered after the coordinator's flush, hundreds at this request rate. The figures are printed either way.
# FIXED LINE COUNT: two. This group restarts a proxy (like T46) so it sits just before T46.
t81_run() {
    local px="${T46_RESTART_PROXY_IP:-${DV_P1}}" key="$(dv_key t81/obj.bin)" url cmd answered logged lost
    local enabled i healthy=0
    enabled=$(dv_access_log_enabled)
    if [[ "$enabled" != "true" ]]; then
        notrun "T81a: skipped, access_log_enabled is '${enabled}' in the deployed config (the same precondition as T46a)"
        notrun "T81b: skipped, access logging is not enabled"
        return 0
    fi
    stg_write_helpers
    STG_PURGE_PREFIXES="${STG_PURGE_PREFIXES:-} ${RUN_ID}/t81"
    head -c 65536 /dev/urandom > "${WORKDIR}/t81.bin"
    HTTP_PROXY="$(dv_px "${px}")" NO_PROXY="169.254.169.254" aws s3api put-object --bucket "$BUCKET" --key "$key" --body "${WORKDIR}/t81.bin" --endpoint-url "$ENDPOINT" --region "${DV_S3_REGION}" >/dev/null 2>&1 || true
    url=$(acct_presign "$key")
    cat > "${WORKDIR}/t81-flood.py" <<'T81PY'
# t81-flood.py PROXY URL TAG SECS OUT — keep-alive GET loops, unique User-Agent per request (acct-TAG-WORKER-SEQ); each answered one is
# written to OUT as "UA EPOCH_SECONDS" so the check can place it before or after the restart.
import os, sys, time, threading, http.client
from urllib.parse import urlsplit
px, url, tag, secs, out = sys.argv[1], sys.argv[2], sys.argv[3], float(sys.argv[4]), sys.argv[5]
u = urlsplit(url)
target = u.path + "?" + u.query
answered = []
lock = threading.Lock()
end = time.time() + secs
def worker(w):
    n = 0
    c = None
    while time.time() < end:
        try:
            if c is None:
                c = http.client.HTTPConnection(px, int(os.environ["DV_PROXY_PORT"]), timeout=5)
            n += 1
            ua = "acct-%s-%d-%d" % (tag, w, n)
            c.request("GET", "http://%s%s" % (u.netloc, target), headers={"User-Agent": ua, "Host": u.netloc})
            r = c.getresponse()
            r.read()
            if r.status == 200:
                with lock:
                    answered.append("%s %.3f" % (ua, time.time()))
        except Exception:
            c = None
            time.sleep(0.2)
ts = [threading.Thread(target=worker, args=(i,)) for i in range(8)]
[t.start() for t in ts]
[t.join() for t in ts]
open(out, "w").write("\n".join(answered) + "\n")
T81PY
    # Warm the object and confirm the flood works before the restart.
    curl -s -o /dev/null --max-time 30 --proxy "$(dv_px "${px}")" "$url" || true
    python3 "${WORKDIR}/t81-flood.py" "$px" "$url" "${DV_RUN_EPOCH}" 40 "${WORKDIR}/t81-answered.txt" &
    local flood=$!
    sleep 10
    cmd=$(dv_restart_start "$px" 2>"${WORKDIR}/t81-restart.err") || { echo "$cmd" >> "${WORKDIR}/t81-restart.err"; cmd=RESTART_FAILED; }
    wait "$flood" 2>/dev/null || true
    for (( i = 0; i < 40; i++ )); do
        curl -sf --connect-timeout 2 --max-time 5 "$(dv_health_url "${px}")" >/dev/null 2>&1 && { healthy=1; break; }
        sleep 3
    done
    sleep 15
    # `grep -c` prints its one number and exits 1 on zero matches, so `|| true` (never `|| echo 0`, which printed a second line); an
    # unreadable file leaves it empty, which the guard turns into 0.
    answered=$(grep -c . "${WORKDIR}/t81-answered.txt" 2>/dev/null || true)
    [[ "$answered" =~ ^[0-9]+$ ]] || answered=0
    if [[ "$cmd" == "RESTART_FAILED" || -z "$cmd" ]]; then
        apparatus "T81a: the proxy restart could not be sent (restart hook: $(head -c 200 "${WORKDIR}/t81-restart.err" | tr '\n' ' ')); product verdict UNKNOWN"
        apparatus "T81b: no restart happened; product verdict UNKNOWN"
        return 0
    fi
    if (( healthy == 1 && answered > 1000 )); then
        pass "T81a: ${answered} requests were answered with 200 over 40 s across a restart of ${px} (restart ${cmd}); the proxy is healthy again"
    else
        apparatus "T81a: the fixture did not run as designed (answered=${answered}, healthy=${healthy}); product verdict UNKNOWN"
    fi
    logged=$(python3 - "${WORKDIR}/t81-answered.txt" "$ACCT_ACCESS_LOG_DIR" "${DV_RUN_EPOCH}" 2>/dev/null <<'T81CHK' || echo UNREADABLE
import os, re, sys
at = {}
for l in open(sys.argv[1]):
    p = l.split()
    if len(p) == 2:
        at[p[0]] = float(p[1])
ans = set(at)
seen = set()
pat = re.compile(r"acct-%s-\d+-\d+" % re.escape(sys.argv[3]))
for root, _, files in os.walk(sys.argv[2]):
    for f in files:
        try:
            with open(os.path.join(root, f), errors="replace") as fh:
                for line in fh:
                    for m in pat.findall(line):
                        seen.add(m)
        except OSError:
            pass
# The restart is the longest silence in the answered stream (every worker's connection fails over it); a record answered at or before the
# silence's start was answered by the OLD process. Per-worker sequence numbers (the UA's last field) give each worker's last answer before it.
ts = sorted(at.values())
gap_start, gap = 0.0, 0.0
for a, b in zip(ts, ts[1:]):
    if b - a > gap:
        gap, gap_start = b - a, a
lost = ans - seen
before = sum(1 for u in lost if at[u] <= gap_start + 0.001)
last_before = {}
for u, t in at.items():
    if t <= gap_start + 0.001:
        w = u.rsplit("-", 2)[1]
        last_before[w] = max(last_before.get(w, 0), int(u.rsplit("-", 1)[1]))
lost_seq = {}
for u in lost:
    w = u.rsplit("-", 2)[1]
    lost_seq.setdefault(w, []).append(int(u.rsplit("-", 1)[1]))
detail = ";".join("w%s:last_answered_before=%d,lost_seq=%d..%d" % (w, last_before.get(w, 0), min(s), max(s)) for w, s in sorted(lost_seq.items()))
print(len(ans & seen), before, len(lost) - before, "%.1f" % gap, detail or "none")
T81CHK
)
    local l_before l_after l_gap l_detail
    read -r logged l_before l_after l_gap l_detail <<< "$logged"
    if ! [[ "$logged" =~ ^[0-9]+$ && "$l_before" =~ ^[0-9]+$ && "$l_after" =~ ^[0-9]+$ ]]; then
        apparatus "T81b: the access log directory ${ACCT_ACCESS_LOG_DIR} could not be searched ('${logged}'); product verdict UNKNOWN"
        return 0
    fi
    lost=$(( answered - logged ))
    echo "    T81 attribution: restart = the longest silence in the answered stream (${l_gap}s); lost ${lost} = ${l_before} answered before it (by the old process) + ${l_after} after it; per worker: ${l_detail}"
    # Threshold 50: 3.0.6 lost 38 records answered before a restart, the
    # known gap between the exit flush and the 5 s runtime shutdown; 3.0.5 lost 476. Records lost AFTER the
    # restart still fail at any count (the elif below).
    if (( lost <= 50 && l_after == 0 )); then
        pass "T81b: answered=${answered} logged=${logged} lost=${lost} (<= 50, all before the restart) across a restart of ${px}"
    elif (( l_after > 0 )); then
        fail "T81b: ${lost} of ${answered} answered requests are missing from the access log (logged ${logged}); ${l_before} were answered before the restart and ${l_after} AFTER it, so the new process lost records too, which the exit flush does not explain (silence ${l_gap}s; ${l_detail})"
    else
        fail "T81b: ${lost} of ${answered} answered requests are missing from the access log after the restart (logged ${logged}); all ${l_before} were answered before the restart (silence ${l_gap}s; ${l_detail}), so they were buffered in the old process at shutdown and not written"
    fi
    stg_cleanup "${RUN_ID}/t81" >/dev/null 2>&1 || true
}
t81_run
# <<< GROUP T81
