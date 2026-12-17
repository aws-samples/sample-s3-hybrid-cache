# DV_GROUP=T58 DV_ORDER=0815 DV_LINES=7 DV_PLACEMENT=core-destructive
DV_GROUP=T58
DV_ORDER=0815
DV_LINES=7
# ── T58: a warm proxy must not mix two object versions in one response ────────
#
# WHAT IT GUARDS. Proxy P1 holds object K's metadata in its per-instance metadata cache
# (`cache.metadata_cache`). Proxy P2 overwrites K, which replaces the entry on the SHARED
# cache volume. Nothing tells P1: its in-memory copy of version A's metadata stays in use
# for up to `cache.metadata_cache.refresh_interval` (default 5 s) after P1 last read it from
# the volume. A GET of K on P1 in that window looks up version A's metadata, so the range
# bytes it would serve must still be version A's or the response must not be built from
# them. The proxy guarantees that by re-reading the shared .meta before it reads a range
# file: an extent listed under another version than the lookup's is refused and the request
# is forwarded to S3, which answers with version B. So the expected outcome is a
# self-consistent version-B response. (The range lookup also compares the copy with the shared
# .meta first, drops the copy when the versions differ and serves from the shared document; that
# path gives the same version-B response.) A response whose body and ETag name different
# versions is the defect: the client caches, revalidates against and passes to If-Match an
# ETag that describes bytes it never received.
#
# THE BRANCH (assert the predicate the code evaluates). On the measured GET, P1's lookup of
# K's metadata must be a FRESH metadata-cache hit: `MetadataCache::get` counts
# `cache.metadata_cache_hits` when it finds the entry younger than refresh_interval,
# `metadata_cache_stale_refreshes` when it finds it older (and the caller then re-reads the
# volume, which already holds version B), and `metadata_cache_misses` when it holds none.
# Only the fresh hit hands the serve path version A's metadata, so only then is the
# re-read of the shared .meta what decides the response. T58d asserts that state: hits rose
# and stale refreshes did not move across the measured GET. Misses MAY move: when the guard
# drops P1's copy, the request's later lookups miss and read version B from the volume. A
# stale refresh, or no hit at all, means P1 answered like an unwarmed proxy, and T58e then
# says nothing about the guard.
#   WHAT T58d CANNOT EXCLUDE: if P1 itself rewrote K's .meta between the warm-up and the
#   measurement (as the consolidation winner applying journal entries for K), it dropped its
#   own copy, and the measured GET's first lookup missed and later ones hit version B. That
#   gives the same counters. The message prints all four deltas; read a T58e pass with that
#   case in mind.
#
# TIMING IS LOAD-BEARING. The measured GET must come within refresh_interval of P1's last
# read of K's .meta from the volume. The warm-up therefore ends only after a GET that READ
# the .meta from the volume (`metadata_cache_disk_hits` or `metadata_cache_stale_refreshes`
# rose) followed at once by a GET that was a fresh hit, and records when the reading GET
# STARTED, so the age T58d prints is an upper bound on the copy's age. Only one PUT and
# P3's poll (every second) sit between the warm-up and the measurement; the direct HEAD
# that T58b judges runs after the measurement, since nothing else writes the key. T58d
# prints the age against the interval P1 runs, so a FIXTURE failure caused by a slow window
# says so.
#
# THE CHECKPOINT (the T85 pattern, on P1 only). Two 8 MiB GETs, the 8 MiB PUT through P2
# and P3's poll sit between that volume read and the measured GET, and together they take
# seconds, so against the default 5 s interval the measurement would be timing-bound. The
# group backs up the shared config, sets cache.metadata_cache.refresh_interval to
# T58_CKPT_SECS (60 s), restarts P1 through the restart hook, and restores the file and
# compares it with the backup (cmp) as soon as P1's uptime shows the restart, so P1 alone
# runs the long interval. After the arms P1 is restarted again on the restored file
# (T58g, APPARATUS when the interval P1 then runs cannot be read). The interval printed is
# the one P1 logged when its metadata cache was created
# after the restart ("Creating MetadataCache: ... refresh_interval=..." in its app log
# under logs.app_log_dir), not the file's. A checkpoint that cannot be taken, or a restart
# after which P1 logs another interval, makes T58a-T58f NOT-RUN.
#
# THE WAIT IS A POSITIVE-CONDITION POLL, NEVER A FIXED SLEEP (T58c). The condition that
# matters is "the shared metadata now describes version B and is readable by a proxy that
# holds no copy of it", so the poll drives P3, never warmed, until it reports version B's
# ETag and bytes. A sleep cannot tell "not visible yet" from "absent" from "wrong version".
#
# SAME LENGTH. The range files are named by offsets, so a same-length overwrite reuses
# version A's extent offsets: version A's listing names exactly the file range that now
# holds version B's bytes, which is the state the version re-read exists for. A
# length-changing overwrite would make A's extent offsets differ from B's and weaken the
# check. T58b asserts equal lengths and different contents.
#
# SEED DIRECT TO S3, NOT THROUGH THE PROXY. Version A goes in over the direct endpoint, so
# nothing is write-through cached before the warm-up fills P1. Version B is deliberately
# PUT THROUGH P2: P2's write-through path is what replaces the shared entry, which is the
# cross-instance shape under test.
#
# PINNING. The counters are read from P1's own metrics port by address. Every object
# request uses HTTP_PROXY with the AWS CLI, which botocore honours in either case. Do NOT
# switch an object request here to curl without moving it to --proxy: curl ignores the
# uppercase variable and would send the request to whichever proxy DNS picks.
#
# ORDERING. T58's two restarts of P1 empty its caches and zero its per-process counters,
# so it runs after T85, among the last groups: the groups after it assert deltas or restart
# P1 themselves. T58 asserts deltas, so warm state from earlier groups does not affect it.
#
# LINE COUNT IS FIXED AT 7 IN EVERY STATE: a met precondition emits seven assertions; an
# unmet warm-up or fixture emits one fail naming the cause and five NOT-RUN lines; a
# checkpoint that could not be taken emits six NOT-RUN lines; T58g follows in every case.
echo ""
echo "T58: cross-instance overwrite on a warm proxy — one response, one object version (refresh_interval checkpoint on P1, restored)"
echo "  GROUP_START_EPOCH T58 $(date +%s)"

# P1 is the pinned proxy every other per-instance group uses.
T58_P1="${T58_P1:-${T51_PROXY:-${DV_P1}}}" # warmed — the suspect
T58_P2="${T58_P2:-${DV_P2}}"                # the overwriting instance
T58_P3="${T58_P3:-${DV_P3}}"                # never warmed — the control
# The verdicts compare three different proxies; with fewer, P2 and P3 fall back to P1 and every line would be vacuous.
T58_NEED="$(dv_need_proxies 3 "$T58_P1" "$T58_P2" "$T58_P3")"
# RUN_ID-prefixed, so cleanup reaps it and the suite's .meta matcher can find it. A fixed
# key would be replaced by its own first run and every later run would measure a re-PUT.
T58_KEY="$(dv_key xinstram/obj.bin)"
T58_A="${WORKDIR}/t58-a.bin"
T58_B="${WORKDIR}/t58-b.bin"
T58_SIZE_MIB=8
T58_POLL_INTERVAL=1
T58_POLL_MAX=120
# The warm-up's bound and poll interval: the fill must be served from the cache within 45 s.
T58_WARM_BOUND=45
T58_WARM_INTERVAL=1
# The checkpoint: P1 runs this refresh_interval between its two restarts.
T58_CKPT_SECS=60
T58_CFG="${T58_CFG:-${DV_FLEET_CONFIG}}"
T58_BAK="${WORKDIR}/t58-config.bak"
T58_EDITED=false; T58_ON_CKPT=false; T58_CKPT_PRE=""; T58_RESTORE="not needed"; T58_RS1="not attempted"
T58_RUN_IV="not read (no checkpoint)"

# t58_uptime — uptime_seconds from P1's /metrics: a whole number or UNREADABLE.
t58_uptime() {
    curl -s --connect-timeout 2 --max-time 10 "$(dv_metrics_url "${T58_P1}")" 2>/dev/null | python3 -c '
import json, sys
try:
    v = json.load(sys.stdin).get("uptime_seconds")
except Exception:
    v = None
print(v if isinstance(v, int) and not isinstance(v, bool) else "UNREADABLE")
' 2>/dev/null || echo UNREADABLE
}
# t58_restart — restart P1 through the restart hook and wait for its uptime to show it; prints "OK <s>" or the cause.
t58_restart() {
    local cmd t0 up=""
    t0=$(date +%s)
    if ! cmd=$(dv_restart_start "$T58_P1" 2>"${WORKDIR}/t58-restart.err"); then
        echo "the restart was not sent: ${cmd} $(head -c 200 "${WORKDIR}/t58-restart.err" 2>/dev/null | tr '\n' ' ')"; return 0
    fi
    for _ in $(seq 1 60); do
        sleep 3
        up=$(t58_uptime)
        if [[ "$up" =~ ^[0-9]+$ ]] && (( up <= $(date +%s) - t0 + 2 )); then echo "OK $(( $(date +%s) - t0 ))"; return 0; fi
    done
    echo "no restart of ${T58_P1} seen within 180 s of command ${cmd} (uptime ${up})"
}
# t58_edit — set refresh_interval under cache.metadata_cache (block style; the block is added when absent); prints OK or why
#   it refused.
t58_edit() {
    python3 - "$T58_CFG" "$T58_CKPT_SECS" <<'T58EDIT' 2>&1 | tail -1
import re, sys
p, secs = sys.argv[1], sys.argv[2]
lines = open(p).read().split("\n")
top = [i for i, l in enumerate(lines) if re.match(r"^cache:\s*(#.*)?$", l)]
if len(top) != 1:
    print("want exactly one top-level 'cache:' line in %s, found %d" % (p, len(top))); sys.exit(0)
i = top[0] + 1
j = i
while j < len(lines) and (lines[j].startswith((" ", "\t")) or not lines[j].strip()):
    j += 1
ind = next((re.match(r"^(\s+)", lines[k]).group(1) for k in range(i, j)
            if lines[k].strip() and not lines[k].lstrip().startswith("#")), None)
if ind is None:
    print("the cache: block in %s has no field to copy the indentation from" % p); sys.exit(0)
key = re.compile(r"^%smetadata_cache\s*:" % re.escape(ind))
mc = [k for k in range(i, j) if key.match(lines[k])]
val = '"%ss"' % secs
if not mc:
    lines[i:i] = ["%smetadata_cache:" % ind, "%s%srefresh_interval: %s" % (ind, ind, val)]
elif not re.match(r"^%smetadata_cache\s*:\s*(#.*)?$" % re.escape(ind), lines[mc[0]]):
    print("cache.metadata_cache in %s is not in block style, which the checkpoint does not edit" % p); sys.exit(0)
else:
    m = mc[0]
    k = m + 1
    sub = None
    done = False
    while k < j and (not lines[k].strip() or len(lines[k]) - len(lines[k].lstrip()) > len(ind)):
        if lines[k].strip() and sub is None and not lines[k].lstrip().startswith("#"):
            sub = lines[k][:len(lines[k]) - len(lines[k].lstrip())]
        if re.match(r"^\s+refresh_interval\s*:", lines[k]):
            lines[k] = re.sub(r"(refresh_interval\s*:\s*)[^#]*", lambda g: g.group(1) + val + " ", lines[k]).rstrip()
            done = True
            break
        k += 1
    if not done:
        lines[m + 1:m + 1] = ["%srefresh_interval: %s" % (sub or ind + ind, val)]
open(p, "w").write("\n".join(lines))
print("OK")
T58EDIT
}
# t58_logged_iv SINCE_EPOCH — the refresh_interval of the newest "Creating MetadataCache" line logged at or after
#   SINCE_EPOCH in any proxy's app log under logs.app_log_dir (only the restarted P1 starts in that window), as
#   "<interval> (logged by <directory> at <time>)", or "UNREAD (<why>)". The lines start with an ISO UTC timestamp.
t58_logged_iv() {
    local since_iso
    [[ -n "${DV_APP_LOG_DIR:-}" && -d "${DV_APP_LOG_DIR}" && -r "${DV_APP_LOG_DIR}" ]] \
        || { echo "UNREAD (logs.app_log_dir ${DV_APP_LOG_DIR:-unset} is not a readable directory here)"; return 0; }
    since_iso=$(date -u -d "@$1" +%Y-%m-%dT%H:%M:%S 2>/dev/null) || { echo "UNREAD (no time to read from)"; return 0; }
    python3 - "$DV_APP_LOG_DIR" "$since_iso" <<'T58LOG' 2>/dev/null || echo "UNREAD (the app logs under ${DV_APP_LOG_DIR} could not be read)"
import glob, os, re, sys
root, since = sys.argv[1], sys.argv[2]
best = None
for d in sorted(glob.glob(os.path.join(root, "*"))):
    files = sorted(glob.glob(os.path.join(d, "s3-proxy.log*")), key=os.path.getmtime, reverse=True)[:2]
    for f in files:
        try:
            with open(f, errors="replace") as fh:
                for ln in fh:
                    if "Creating MetadataCache:" not in ln or ln[:19] < since:
                        continue
                    m = re.search(r"refresh_interval=([0-9.]+(?:ns|us|ms|s))", ln)
                    if m and (best is None or ln[:26] >= best[0]):
                        best = (ln[:26], m.group(1), os.path.basename(d))
        except OSError:
            pass
if best:
    print("%s (logged by %s at %s)" % (best[1], best[2], best[0]))
else:
    print("UNREAD (no 'Creating MetadataCache' line at or after %s under %s)" % (since, root))
T58LOG
}
# t58_cleanup_on_exit — dv_cleanup's hook (lib/cleanup.sh): the shared config restored if it still differs from its
#   backup, P1 restarted if it still runs the checkpoint.
t58_cleanup_on_exit() {
    [[ "${T58_EDITED:-false}" == true || "${T58_ON_CKPT:-false}" == true ]] || return 0
    local rs
    if [[ -s "$T58_BAK" ]] && ! cmp -s "$T58_CFG" "$T58_BAK"; then
        cp -p "$T58_BAK" "$T58_CFG" 2>/dev/null && cmp -s "$T58_CFG" "$T58_BAK" && T58_EDITED=false
        echo "    T58 teardown: shared config $([[ "$T58_EDITED" == false ]] && echo restored || echo "COULD NOT BE RESTORED from ${T58_BAK}")"
    fi
    if [[ "$T58_ON_CKPT" == true ]]; then
        rs=$(t58_restart)
        [[ "$rs" == OK* ]] && T58_ON_CKPT=false
        echo "    T58 teardown: ${T58_P1} restarted on the shared config: ${rs}"
    fi
    return 0
}

# t58_mc HOST — P1's four metadata-cache lookup counters from ONE scrape, as
# "<hits> <misses> <stale_refreshes> <disk_hits>", each a number or UNREADABLE. Parsed with
# python3, never grep (/metrics is pretty-printed). The sentinel is not arithmetic-safe, so
# every string guard below comes first.
t58_mc() {
    local raw
    raw=$(curl -sf --connect-timeout 2 --max-time 10 "$(dv_metrics_url "$1")" 2>/dev/null \
        | python3 -c "
import sys, json
F = ('metadata_cache_hits', 'metadata_cache_misses', 'metadata_cache_stale_refreshes', 'metadata_cache_disk_hits')
try:
    c = json.load(sys.stdin)['cache']
except Exception:
    print(' '.join(['UNREADABLE'] * len(F)))
    raise SystemExit(0)
print(' '.join('UNREADABLE' if c.get(f) is None else str(c.get(f)) for f in F))
" 2>/dev/null)
    # shellcheck disable=SC2086
    set -- $raw
    if [[ "$#" -ne 4 ]]; then
        echo "UNREADABLE UNREADABLE UNREADABLE UNREADABLE"
        return 0
    fi
    printf '%s %s %s %s\n' "$(metric_sentinel "$1")" "$(metric_sentinel "$2")" \
        "$(metric_sentinel "$3")" "$(metric_sentinel "$4")"
}
t58_num4() { [[ "$1" =~ ^[0-9]+\ [0-9]+\ [0-9]+\ [0-9]+$ ]]; }

# NOMD5 rather than an empty string when the file is missing or empty, so a failed
# GET cannot be mistaken for a body that happens to hash to nothing.
t58_md5() {
    if [[ -s "$1" ]]; then md5sum "$1" | awk '{print $1}'; else echo NOMD5; fi
}

# GET through a PINNED proxy. Prints "<etag> <body-md5>". NONE for a response the CLI
# reports with no ETag, which is reported rather than collapsed; UNPARSED when the CLI's
# output is not a JSON object, so an apparatus failure cannot read as a missing ETag.
t58_get_via() {
    local ip="$1" out="$2" meta etag
    rm -f "$out"
    meta=$(HTTP_PROXY="$(dv_px "${ip}")" NO_PROXY="169.254.169.254" aws s3api get-object \
        --bucket "$BUCKET" --key "$T58_KEY" --endpoint-url "$ENDPOINT" --region "${DV_S3_REGION}" \
        "$out" --no-cli-pager 2>/dev/null)
    etag=$(printf '%s' "$meta" | python3 -c \
        'import sys,json;print(json.load(sys.stdin).get("ETag","NONE").strip(chr(34)))' \
        2>/dev/null || echo UNPARSED)
    [[ -n "$etag" ]] || etag="NONE"
    echo "${etag} $(t58_md5 "$out")"
}

# t58_warm_up — fill P1 with version A until it has just READ K's .meta from the volume and
# then answered a GET from that fresh in-memory copy.
#
# POSITIVE CONDITION, BOTH HALVES REQUIRED:
#   (1) LOADED: a GET through P1 returned version A and moved metadata_cache_disk_hits or
#       metadata_cache_stale_refreshes, i.e. P1 read the .meta from the volume (and admitted
#       it, since the next half needs it resident);
#   (2) FRESH: the GET immediately after it returned version A and moved metadata_cache_hits
#       with misses and stale refreshes flat.
# GETs about once a second until (1), bounded at T58_WARM_BOUND seconds from the first GET;
# (2) follows (1) with no sleep. A pair that fails (2) starts over. Sets T58_WARM_OK,
# T58_WARM_SECS, T58_LOAD_EPOCH (when (1)'s GET started), T58_WARM_BODY (2)'s "<etag>
# <md5>", and T58_WARM_VERDICT / T58_WARM_DETAIL on failure.
t58_warm_up() {
    local start elapsed=0 i=0 w last_get="none" m0 m1 unreadable=0 loaded=false t_get
    local h0 x0 s0 d0 h1 x1 s1 d1
    T58_WARM_OK=false
    T58_WARM_SECS=""
    T58_LOAD_EPOCH=""
    T58_WARM_BODY=""
    T58_WARM_VERDICT=""
    T58_WARM_DETAIL=""
    start=$(date +%s)
    while :; do
        i=$((i + 1))
        m0=$(t58_mc "$T58_P1")
        t_get=$(date +%s)
        w=$(t58_get_via "$T58_P1" "${WORKDIR}/t58-warm.bin")
        m1=$(t58_mc "$T58_P1")
        last_get="etag=${w%% *} md5=${w##* }"
        elapsed=$(($(date +%s) - start))
        echo "  T58 warm GET#${i} via ${T58_P1} at +${elapsed}s -> ${last_get}; metadata cache [hits misses stale disk] ${m0} -> ${m1}"
        if ! t58_num4 "$m0" || ! t58_num4 "$m1"; then
            unreadable=$((unreadable + 1))
            loaded=false
        else
            read -r h0 x0 s0 d0 <<< "$m0"
            read -r h1 x1 s1 d1 <<< "$m1"
            if [[ "$loaded" == "true" ]]; then
                if [[ "${w##* }" == "$T58_MD5A" ]] && ((h1 > h0 && x1 == x0 && s1 == s0)); then
                    T58_WARM_OK=true
                    T58_WARM_SECS="$elapsed"
                    T58_WARM_BODY="$w"
                    echo "  T58 warm-up: P1 read the .meta from the volume at epoch ${T58_LOAD_EPOCH} and answered GET#${i} from that fresh copy (+${elapsed}s); ${unreadable} of ${i} iteration(s) had an UNREADABLE reading"
                    return 0
                fi
                loaded=false
            fi
            if [[ "${w##* }" == "$T58_MD5A" ]] && ((d1 > d0 || s1 > s0)); then
                loaded=true
                T58_LOAD_EPOCH="$t_get"
                continue
            fi
        fi
        ((elapsed >= T58_WARM_BOUND)) && break
        sleep "$T58_WARM_INTERVAL"
    done
    if ((unreadable == i)); then
        T58_WARM_VERDICT="APPARATUS verdict: the version-mix question was not asked, and this is NOT evidence the product is correct."
        T58_WARM_DETAIL="every one of the ${i} warm-up iteration(s) over ${elapsed}s had an UNREADABLE P1 metadata-cache counter, so neither a volume read nor a fresh hit could be observed (last GET ${last_get}). CAUSE: $(metrics_cause "${T58_P1}" cache metadata_cache_hits)"
    else
        T58_WARM_VERDICT="FIXTURE verdict: the version-mix question was not asked."
        T58_WARM_DETAIL="FILL NOT SERVED FROM A FRESH METADATA COPY WITHIN THE BOUND — after ${elapsed}s (bound ${T58_WARM_BOUND}s) and ${i} warm GET(s) through P1 (${T58_P1}), no GET that read version A's .meta from the volume was followed by one answered from P1's fresh in-memory copy (last GET ${last_get}; ${unreadable} of ${i} iteration(s) had an UNREADABLE reading). A NOMD5 body means the GETs themselves failed; check cache.metadata_cache.enabled in the fleet config."
    fi
    return 0
}

dd if=/dev/urandom of="$T58_A" bs=1M count="$T58_SIZE_MIB" 2>/dev/null
dd if=/dev/urandom of="$T58_B" bs=1M count="$T58_SIZE_MIB" 2>/dev/null
T58_MD5A=$(t58_md5 "$T58_A")
T58_MD5B=$(t58_md5 "$T58_B")
T58_LEN_A=$(wc -c <"$T58_A" 2>/dev/null || echo 0)
T58_LEN_B=$(wc -c <"$T58_B" 2>/dev/null || echo 0)

# ── The checkpoint: P1 restarted with refresh_interval T58_CKPT_SECS, the shared config restored at once ──
# The restart hook is always there: run.sh runs this group only when opt_in.destructive lists restart.
if [[ -z "$T58_NEED" ]]; then
    if [[ -z "$T58_CFG" || ! -r "$T58_CFG" ]]; then
        T58_CKPT_PRE="proxy_config.file is not set or not readable (${T58_CFG:-unset}), so there is no proxy configuration to put the checkpoint in"
    elif ! { cp -p "$T58_CFG" "$T58_BAK" 2>/dev/null && cmp -s "$T58_CFG" "$T58_BAK"; }; then
        rm -f "$T58_BAK"
        T58_CKPT_PRE="the shared config ${T58_CFG} could not be backed up from this client"
    else
        T58_E=$(t58_edit)
        if [[ "$T58_E" != OK ]]; then
            cp -p "$T58_BAK" "$T58_CFG" 2>/dev/null
            T58_CKPT_PRE="the checkpoint edit refused: ${T58_E}"
        else
            T58_EDITED=true
            T58_ON_CKPT=true
            T58_T1=$(date +%s)
            T58_RS1=$(t58_restart)
            [[ "$T58_RS1" == "the restart was not sent"* ]] && T58_ON_CKPT=false
            if cp -p "$T58_BAK" "$T58_CFG" && cmp -s "$T58_CFG" "$T58_BAK"; then T58_EDITED=false; T58_RESTORE=restored; else T58_RESTORE="RESTORE FAILED"; fi
            T58_RUN_IV=$(t58_logged_iv "$T58_T1")
            echo "  T58 checkpoint: refresh_interval \"${T58_CKPT_SECS}s\" for ${T58_P1}; restart ${T58_RS1}; shared config ${T58_RESTORE} (cmp against ${T58_BAK}); ${T58_P1} runs refresh_interval ${T58_RUN_IV}"
            if [[ "$T58_RS1" != OK* ]]; then
                T58_CKPT_PRE="the restart of ${T58_P1} with the checkpoint was not seen: ${T58_RS1}"
            elif [[ "$T58_RUN_IV" != UNREAD* && "$T58_RUN_IV" != "${T58_CKPT_SECS}s "* ]]; then
                T58_CKPT_PRE="${T58_P1} restarted on the checkpoint but logged refresh_interval ${T58_RUN_IV}, not ${T58_CKPT_SECS}s, so the measurement would be timing-bound"
            fi
        fi
    fi
fi

# Apparatus-only blockers: things that make EVERY assertion below unaskable rather than
# failing. A failed overwrite is NOT one of them: T58b asserts S3's actual state.
T58_BLOCKED=""
if [[ -n "$T58_NEED" || -n "$T58_CKPT_PRE" ]]; then
    :
elif [[ "$T58_MD5A" == "NOMD5" || "$T58_MD5B" == "NOMD5" ]]; then
    T58_BLOCKED="the local fixture bodies could not be generated under ${WORKDIR}"
elif [[ "$T58_MD5A" == "$T58_MD5B" ]]; then
    T58_BLOCKED="the two fixture versions are byte-identical, so no version mix could ever be observed"
elif [[ "$T58_LEN_A" != "$T58_LEN_B" ]]; then
    T58_BLOCKED="the two fixture versions differ in length (${T58_LEN_A} vs ${T58_LEN_B}); version A's listing would then not name version B's extent offsets"
else
    aws s3api put-object --bucket "$BUCKET" --key "$T58_KEY" --body "$T58_A" \
        --endpoint-url "${DV_DIRECT_EP}" --region "${DV_S3_REGION}" \
        --no-cli-pager >/dev/null 2>&1 \
        || T58_BLOCKED="the DIRECT (non-proxied) seed of version A to ${DV_DIRECT_HOST} failed, so the cold-entry precondition was never established"
fi
T58_BLOCKED_VERDICT="APPARATUS verdict: the version-mix question was not asked, and this is NOT evidence the product is correct."

# ── Warm P1 with version A, on a POSITIVE condition ──────────────────────────
# A timeout joins the precondition-failure path below, so the group still emits six lines.
if [[ -z "$T58_BLOCKED" && -z "$T58_NEED" && -z "$T58_CKPT_PRE" ]]; then
    echo "  T58 setup: version A seeded DIRECT to S3 (key=${T58_KEY}, ${T58_LEN_A} bytes, md5=${T58_MD5A}); version B held locally (md5=${T58_MD5B}); P1 runs refresh_interval ${T58_RUN_IV}"
    t58_warm_up
    if [[ "$T58_WARM_OK" != "true" ]]; then
        T58_BLOCKED="$T58_WARM_DETAIL"
        T58_BLOCKED_VERDICT="$T58_WARM_VERDICT"
    fi
fi

if [[ -n "$T58_NEED" ]]; then
    for t58_skipped in T58a T58b T58c T58d T58e T58f; do notrun "${t58_skipped}: ${T58_NEED}"; done
elif [[ -n "$T58_CKPT_PRE" ]]; then
    for t58_skipped in T58a T58b T58c T58d T58e T58f; do notrun "${t58_skipped}: PRECONDITION MISSING: ${T58_CKPT_PRE}"; done
elif [[ -n "$T58_BLOCKED" ]]; then
    fail "T58a: PRECONDITION MISSING — ${T58_BLOCKED}. ${T58_BLOCKED_VERDICT}"
    for t58_skipped in T58b T58c T58d T58e T58f; do
        notrun "${t58_skipped}: skipped — T58's fixture could not be established, so nothing below is attributable to P1's metadata copy"
    done
else
    # ── T58a: P1 is warm on version A ───────────────────────────────────────
    #
    # PREDICATE: the warm-up's last GET, the fresh-copy one, returned version A's bytes.
    # Judged from that GET rather than a new one, so no extra request ages P1's copy.
    if [[ "${T58_WARM_BODY##* }" == "$T58_MD5A" ]]; then
        pass "T58a: P1 (${T58_P1}) serves version A from a fresh in-memory metadata copy (etag=${T58_WARM_BODY%% *}) — the cold-seed-then-warm precondition holds"
    else
        fail "T58a: PRECONDITION — P1 (${T58_P1}) did not serve version A on its fresh-copy GET (md5=${T58_WARM_BODY##* }, want ${T58_MD5A}, etag=${T58_WARM_BODY%% *}). Nothing below is attributable to P1's metadata copy."
    fi

    # ── Overwrite with version B THROUGH P2 ─────────────────────────────────
    # Nothing here reaches P1's metadata cache: it is per-process, which is the premise.
    HTTP_PROXY="$(dv_px "${T58_P2}")" NO_PROXY="169.254.169.254" aws s3api put-object \
        --bucket "$BUCKET" --key "$T58_KEY" --body "$T58_B" \
        --endpoint-url "$ENDPOINT" --region "${DV_S3_REGION}" --no-cli-pager >/dev/null 2>&1 \
        && echo "  T58 setup: version B written THROUGH P2 (${T58_P2})" \
        || echo "  T58 setup: WARNING the version-B PUT through P2 reported failure — T58b asserts S3's actual state, which is the fact that matters"

    # ── T58c: the POSITIVE-CONDITION poll (judged below, after T58b) ────────
    #
    # PREDICATE: a proxy that was never warmed (P3) reports version B's ETag AND version B's
    # bytes, within ${T58_POLL_MAX} x ${T58_POLL_INTERVAL}s. An unwarmed proxy answers from the
    # SHARED metadata, so this observes the state T58e is judged against. It runs before the
    # measurement; T58b's direct HEAD runs after it, to keep P1's copy young.
    T58_META_READY=false
    T58_POLLS=0
    for t58_i in $(seq 1 "$T58_POLL_MAX"); do
        T58_POLLS="$t58_i"
        t58_probe=$(t58_get_via "$T58_P3" "${WORKDIR}/t58-poll.bin")
        if [[ "${t58_probe%% *}" == "$T58_MD5B" && "${t58_probe##* }" == "$T58_MD5B" ]]; then
            T58_META_READY=true
            break
        fi
        sleep "$T58_POLL_INTERVAL"
    done

    # ── The measurement ─────────────────────────────────────────────────────
    T58_MC2=$(t58_mc "$T58_P1")
    T58_MEASURE_EPOCH=$(date +%s)
    T58_RESULT=$(t58_get_via "$T58_P1" "${WORKDIR}/t58-after.bin")
    T58_MC3=$(t58_mc "$T58_P1")
    T58_AGE=$((T58_MEASURE_EPOCH - T58_LOAD_EPOCH))

    # ── T58b: S3 itself now holds version B, at version A's exact length ────
    #
    # PREDICATE: S3's own ETag for the key equals version B's MD5, read DIRECT, AND the two
    # versions are the same byte length. If the overwrite did not land, a version-A body
    # from P1 below is correct rather than stale. Single-part PUTs, so S3's ETag IS the MD5.
    # Read after the measurement: nothing but P2's PUT writes the key, so S3's state is the
    # same as at the measured GET, and the HEAD does not age P1's copy before it.
    T58_S3_ETAG=$(aws s3api head-object --bucket "$BUCKET" --key "$T58_KEY" \
        --endpoint-url "${DV_DIRECT_EP}" --region "${DV_S3_REGION}" \
        --query 'ETag' --output text --no-cli-pager 2>/dev/null | tr -d '"' || echo NONE)
    [[ -n "$T58_S3_ETAG" ]] || T58_S3_ETAG="NONE"
    if [[ "$T58_S3_ETAG" == "$T58_MD5B" && "$T58_LEN_A" == "$T58_LEN_B" ]]; then
        pass "T58b: S3 itself now holds version B (etag=${T58_S3_ETAG}) and both versions are ${T58_LEN_A} bytes, so version A's listing names the extent 0-$((T58_LEN_A - 1)) that version B's bytes now occupy"
    else
        fail "T58b: PRECONDITION — S3's own ETag is '${T58_S3_ETAG}' (want version B's ${T58_MD5B}) and lengths are ${T58_LEN_A} vs ${T58_LEN_B} (must be equal). If the overwrite did not land, a version-A body below is CORRECT and not stale. Nothing below is attributable."
    fi

    if [[ "$T58_META_READY" == "true" ]]; then
        pass "T58c: the shared metadata describes version B and is readable by an UNWARMED proxy (${T58_P3}) after ${T58_POLLS} poll(s) — a direct observation of the state T58e is judged against, not a timer"
    else
        fail "T58c: PRECONDITION — after $((T58_POLL_MAX * T58_POLL_INTERVAL))s the unwarmed proxy ${T58_P3} still does not report BOTH version B's ETag and version B's bytes (last: etag=${t58_probe%% *} md5=${t58_probe##* }). The shared metadata never reached version B, so P1's answer below cannot be compared against it. SHARED-STORAGE verdict."
    fi
    T58_ETAG_AFTER="${T58_RESULT%% *}"
    T58_MD5_AFTER="${T58_RESULT##* }"

    T58_BODY_V="neither"
    [[ "$T58_MD5_AFTER" == "$T58_MD5A" ]] && T58_BODY_V="A"
    [[ "$T58_MD5_AFTER" == "$T58_MD5B" ]] && T58_BODY_V="B"
    T58_ETAG_V="neither"
    [[ "$T58_ETAG_AFTER" == "$T58_MD5A" ]] && T58_ETAG_V="A"
    [[ "$T58_ETAG_AFTER" == "$T58_MD5B" ]] && T58_ETAG_V="B"
    echo "  OBSERVATION: P1 (${T58_P1}) answered with body=version ${T58_BODY_V} (md5=${T58_MD5_AFTER}) and etag=version ${T58_ETAG_V} (${T58_ETAG_AFTER}), ${T58_AGE}s after it read version A's .meta (P1's refresh_interval ${T58_RUN_IV}); metadata cache [hits misses stale disk] ${T58_MC2} -> ${T58_MC3}"

    # ── T58d: NON-VACUITY — P1 looked up version A's fresh in-memory copy ───
    #
    # PREDICATE: across the measured GET, P1's metadata_cache_hits rose while
    # metadata_cache_stale_refreshes did not move. See the banner for why misses may move and
    # what this cannot exclude.
    if ! t58_num4 "$T58_MC2" || ! t58_num4 "$T58_MC3"; then
        apparatus "T58d: NON-VACUITY UNKNOWN — P1's metadata-cache counters could not be read around the measured GET (${T58_MC2} -> ${T58_MC3}), so whether P1 started from version A's in-memory copy is UNKNOWN and T58e's verdict is unattributable either way. APPARATUS verdict, not a product one. CAUSE: $(metrics_cause "${T58_P1}" cache metadata_cache_hits)"
    else
        read -r t58_h2 t58_x2 t58_s2 t58_d2 <<< "$T58_MC2"
        read -r t58_h3 t58_x3 t58_s3 t58_d3 <<< "$T58_MC3"
        if ((t58_h3 > t58_h2 && t58_s3 == t58_s2)); then
            pass "T58d: the measured GET looked up a fresh in-memory metadata copy on P1 (hits ${t58_h2} -> ${t58_h3}, stale refreshes flat; misses ${t58_x2} -> ${t58_x3}, volume reads ${t58_d2} -> ${t58_d3}; ${T58_AGE}s after P1 read version A's .meta, P1's refresh_interval ${T58_RUN_IV}) — so T58e's verdict is about the guard and not about a stale refresh"
        else
            fail "T58d: NON-VACUITY — across the measured GET P1's metadata cache read hits ${t58_h2} -> ${t58_h3}, stale refreshes ${t58_s2} -> ${t58_s3} (misses ${t58_x2} -> ${t58_x3}, volume reads ${t58_d2} -> ${t58_d3}): no fresh hit, or a stale refresh, so P1 did not start from version A's in-memory metadata and this response says NOTHING about cross-instance staleness. The measured GET came ${T58_AGE}s after P1 read the .meta (P1's refresh_interval ${T58_RUN_IV}): an age at or past the interval explains a stale refresh. FIXTURE verdict — T58e below is INDETERMINATE whatever it reports."
        fi
    fi

    # ── T58e: THE DISCRIMINATOR — one response, one version ─────────────────
    #
    # PREDICATE: the body's MD5 and the ETag the proxy returned both identify version B.
    # This is the ONLY assertion in the group that discriminates the defect; T58a-c and T58f
    # are fixture soundness.
    if [[ "$T58_BODY_V" == "B" && "$T58_ETAG_V" == "B" ]]; then
        pass "T58e: P1 served a self-consistent version B response (etag=${T58_ETAG_AFTER}) while its in-memory metadata named version A — no version mix"
    elif [[ "$T58_BODY_V" == "B" && "$T58_ETAG_V" == "A" ]]; then
        fail "T58e: DEFECT REPRODUCED — P1 served version B's bytes (md5=${T58_MD5_AFTER}) under version A's ETag (${T58_ETAG_AFTER}): the range file was read under version A's stale metadata without the shared .meta's version being checked. The body does not match the ETag the proxy itself returned."
    elif [[ "$T58_BODY_V" == "A" && "$T58_ETAG_V" == "B" ]]; then
        fail "T58e: DEFECT REPRODUCED, WRONG-VALIDATOR VARIANT — P1 served version A's bytes (md5=${T58_MD5_AFTER}) under version B's ETag (${T58_ETAG_AFTER}). The body does not match the ETag the proxy itself returned."
    elif [[ "$T58_BODY_V" == "A" && "$T58_ETAG_V" == "A" ]]; then
        fail "T58e: STALE BUT CONSISTENT — P1 served version A whole (etag=${T58_ETAG_AFTER}) after S3 and an unwarmed proxy both held version B, ${T58_AGE}s after P1 read the .meta. The response is self-consistent, so no client sees a mixed version, but the shared .meta's version was not the one served: the re-read did not see version B."
    elif [[ "$T58_BODY_V" == "A" ]]; then
        fail "T58e: DEFECT REPRODUCED, NO-VALIDATOR VARIANT — P1 served version A's bytes (md5=${T58_MD5_AFTER}) with etag='${T58_ETAG_AFTER}', i.e. no usable validator: the client gets stale bytes it cannot revalidate."
    elif [[ "$T58_BODY_V" == "B" && "$T58_ETAG_AFTER" == "NONE" ]]; then
        fail "T58e: DEFECT REPRODUCED, NO-VALIDATOR VARIANT ON NEW BYTES — P1 served version B's bytes (md5=${T58_MD5_AFTER}) with no ETag, while its in-memory metadata named version A: the response head was not built from the metadata that describes these bytes, so the client cannot revalidate them or send them back under If-Match. A build whose range read skipped the extent-version check answered this way."
    else
        fail "T58e: INDETERMINATE — body=version ${T58_BODY_V} (md5=${T58_MD5_AFTER}), etag=version ${T58_ETAG_V} (${T58_ETAG_AFTER}). A 'neither' body means the bytes match no fixture version, which points at the fixture or the transfer; an etag of UNPARSED means the AWS CLI's output could not be read. Read T58d first."
    fi

    # ── T58f: CONTROL — an unwarmed proxy serves version B ──────────────────
    #
    # PREDICATE: P3 returns version B's bytes. Read AFTER the measurement, so it also
    # witnesses that the shared state did not change under it.
    T58_CONTROL=$(t58_get_via "$T58_P3" "${WORKDIR}/t58-control.bin")
    if [[ "${T58_CONTROL##* }" == "$T58_MD5B" ]]; then
        pass "T58f: CONTROL — the unwarmed proxy ${T58_P3} serves version B (etag=${T58_CONTROL%% *}), so version B is genuinely visible fleet-wide and T58e's verdict is attributable to P1"
    else
        fail "T58f: CONTROL — ${T58_P3} served md5=${T58_CONTROL##* } (etag=${T58_CONTROL%% *}), expected version B's ${T58_MD5B}. Version B may not be visible fleet-wide, which would give T58e's result a different cause. Read this BEFORE reading T58e."
    fi
fi

# ── T58g: the restore. The file was restored right after the first restart; P1 is restarted again so it runs the deployed config ──
if [[ "$T58_ON_CKPT" == true || "$T58_EDITED" == true ]]; then
    if [[ "$T58_EDITED" == true ]] && cp -p "$T58_BAK" "$T58_CFG" 2>/dev/null && cmp -s "$T58_CFG" "$T58_BAK"; then
        T58_EDITED=false
    fi
    T58_T2=$(date +%s)
    T58_RS2=$(t58_restart)
    [[ "$T58_RS2" == OK* ]] && T58_ON_CKPT=false
    T58_IV2=$(t58_logged_iv "$T58_T2")
    if [[ "$T58_EDITED" == true ]] || ! cmp -s "$T58_CFG" "$T58_BAK"; then
        fail "T58g: RESTOREFAILED: the shared config ${T58_CFG} is not cmp-identical to its backup ${T58_BAK} (copy it back by hand before any restart); second restart ${T58_RS2}"
    elif [[ "$T58_RS2" != OK* ]]; then
        apparatus "T58g: the shared config is cmp-identical to its backup, but the second restart of ${T58_P1} was not seen (${T58_RS2}), so it may still run refresh_interval ${T58_CKPT_SECS}s; restart it by hand"
    elif [[ "$T58_IV2" == "${T58_CKPT_SECS}s "* ]]; then
        fail "T58g: ${T58_P1} restarted on the restored config but logged refresh_interval ${T58_IV2}, the checkpoint's value"
    elif [[ "$T58_IV2" == UNREAD* ]]; then
        apparatus "T58g: the shared config is cmp-identical to its backup and ${T58_P1} restarted on it (${T58_RS2}), but the interval it now runs could not be read (${T58_IV2}), so whether it left the checkpoint's ${T58_CKPT_SECS}s is UNKNOWN; read P1's app log by hand"
    else
        pass "T58g: the shared config is cmp-identical to its backup and ${T58_P1} restarted on it (${T58_RS2}); it now runs refresh_interval ${T58_IV2}"
    fi
else
    notrun "T58g: no checkpoint was taken (${T58_NEED:-${T58_CKPT_PRE:-no cause recorded}}), so there is nothing to restore; the shared config is $(cmp -s "$T58_CFG" "$T58_BAK" 2>/dev/null && echo "cmp-identical to its backup" || echo "unchanged by this group")"
fi
