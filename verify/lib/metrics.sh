# ─────────────────────────────────────────────────────────────────────────────
# metric_sentinel RAW — THE one unreadable token for every figure this suite reads
#
# READ THIS BEFORE ADDING A GROUP THAT READS A FIGURE. The sentinel every guard
# in this file compares against is the literal string UNREADABLE, and it is the
# ONLY unreadable token. Two other shapes reach a caller from a python3 reader
# and neither of them is that string, so every `== "UNREADABLE"` guard misses
# them — and under this script's `set -u` (line 549) the first arithmetic use of
# a non-numeric word EXITS THE SHELL, taking every later group and the `Results:`
# line with it. The poll loops' `2>/dev/null` swallows the only diagnostic, so
# the run reads as an infrastructure failure rather than as a fixture defect.
#
#   1. JSON `null` prints as python's `None`. /metrics publishes `null` as a
#      DELIBERATE unreadable sentinel on many fields — see the `Option<u64>`
#      doc comments in src/metrics.rs, src/staged_fold.rs, src/ledger_repair.rs
#      and src/eviction_result.rs, all of which say so — so this is the normal
#      wire shape for "the proxy could not read this", not an anomaly.
#   2. An UNREACHABLE endpoint yields the TWO-LINE string "UNREADABLE\nUNREADABLE".
#      `curl -sf | python3 ... || echo UNREADABLE` under `set -o pipefail`: curl's
#      non-zero status makes the whole pipeline fail even though python already
#      printed the sentinel, so the trailing `|| echo` fires as well and the caller
#      gets both lines. MEASURED against a dead port. This one is not theoretical
#      and not latent — any transient curl timeout on a poll loop produces it.
#
# `[[ "$X" -le 5 ]] 2>/dev/null` does NOT save you: the redirect hides the
# message, not the exit. MEASURED — for X=None, X=UNREADABLE and the two-line
# form alike, the shell dies there with no output at all.
#
# So the sentinel is not arithmetic-safe and cannot be made so: ANY non-numeric
# token is fatal in `$(( ))` and in `[[ -lt ]]`. Normalising here only guarantees
# that the existing string guards MATCH. A string guard must still precede every
# arithmetic use of a figure — that is the invariant, and `grep -n "== \"UNREADABLE\""`
# shows how the existing groups keep it.
#
# A GENUINE ZERO MUST SURVIVE. `0`, `"0"`, `0.0`, `False` and every other real
# reading pass through byte-identical; only the shapes above are rewritten. A
# normalisation that mapped a falsy reading to UNREADABLE would turn a real `0`
# into an apparatus failure, and several assertions here turn on a figure being
# exactly zero (T51h's d_write_cache, T51l's d_read, T50's bound comparison).
# That is the failure mode in the OTHER direction and it produces a wrong product
# verdict rather than a crash, which is worse.
metric_sentinel() {
    local raw="$1"
    case "$raw" in
        ''|None|null|Null|NULL) echo "UNREADABLE" ;;
        *UNREADABLE*)           echo "UNREADABLE" ;;
        *$'\n'*)                echo "UNREADABLE" ;;
        *)                      printf '%s\n' "$raw" ;;
    esac
}
# ─────────────────────────────────────────────────────────────────────────────
# metrics_cause HOST [SECTION] [FIELD] — WHY a figure was UNREADABLE
#
# `metric_sentinel` above deliberately collapses SIX distinct conditions into the
# one token `UNREADABLE`, and it must keep doing so: the token is what 91 string
# guards on 69 lines in this file compare against, and under `set -u` any token
# they miss reaches `(( ))` and EXITS THE SHELL, taking every later group and the
# `Results:` line with it. But a run log that says only "metrics unreachable"
# cannot distinguish an endpoint that is down from a field this binary does not
# publish from a JSON path that could never resolve — and those have OPPOSITE
# remedies. That ambiguity is how T51l read a nonexistent
# `write_cache.staged_fold.staged_fold_incomplete_total` in every run since it was
# written while its output blamed the apparatus.
#
# So the split is ADDITIVE and this helper is DIAGNOSTIC ONLY:
#   - readers keep returning EXACTLY `UNREADABLE`, so no existing guard changes;
#   - this is called only on an already-failing path, to say WHICH condition it was.
# The rejected alternative was a richer token (`UNREADABLE:TIMEOUT`). It would have
# required retargeting all 91 guard occurrences, and a single missed one is a silent
# suite death rather than a visible failure — strictly worse than the status quo,
# which is merely uninformative. THE TOKEN IS LOAD-BEARING; DO NOT ENRICH IT.
#
# Generalises `t57_absent_or_unreadable` (T57a), which is the prior art here and
# whose own comment states the principle: "Collapsing them is how a missing feature
# gets reported as an infrastructure flake, and vice versa." That helper keeps its
# own three-token contract because T57a's branches are written against it; new
# groups should call this one instead.
#
# TIMEOUTS ARE DELIBERATELY UNCHANGED at --connect-timeout 2 --max-time 10. Raising
# them would mask a slow /metrics, which is a product finding in its own right. A
# timeout is reported MORE PRECISELY instead, as its own cause.
#
# Distinguishes, from one extra fetch:
#   TIMEOUT             connected, body not delivered inside --max-time (curl 28)
#   UNREACHABLE         no HTTP response at all (curl 6/7/…)
#   HTTP_<code>         answered non-2xx, so `-sf` in the readers discarded the body
#   UNPARSEABLE         2xx body that is not JSON
#   SECTION_ABSENT      no such top-level section
#   FIELD_ABSENT        section parses, field not published — AND where it really lives
#   FIELD_NULL          published as a deliberate JSON null (the documented sentinel)
#   READABLE            reads fine now, so the UNREADABLE was transient
#
# Note `-f` is deliberately absent here (unlike the readers) — it is what makes a
# non-2xx indistinguishable from unreachable, and separating those is the point.
#
# ── endpoint_cause HOST PORT PATH [SECTION] [FIELD] — the same six verdicts for
# ── ANY JSON endpoint this suite reads, not only :9090 /metrics.
#
# WHY IT EXISTS: four of this suite's nine JSON readers hit the DASHBOARD server
# on :8081 (/api/bucket-traffic, /api/bandwidth, /api/cache-stats), and the
# original helper hardcoded `:9090/metrics`, so it could not serve them at all —
# and a cause string naming the wrong endpoint is worse than no cause string,
# because it reads as evidence. `metrics_cause` is now a one-line wrapper over
# this, so its three existing callers (T36p, T38b, T38d) are unchanged in both
# arity and output.
#
# THE SECTION/FIELD LOGIC DOES NOT ASSUME THE /metrics DOCUMENT SHAPE. It is
# plain dict-of-dicts navigation over whatever parsed, and with no SECTION it
# simply lists the top-level keys — which is the correct verdict for the /api/*
# endpoints, whose documents are FLAT (`get_bandwidth_metrics` serialises
# `global_limiter().snapshot()` unwrapped, so there is no section to name). ONE
# arm is /metrics-specific and it is a HINT ONLY: FIELD_ABSENT's "IT ACTUALLY
# LIVES AT" search exists for serde(flatten) and its wording cites src/metrics.rs.
# It still runs correctly against any document — it searches whichever dicts are
# present — it just has nothing to find in a flat one. So pass SECTION for a
# nested document and omit it for a flat one.
#
# HOST is also now exported into the python reader. It was referenced there as
# METRICS_CAUSE_HOST and never set, so the UNPARSEABLE arm printed the literal
# "host:9090" — a cause line that named no endpoint.
endpoint_cause() {
    local host="$1" port="$2" path="$3" section="${4:-}" field="${5:-}"
    local body code rc where
    where="${host}:${port}${path}"
    body="${WORKDIR:-/tmp}/metrics-cause.$$.json"
    code=$(curl -s -o "$body" -w '%{http_code}' --connect-timeout 2 --max-time 10 \
        "http://${where}" 2>/dev/null)
    rc=$?
    if [[ "$rc" -eq 28 ]]; then
        rm -f "$body"
        echo "TIMEOUT — ${host}:${port} accepted the connection but did not deliver ${path} within --max-time 10 (curl 28). A slow endpoint is itself a finding; do NOT raise the timeout to hide it."
        return 0
    fi
    if [[ "$rc" -ne 0 ]]; then
        rm -f "$body"
        echo "UNREACHABLE — no HTTP response at all from ${where} (curl ${rc}). Check the proxy process is running and :${port} is reachable from this instance."
        return 0
    fi
    if [[ "$code" != 2* ]]; then
        rm -f "$body"
        echo "HTTP_${code} — ${where} answered but not 2xx, so the readers' \`curl -sf\` discarded the body. An endpoint fault, NOT a missing field."
        return 0
    fi
    METRICS_CAUSE_HOST="$where" METRICS_CAUSE_SECTION="$section" METRICS_CAUSE_FIELD="$field" python3 -c '
import json, os, sys
try:
    d = json.load(open(sys.argv[1]))
except Exception as e:
    print("UNPARSEABLE - %s returned 2xx but the body is not JSON (%s). The endpoint answered with something other than a JSON document."
          % (os.environ.get("METRICS_CAUSE_HOST", "the endpoint"), type(e).__name__))
    raise SystemExit(0)
sec = os.environ.get("METRICS_CAUSE_SECTION", "")
fld = os.environ.get("METRICS_CAUSE_FIELD", "")
if not sec:
    # FLAT DOCUMENT WITH A NAMED FIELD. The /api/* endpoints and the /stats endpoint
    # on the test origin are flat, so they have no section to name, but they still
    # have fields,
    # and "the field is absent" is the verdict a version-skewed binary produces.
    # Without this arm a flat caller could only ever get the key list, so a reader
    # had to eyeball it; FIELD_ABSENT/FIELD_NULL say it outright. No existing caller
    # passes FIELD without SECTION, so this adds a verdict rather than changing one.
    if fld:
        if fld not in d:
            print("FIELD_ABSENT - %s parses (flat document) but publishes no %r. Present: %s. "
                  "Either the deployed binary predates the field, or the name is wrong."
                  % (os.environ.get("METRICS_CAUSE_HOST", "the endpoint"), fld, ", ".join(sorted(d))))
        elif d[fld] is None:
            print("FIELD_NULL - %s is published as JSON null, which is the DELIBERATE "
                  "\"could not read this\" sentinel, not an apparatus fault. That null is "
                  "itself the finding." % fld)
        else:
            print("READABLE - %s = %r reads fine NOW, so the earlier UNREADABLE was transient "
                  "(a timeout or a restart inside the window), not a wrong path." % (fld, d[fld]))
        raise SystemExit(0)
    print("JSON_OK - the document parses. Top-level sections: %s" % ", ".join(sorted(d)))
    raise SystemExit(0)
if sec not in d:
    print("SECTION_ABSENT - no top-level %r. Present: %s" % (sec, ", ".join(sorted(d))))
    raise SystemExit(0)
s = d[sec]
if not isinstance(s, dict):
    print("SECTION_NOT_AN_OBJECT - %s is a %s, not an object, so no field can be read under it."
          % (sec, type(s).__name__))
    raise SystemExit(0)
if not fld:
    print("SECTION_OK - %s parses and holds %d fields." % (sec, len(s)))
    raise SystemExit(0)
if fld not in s:
    # WHERE IT REALLY LIVES. This is the arm that makes the serde(flatten) class
    # self-announcing instead of looking like an infrastructure fault: five
    # sub-structs are flattened into `cache` and two into `write_cache`
    # (src/metrics.rs:84-130, :944, :953), so every one of their fields sits one
    # level UP from where the Rust nesting suggests. A path with a flattened
    # struct name as a middle segment can never resolve.
    found = [("%s.%s" % (k, fld)) for k, v in d.items()
             if isinstance(v, dict) and fld in v]
    hint = ("  IT ACTUALLY LIVES AT: %s" % ", ".join(found)) if found else \
           "  Not published anywhere in this document under that name, so the deployed binary predates the field (deploy the release) or the name is wrong."
    print("FIELD_ABSENT - %s parses but publishes no %r.%s" % (sec, fld, hint))
    raise SystemExit(0)
v = s[fld]
if v is None:
    print("FIELD_NULL - %s.%s is published as JSON null, which is the DELIBERATE "
          "\"the proxy could not read this\" sentinel for an Option<T> field, not an "
          "apparatus fault. That null is itself the finding." % (sec, fld))
    raise SystemExit(0)
print("READABLE - %s.%s = %r reads fine NOW, so the earlier UNREADABLE was transient "
      "(a timeout or a restart inside the window), not a wrong path." % (sec, fld, v))
' "$body"
    rm -f "$body"
}

# metrics_cause HOST [SECTION] [FIELD] — the :9090 /metrics case, unchanged.
# Kept as its own name because T36p, T38b and T38d call it and their wording is
# the model the nine sites below were written against.
metrics_cause() {
    endpoint_cause "$1" "${DV_PROXY_METRICS_PORT}" /metrics "${2:-}" "${3:-}"
}

# dv_counters_read HOST — one proxy's per-process counters that only a whole run exercises: the backlog, unwidened-serve,
# reap, lock and rejection counts below, with the process's uptime_seconds, each read with python3 from /metrics. Prints
# one line. A field the proxy does not publish reads ABSENT, a JSON null NULL, an unreachable or unparsable /metrics
# UNREADABLE. Always returns 0: a reading that fails never stops the run.
DV_COUNTERS_FIELDS="cache.get_miss_commit_backlog_full_total cache.buffered_fill_backlog_full_total inflight_memory.page_widening_served_unwidened_total cache.shard_state_reaped_total atomic_metadata.metadata_lock_wait_budget_expired_total cache.metadata_lock_retry_exhausted_total request_metrics.rejected_requests inflight_memory.rejected_total"
dv_counters_read() {
    local line
    line=$(curl -s --connect-timeout 2 --max-time 15 "$(dv_metrics_url "$1")" 2>/dev/null | python3 -c '
import json, sys
try:
    d = json.load(sys.stdin)
except Exception:
    print("UNREADABLE (/metrics did not parse)"); sys.exit(0)
def get(path):
    x = d
    for k in path.split("."):
        if not isinstance(x, dict) or k not in x:
            return "ABSENT"
        x = x[k]
    if x is None:
        return "NULL"
    return str(x) if isinstance(x, int) and not isinstance(x, bool) else "UNREADABLE"
print(" ".join("%s=%s" % (p, get(p)) for p in ["uptime_seconds"] + sys.argv[1].split()))
' "$DV_COUNTERS_FIELDS" 2>/dev/null) || line=""
    [[ -n "$line" ]] || line="UNREADABLE (/metrics did not answer)"
    printf '%s\n' "$line"
    return 0
}

# dv_counters_note HOST — called by dv_restart_start just before it asks for a restart of HOST: reads that proxy's
# counters (dv_counters_read) and appends "HOST<TAB>GROUP<TAB>reading" to ${WORKDIR}/counters-restarts.log. A file, not a
# variable, because the caller runs dv_restart_start inside $( ). Always returns 0.
dv_counters_note() {
    local line
    [[ -n "${WORKDIR:-}" && -d "${WORKDIR:-}" ]] || return 0
    line=$(dv_counters_read "$1") || line="UNREADABLE (the reader failed)"
    printf '%s\t%s\t%s\n' "$1" "${DV_GROUP:-unknown}" "$line" >> "${WORKDIR}/counters-restarts.log" 2>/dev/null || true
    return 0
}

# dv_counters_snapshot WHEN — once per run. Stores in DV_COUNTERS_BLOCK, printed beside the Leftovers line, every proxy's
# counters, one line per process lifetime: each reading dv_counters_note took before a restart of that proxy, labelled
# with the group that restarted it (the reading that process ended with), then the proxy's final reading. The loader calls
# it just before T46, whose restart of the pinned proxy zeroes that process's counters; the results printer calls it when
# no T46 ran (a group run alone). Not an outcome line, so no group's line count and no Results figure changes.
DV_COUNTERS_BLOCK=""
dv_counters_snapshot() {
    [[ -n "$DV_COUNTERS_BLOCK" ]] && return 0
    local h rh rg rl
    DV_COUNTERS_BLOCK="Counters ${1} (per process, from each proxy's /metrics; a count covers only its process's uptime_seconds; one line per process lifetime, the group that restarted it named, then the final reading):"
    for h in $DV_PROXY_HOSTS; do
        if [[ -n "${WORKDIR:-}" && -s "${WORKDIR}/counters-restarts.log" ]]; then
            while IFS=$'\t' read -r rh rg rl; do
                [[ "$rh" == "$h" ]] && DV_COUNTERS_BLOCK+=$'\n'"  ${h}: before ${rg}'s restart: ${rl}"
            done < "${WORKDIR}/counters-restarts.log"
        fi
        DV_COUNTERS_BLOCK+=$'\n'"  ${h}: final: $(dv_counters_read "$h")"
    done
    return 0
}

