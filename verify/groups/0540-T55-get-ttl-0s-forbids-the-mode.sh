# DV_GROUP=T55 DV_ORDER=0540 DV_LINES=8 DV_PLACEMENT=core-destructive (header written by split.py)
DV_GROUP=T55
DV_ORDER=0540
DV_LINES=8
# >>> GROUP T55 (selectable alone: DV_ONLY_GROUP=T55; the selector near the top extracts exactly this block)
STALENESS_WAIT="${STALENESS_WAIT:-65}"  # set earlier in a full run (T21); the selector skips that, and set -u would abort T55
# ── T55: get_ttl:"0s" forbids the Mode B If-Match local serve ────────────────
#
# The code fix
# shipped in 2.8.8 with unit-level red-then-green only; this is its first fleet
# coverage, and until it existed the whole get_ttl:0 surface on the fleet rested on
# T54d alone — a different scenario (the Stored_EXPIRED case).
#
# WHAT WAS WRONG. `get_ttl: "0s"` is documented as always-revalidate, and operators
# use it on revocation-sensitive prefixes so that S3 evaluates IAM on every read.
# A GET carrying only `If-Match` was answered from the cache's own stored ETag —
# a self-comparison that establishes nothing about the origin and, for such a key,
# is a read S3 never authorized. That makes it an authorization gap, not a
# staleness one, which is the one place "the window is small" is not a defence
# (bounded staleness is a contract).
#
# FIXTURE ORDER IS THE EXPERIMENT, AND A COLD CACHE CANNOT FAIL. This is the
# single most important constraint in the verification. An entry
# written WHILE `get_ttl: "0s"` resolves gets `expires_at = now`, i.e.
# stored-expired — and v2.8.4 already forwards those, because the serve arm is
# guarded by `is_serveable_unvalidated()` which requires stored-freshness. The
# exposed state therefore needs the tighten-AFTER-caching sequence:
#
#   1. warm under the fleet's generous default get_ttl  → Stored_FRESH entry
#   2. hot-reload cache_rules.json to get_ttl: "0s"     → LIVE get_ttl now zero
#   3. issue the pure If-Match GET                      → must reach S3
#
# A stored absolute `expires_at` cannot be changed by a later rule edit, which is
# exactly why step 2 leaves the entry stored-fresh. T55b OBSERVES that off shared
# storage rather than assuming it, so a run that cannot reach the state fails naming the cause
# instead of passing vacuously.
#
# BYTES CANNOT DISCRIMINATE. The object is unchanged, so a local serve and
# an S3 forward return identical bytes. T55h is a sanity check, NOT evidence, and
# says so. This trap is unusually easy to fall into here and the spec calls it out.
#
# TWO DISCRIMINATORS, DELIBERATELY ON DIFFERENT MECHANISMS.
#   T55d — `x-cache` read off the SUBJECT REQUEST'S OWN --debug log. This is the
#          same `served_from_cache` predicate the proxy derives its hit/miss
#          counters from (`http_proxy.rs`, the `x-cache == HIT` test at the
#          response-exit point), read one step earlier and without the
#          per-instance-counter pinning hazard. Same key, same client, same
#          request — the T51i correction, applied from the start.
#   T55e — the pinned proxy's per-rule counter on /api/bucket-stats (:8081): across
#          the subject's If-Match GET the `**/${RUN_ID}/gttlzero/**` rule's
#          get_miss_count rises by exactly 1 and get_hit_count stays flat.
#          Branches, named: get_ttl 0 makes `mode_b_if_match_eligible` false
#          (http_proxy.rs ~:2574), so `forward_to_s3 = true` (~:3563), the Mode B
#          arm `can_serve_from_cache && !forward_to_s3` (~:4071) is skipped, and the
#          request reaches `forward_get_head_with_coordination` (~:4995), which
#          records the miss BEFORE calling S3 (~:12206 coordination off, ~:12241
#          fetcher). The Mode B local serve records a HIT instead (~:4130). A
#          coordination WAITER served from cache also records a HIT (~:13397), but
#          T55 issues one request per key, so no waiter arises. The patterns carry
#          RUN_ID, so no other traffic moves them.
#          REPLACES the (path, mtime) set of the key's
#          range files: a same-ETag refill whose extent is listed and
#          present drops its `.tmp` (`publish_range_fill_under_slot_lock_at`,
#          disk_cache.rs ~:4531), so the set is unchanged on the forward too and
#          stopped discriminating. The control's set survives in T55g only as a
#          negative control.
#          RED-SIDE LEVER (not yet taken): a build where
#          get_ttl:0 still serves Mode B locally, e.g. `mode_b_if_match_eligible`
#          with the `!get_ttl.is_zero()` term removed. On it the subject records hit
#          +1 miss +0 and T55e must go red alongside T55d.
#
# 3.0.2: T55d/T55e CHANGED PREDICATE. A GET whose If-Match strong-matches the cached ETag is now
# REVALIDATED (PR #26, `zero_ttl_if_match_revalidates`): the client's request plus the proxy's
# If-None-Match go to S3, which answers 304, and the cached bytes are served. That response is
# built from the cache, so x-cache and the rule's hit counter no longer separate it from the
# wrongly entered local serve. The conditional request does: `record_ttl_revalidation` (the
# "Full object expired, performing conditional validation" arm of src/http_proxy.rs) runs on the
# revalidation and not on the Mode B local serve. T55d reads the pinned proxy's
# ttl_revalidations_total (:9090) across the subject's GET (+1); T55e reads the fleet-wide sum
# (+1) and the control's fleet delta (0). The x-cache and rule-miss text above describes the
# 3.0.1 predicate; the control keeps both in T55f/T55g. Red side owed to the fleet unit.
# THE CONTROL IS ALSO THE PARSER'S OWN RED SIDE. There is no `x-cache: MISS`
# header — a cache serve sets `HIT` and a forwarded response sets nothing — so
# T55d asserts an ABSENT header, and absence is indistinguishable from a parser or
# log-read failure. T55f asserts the CONTROL key's `x-cache` IS `HIT` through the
# identical parser, on the identical client, in the same run. A broken parser fails
# T55f rather than silently passing T55d. That is what makes T55d's negative
# reading trustworthy, and it costs one extra request.
#
# T55f/T55g ARE EQUALLY THE GUARD ON THE FIX'S WIDTH. The rule is `get_ttl == 0`
# specifically, NOT "live-expired forwards". Widening it to the latter would delete
# the warm CRT / transfer-manager local serve that `evaluate_conditions_from_cache`
# exists for. The control key sits outside the tightened glob with a generous
# get_ttl and MUST still serve locally, so an over-broad fix reds T55f/T55g while
# T55d/T55e stay green — a distinct failure signature from the defect itself.
#
# It is also fleet coverage of `evaluate_conditions_from_cache` (Mode B) alongside
# T31a/T31b. T31 asserts on a normal run; it reports NOT-RUN, NOT-EVALUATED or APPARATUS
# when its precondition or evidence is missing. T31a is byte-exactness and so cannot discriminate a local serve
# from a forward; T31b's .bin mtime is its intended discriminator (its red side has not been
# recorded here), and T55d/T55e remain the
# stronger pair because they read the subject request's own x-cache header.
#
# PINNING. `aws s3api get-object` (botocore, honours HTTP_PROXY), never
# `aws s3 cp` — on this host that is the transfer client, and whether it honours
# HTTP_PROXY is unverified. `--if-match` is a client header and is not in
# SignedHeaders, so no signature concern. Both discriminators are per-key rather
# than per-instance (a response header and a shared-storage artefact), so a pinning
# error cannot produce a false verdict here — only a confusing one.
#
# SEEDED DIRECT TO S3, bypassing the proxy: a PUT through the proxy is
# write-through cached and staged under put_ttl, which would make step 1's warm GET
# a graduation rather than a plain read-cache fill and hand this group T54's
# fixture instead of its own. Same isolation requirement as T30/T38/T44.
echo ""
echo "T55: get_ttl:0 forbids a local Mode B If-Match serve (promoted-before-tightened)"
echo "  GROUP_START_EPOCH T55 $(date +%s)"
if [[ ! -d "$CACHE_DIR" ]] || ! { : > "${CACHE_DIR}/.dvtest-t55-probe-$$" ; } 2>/dev/null; then
    rm -f "${CACHE_DIR}/.dvtest-t55-probe-$$" 2>/dev/null || true
    notrun "T55a: PRECONDITION MISSING — ${CACHE_DIR} is not a writable mount on this test instance, so the get_ttl:0 rule cannot be hot-reloaded into the proxies' shared cache_dir and the promoted-before-tightened state cannot be built"
    for t in T55b T55c T55d T55e T55f T55g T55h; do
        notrun "${t}: not run, because T55a read PRECONDITION MISSING"
    done
else
    rm -f "${CACHE_DIR}/.dvtest-t55-probe-$$" 2>/dev/null || true
    T55_PROXY="${DV_P1}"
    T55_SUBJ_KEY="$(dv_key gttlzero/subject.bin)"
    T55_CTL_KEY="$(dv_key gttlctl/control.bin)"
    T55_SRC="${WORKDIR}/t55-src.bin"
    T55_SUBJ_WARM="${RAMDISK}/t55-subj-warm.bin"
    T55_CTL_WARM="${RAMDISK}/t55-ctl-warm.bin"
    T55_SUBJ_OUT="${RAMDISK}/t55-subj-ifmatch.bin"
    T55_CTL_OUT="${RAMDISK}/t55-ctl-ifmatch.bin"
    T55_SUBJ_DEBUG="${WORKDIR}/t55-subj-debug.log"
    T55_CTL_DEBUG="${WORKDIR}/t55-ctl-debug.log"

    # (path, mtime) set for one key's range files, sorted so the comparison is
    # order-independent. A vanished file reports NA rather than dropping the line,
    # so "the file went away" and "the set is unchanged" are not the same string.
    t55_bin_set() {
        local f
        find_cache_bins "$1" | sort | while IFS= read -r f; do
            [[ -n "$f" ]] || continue
            echo "${f} $(stat -c %Y "$f" 2>/dev/null || echo NA)"
        done
    }

    # Read the x-cache response header off a botocore --debug log. Three outcomes
    # are kept distinct by the CALLERS: log unreadable (fixture failure), header
    # absent (the forward signal), header present (its value).
    t55_xcache() {
        grep -oi "'x-cache': '[^']*'" "$1" 2>/dev/null | head -1 | sed "s/.*': '//; s/'.*//"
    }

    # `stored_expired` / `expires_delta` off a .meta. Deliberately NOT delegating to
    # T54's identical reader: that function is defined inside T54's `else` block, so
    # it exists only if T54's precondition held. Borrowing it would make T55 fail
    # with "command not found" in a configuration where it should report its own
    # precondition. UNREADABLE is a sentinel — a failed read must never be
    # indistinguishable from a genuine answer.
    t55_meta_field() {
        python3 - "$1" "$2" <<'T55PY'
import json,sys,time
try:
    m=json.load(open(sys.argv[1]))
except Exception:
    print("UNREADABLE"); raise SystemExit(0)
f=sys.argv[2]
def epoch(v):
    return v["secs_since_epoch"] if isinstance(v,dict) and "secs_since_epoch" in v else None
if f=="stored_expired":
    e=epoch(m.get("expires_at")); print("UNREADABLE" if e is None else str(time.time()>e))
elif f=="expires_delta":
    e=epoch(m.get("expires_at")); print("UNREADABLE" if e is None else round(e-time.time(),1))
elif f=="etag":
    print(m.get("object_metadata",{}).get("etag","UNREADABLE"))
else:
    print("UNREADABLE")
T55PY
    }

    # The pinned proxy's per-rule GET counters off /api/bucket-stats (:8081) for
    # one rule pattern. python3, never grep (the pretty-printed JSON trap). Three
    # outcomes, kept distinct:
    #   "H M"            the rule is listed; its get_hit_count get_miss_count.
    #   ABSENT           the endpoint answered with a `rules` list that does not
    #                    contain the pattern. get_bucket_stats lists every LOADED
    #                    rule, with 0s where no request has matched it
    #                    (src/dashboard.rs `rs.map_or(0, ..)`), so ABSENT means the
    #                    pinned proxy's in-memory rule set lacks the pattern.
    #   UNREADABLE:<why> no body (curl failed or timed out), body not JSON, no
    #                    `rules` list, or the counter fields missing. APPARATUS.
    # Only UNREADABLE is retried (bounded); ABSENT is an answer, not a failure.
    # The body is captured first and piped from printf: under pipefail a failed
    # `curl -sf | python3 || echo` would emit python's sentinel AND the echo's.
    T55_COUNTER_RETRY_SLEEP="${T55_COUNTER_RETRY_SLEEP:-2}"
    t55_rule_counts() {
        local body out attempt
        for attempt in 1 2 3; do
            body=$(curl -sf --connect-timeout 5 --max-time 10 \
                "$(dv_dash_url "${T55_PROXY}")/api/bucket-stats" 2>/dev/null || true)
            out=$(printf '%s' "$body" | python3 -c '
import json,sys
raw=sys.stdin.read()
if not raw.strip():
    print("UNREADABLE:no-body"); sys.exit(0)
try:
    d=json.loads(raw)
except Exception:
    print("UNREADABLE:not-json"); sys.exit(0)
rules=d.get("rules") if isinstance(d,dict) else None
if not isinstance(rules,list):
    print("UNREADABLE:no-rules-list"); sys.exit(0)
r=[x for x in rules if isinstance(x,dict) and x.get("pattern")==sys.argv[1]]
if not r:
    print("ABSENT"); sys.exit(0)
try:
    print("%d %d" % (int(r[0]["get_hit_count"]), int(r[0]["get_miss_count"])))
except Exception:
    print("UNREADABLE:no-counter-fields")
' "$1" 2>/dev/null || true)
            out="${out:-UNREADABLE:python}"
            [[ "$out" == UNREADABLE* ]] || break
            (( attempt < 3 )) && sleep "$T55_COUNTER_RETRY_SLEEP"
        done
        printf '%s\n' "$out"
    }
    # A BEFORE read of ABSENT is a known zero baseline: the patterns carry RUN_ID,
    # so no counter for them can predate this run, and a rule that loads between
    # the reads starts at 0 (MetricsManager::rule_cache_stats has no entry for an
    # unseen pattern). Shown as "absent, read as 0" on the counters line.
    t55_cnt_show() {
        if [[ "$1" == ABSENT ]]; then echo "0 0 (absent, read as 0)"; else echo "$1"; fi
    }
    # BEFORE/AFTER -> one token. String guards come before any arithmetic, which
    # callers do only on OK. An ABSENT AFTER is NEVER read as zero: the request
    # must have matched the rule, so absence there is ABSENT_AFTER and fails.
    #   "OK h0 m0 h1 m1" | UNREADABLE | ABSENT_AFTER
    t55_counter_verdict() {
        local before="$1" after="$2"
        [[ "$before" == ABSENT ]] && before="0 0"
        if [[ ! "$before" =~ ^[0-9]+\ [0-9]+$ ]]; then
            echo UNREADABLE
        elif [[ "$after" == ABSENT ]]; then
            echo ABSENT_AFTER
        elif [[ ! "$after" =~ ^[0-9]+\ [0-9]+$ ]]; then
            echo UNREADABLE
        else
            echo "OK ${before} ${after}"
        fi
    }
    # Per-instance `cache.ttl_revalidations_total` off /metrics (:9090), the counter T54 reads
    # (`record_ttl_revalidation`, src/http_proxy.rs, "Full object expired, performing conditional
    # validation"). UNREADABLE is a sentinel; callers test it before any arithmetic.
    t55_reval_of() {
        curl -s -m 10 "$(dv_metrics_url "$1")" 2>/dev/null \
          | python3 -c "import sys,json
try:
    print(json.load(sys.stdin)['cache']['ttl_revalidations_total'])
except Exception:
    print('UNREADABLE')" 2>/dev/null || echo UNREADABLE
    }
    t55_reval_fleet() {
        local total=0 v ip
        for ip in ${DV_PROXY_HOSTS}; do
            v=$(t55_reval_of "$ip")
            if [[ "$v" =~ ^[0-9]+$ ]]; then total=$((total+v)); else echo UNREADABLE; return; fi
        done
        echo "$total"
    }
    # "<after> - <before>" when both are numbers, else UNREADABLE.
    t55_delta() {
        if [[ "$1" =~ ^[0-9]+$ && "$2" =~ ^[0-9]+$ ]]; then echo $(( $2 - $1 )); else echo UNREADABLE; fi
    }
    T55_SUBJ_PATTERN="**/${RUN_ID}/gttlzero/**"
    T55_CTL_PATTERN="**/${RUN_ID}/gttlctl/**"

    dd if=/dev/urandom of="$T55_SRC" bs=1M count=4 2>/dev/null

    # 1. Seed both keys DIRECT to S3 (dualstack HTTPS endpoint, not $ENDPOINT), so
    #    neither is write-through cached. See the banner's isolation note.
    aws s3api put-object --bucket "$BUCKET" --key "$T55_SUBJ_KEY" --body "$T55_SRC" \
        --endpoint-url "${DV_DIRECT_EP}" >/dev/null 2>&1 \
        && echo "  T55 setup: subject seeded direct to S3" \
        || echo "  T55 setup: WARNING direct seed of the subject key failed"
    aws s3api put-object --bucket "$BUCKET" --key "$T55_CTL_KEY" --body "$T55_SRC" \
        --endpoint-url "${DV_DIRECT_EP}" >/dev/null 2>&1 \
        && echo "  T55 setup: control seeded direct to S3" \
        || echo "  T55 setup: WARNING direct seed of the control key failed"

    # Authoritative ETags, read direct from S3 rather than from the .meta: the
    # If-Match must be the value a client would legitimately hold. The object is
    # unchanged, so this is also the cached ETag, which is what makes the exposed
    # path take its self-comparison arm.
    T55_SUBJ_ETAG=$(aws s3api head-object --bucket "$BUCKET" --key "$T55_SUBJ_KEY" \
        --endpoint-url "${DV_DIRECT_EP}" \
        --query 'ETag' --output text 2>/dev/null || echo "")
    T55_CTL_ETAG=$(aws s3api head-object --bucket "$BUCKET" --key "$T55_CTL_KEY" \
        --endpoint-url "${DV_DIRECT_EP}" \
        --query 'ETag' --output text 2>/dev/null || echo "")

    # 2. Warm both through the pinned proxy under the fleet's DEFAULT generous
    #    get_ttl — no rules file yet. This is what makes the entries Stored_FRESH,
    #    and it is the half of the sequence a cold-cache fixture skips.
    HTTP_PROXY="$(dv_px "${T55_PROXY}")" NO_PROXY="169.254.169.254" \
        aws s3api get-object --bucket "$BUCKET" --key "$T55_SUBJ_KEY" \
        --endpoint-url "$ENDPOINT" --region "${DV_S3_REGION}" "$T55_SUBJ_WARM" >/dev/null 2>&1 \
        && echo "  T55 setup: subject warm GET ok" || echo "  T55 setup: WARNING subject warm GET failed"
    HTTP_PROXY="$(dv_px "${T55_PROXY}")" NO_PROXY="169.254.169.254" \
        aws s3api get-object --bucket "$BUCKET" --key "$T55_CTL_KEY" \
        --endpoint-url "$ENDPOINT" --region "${DV_S3_REGION}" "$T55_CTL_WARM" >/dev/null 2>&1 \
        && echo "  T55 setup: control warm GET ok" || echo "  T55 setup: WARNING control warm GET failed"

    # Poll for the positive condition — the .meta appearing — never for quiescence.
    T55_SUBJ_META=""; T55_CTL_META=""
    for _ in $(seq 1 12); do
        [[ -z "$T55_SUBJ_META" ]] && T55_SUBJ_META=$(find_cache_meta "gttlzero/subject.bin" | head -1)
        [[ -z "$T55_CTL_META" ]] && T55_CTL_META=$(find_cache_meta "gttlctl/control.bin" | head -1)
        [[ -n "$T55_SUBJ_META" && -n "$T55_CTL_META" ]] && break
        sleep 5
    done

    T55_SUBJ_BINS_WARM=$(t55_bin_set "gttlzero/subject.bin")
    T55_SUBJ_BIN_COUNT=$(printf '%s\n' "$T55_SUBJ_BINS_WARM" | grep -c '\.bin' || true)

    # T55a: candidate-available for the subject. Without a .meta AND range data
    # there is nothing for the exposed path to serve, so every later assertion
    # would pass for the wrong reason.
    if [[ -n "$T55_SUBJ_META" && "$T55_SUBJ_BIN_COUNT" -ge 1 ]]; then
        pass "T55a: subject is candidate-available — .meta plus ${T55_SUBJ_BIN_COUNT} range file(s) on the shared cache volume after the warm GET"
    else
        fail "T55a: PRECONDITION MISSING — subject key was not cached by the warm GET (meta='${T55_SUBJ_META:-none}' bins=${T55_SUBJ_BIN_COUNT}). Without a complete cached entry the Mode B serve arm is unreachable and T55d/T55e cannot discriminate."
    fi

    # 3. Tighten. Subject glob → get_ttl "0s"; control glob → generous get_ttl
    #    inherited from the fleet default. `evaluate_conditions_from_cache` is set
    #    EXPLICITLY on both rather than relying on the global default being true,
    #    so a fleet config change cannot silently turn this group into a test of
    #    Mode A. The `**` catch-all keeps every other key on default behaviour, so a
    #    T55 failure cannot be a fleet-wide rule change.
    cat > "$CACHE_RULES_FILE" << T55RULES
{
  "rules": [
    { "pattern": "**/${RUN_ID}/gttlzero/**", "get_ttl": "0s", "evaluate_conditions_from_cache": true },
    { "pattern": "**/${RUN_ID}/gttlctl/**", "evaluate_conditions_from_cache": true },
    { "pattern": "**" }
  ]
}
T55RULES
    T21_RULES_WRITTEN=true   # reuse the existing cleanup guard; see cleanup()
    echo "  Wrote ${CACHE_RULES_FILE} (get_ttl:0 for ${RUN_ID}/gttlzero/** only); waiting ${STALENESS_WAIT}s for the hot reload..."
    sleep "$STALENESS_WAIT"

    T55_SUBJ_STORED_EXPIRED=$(t55_meta_field "${T55_SUBJ_META:-/nonexistent}" stored_expired)
    T55_SUBJ_EXPIRES_IN=$(t55_meta_field "${T55_SUBJ_META:-/nonexistent}" expires_delta)
    T55_CTL_STORED_EXPIRED=$(t55_meta_field "${T55_CTL_META:-/nonexistent}" stored_expired)
    T55_CTL_EXPIRES_IN=$(t55_meta_field "${T55_CTL_META:-/nonexistent}" expires_delta)
    echo "  T55 state: subject stored_expired=${T55_SUBJ_STORED_EXPIRED} expires_in=${T55_SUBJ_EXPIRES_IN}s; control stored_expired=${T55_CTL_STORED_EXPIRED} expires_in=${T55_CTL_EXPIRES_IN}s"

    # T55b: THE fixture assertion. The subject must still be Stored_FRESH after the
    # tighten — that is the promoted-before-tightened state, and the only state in
    # which the defect is reachable. A stored absolute expires_at cannot be moved by
    # a rule edit, so this should hold; asserting it means a run where it does not
    # (write-through staging, a graduation, an unexpectedly short put_ttl) fails
    # naming the cause instead of reporting a green get_ttl:0 verdict it did not
    # earn.
    if [[ "$T55_SUBJ_STORED_EXPIRED" == "False" ]]; then
        pass "T55b: subject is still Stored_FRESH after the tighten to get_ttl:0 (expires_at ${T55_SUBJ_EXPIRES_IN}s from now) — the promoted-before-tightened state the defect needs"
    else
        fail "T55b: PRECONDITION MISSING — subject is NOT Stored_FRESH after the tighten (stored_expired=${T55_SUBJ_STORED_EXPIRED}, expires_at ${T55_SUBJ_EXPIRES_IN}s relative to now). A stored-expired entry is already forwarded by v2.8.4's is_serveable_unvalidated() restriction, so T55d/T55e would pass on the PRE-FIX binary too and prove nothing. Most likely the warm GET staged the entry instead of read-caching it, or put_ttl is shorter than STALENESS_WAIT."
    fi

    # T55c: same for the control. If the control is stored-expired its Mode B serve
    # is refused for a reason unrelated to get_ttl, and T55f/T55g stop being a
    # control at all — they would fail alongside the subject and destroy
    # attributability.
    if [[ -n "$T55_CTL_META" && "$T55_CTL_STORED_EXPIRED" == "False" ]]; then
        pass "T55c: control is candidate-available and Stored_FRESH outside the tightened glob (expires_at ${T55_CTL_EXPIRES_IN}s from now)"
    else
        fail "T55c: PRECONDITION MISSING — control key is not a stored-fresh cached entry (meta='${T55_CTL_META:-none}' stored_expired=${T55_CTL_STORED_EXPIRED}), so T55f/T55g cannot serve as the control and a T55d/T55e result is not attributable to the get_ttl gate"
    fi

    T55_CTL_BINS_BEFORE=$(t55_bin_set "gttlctl/control.bin")
    # Per-rule counters BEFORE either request, after the hot reload (the patterns
    # carry RUN_ID, so nothing else in the fleet's traffic can move them).
    T55_SUBJ_CNT_BEFORE=$(t55_rule_counts "$T55_SUBJ_PATTERN")
    T55_CTL_CNT_BEFORE=$(t55_rule_counts "$T55_CTL_PATTERN")
    T55_REVAL_PIN_0=$(t55_reval_of "$T55_PROXY")
    T55_REVAL_FLEET_0=$(t55_reval_fleet)

    # 4. CONTROL REQUEST FIRST, then the subject. Ordering is deliberate: the
    #    control's "nothing was written" reading is taken only after the subject's
    #    write has been observed (or its timeout has elapsed), so the control has
    #    had at least as long as the subject needed. A lagging cache write therefore
    #    cannot masquerade as "unchanged" — the alternative ordering would leave the
    #    control's window unbounded, which is the "wait on the mechanism you
    #    MEASURE" trap.
    if [[ -n "$T55_CTL_ETAG" ]]; then
        HTTP_PROXY="$(dv_px "${T55_PROXY}")" NO_PROXY="169.254.169.254" \
            aws s3api get-object --bucket "$BUCKET" --key "$T55_CTL_KEY" \
            --if-match "$T55_CTL_ETAG" --endpoint-url "$ENDPOINT" --region "${DV_S3_REGION}" \
            --debug --no-cli-pager "$T55_CTL_OUT" > "$T55_CTL_DEBUG" 2>&1 \
            && echo "  T55: control If-Match GET returned 200" \
            || echo "  T55: WARNING control If-Match GET failed"
    else
        echo "  T55: WARNING control ETag unreadable — skipping the control request"
    fi

    # The control was served locally, so no revalidation was issued for it: read the counters again
    # before the subject so the subject's delta is its own.
    T55_REVAL_PIN_1=$(t55_reval_of "$T55_PROXY")
    T55_REVAL_FLEET_1=$(t55_reval_fleet)

    if [[ -n "$T55_SUBJ_ETAG" ]]; then
        HTTP_PROXY="$(dv_px "${T55_PROXY}")" NO_PROXY="169.254.169.254" \
            aws s3api get-object --bucket "$BUCKET" --key "$T55_SUBJ_KEY" \
            --if-match "$T55_SUBJ_ETAG" --endpoint-url "$ENDPOINT" --region "${DV_S3_REGION}" \
            --debug --no-cli-pager "$T55_SUBJ_OUT" > "$T55_SUBJ_DEBUG" 2>&1 \
            && echo "  T55: subject If-Match GET returned 200" \
            || echo "  T55: WARNING subject If-Match GET failed"
    else
        echo "  T55: WARNING subject ETag unreadable — the group cannot issue its If-Match request"
    fi

    # Poll for the positive condition: the pinned proxy's revalidation counter rising. The
    # decision is recorded on a spawned task, so it can trail the response by a moment.
    T55_REVAL_PIN_2="UNREADABLE"; T55_REVAL_FLEET_2="UNREADABLE"
    for _ in $(seq 1 6); do
        T55_REVAL_PIN_2=$(t55_reval_of "$T55_PROXY")
        T55_REVAL_FLEET_2=$(t55_reval_fleet)
        T55_D=$(t55_delta "$T55_REVAL_PIN_1" "$T55_REVAL_PIN_2")
        [[ "$T55_D" =~ ^[0-9]+$ ]] && (( T55_D >= 1 )) && break
        sleep 5
    done
    # Poll for the POSITIVE condition: the subject's rule has recorded a decision
    # (hit + miss rose). Both arms record before the response is built, so this
    # normally holds on the first read; the bound only covers a slow /api read.
    T55_SUBJ_CNT_AFTER="UNREADABLE:not-read"
    for _ in $(seq 1 6); do
        T55_SUBJ_CNT_AFTER=$(t55_rule_counts "$T55_SUBJ_PATTERN")
        T55_SUBJ_POLL=$(t55_counter_verdict "$T55_SUBJ_CNT_BEFORE" "$T55_SUBJ_CNT_AFTER")
        if [[ "$T55_SUBJ_POLL" == OK\ * ]]; then
            read -r _ _c _d _a _b <<< "$T55_SUBJ_POLL"
            (( _a + _b > _c + _d )) && break
        fi
        sleep 5
    done
    T55_CTL_CNT_AFTER=$(t55_rule_counts "$T55_CTL_PATTERN")
    T55_CTL_BINS_AFTER=$(t55_bin_set "gttlctl/control.bin")
    echo "  T55 rule counters (get_hit get_miss): subject $(t55_cnt_show "$T55_SUBJ_CNT_BEFORE") -> ${T55_SUBJ_CNT_AFTER}; control $(t55_cnt_show "$T55_CTL_CNT_BEFORE") -> ${T55_CTL_CNT_AFTER}"

    T55_SUBJ_XCACHE=$(t55_xcache "$T55_SUBJ_DEBUG")
    T55_CTL_XCACHE=$(t55_xcache "$T55_CTL_DEBUG")
    echo "  T55 x-cache: subject='${T55_SUBJ_XCACHE:-<absent>}' control='${T55_CTL_XCACHE:-<absent>}'"

    # T55d: DISCRIMINATOR 1 (3.0.2). A pure-If-Match GET on a get_ttl:"0s" key whose If-Match names
    # the cached ETag is REVALIDATED: the client's request plus the proxy's If-None-Match go to S3,
    # which answers 304, and the cached bytes are served. The response is built from the cache, so
    # x-cache and the rule's hit counter no longer tell this from a local serve (3.0.1 forwarded the
    # request as sent and read both as a miss). What does tell them apart is the conditional request
    # to S3: `record_ttl_revalidation` runs on the revalidation path and not on the Mode B local
    # serve, so the pinned proxy's ttl_revalidations_total rises by exactly 1 across the subject
    # request and stays flat if the local serve is wrongly entered.
    T55_PIN_DELTA=$(t55_delta "$T55_REVAL_PIN_1" "$T55_REVAL_PIN_2")
    T55_CTL_PIN_DELTA=$(t55_delta "$T55_REVAL_PIN_0" "$T55_REVAL_PIN_1")
    if [[ ! -s "$T55_SUBJ_DEBUG" ]]; then
        fail "T55d: the subject request's --debug log is missing or empty, so the request cannot be shown to have succeeded — FIXTURE failure, not a get_ttl:0 verdict"
    elif [[ "$T55_PIN_DELTA" == UNREADABLE ]]; then
        apparatus "T55d: ttl_revalidations_total UNREADABLE on ${T55_PROXY}:${DV_PROXY_METRICS_PORT} (before='${T55_REVAL_PIN_1}' after='${T55_REVAL_PIN_2}'). APPARATUS failure: whether the If-Match GET reached S3 is UNKNOWN from this arm; T55e reads the same counter fleet-wide."
    elif (( T55_PIN_DELTA == 1 )); then
        pass "T55d: the subject's pure-If-Match GET was revalidated with S3 (ttl_revalidations_total ${T55_REVAL_PIN_1} -> ${T55_REVAL_PIN_2} on ${T55_PROXY}) — get_ttl:0 sent a conditional request, so S3 evaluated the caller's authorization"
    else
        fail "T55d: ttl_revalidations_total moved +${T55_PIN_DELTA} on ${T55_PROXY} across the subject's If-Match GET (want +1; before='${T55_REVAL_PIN_1}' after='${T55_REVAL_PIN_2}'). Flat means the Mode B arm answered locally despite get_ttl:\"0s\" (check HttpProxy::mode_b_if_match_eligible and zero_ttl_if_match_revalidates) or the request did not reach this proxy (T55e reads the fleet). Above 1 means extra revalidations on the pinned proxy."
    fi

    # T55e: DISCRIMINATOR 2: the same counter summed over all three proxies, so the verdict does not
    # rest on the pinning being right (T54d's approach), and the control's own delta, which must be
    # 0 because the control is served locally without a conditional request.
    T55_FLEET_DELTA=$(t55_delta "$T55_REVAL_FLEET_1" "$T55_REVAL_FLEET_2")
    T55_CTL_FLEET_DELTA=$(t55_delta "$T55_REVAL_FLEET_0" "$T55_REVAL_FLEET_1")
    if [[ "$T55_FLEET_DELTA" == UNREADABLE || "$T55_CTL_FLEET_DELTA" == UNREADABLE ]]; then
        apparatus "T55e: ttl_revalidations_total UNREADABLE on at least one proxy (subject ${T55_REVAL_FLEET_1} -> ${T55_REVAL_FLEET_2}, control ${T55_REVAL_FLEET_0} -> ${T55_REVAL_FLEET_1}). APPARATUS failure: the fleet-wide verdict is UNKNOWN."
    elif (( T55_FLEET_DELTA == 1 && T55_CTL_FLEET_DELTA == 0 )); then
        pass "T55e: fleet-wide ttl_revalidations_total rose by exactly 1 across the subject's GET (${T55_REVAL_FLEET_1} -> ${T55_REVAL_FLEET_2}) and by 0 across the control's (${T55_REVAL_FLEET_0} -> ${T55_REVAL_FLEET_1}) — the subject was revalidated and the generous-get_ttl control was not"
    else
        fail "T55e: fleet-wide ttl_revalidations_total moved subject +${T55_FLEET_DELTA} (want +1), control +${T55_CTL_FLEET_DELTA} (want +0). A subject delta of 0 is the local-serve defect; a control delta above 0 means the get_ttl:0 gate matches keys outside its glob or other traffic moved the counter."
    fi

    # T55f: CONTROL, and the red side of T55d's parser. Identical client, identical
    # parser, same run — a generous get_ttl MUST still serve Mode B locally.
    if [[ ! -s "$T55_CTL_DEBUG" ]]; then
        fail "T55f: the control request's --debug log is missing or empty — FIXTURE failure. T55d's 'header absent' reading is UNTRUSTWORTHY without this arm, because a broken parser produces the same absence."
    else
        assert_eq "T55f: CONTROL — a pure-If-Match GET for a key with a generous get_ttl IS still served locally (x-cache), so the fix did not widen into 'any live-expired entry forwards' and the warm CRT local serve survives" \
            "HIT" "$T55_CTL_XCACHE"
    fi

    # T55g: T55e's control counterpart on the same counter, plus the control key's
    # range-file set as a negative control (a rewrite would also mean a forward).
    T55_CTL_VERDICT=$(t55_counter_verdict "$T55_CTL_CNT_BEFORE" "$T55_CTL_CNT_AFTER")
    if [[ "$T55_CTL_VERDICT" == UNREADABLE ]]; then
        apparatus "T55g: RULE COUNTERS UNREADABLE — /api/bucket-stats on ${T55_PROXY}:${DV_PROXY_DASHBOARD_PORT} did not answer with a readable rules list for '${T55_CTL_PATTERN}' (before='${T55_CTL_CNT_BEFORE}' after='${T55_CTL_CNT_AFTER}'). APPARATUS failure: the control verdict is UNKNOWN, so T55e's reading is unattributed."
    elif [[ "$T55_CTL_VERDICT" == ABSENT_AFTER ]]; then
        fail "T55g: CONTROL RULE ABSENT AFTER THE REQUEST — /api/bucket-stats on ${T55_PROXY}:${DV_PROXY_DASHBOARD_PORT} answered but lists no '${T55_CTL_PATTERN}' rule after the control's If-Match GET (before='${T55_CTL_CNT_BEFORE}'), so the pinned proxy never loaded the control rule and the control verdict cannot be taken. Not read as zero; T55e is unattributed."
    else
        read -r _ T55_CH0 T55_CM0 T55_CH1 T55_CM1 <<< "$T55_CTL_VERDICT"
        if (( T55_CH1 - T55_CH0 == 1 && T55_CM1 - T55_CM0 == 0 )) && [[ "$T55_CTL_BINS_AFTER" == "$T55_CTL_BINS_BEFORE" ]]; then
            pass "T55g: CONTROL — the control rule's get_hit_count rose by exactly 1 (${T55_CH0} -> ${T55_CH1}) with get_miss_count flat and its range-file set unchanged, so its If-Match GET was served locally and fetched nothing from S3"
        else
            fail "T55g: CONTROL FAILED — control rule hit +$(( T55_CH1 - T55_CH0 )) miss +$(( T55_CM1 - T55_CM0 )) (want +1/+0), range files $( [[ "$T55_CTL_BINS_AFTER" == "$T55_CTL_BINS_BEFORE" ]] && echo unchanged || echo REWRITTEN ). Either the get_ttl:0 gate matches keys outside its glob, Mode B is not serving locally at all, or the counter is not counting — in each case T55d/T55e are NOT attributable to get_ttl and say nothing about the fix."
        fi
    fi

    # T55h: SANITY ONLY, explicitly not a discriminator. The object is unchanged, so
    # correct bytes come back whether the answer was local or from S3. Kept because
    # it must hold after the fix, and because a 412 or a truncated body here would
    # explain a confusing T55d/T55e.
    if [[ -f "$T55_SUBJ_OUT" ]]; then
        assert_file_eq "T55h: the subject's If-Match GET returns byte-exact data (SANITY — passes in both the exposed and fixed cases, so it discriminates nothing)" \
            "$T55_SRC" "$T55_SUBJ_OUT"
    else
        fail "T55h: the subject's If-Match GET produced no output file — the request failed outright, so T55d/T55e are describing a failed request rather than a serve decision"
    fi

    rm -f "$T55_SRC" "$T55_SUBJ_WARM" "$T55_CTL_WARM" "$T55_SUBJ_OUT" "$T55_CTL_OUT"
    # Remove the rule now rather than at cleanup, so the remaining groups run under
    # default caching. cleanup() is idempotent and will not complain.
    dv_rules_reset T55 || true
fi

# <<< GROUP T55
