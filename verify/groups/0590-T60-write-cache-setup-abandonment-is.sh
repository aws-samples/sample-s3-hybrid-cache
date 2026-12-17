# DV_GROUP=T60 DV_ORDER=0590 DV_LINES=3 DV_PLACEMENT=core (header written by split.py)
DV_GROUP=T60
DV_ORDER=0590
DV_LINES=3
# ── T60: write-cache setup abandonment is READABLE and a small PUT does not ───
# ── trip it ──────────────────────────────────────────────────────────────────
#
# WHY THIS GROUP EXISTS. `write_cache.setup_abandoned_total_put` counts uploads
# forwarded to S3 UNCACHED because the write-cache setup — sink open, capacity
# reservation, `.tmp` creation, TTL lookup — did not finish inside
# `WRITE_CACHE_SETUP_BOUND` (5 s, `src/signed_put_handler.rs:77`; the abandon site
# is `src/signed_put_handler.rs:152` and the increment is `record_setup_abandoned`
# at `src/signed_put_handler.rs:160`). Many other groups use that counter as
# an apparatus discriminator, so without this group fleet-wide setup abandonment
# would be visible ONLY as somebody else's missing `.meta`: nothing would read the
# figure, echo it, or assert anything about it. A
# run in which every seed was declined and a run in which none was are the same
# `Results:` line if the declines happen to land outside the wired windows.
#
# WHAT IT ASSERTS, and the source line of each predicate:
#   T60a — the figure is READABLE on each of the three proxies and each value is
#          ECHOED, so a run's abandon count is in the log as a figure rather than
#          inferred from other groups' failures. Published as
#          `write_cache.setup_abandoned_total_put`: struct field
#          `src/metrics.rs:1246`, populated from the process atomic at
#          `src/metrics.rs:2699`, OTLP instrument `src/otlp.rs:697`. Read with
#          python3 through `wt_setup_abandoned` (never grep — /metrics is
#          pretty-printed) and UNREADABLE is a sentinel, never 0.
#   T60b — a small PUT through the PINNED proxy is write-through cached: the
#          `.meta` appears under ${CACHE_DIR}/metadata/${BUCKET}. Positive
#          condition with a bound, never a settle-on-quiescence.
#   T60c — the pinned proxy's counter did NOT move across that PUT. The two
#          outcomes are distinguished rather than merged: flat + `.meta` present
#          is the pass; MOVED is an APPARATUS reading naming the cache volume,
#          NOT a product failure, because the forward-uncached behaviour at the
#          bound is BY DESIGN.
#
# NOT ASSERTED: how often the staged-range budget is re-derived. No metric publishes
# a derivation counter or duration (a test-only seam counts shard checkpoint reads and
# is not exported). The published budget figures are `write_cache.staged_range_budget`,
# `staged_range_budget_percent` and `staged_range_budget_declines_total`
# (`src/otlp.rs:672-675`), which are the budget ITSELF and its declines. So this group
# asserts ONLY what exists and invents no field name; if a derivation counter is
# published later, the assertion to add is "a PUT does not move it beyond a small bound".
#
# THIS GROUP MUST NOT ITSELF TRIP THE BOUND, which is why the fixture is 4 MiB —
# one small single-part PUT, the cheapest thing that exercises the write-through
# setup path at all. Wall clock ~8-15 s typically and bounded at ~45 s: one PUT
# (1-2 s), six /metrics reads across three proxies (1-3 s), and a `.meta` poll
# that normally satisfies on its first iteration and is capped at
# T60_META_BOUND=30 s.
#
# FIXED LINE COUNT: 3 in EVERY state. T60a and T60c need no CACHE_DIR, so an
# unset or unreadable cache_volume.path makes T60b alone NOT-RUN, naming the cause on its own first
# clause — no branch of this group skips a line or adds one.
echo ""
echo "T60: write-cache setup abandonment is readable, and a small PUT does not trip it"
echo "  GROUP_START_EPOCH T60 $(date +%s)"
T60_START_EPOCH=$(date +%s)
T60_PROXY="${T60_PROXY:-${DV_P1}}"
T60_KEY="$(dv_key t60-setup-abandon/probe.bin)"
T60_META_BOUND=30

# T60a: the figure is readable on every proxy, and every value is echoed.
T60_READ_OK=true
T60_ECHO=""
for t60_p in "${WT_PROXIES[@]}"; do
    t60_v=$(wt_setup_abandoned "$t60_p")
    T60_ECHO="${T60_ECHO}${t60_p}=${t60_v} "
    [[ "$t60_v" =~ ^[0-9]+$ ]] || T60_READ_OK=false
done
echo "  T60 setup_abandoned_total_put per proxy: ${T60_ECHO}"
if [[ "$T60_READ_OK" == true ]]; then
    pass "T60a: write_cache.setup_abandoned_total_put readable on all three proxies (${T60_ECHO}) — src/metrics.rs:1246, published from src/signed_put_handler.rs:160"
else
    apparatus "T60a: APPARATUS, not product — write_cache.setup_abandoned_total_put was UNREADABLE on at least one proxy (${T60_ECHO}). /metrics on :${DV_PROXY_METRICS_PORT} did not answer or did not carry the field, so this run's abandon count is NOT established and every other group's apparatus discriminator is reading UNKNOWN too. Check the proxies are up and the binary publishes the field (src/metrics.rs:1246)."
fi

# T60b/T60c: one small PUT through the PINNED proxy. PINNED, not $ENDPOINT: the
# counter is per-instance (a process AtomicU64), so a DNS-distributed PUT would
# leave the reading unattributable. The AWS CLI honours the UPPERCASE HTTP_PROXY
# (botocore reads both cases); curl does not, and would need --proxy.
dd if=/dev/urandom of="${WORKDIR}/t60-src.bin" bs=1M count=4 2>/dev/null
T60_WT_BEFORE=$(wt_setup_abandoned "$T60_PROXY")
HTTP_PROXY="$(dv_px "${T60_PROXY}")" NO_PROXY="169.254.169.254" \
    aws s3 cp "${WORKDIR}/t60-src.bin" "s3://${BUCKET}/${T60_KEY}" \
    --endpoint-url "$ENDPOINT" --quiet || true
T60_WT_AFTER=$(wt_setup_abandoned "$T60_PROXY")
T60_WT_VERDICT=$(wt_setup_verdict "$T60_WT_BEFORE" "$T60_WT_AFTER")
echo "  T60 pinned ${T60_PROXY}: setup_abandoned_total_put ${T60_WT_BEFORE}->${T60_WT_AFTER} verdict=${T60_WT_VERDICT}"

# Positive condition, bounded: wait for the .meta to EXIST, never for a figure to
# stop changing. An equality settle cannot tell "not written yet" from "finished".
T60_META=""
T60_CV="$(dv_cache_volume_why)"
if [[ -z "$T60_CV" ]]; then
    for _ in $(seq 1 "$T60_META_BOUND"); do
        T60_META=$(find_cache_meta "t60-setup-abandon/probe.bin")
        [[ -n "$T60_META" ]] && break
        sleep 1
    done
fi

if [[ -n "$T60_CV" ]]; then
    notrun "T60b: ${T60_CV}, so whether the pinned PUT was write-through cached cannot be read. Run from a host that mounts the proxies' configured cache_dir."
elif [[ -n "$T60_META" ]]; then
    pass "T60b: the 4 MiB pinned PUT was write-through cached — .meta present at ${T60_META}"
else
    fail "T60b: no .meta for ${T60_KEY} under ${CACHE_DIR}/metadata/${BUCKET} within ${T60_META_BOUND}s of a 4 MiB PUT pinned to ${T60_PROXY}. $(wt_setup_note "$T60_WT_VERDICT" "$T60_WT_BEFORE" "$T60_WT_AFTER" "the pinned proxy ${T60_PROXY}")"
fi

case "$T60_WT_VERDICT" in
    NOT_ABANDONED)
        pass "T60c: the pinned proxy's write-cache setup did not abandon across a 4 MiB PUT (setup_abandoned_total_put ${T60_WT_BEFORE}->${T60_WT_AFTER} on ${T60_PROXY})" ;;
    ABANDONED)
        apparatus "T60c: APPARATUS reading, NOT a product failure — setup_abandoned_total_put on ${T60_PROXY} moved ${T60_WT_BEFORE}->${T60_WT_AFTER} across a 4 MiB PUT, so the cache VOLUME took longer than the 5 s WRITE_CACHE_SETUP_BOUND (src/signed_put_handler.rs:77) to open a sink, reserve capacity and create the .tmp, and the upload was forwarded uncached BY DESIGN (src/signed_put_handler.rs:152). Read this as the volume being slow, not the proxy being wrong: if a 4 MiB PUT cannot be set up in 5 s, every wired group's seed in this run is suspect and T60b above almost certainly failed with it." ;;
    *)
        fail "T60c: UNKNOWN — setup_abandoned_total_put on ${T60_PROXY} was unreadable (before=${T60_WT_BEFORE} after=${T60_WT_AFTER}), so whether this PUT's setup abandoned is NOT established and this is NOT a product verdict. See T60a." ;;
esac

rm -f "${WORKDIR}/t60-src.bin"
echo "  T60 elapsed: $(( $(date +%s) - T60_START_EPOCH ))s (4 MiB fixture; record this rather than trusting the banner's ~8-15 s estimate)"

