# ─────────────────────────────────────────────────────────────────────────────
# A WRITE-THROUGH SEED CAN BE DECLINED BY THE 5 s SETUP BOUND — AND THAT IS NOT
# A PRODUCT FAILURE
#
# READ THIS BEFORE WRITING A GROUP WHOSE PRECONDITION IS "the key I just PUT
# through the proxy has a .meta". That is not guaranteed by
# design: `bounded_cache_setup` gives write-cache setup (sink open, capacity
# reservation, `.tmp` creation, TTL lookup) at most
# `WRITE_CACHE_SETUP_BOUND` = 5 s (src/signed_put_handler.rs:77), and
# `handle_put_request` waits at most `WRITE_CACHE_SETUP_WAIT_BOUND`
# (src/signed_put_handler.rs:90, awaited at :2002) before dropping the tee and
# forwarding the body to S3 UNCACHED. Each such upload is counted in
# `write_cache.setup_abandoned_total_put` (the atomic at
# src/signed_put_handler.rs:111, incremented by `record_setup_abandoned` at :159,
# published by src/metrics.rs:2699 under the `write_cache` section and documented
# at src/metrics.rs:1246 as PER-INSTANCE).
#
# So `find_cache_meta` returning empty after a proxied PUT has TWO causes with
# OPPOSITE remedies, and they are byte-identical in the log:
#   - the volume was slow and setup was abandoned — APPARATUS, re-seedable;
#   - the proxy cached nothing it should have cached — PRODUCT.
# Both outcomes occur: T14c lost its control object's `.meta` when the PUT's setup hit the
# bound minutes after a proxy restart (`setup_abandoned_total_put` rose across the fleet),
# and T35b lost its single-part `.txt` `.meta` the same way (`ratio=error`). Both read as
# product failures. Neither was one.
#
# THE PREDICATE. The counter is the one thing that distinguishes them, because it
# is incremented on EXACTLY the path that declines the seed and on no other. Read
# it BEFORE and AFTER the PUT and branch on the delta. A group that re-seeds must
# re-seed ONCE, under a FRESH `$RUN_ID`-prefixed key (a retry under the same key
# invalidates the first attempt's entry and confuses the verdict), and must say in
# its assertion text that it did.
#
# PINNED vs FLEET-SUM. The counter is per-instance, so a group whose PUT is pinned
# (`--proxy`, or `HTTP_PROXY` for the AWS CLI, which honours the uppercase form)
# reads that one proxy; a group whose PUT goes to `$ENDPOINT` is DNS-distributed
# across the fleet and must sum all three, exactly as T54 sums
# `ttl_revalidations_total` — a "did it happen at all" verdict must not rest on
# pinning being right. The sum is attributable here only because the suite is
# sequential: the PUT under test is the only upload in the window.
#
# UNREADABLE IS NOT ZERO, AND HERE THE DANGEROUS DIRECTION IS "NOT_ABANDONED":
# an unreadable reading defaulted to 0 would make every missing `.meta` a product
# finding. `wt_setup_verdict` therefore returns UNKNOWN for any non-numeric
# reading and the callers say so in their text, rather than indicting the product
# on a failed metrics read. See the `metric_sentinel` banner above.
read -r -a WT_PROXIES <<< "$DV_PROXY_HOSTS"

# wt_setup_abandoned PROXY — write_cache.setup_abandoned_total_put on ONE proxy,
# or the literal UNREADABLE. python3, never grep: /metrics is pretty-printed, so
# `"setup_abandoned_total_put": 0` carries a space after the colon.
wt_setup_abandoned() {
    metric_sentinel "$(curl -sf --connect-timeout 2 --max-time 10 \
        "$(dv_metrics_url "${1}")" 2>/dev/null | python3 -c "
import sys, json
try:
    print(json.load(sys.stdin)['write_cache']['setup_abandoned_total_put'])
except Exception:
    print('UNREADABLE')
" 2>/dev/null || echo UNREADABLE)"
}

# wt_setup_abandoned_sum — the same figure summed over the whole fleet, for a PUT
# that was NOT pinned. UNREADABLE if ANY proxy is unreadable: a partial sum would
# silently under-report and turn an abandoned seed into a product verdict.
wt_setup_abandoned_sum() {
    local p one total=0
    for p in "${WT_PROXIES[@]}"; do
        one=$(wt_setup_abandoned "$p")
        if [[ "$one" =~ ^[0-9]+$ ]]; then total=$((total + one)); else echo UNREADABLE; return 0; fi
    done
    echo "$total"
}

# wt_setup_verdict BEFORE AFTER — ABANDONED | NOT_ABANDONED | UNKNOWN.
# String-guards both readings before any arithmetic (see the metric_sentinel
# banner: a non-numeric token in `(( ))` exits the shell under `set -u`).
wt_setup_verdict() {
    if ! [[ "$1" =~ ^[0-9]+$ && "$2" =~ ^[0-9]+$ ]]; then echo UNKNOWN; return 0; fi
    if (( $2 > $1 )); then echo ABANDONED; else echo NOT_ABANDONED; fi
}

# wt_setup_note VERDICT BEFORE AFTER WHERE — the sentence a caller appends to a
# missing-.meta line, so the log says which of the three cases it is.
wt_setup_note() {
    case "$1" in
        ABANDONED)
            echo "APPARATUS, not product: write_cache.setup_abandoned_total_put on ${4} moved ${2}->${3}, so a write-cache setup was abandoned at the 5 s WRITE_CACHE_SETUP_BOUND (src/signed_put_handler.rs:77) and the PUT was forwarded uncached BY DESIGN" ;;
        NOT_ABANDONED)
            echo "PRODUCT finding: write_cache.setup_abandoned_total_put on ${4} did NOT move (${2}->${3}), so the 5 s setup bound did not decline this seed — the proxy cached nothing it should have cached, or cached it and then invalidated it" ;;
        *)
            echo "UNKNOWN: write_cache.setup_abandoned_total_put on ${4} was unreadable (before=${2} after=${3}), so whether the 5 s setup bound declined this seed is NOT established and this is NOT a product verdict" ;;
    esac
}

