# DV_GROUP=T54 DV_ORDER=0530 DV_LINES=6 DV_PLACEMENT=core-destructive (header written by split.py)
DV_GROUP=T54
DV_ORDER=0530
DV_LINES=6
# ── T54: an expired-but-present entry is REVALIDATED, not re-downloaded ──────
#
# GitHub issue #17.
#
# WHAT WAS BROKEN. DiskCacheManager::find_cached_ranges applied stored expiry
# first and returned NO ranges once it had passed. Both mainline GET handlers
# guard their live-TTL check with `!overlap.cached_ranges.is_empty()`, so an empty
# result made check_object_expiration, the conditional request,
# ttl_revalidations_total, the 304 handling and the cached serve — all nested
# inside that guard — unreachable. The metadata, ETag and range files were all
# still on disk and none were consulted, so every sequential re-read of an
# expired-but-present entry became a full body transfer plus a cache rewrite.
#
# HOW THE FIXTURE REACHES THAT STATE, and why it is not a hand-edited .meta.
# On this fleet `cache.get_ttl` is ~10 years, so a read-cached entry's stored
# expiry never passes and the broken branch is unreachable that way. A
# write-through PUT lands under put_ttl (24h) with is_write_cached=true; the first
# GET journals the write-cache GRADUATION, and graduation is what re-anchors
# expires_at to the RULE-AWARE effective get_ttl. With a get_ttl:0 rule that
# lands in the past, so the entry becomes stored-expired with its data intact —
# exactly the customer's configuration, reached the way a customer reaches it.
#
# THE GROUP CARRIES ITS OWN CONTROL, which is what makes a T54d failure
# attributable. Measured while building it, in one run:
#
#   GET #1  stored-FRESH  + live-expired  → ttl_revalidations_total 0 → 1
#   GET #2  stored-EXPIRED + live-expired → ttl_revalidations_total 1 → 1
#
# Same key, same proxy, same rule, seconds apart. The ONLY thing that changed is
# stored expiry, so the defect is localised to the stored-expiry gate rather than
# to revalidation being broken in general. T54c asserts the first half; without it
# a T54d failure could equally mean the rule never loaded, the metric is not wired,
# or the traffic missed the proxy.
#
# COLD/EXPIRED STATE IS OBSERVED, NOT ASSUMED. T54a and T54b read the shared .meta and the
# .bin directly and fail loudly if candidate-available or stored-expired is absent,
# so a re-run against a fleet that cannot reach the state fails naming the cause
# instead of passing vacuously.
#
# PINNING. ttl_revalidations_total is a PER-INSTANCE counter
# (metrics.rs record_ttl_revalidation → error_stats), so traffic must reach the
# instance the counter is read from. Two deliberate choices:
#   * `aws s3api get-object`, NOT `aws s3 cp`. On this host `s3 cp` uses the CRT
#     transfer client (its own traceback names s3transfer/crt.py) and whether CRT
#     honours HTTP_PROXY is unverified; s3api is botocore, which does, and issues
#     one unsplit request. A different client is a different predicate.
#   * the counter is ALSO read from all three proxies and summed, so a "did it
#     happen at all" verdict does not rest on the pinning being right. Pinning was
#     confirmed while building this: only P1 moved.
#
# NOT COVERED BY T21. T21's `**/ttltest/**` get_ttl:"0s" rule tests the CHANGED
# object case — it rewrites the S3 object and checks the proxy serves the new
# bytes — which the defect satisfies, because a full miss also fetches new bytes.
# The trap is the defect's own: a full miss also fetches new bytes. T54 is the UNCHANGED case, which is the one
# that costs a body transfer.
echo ""
echo "T54: expired-but-present entry is revalidated, not re-downloaded (issue #17)"
echo "  GROUP_START_EPOCH T54 $(date +%s)"
if [[ ! -d "$CACHE_DIR" ]] || ! { : > "${CACHE_DIR}/.dvtest-t54-probe-$$" ; } 2>/dev/null; then
    rm -f "${CACHE_DIR}/.dvtest-t54-probe-$$" 2>/dev/null || true
    notrun "T54a: PRECONDITION MISSING — ${CACHE_DIR} is not a writable mount on this test instance, so the get_ttl:0 rule cannot be placed in the proxies' shared cache_dir and the stored-expired state cannot be established"
    for t in T54b T54c T54d T54e T54f; do
        notrun "${t}: not run, because T54a read PRECONDITION MISSING"
    done
else
    rm -f "${CACHE_DIR}/.dvtest-t54-probe-$$" 2>/dev/null || true
    T54_PROXY="${DV_P1}"
    T54_KEY="$(dv_key reval/probe.bin)"
    T54_SRC="${WORKDIR}/t54-src.bin"
    T54_G1="${RAMDISK}/t54-g1.bin"
    T54_G2="${RAMDISK}/t54-g2.bin"

    # Per-instance counter summed across the fleet. UNREADABLE is a sentinel: a
    # failed read must never be indistinguishable from a genuine zero
    # (a failed read never reads as zero).
    t54_reval_total() {
        local total=0 v
        for ip in ${DV_PROXY_HOSTS}; do
            v=$(curl -s -m 10 "$(dv_metrics_url "${ip}")" 2>/dev/null \
              | python3 -c "import sys,json
try:
    print(json.load(sys.stdin)['cache']['ttl_revalidations_total'])
except Exception:
    print('UNREADABLE')" 2>/dev/null || echo UNREADABLE)
            if [[ "$v" =~ ^[0-9]+$ ]]; then total=$((total+v)); else echo "UNREADABLE"; return; fi
        done
        echo "$total"
    }
    t54_reval_pinned() {
        curl -s -m 10 "$(dv_metrics_url "${T54_PROXY}")" 2>/dev/null \
          | python3 -c "import sys,json
try:
    print(json.load(sys.stdin)['cache']['ttl_revalidations_total'])
except Exception:
    print('UNREADABLE')" 2>/dev/null || echo UNREADABLE
    }
    t54_meta() { find_cache_meta "reval/probe.bin" | head -1; }
    t54_meta_field() {  # t54_meta_field PATH FIELD
        python3 - "$1" "$2" <<'T54PY'
import json,sys,time
try:
    m=json.load(open(sys.argv[1]))
except Exception:
    print("UNREADABLE"); raise SystemExit(0)
f=sys.argv[2]
def epoch(v):
    return v["secs_since_epoch"] if isinstance(v,dict) and "secs_since_epoch" in v else None
if f=="staged":
    print(m.get("object_metadata",{}).get("is_write_cached"))
elif f=="stored_expired":
    e=epoch(m.get("expires_at")); print("UNREADABLE" if e is None else str(time.time()>e))
elif f=="expires_delta":
    e=epoch(m.get("expires_at")); print("UNREADABLE" if e is None else round(e-time.time(),1))
elif f=="created_age":
    c=epoch(m.get("created_at")); print("UNREADABLE" if c is None else round(time.time()-c,1))
elif f=="etag":
    print(m.get("object_metadata",{}).get("etag","UNREADABLE"))
T54PY
    }

    # get_ttl:0 for this run's prefix only. The `**` catch-all keeps every other
    # key on default behaviour, so a T54 failure cannot be a fleet-wide rule change.
    cat > "$CACHE_RULES_FILE" << T54RULES
{
  "rules": [
    { "pattern": "**/${RUN_ID}/reval/**", "get_ttl": "0s" },
    { "pattern": "**" }
  ]
}
T54RULES
    T21_RULES_WRITTEN=true   # reuse the existing cleanup guard; see cleanup()
    echo "  Wrote ${CACHE_RULES_FILE} (get_ttl:0 for ${RUN_ID}/reval/**); waiting ${STALENESS_WAIT}s for the hot reload..."
    sleep "$STALENESS_WAIT"

    dd if=/dev/urandom of="$T54_SRC" bs=1M count=8 2>/dev/null

    # PUT through the pinned proxy: write-through caches it under put_ttl.
    # PINNED — read ${T54_PROXY} only, as t54_reval_pinned does.
    T54_WT_BEFORE=$(wt_setup_abandoned "$T54_PROXY")
    HTTP_PROXY="$(dv_px "${T54_PROXY}")" NO_PROXY="169.254.169.254" \
      aws s3api put-object --bucket "$BUCKET" --key "$T54_KEY" --body "$T54_SRC" \
      --endpoint-url "$ENDPOINT" >/dev/null 2>&1 \
      && echo "  T54 setup: PUT ok (write-through cached under put_ttl)" \
      || echo "  T54 setup: WARNING PUT failed"

    T54_WT_AFTER=$(wt_setup_abandoned "$T54_PROXY")
    T54_REVAL_0=$(t54_reval_pinned)

    # GET #1: stored-FRESH + live-expired. This both revalidates (the control) and
    # journals the graduation that makes the entry stored-expired for GET #2.
    HTTP_PROXY="$(dv_px "${T54_PROXY}")" NO_PROXY="169.254.169.254" \
      aws s3api get-object --bucket "$BUCKET" --key "$T54_KEY" \
      --endpoint-url "$ENDPOINT" "$T54_G1" >/dev/null 2>&1 \
      && echo "  T54 setup: GET #1 ok" || echo "  T54 setup: WARNING GET #1 failed"
    T54_REVAL_1=$(t54_reval_pinned)

    # Wait for the .meta, then for graduation. Both are POSITIVE conditions — a
    # fixed sleep samples the pre-graduation values and reports stored-expired
    # false, which is what an earlier version of this fixture did.
    T54_META=""
    for _ in $(seq 1 12); do T54_META=$(t54_meta); [[ -n "$T54_META" ]] && break; sleep 5; done
    if [[ -z "$T54_META" ]]; then
        fail "T54a: PRECONDITION MISSING — no .meta appeared for ${T54_KEY} within 60s, so candidate-available was never established. $(wt_setup_note "$(wt_setup_verdict "$T54_WT_BEFORE" "$T54_WT_AFTER")" "$T54_WT_BEFORE" "$T54_WT_AFTER" "${T54_PROXY} (pinned)"). NOT RE-SEEDED: the entry must be staged under the get_ttl:0 rule already loaded over a 65 s staleness window and then graduated, so a fresh key would re-pay that window and T54_REVAL_0/T54_REVAL_1 are already taken against this one"
        for t in T54b T54c T54d T54e T54f; do notrun "${t}: not run, because T54a read FAIL (no cached entry to revalidate)"; done
    else
        T54_STAGED=""
        for _ in $(seq 1 24); do
            T54_STAGED=$(t54_meta_field "$T54_META" staged)
            [[ "$T54_STAGED" == "False" ]] && break
            sleep 5
        done
        # `is_write_cached` flipping false is NOT the graduation's expiry
        # re-anchor: the flag is written synchronously during GET #1, while
        # `expires_at` moves only when the journal consolidator APPLIES the
        # Graduation entry. A run read staged=False with
        # expires_at still +86392s: the graduation applied ~76s after T54 started, inside a
        # 91s fleet-wide consolidation gap. So wait on the figure T54b asserts:
        # stored expiry in the past, polled, bounded.
        T54_EXPIRY_WAIT_BOUND=150
        T54_EXPIRY_WAIT_START=$SECONDS
        T54_STORED_EXPIRED=""
        while (( SECONDS - T54_EXPIRY_WAIT_START < T54_EXPIRY_WAIT_BOUND )); do
            T54_STORED_EXPIRED=$(t54_meta_field "$T54_META" stored_expired)
            [[ "$T54_STORED_EXPIRED" == "True" ]] && break
            sleep 1
        done
        T54_EXPIRY_WAITED=$((SECONDS - T54_EXPIRY_WAIT_START))
        echo "  T54 stored-expiry wait: stored_expired=${T54_STORED_EXPIRED} after ${T54_EXPIRY_WAITED}s (bound ${T54_EXPIRY_WAIT_BOUND}s)"
        T54_EXPIRES_IN=$(t54_meta_field "$T54_META" expires_delta)
        T54_CREATED_AGE=$(t54_meta_field "$T54_META" created_age)
        T54_BINS=$(find_cache_bins "reval/probe.bin" | wc -l | tr -d ' ')
        T54_BIN=$(find_cache_bins "reval/probe.bin" | head -1)
        T54_BIN_MTIME_BEFORE=$(stat -c %Y "$T54_BIN" 2>/dev/null || echo UNREADABLE)
        echo "  T54 state: staged=${T54_STAGED} stored_expired=${T54_STORED_EXPIRED} expires_in=${T54_EXPIRES_IN}s created_age=${T54_CREATED_AGE}s bins=${T54_BINS}"

        # candidate-available: metadata AND data, both read from shared storage.
        if [[ "$T54_BINS" -ge 1 && -n "$T54_BIN" ]]; then
            pass "T54a: candidate-available — .meta and ${T54_BINS} range file(s) present on the shared cache volume"
        else
            fail "T54a: PRECONDITION MISSING — .meta present but no range .bin found, so there is no cached data to revalidate against (bins=${T54_BINS})"
        fi

        # stored-expired: the state that made the branch unreachable.
        if [[ "$T54_STORED_EXPIRED" == "True" ]]; then
            pass "T54b: entry is stored-expired with its data intact (expires_at ${T54_EXPIRES_IN}s relative to now, staged=${T54_STAGED})"
        else
            fail "T54b: PRECONDITION MISSING — entry is NOT stored-expired (stored_expired=${T54_STORED_EXPIRED}, expires_at ${T54_EXPIRES_IN}s relative to now, staged=${T54_STAGED}). Without it the lookup returns coverage anyway and T54d cannot distinguish the fix from the defect. Most likely the write-cache graduation was not consolidated in time, or the get_ttl:0 rule did not load. Polled ${T54_EXPIRY_WAITED}s of ${T54_EXPIRY_WAIT_BOUND}s."
        fi

        # The control: revalidation works while the entry is stored-FRESH.
        if [[ "$T54_REVAL_0" =~ ^[0-9]+$ && "$T54_REVAL_1" =~ ^[0-9]+$ ]]; then
            if (( T54_REVAL_1 > T54_REVAL_0 )); then
                pass "T54c: CONTROL — a stored-fresh, live-expired GET does revalidate (ttl_revalidations_total ${T54_REVAL_0} → ${T54_REVAL_1} on ${T54_PROXY})"
            else
                fail "T54c: CONTROL FAILED — a stored-fresh, live-expired GET did not revalidate (ttl_revalidations_total ${T54_REVAL_0} → ${T54_REVAL_1} on ${T54_PROXY}). The get_ttl:0 rule, the metric plumbing or the proxy pinning is wrong, so T54d's result says nothing about the stored-expiry gate."
            fi
        else
            fail "T54c: metrics UNREADABLE on ${T54_PROXY} (before=${T54_REVAL_0} after=${T54_REVAL_1}) — not a product verdict"
        fi

        T54_SUM_BEFORE=$(t54_reval_total)
        T54_PIN_BEFORE=$(t54_reval_pinned)

        # GET #2: the sequential re-read of a stored-expired candidate. THE test.
        HTTP_PROXY="$(dv_px "${T54_PROXY}")" NO_PROXY="169.254.169.254" \
          aws s3api get-object --bucket "$BUCKET" --key "$T54_KEY" \
          --endpoint-url "$ENDPOINT" "$T54_G2" >/dev/null 2>&1 \
          && echo "  T54: GET #2 (the sequential re-read) returned 200" \
          || echo "  T54: WARNING GET #2 failed"

        T54_SUM_AFTER=$(t54_reval_total)
        T54_PIN_AFTER=$(t54_reval_pinned)
        T54_BIN_MTIME_AFTER=$(stat -c %Y "$T54_BIN" 2>/dev/null || echo UNREADABLE)
        echo "  T54 counters: pinned ${T54_PIN_BEFORE} → ${T54_PIN_AFTER}, fleet-sum ${T54_SUM_BEFORE} → ${T54_SUM_AFTER}"

        # THE assertion. Red on any binary where stored expiry hides the candidate.
        if [[ "$T54_SUM_BEFORE" =~ ^[0-9]+$ && "$T54_SUM_AFTER" =~ ^[0-9]+$ ]]; then
            if (( T54_SUM_AFTER > T54_SUM_BEFORE )); then
                pass "T54d: a stored-expired candidate reaches conditional revalidation (ttl_revalidations_total ${T54_SUM_BEFORE} → ${T54_SUM_AFTER} fleet-wide, ${T54_PIN_BEFORE} → ${T54_PIN_AFTER} on the pinned proxy)"
            else
                fail "T54d: NO REVALIDATION — the sequential re-read of a stored-expired, candidate-available entry did not issue a conditional request (ttl_revalidations_total flat at ${T54_SUM_AFTER} fleet-wide, ${T54_PIN_AFTER} on the pinned proxy). This is issue #17: the stored-expiry check in DiskCacheManager::find_cached_ranges returned no ranges, so the non-empty-overlap guard was false and the whole revalidation branch behind it was unreachable. T54c passing while this fails is the discriminator — revalidation works, but not once stored expiry has passed."
            fi
        else
            fail "T54d: metrics UNREADABLE (before=${T54_SUM_BEFORE} after=${T54_SUM_AFTER}) — not a product verdict"
        fi

        assert_file_eq "T54e: the re-read returns byte-exact data" "$T54_SRC" "$T54_G2"

        # Served from cache, not refetched. A 304 validated serve touches only the
        # .meta (TTL refresh); a full miss rewrites the range file. The .bin mtime
        # is a shared-storage signal, so unlike a per-instance counter it answers
        # "did this happen at all" regardless of which proxy served the read.
        if [[ "$T54_BIN_MTIME_BEFORE" =~ ^[0-9]+$ && "$T54_BIN_MTIME_AFTER" =~ ^[0-9]+$ ]]; then
            if [[ "$T54_BIN_MTIME_BEFORE" == "$T54_BIN_MTIME_AFTER" ]]; then
                pass "T54f: the cached range file was not rewritten (mtime unchanged at ${T54_BIN_MTIME_AFTER}) — the bytes were served from cache, not re-downloaded"
            else
                fail "T54f: the cached range file was REWRITTEN (mtime ${T54_BIN_MTIME_BEFORE} → ${T54_BIN_MTIME_AFTER}), so the re-read transferred the body from S3 and rewrote the cache instead of serving the cached bytes after a 304. This is the wasted transfer issue #17 reports."
            fi
        else
            fail "T54f: range-file mtime UNREADABLE (before=${T54_BIN_MTIME_BEFORE} after=${T54_BIN_MTIME_AFTER}) — not a product verdict"
        fi
    fi
    rm -f "$T54_SRC" "$T54_G1" "$T54_G2"
    # Remove the rule now rather than at cleanup, so the remaining groups run under
    # default caching. cleanup() is idempotent and will not complain.
    dv_rules_reset T54 || true
fi
