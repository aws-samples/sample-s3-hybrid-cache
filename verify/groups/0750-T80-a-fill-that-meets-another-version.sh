# DV_GROUP=T80 DV_ORDER=0750 DV_LINES=5 DV_PLACEMENT=core-destructive (header written by split.py)
DV_GROUP=T80
DV_ORDER=0750
DV_LINES=5
if [[ " ${DV_LIBS_LOADED} " != *" staging "* ]]; then DV_LIBS_LOADED+=" staging"; [[ -f "${DV_ROOT}/lib/staging.sh" ]] && source "${DV_ROOT}/lib/staging.sh"; [[ -n "${DV_LAYER_DIR}" && -f "${DV_LAYER_DIR}/lib/staging.sh" ]] && source "${DV_LAYER_DIR}/lib/staging.sh"; fi
if [[ " ${DV_LIBS_LOADED} " != *" acct "* ]]; then DV_LIBS_LOADED+=" acct"; [[ -f "${DV_ROOT}/lib/acct.sh" ]] && source "${DV_ROOT}/lib/acct.sh"; [[ -n "${DV_LAYER_DIR}" && -f "${DV_LAYER_DIR}/lib/acct.sh" ]] && source "${DV_LAYER_DIR}/lib/acct.sh"; fi
# >>> GROUP T80 (selectable alone: DV_ONLY_GROUP=T80; the selector near the top evaluates HELPERS STAGING and HELPERS ACCT first)
echo ""
echo "T80: a fill that meets another version removes the cached one; a write-cached object past put_ttl is kept and revalidated"
echo "  GROUP_START_EPOCH T80 $(date +%s)"
# ── T80: a fill that meets another version removes the cached one; a write-cached object past put_ttl is kept and revalidated ──
#
# ARM 1 (T80a-T80c). Object K of 3 MiB: v1 is read through P1 as the range 0-1048575 (cached). K is then overwritten DIRECT in S3 with v2.
#   A range GET of an uncached range (2097152-3145727) through P1 is a fill whose ETag differs from the published .meta
#   (publish_range_fill_under_slot_lock_at, src/disk_cache.rs:5763; 3.0.6 removes the cached version via CacheManager::remove_other_version_locked,
#   src/cache.rs:22447; 3.0.5 dropped the fill and KEPT v1). Then the range 0-1048575 through P2, a different proxy, must be v2 with v2's ETag.
#   `aws s3api get-object --range` is used, never `s3 cp` (the CRT client signs If-Match; T53 and T51d). P2's RAM metadata cache refreshes every 5 s,
#   so the P2 read polls up to 40 s for v2 and fails at the bound.
#   T80a v1 was cached by P1 (.meta present, bytes equal v1). T80b the fill range through P1 returned v2 bytes. T80c P2 returns v2 bytes and v2's ETag.
#   RED ON 3.0.5: T80c fails (v1's bytes and ETag are served from the kept entry).
#   T80a reads APPARATUS when v1's bytes read back equal but no .meta appears within the bound (consolidation latency; whether v1 was cached is
#   UNKNOWN); T80b still runs and its pass message then says it shows a forwarded read returned v2, not the cached-v1 case. T80c reads NOT-RUN
#   in that state (and when T80a failed), because a v2 read proves nothing unless v1 was shown cached.
# ARM 2 (T80d-T80e). A cache_rules.json rule gives the prefix put_ttl 5s. An object PUT under it (staged) is past put_ttl five seconds later; 3.0.5's
#   daily scan and rolling cycle deleted such an entry for its age (check_and_invalidate_expired_write_cache), 3.0.6 keeps it. The group waits 120 s, then
#   asserts the .meta is still present (T80d) and a GET returns the bytes (T80e: a revalidation against S3 or a fresh serve, both correct). T80d first
#   proves the rule loaded: the .meta's write_cache_expires_at minus write_cache_created_at (src/cache_types.rs:505, :507) must be 4 to 7 s, else APPARATUS.
#   NO RED SIDE on 3.0.5 within a run: the age deletion runs from the validation scan (validation_frequency 23h) and its rolling cycle, which this fleet
#   does not complete inside 120 s; the arm fails on 3.0.5 only if a scan visits the key in the window. The deliberate condition is a proxy restart
#   (which starts a scan) after the object is past put_ttl.
#   The rules file is shared fleet config: the arm writes it only when none exists, waits 70 s for the rule to apply, reads the PUT's .meta expiry to
#   prove it did, and removes it in every outcome (the existing T21 cleanup flag).
# FIXED LINE COUNT: five (T80a-T80e).
t80_run() {
    local k="$(dv_key t80/ver.bin)" id v1="${WORKDIR}/t80-v1.bin" v2="${WORKDIR}/t80-v2.bin" out="${WORKDIR}/t80-out.bin" et1 et2 meta i got
    local e_p2 t80_need ok=0 cached=0 prefix="${RUN_ID}/t80" t80_ci t80_bound t80_w t80_waited t80_bytes_ok
    stg_write_helpers
    STG_PURGE_PREFIXES="${STG_PURGE_PREFIXES:-} ${prefix}"
    dd if=/dev/urandom of="$v1" bs=1M count=3 2>/dev/null; dd if=/dev/urandom of="$v2" bs=1M count=3 2>/dev/null
    HTTP_PROXY= HTTPS_PROXY= NO_PROXY="*" aws s3api put-object --bucket "$BUCKET" --key "$k" --body "$v1" --endpoint-url "$ACCT_DIRECT_EP" --region "${DV_S3_REGION}" >/dev/null 2>&1 || true
    et1=$(HTTP_PROXY="$(dv_px "${STG_P1}")" NO_PROXY="169.254.169.254" aws s3api get-object --bucket "$BUCKET" --key "$k" --range bytes=0-1048575 --endpoint-url "$ENDPOINT" --region "${DV_S3_REGION}" "$out" --query ETag --output text 2>/dev/null || echo UNREADABLE)
    # The .meta appears at the next consolidation, so wait on it (bound 2 x consolidation_interval + 30 s,
    # 40 s at the 5 s default, T70's bound), never a fixed sleep.
    t80_ci=$(dv_ci_secs); t80_bound=$(( 2 * t80_ci + 30 ))
    t80_w=$(dv_wait_meta "t80/ver.bin" "$t80_bound"); meta="${t80_w%|*}"; t80_waited="${t80_w##*|}"
    t80_bytes_ok=0
    [[ "$et1" != "UNREADABLE" ]] && cmp -s <(head -c 1048576 "$v1") "$out" && t80_bytes_ok=1
    if [[ -n "$meta" ]] && (( t80_bytes_ok )); then
        pass "T80a: v1's first MiB was read through ${STG_P1} and cached (.meta present after ${t80_waited}s, bytes equal, ETag ${et1})"
        ok=1; cached=1
    elif (( t80_bytes_ok )); then
        # The read returned v1's bytes, so T80b's overwrite check is still attributable; T80c needs the cached entry.
        apparatus "T80a: v1's range read back equal but no .meta appeared within ${t80_waited}s (bound ${t80_bound}s = 2 x consolidation_interval ${t80_ci}s + 30); consolidation latency, whether v1 was cached is UNKNOWN"
        ok=1
    else
        fail "T80a: the v1 range was not cached as expected (.meta='${meta:-absent}', ETag='${et1}'); fixture failure, the arm below is NOT a verdict"
    fi
    HTTP_PROXY= HTTPS_PROXY= NO_PROXY="*" aws s3api put-object --bucket "$BUCKET" --key "$k" --body "$v2" --endpoint-url "$ACCT_DIRECT_EP" --region "${DV_S3_REGION}" >/dev/null 2>&1 || true
    et2=$(HTTP_PROXY="$(dv_px "${STG_P1}")" NO_PROXY="169.254.169.254" aws s3api get-object --bucket "$BUCKET" --key "$k" --range bytes=2097152-3145727 --endpoint-url "$ENDPOINT" --region "${DV_S3_REGION}" "$out" --query ETag --output text 2>/dev/null || echo UNREADABLE)
    if (( ok )) && [[ "$et2" != "UNREADABLE" && "$et2" != "$et1" ]] && cmp -s <(tail -c 1048576 "$v2") "$out"; then
        if (( cached )); then
            pass "T80b: the fill of an uncached range through ${STG_P1} returned v2's bytes (ETag ${et1} -> ${et2})"
        else
            pass "T80b: the fill of an uncached range through ${STG_P1} returned v2's bytes (ETag ${et1} -> ${et2}); v1 was not shown cached (T80a did not decide), so this shows a forwarded read returned v2, not the cached-v1 case"
        fi
    elif (( ok )); then
        fail "T80b: the uncached-range GET through ${STG_P1} did not return v2 (ETag '${et2}' against v1 '${et1}'); the overwrite was not seen, so T80c is not attributable"
    else
        notrun "T80b: skipped, the v1 fixture was not cached"
    fi
    e_p2="UNREADABLE"
    # T80c reads through a second proxy; with one proxy STG_P2 falls back to STG_P1, which did the fill itself.
    t80_need="$(dv_need_proxies 2 "$STG_P1" "$STG_P2")"
    if [[ -n "$t80_need" ]]; then
        notrun "T80c: ${t80_need} (the fill on ${STG_P1}, the read on another)"
    elif (( ok && ! cached )); then
        notrun "T80c: skipped, v1's .meta never appeared (T80a), so v1 was not shown cached and a v2 read would prove nothing"
    elif (( ok )); then
        for (( i = 0; i < 8; i++ )); do
            rm -f "$out"
            e_p2=$(HTTP_PROXY="$(dv_px "${STG_P2}")" NO_PROXY="169.254.169.254" aws s3api get-object --bucket "$BUCKET" --key "$k" --range bytes=0-1048575 --endpoint-url "$ENDPOINT" --region "${DV_S3_REGION}" "$out" --query ETag --output text 2>/dev/null || echo UNREADABLE)
            if [[ "$e_p2" == "$et2" ]] && cmp -s <(head -c 1048576 "$v2") "$out"; then got=v2; break; fi
            got=stale; sleep 5
        done
        if [[ "$got" == "v2" ]]; then
            pass "T80c: ${STG_P2} serves v2 for the range v1 had cached: bytes equal v2, ETag ${e_p2} (the fill on ${STG_P1} removed the cached v1)"
        else
            fail "T80c: ${STG_P2} still serves v1 40 s after a fill saw v2: ETag '${e_p2}' (v1 ${et1}, v2 ${et2}), bytes $(cmp -s <(head -c 1048576 "$v1") "$out" && echo equal-to-v1 || echo other); the older version stays cached"
        fi
    else
        notrun "T80c: skipped, the v1 fixture was not cached"
    fi
    t80_put_ttl_arm
    stg_cleanup "$prefix" >/dev/null 2>&1 || true
    rm -f "$v1" "$v2" "$out"
}
t80_put_ttl_arm() {
    local k="$(dv_key t80ttl/obj.bin)" f="${WORKDIR}/t80-ttl.bin" meta waited=0 exp_ok=0 revals0 revals1 code put_ts ttl_seen="not_read"
    STG_PURGE_PREFIXES="${STG_PURGE_PREFIXES:-} ${RUN_ID}/t80ttl"
    # A file that existed before the run is overwritten only when the run holds its backup (dv_rules_reset puts it back).
    if { [[ -e "$CACHE_RULES_FILE" ]] && ! dv_rules_have_backup; } || [[ ! -w "$(dirname "$CACHE_RULES_FILE")" ]]; then
        notrun "T80d: skipped, ${CACHE_RULES_FILE} exists and the run holds no backup of it, or the directory is not writable here, and the arm will not overwrite shared fleet config"
        notrun "T80e: skipped, the put_ttl rule could not be installed"
        return 0
    fi
    cat > "$CACHE_RULES_FILE" <<'T80RULES'
{
  "rules": [
    { "pattern": "**/t80ttl/**", "put_ttl": "5s" },
    { "pattern": "**" }
  ]
}
T80RULES
    T21_RULES_WRITTEN=true
    sleep 70
    dd if=/dev/urandom of="$f" bs=1M count=2 2>/dev/null
    put_ts=$(date +%s)
    HTTP_PROXY="$(dv_px "${STG_P1}")" NO_PROXY="169.254.169.254" aws s3api put-object --bucket "$BUCKET" --key "$k" --body "$f" --endpoint-url "$ENDPOINT" --region "${DV_S3_REGION}" >/dev/null 2>&1 || true
    for (( waited = 0; waited < 30; waited += 2 )); do
        meta=$(find_cache_meta "t80ttl/obj.bin" | head -1)
        [[ -n "$meta" ]] && break
        sleep 2
    done
    if [[ -n "$meta" ]]; then
        # The rule's application is read from the .meta itself: object_metadata.write_cache_expires_at (src/cache_types.rs:505) minus
        # write_cache_created_at (:507) is the put_ttl the proxy applied. 5 s means the rule loaded; the default (put_ttl 1d) would read 86400.
        # Prints "OK <ttl>" when write-cached with a ttl of 4 to 7 s and a creation time within [PUT - 5 s, PUT + 60 s], else "<reason> <detail>".
        ttl_seen=$(python3 -c "
import json, sys
def secs(v):
    if isinstance(v, dict):
        return float(v.get('secs_since_epoch', 0)) + float(v.get('nanos_since_epoch', 0)) / 1e9
    return float(v)
try:
    o = json.load(open(sys.argv[1])).get('object_metadata', {})
    if not o.get('is_write_cached', False):
        print('NOT_WRITE_CACHED -'); sys.exit(0)
    e, c, put = o.get('write_cache_expires_at'), o.get('write_cache_created_at'), float(sys.argv[2])
    if e is None or c is None:
        print('NO_EXPIRY_FIELDS -'); sys.exit(0)
    ttl = secs(e) - secs(c)
    ok = 4 <= ttl <= 7 and put - 5 <= secs(c) <= put + 60
    print('%s ttl=%.1f created_minus_put=%.1f' % ('OK' if ok else 'WRONG_TTL', ttl, secs(c) - put))
except Exception as ex:
    print('UNREADABLE %s' % type(ex).__name__)
" "$meta" "$put_ts" 2>/dev/null || echo "UNREADABLE python")
        [[ "${ttl_seen%% *}" == "OK" ]] && exp_ok=1
    fi
    sleep 120
    meta=$(find_cache_meta "t80ttl/obj.bin" | head -1)
    if (( exp_ok == 1 )) && [[ -n "$meta" ]]; then
        pass "T80d: the 5 s put_ttl rule was applied to the PUT (${ttl_seen}) and the write-cached object 120 s past it is still cached (.meta ${meta##*/})"
    elif (( exp_ok == 1 )); then
        fail "T80d: a write-cached object past its 5 s put_ttl was DELETED for its age (.meta gone); 3.0.6 keeps it and revalidates on the next read"
    else
        apparatus "T80d: the PUT's .meta did not show the 5 s put_ttl rule within 30 s (meta='${meta:-absent}', ${ttl_seen}), so the rule did not load or the fixture is unproven; product verdict UNKNOWN"
    fi
    revals0=$(acct_metric "$STG_P1" cache ttl_revalidations_total)
    HTTP_PROXY="$(dv_px "${STG_P1}")" NO_PROXY="169.254.169.254" aws s3api get-object --bucket "$BUCKET" --key "$k" --endpoint-url "$ENDPOINT" --region "${DV_S3_REGION}" "${WORKDIR}/t80-ttl.out" >/dev/null 2>&1 && code=ok || code=err
    revals1=$(acct_metric "$STG_P1" cache ttl_revalidations_total)
    if [[ "$code" == "ok" ]] && cmp -s "$f" "${WORKDIR}/t80-ttl.out"; then
        pass "T80e: the read past put_ttl returned the object byte-exact (ttl_revalidations_total on ${STG_P1}: ${revals0} -> ${revals1}, echoed, not asserted: a staged expiry may revalidate or serve fresh)"
    else
        fail "T80e: the read of an object past its put_ttl failed or returned other bytes (status ${code})"
    fi
    rm -f "$f" "${WORKDIR}/t80-ttl.out"
    dv_rules_reset T80 || true
}
t80_run
# <<< GROUP T80
