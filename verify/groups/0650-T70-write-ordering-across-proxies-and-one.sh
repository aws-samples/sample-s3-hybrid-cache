# DV_GROUP=T70 DV_ORDER=0650 DV_LINES=7 DV_PLACEMENT=core (header written by split.py)
DV_GROUP=T70
DV_ORDER=0650
DV_LINES=7
DV_NEEDS=boto3
if [[ " ${DV_LIBS_LOADED} " != *" dv "* ]]; then DV_LIBS_LOADED+=" dv"; [[ -f "${DV_ROOT}/lib/dv.sh" ]] && source "${DV_ROOT}/lib/dv.sh"; [[ -n "${DV_LAYER_DIR}" && -f "${DV_LAYER_DIR}/lib/dv.sh" ]] && source "${DV_LAYER_DIR}/lib/dv.sh"; fi
if [[ " ${DV_LIBS_LOADED} " != *" t70 "* ]]; then DV_LIBS_LOADED+=" t70"; [[ -f "${DV_ROOT}/lib/t70.sh" ]] && source "${DV_ROOT}/lib/t70.sh"; [[ -n "${DV_LAYER_DIR}" && -f "${DV_LAYER_DIR}/lib/t70.sh" ]] && source "${DV_LAYER_DIR}/lib/t70.sh"; fi
# >>> GROUP T70 (selectable alone: DV_ONLY_GROUP=T70; the selector near the top evaluates HELPERS DV first)
# ── T70: write ordering across proxies ───────────────────────────
#
# WHAT IT VERIFIES (docs/CACHING.md Write-Through Ordering and "Writes that name keys in the
# body"; docs/CACHE_FRESHNESS.md, the "Another proxy ... acknowledges an overwrite" and "cache
# volume is slow or unavailable" rows). One property per arm, the symbol that guarantees it,
# and the bound:
#   (a) T70b  After P2 acknowledges a signed overwrite of K, a GET of K through P3 and through
#             P1 (both of which served the old object from the shared volume before the write)
#             returns the new bytes within T70_BOUND. Guarantee: the response-path invalidation
#             `CacheManager::invalidate_for_write_within` (signed write-through) /
#             `invalidate_acknowledged_write_within`, run before the 200, removes the shared
#             `.meta` and ranges; the reader's in-memory metadata copy lasts at most
#             `cache.metadata_cache.refresh_interval` (5s).
#   (b) T70c  After P2 acknowledges a DeleteObjects naming K1 and K2, a GET of each through P3
#             and P1 is 404 within T70_BOUND. Guarantee: `HttpProxy::handle_delete_objects` ->
#             `finish_delete_objects` invalidates and stamps every requested key before the
#             response (3 s DeleteObjects budget).
#   (c) T70d  After P2 forwards a browser form POST that overwrites K, a GET of K through P3
#             and P1 returns the new bytes within T70_BOUND. Guarantee:
#             `HttpProxy::forward_form_post` -> `finish_form_post` invalidates the `key` field.
#   (d) T70e  Six spellings of one object (the AWS CLI's, `+` for space with a raw `:`,
#             lowercase hex, `%2F` for every `/`, an unreserved byte percent-encoded, and the
#             virtual-hosted host) read ONE cached entry: all six are hits on P3 with
#             `cache.cache_misses` flat, and one `.meta` exists. Guarantee:
#             `CacheManager::generate_cache_key` -> `canonical_s3_request_path`.
#       T70f  A presigned PUT through P2 under the lowercase-hex spelling (not the canonical one)
#             replaces the object for every spelling on P3 and the CLI spelling on P1 within
#             T70_BOUND. Guarantee: the canonical key at derivation (the unsigned-PUT arm's
#             `invalidate_acknowledged_write_within`), plus `request_spelling_write_key` for
#             the literal spelling.
#   (e) T70g-T70i, the pending-stamp log across a restart of P2, are the private layer group T70G
#       (order 0655, right after this group): the arm holds its key's metadata slot lock through a
#       copy of the internal slot hash, which docs/ does not state.
#   (f) NO LINE; OWED. Bounded RSS under sustained write load is not asserted here: the bound
#       (`signed_put_handler::MAX_PENDING_CACHE_WRITES`, 1,024 pending stores) only binds when
#       the volume commits slower than one client can send, which this suite cannot arrange on
#       the shared volume. The overload is driven by a separate acceptance lane
#       (64 writers for 120 s on a dedicated proxy, which reads
#       `skipped_puts_total{backlog_full}`). That lane should also sample the proxy
#       process's `VmHWM` through the restart hook's command channel, as T46 and T70 already
#       reach the proxies that way; it samples no RSS today.
#
# ALREADY COVERED ELSEWHERE, NOT DUPLICATED: a single DELETE invalidating (T12); a cross-proxy
# overwrite on a proxy whose in-memory metadata still names the old version, served as one
# version (T58: it waits up to 120 s for P3 to show the new ETag, so it asserts no staleness
# bound); an overwrite surviving consolidation (T52);
# a form POST upload not being write-through cached (T42f); virtual-hosted addressing (T15).
#
# CONTROLS (T70a), read AFTER arms (a)-(d) and seeded and cached BEFORE every arm key, so they are
# the oldest entries: ctl-ow is overwritten DIRECT to S3 and ctl-del deleted DIRECT, which no
# proxy sees, so both must still be served as the old object from cache through P3 and P1.
# That shows (1) these reads are served from the cache rather than forwarded, (2) no TTL had
# expired for entries of this prefix and age when the arm reads ran, and (3) this client sees a
# stale read when one is served. If the controls fail, (b)-(f)'s lines become APPARATUS: a new
# body could then mean a forward or an expiry, not an invalidation. Arm (e) (layer group T70G)
# carries its own control inside T70g (P3 serves the old bytes while the lock is held).
#
# WRONG-REASON PASSES CLOSED: entry never cached (each arm key's `.meta` must exist and both
# readers must return the old bytes before the write; else that line is NOT-RUN); a different
# proxy answered (every request pinned: curl `--proxy http://IP:80`, the AWS CLI `HTTP_PROXY`;
# arm (e)'s counters are read from P2's own /metrics); TTL expiry (the T70a controls); the write
# not reaching S3 (each arm confirms S3's own bytes DIRECT, else NOT-RUN); the lock hold not
# taking (T70g goes APPARATUS unless P2's retry counter moved and its log holds the key).
#
# FIXTURES: 1 MiB objects, old all `A`, new all `B`, same length so the old version's extent
# offsets name the new version's range file (T58's lesson), below
# `cache.disk_streaming_threshold` so reads take the buffered path. Keys under ${RUN_ID}/t70/,
# unique to this group.
#
# PROXY ADDRESSING: plain HTTP to s3.<region>.amazonaws.com:80 through a pinned proxy, as T42
# (presigned curl) and T58 (AWS CLI with HTTP_PROXY) do. The fleet overrides <region> :80
# upstream; nothing here depends on IP distribution. Seeds, direct overwrites, controls and
# S3-side checks go DIRECT to the dualstack HTTPS endpoint, which no private zone routes
# through the fleet.
#
# RED SIDES: the recorded unit-test red sides are accepted in place of lever builds. (a)
# `an_acknowledged_overwrite_on_the_capacity_bypass_stops_serving_the_prior_version` and the
# test for the `stream_put_to_upstream` site. (b)
# `delete_objects_{non_quiet,quiet}_invalidates_every_deleted_key`,
# `delete_objects_keeps_a_refused_key_and_invalidates_the_rest`. (c)
# `form_post_overwrite_invalidates_the_named_key`. (d)
# `put_through_one_spelling_replaces_the_object_cached_under_another`,
# `keys_s3_reads_as_different_objects_stay_different` (tests/bulk_write_invalidation_e2e_test.rs).
# What older binaries show here: before the spelling fix, T70e reads five misses and several `.meta`
# files and T70f serves `A` under the spelling that filled. Arms (a)-(c) on a binary that predates the
# invalidation fixes: (a) usually passes anyway, because the old detached invalidation ran within
# milliseconds on a healthy volume; (b) and (c) serve `A` until TTL.
#
# BOUND. Every wait after a write counts T70_BOUND from that write's acknowledgment (a
# reading after it is LATE and FAILs; each pass message prints the milliseconds after the
# acknowledgment, so the first run shows the real margin; T70f prints one figure per reader).
#
# FIXED LINE COUNT: seven (T70a-T70f, and T70j, the cache-residue check after DELETEs through the proxy) in every state. Placed after T69 and before T46, which
# must stay last. Estimated 3 minutes; bounded at about 9. Needs from the suite scope: BUCKET,
# ENDPOINT, RUN_ID, WORKDIR, CACHE_DIR, find_cache_meta, metric_sentinel, pass/fail/notrun/
# apparatus, and python3 (boto3 for the form POST), curl, aws (v2), cmp. The helpers are in lib/t70.sh.
t70_all_notrun() {
    local id
    for id in T70a T70b T70c T70d T70e T70f; do
        notrun "${id}: PRECONDITION MISSING — $1"
    done
}
t70_run() {
    local ack  # ms epoch of the acknowledgment the current arm's bound is measured from
    local k_cow="${T70_PREFIX}/ctl-ow/obj.bin" k_cdel="${T70_PREFIX}/ctl-del/obj.bin"
    local k_a="$(dv_key t70/a/obj.bin)" k_b1="${T70_PREFIX}/b1/obj.bin" k_b2="${T70_PREFIX}/b2/obj.bin"
    local k_c="${T70_PREFIX}/c/obj.bin"
    local d_dec="${T70_PREFIX}/d/sp ac:e.bin" d_can="${T70_PREFIX}/d/sp%20ac%3Ae.bin"
    local u_cow u_cdel u_a u_b1 u_b2 u_c k u r w1 w2 w3 w4 m code t70f_ok
    local none="apparatus|no verdict was reached (a defect in this group's branches)" x
    local v_a="$none" v_b="$none" v_c="$none" v_d1="$none" v_d2="$none" ctl="$none"
    local -a spell_lbl spell_host spell_raw spell_url
    # Writer, reader and second reader are three proxies; with fewer they collapse and every cross-proxy arm is vacuous.
    x="$(dv_need_proxies 3 "$T70_WRITER" "$T70_READER" "$T70_READER2")"
    if [[ -n "$x" ]]; then
        t70_all_notrun "${x#PRECONDITION MISSING: } (writer P2, reader P3, second reader P1)"
        return 0
    fi
    if [[ -n "$(dv_cache_volume_why)" ]]; then
        t70_all_notrun "$(dv_cache_volume_why), so no arm can show its key was cached before the write"
        return 0
    elif [[ ! -d "$CACHE_DIR/metadata/$BUCKET" || ! -r "$CACHE_DIR/metadata/$BUCKET" ]]; then
        t70_all_notrun "${CACHE_DIR}/metadata/${BUCKET} is not readable here, so no arm can show its key was cached before the write"
        return 0
    fi
    t70_write_helpers
    head -c "$T70_SIZE" /dev/zero | tr '\0' 'A' > "${WORKDIR}/t70-A.bin"
    head -c "$T70_SIZE" /dev/zero | tr '\0' 'B' > "${WORKDIR}/t70-B.bin"
    u_cow=$(t70_s3url "$k_cow"); u_cdel=$(t70_s3url "$k_cdel"); u_a=$(t70_s3url "$k_a")
    u_b1=$(t70_s3url "$k_b1"); u_b2=$(t70_s3url "$k_b2"); u_c=$(t70_s3url "$k_c")
    if [[ -z "$u_cow" ]]; then
        t70_all_notrun "presigned URLs could not be built (aws configure export-credentials or python3 failed)"
        return 0
    fi
    # Spellings of ONE object, decoded key "${d_dec}". Signed over S3's canonical URI, sent raw.
    spell_lbl=(cli plus-raw lowerhex slash unreserved-encoded vhost)
    spell_host=("$T70_S3_HOST" "$T70_S3_HOST" "$T70_S3_HOST" "$T70_S3_HOST" "$T70_S3_HOST" "$T70_VHOST")
    spell_raw=("/${BUCKET}/${d_can}" "/${BUCKET}/${T70_PREFIX}/d/sp+ac:e.bin" "/${BUCKET}/${T70_PREFIX}/d/sp%20ac%3ae.bin"
        "/${BUCKET}/${d_can//\//%2F}" "/${BUCKET}/${T70_PREFIX}/d/%73p%20ac%3Ae.bin" "/${d_can}")
    local i canon
    for i in 0 1 2 3 4 5; do
        canon="/${BUCKET}/${d_can}"; [[ "${spell_lbl[$i]}" == vhost ]] && canon="/${d_can}"
        spell_url[$i]=$(t70_url http "${spell_host[$i]}" "$canon" "${spell_raw[$i]}" GET)
    done
    # 1. SEED (controls first, so they are the oldest entries) and FILL through P3, then P1.
    for k in "$k_cow" "$k_cdel" "$k_a" "$k_b1" "$k_b2" "$k_c" "$d_dec"; do
        if ! t70_seed "$k" "${WORKDIR}/t70-A.bin"; then
            t70_all_notrun "the direct seed of ${k} failed, so nothing below has a known old object"
            return 0
        fi
    done
    for u in "$u_cow" "$u_cdel" "$u_a" "$u_b1" "$u_b2" "$u_c" "${spell_url[1]}"; do
        t70_read "$T70_READER" "$u" > /dev/null
    done
    # Each object's cache key: d's is the canonical spelling the proxy files it under (${d_can}), not the decoded name.
    m=$(t70_wait_meta "$k_cow" "$k_cdel" "$k_a" "$k_b1" "$k_b2" "$k_c" "$d_can")
    # The bound assumes the documented defaults; print any deployed override so a red is diagnosable.
    echo "  T70 bound: ${T70_BOUND}s from the default metadata_cache.refresh_interval 5s; deployed config lines: $(grep -hE 'refresh_interval' "${DV_FLEET_CONFIG}" 2>/dev/null | tr -s ' ' | tr '\n' ';' || true)"
    echo "  T70 fill: GET-miss fills through P3 (${T70_READER}) reached the shared .meta: ${m} (bound ${T70_META_BOUND}s)"
    # Both readers must now serve the old object (a hit off the shared entry for P1).
    local pre=""
    for u in "$u_cow" "$u_cdel" "$u_a" "$u_b1" "$u_b2" "$u_c"; do
        for r in "$T70_READER" "$T70_READER2"; do
            w1=$(t70_read "$r" "$u"); [[ "$w1" == "200:A" ]] || pre="${pre} ${r}=${w1}"
        done
    done
    # 2. ARM (a): a signed overwrite acknowledged by P2.
    if [[ "$m" != OK* ]] || ! [[ -z "$pre" ]]; then
        v_a="notrun|the fixtures were not cached and served as the old object by both readers before any write (${m};${pre}), so a new body below could be a plain forward"
    elif HTTP_PROXY="$(dv_px "${T70_WRITER}")" NO_PROXY="169.254.169.254,169.254.170.2" \
        aws s3api put-object --bucket "$BUCKET" --key "$k_a" --body "${WORKDIR}/t70-B.bin" \
        --endpoint-url "$ENDPOINT" >/dev/null 2>"${WORKDIR}/t70-a.err"; then
        ack=$(t70_ms)
        w1=$(t70_wait "$T70_READER" "$u_a" "200:B" "$T70_BOUND" "$ack"); w2=$(t70_wait "$T70_READER2" "$u_a" "200:B" "$T70_BOUND" "$ack")
        if [[ "$(t70_read_direct "$(t70_directurl "$k_a")")" != "200:B" ]]; then
            v_a="notrun|S3 itself does not hold the new object after P2 acknowledged the PUT, so the readers' answer proves nothing"
        elif [[ "$w1" == OK* && "$w2" == OK* ]]; then
            v_a="pass|after P2 (${T70_WRITER}) acknowledged a signed overwrite, P3 read the new bytes (${w1}) and P1 read them (${w2}) within the ${T70_BOUND}s bound"
        else
            v_a="fail|after P2 (${T70_WRITER}) acknowledged a signed overwrite, a reader still served the replaced object past ${T70_BOUND}s: P3 ${w1}; P1 ${w2}"
        fi
    else
        v_a="notrun|the overwrite through P2 failed client-side: $(head -c 200 "${WORKDIR}/t70-a.err" | tr '\n' ' ')"
    fi
    # 3. ARM (b): DeleteObjects through P2.
    if [[ "$m" != OK* ]] || ! [[ -z "$pre" ]]; then
        v_b="notrun|fixtures not cached before the write (see T70b)"
    elif HTTP_PROXY="$(dv_px "${T70_WRITER}")" NO_PROXY="169.254.169.254,169.254.170.2" \
        aws s3api delete-objects --bucket "$BUCKET" --endpoint-url "$ENDPOINT" --output json \
        --delete "{\"Objects\":[{\"Key\":\"${k_b1}\"},{\"Key\":\"${k_b2}\"}],\"Quiet\":false}" \
        > "${WORKDIR}/t70-b.json" 2>"${WORKDIR}/t70-b.err" \
        && python3 -c 'import json,sys; d=json.load(open(sys.argv[1])); sys.exit(0 if len(d.get("Deleted") or [])==2 and not d.get("Errors") else 1)' "${WORKDIR}/t70-b.json" 2>/dev/null; then
        ack=$(t70_ms)
        w1=$(t70_wait "$T70_READER" "$u_b1" 404 "$T70_BOUND" "$ack"); w2=$(t70_wait "$T70_READER" "$u_b2" 404 "$T70_BOUND" "$ack")
        w3=$(t70_wait "$T70_READER2" "$u_b1" 404 "$T70_BOUND" "$ack"); w4=$(t70_wait "$T70_READER2" "$u_b2" 404 "$T70_BOUND" "$ack")
        if [[ "$w1" == OK* && "$w2" == OK* && "$w3" == OK* && "$w4" == OK* ]]; then
            v_b="pass|after P2 acknowledged a DeleteObjects of two cached keys, both are 404 on P3 (${w1}; ${w2}) and P1 (${w3}; ${w4}) within ${T70_BOUND}s"
        else
            v_b="fail|after P2 acknowledged a DeleteObjects, a deleted key was still served past ${T70_BOUND}s: P3 b1 ${w1}; P3 b2 ${w2}; P1 b1 ${w3}; P1 b2 ${w4}"
        fi
    else
        v_b="notrun|the DeleteObjects through P2 did not report both keys deleted: $(head -c 200 "${WORKDIR}/t70-b.err" | tr '\n' ' ') $(head -c 300 "${WORKDIR}/t70-b.json" 2>/dev/null | tr '\n' ' ')"
    fi
    # 4. ARM (c): a browser form POST through P2 (T42's construction).
    local T70_POST_URL="" ; local -a T70_POST_FORM=()
    if [[ "$m" != OK* ]] || ! [[ -z "$pre" ]]; then
        v_c="notrun|fixtures not cached before the write (see T70b)"
    elif HTTP_PROXY= HTTPS_PROXY= NO_PROXY="*" python3 "${WORKDIR}/t70-form.py" "$ENDPOINT" "$BUCKET" "$k_c" "${WORKDIR}/t70-form.sh" 2>"${WORKDIR}/t70-c.err"; then
        # shellcheck source=/dev/null
        source "${WORKDIR}/t70-form.sh"
        code=$(curl -sS --connect-timeout 10 --max-time 60 --proxy "$(dv_px "${T70_WRITER}")" "${T70_POST_FORM[@]}" \
            -F "file=@${WORKDIR}/t70-B.bin;filename=obj.bin" -o /dev/null -w '%{http_code}' "$T70_POST_URL" 2>/dev/null || true)
        ack=$(t70_ms)
        if [[ ! "$code" =~ ^2[0-9][0-9]$ ]]; then
            v_c="notrun|the form POST through P2 returned '${code}', so no overwrite was acknowledged"
        elif [[ "$(t70_read_direct "$(t70_directurl "$k_c")")" != "200:B" ]]; then
            v_c="notrun|S3 does not hold the form POST's bytes, so the readers' answer proves nothing"
        else
            w1=$(t70_wait "$T70_READER" "$u_c" "200:B" "$T70_BOUND" "$ack"); w2=$(t70_wait "$T70_READER2" "$u_c" "200:B" "$T70_BOUND" "$ack")
            if [[ "$w1" == OK* && "$w2" == OK* ]]; then
                v_c="pass|after P2 forwarded a form POST overwrite (${code}), P3 (${w1}) and P1 (${w2}) read the new bytes within ${T70_BOUND}s"
            else
                v_c="fail|after P2 forwarded a form POST overwrite (${code}), a reader still served the replaced object past ${T70_BOUND}s: P3 ${w1}; P1 ${w2}"
            fi
        fi
    else
        v_c="notrun|the form POST policy could not be built: $(head -c 200 "${WORKDIR}/t70-c.err" | tr '\n' ' ')"
    fi
    # 5. ARM (d): six spellings, one entry; then a write under a non-canonical spelling.
    local direct_bad="" proxy_bad="" mis0 mis1 metas
    for i in 0 1 2 3 4 5; do
        canon="/${BUCKET}/${d_can}"; u="${DV_DIRECT_HOST}"
        [[ "${spell_lbl[$i]}" == vhost ]] && { canon="/${d_can}"; u="${BUCKET}.${DV_DIRECT_HOST}"; }
        r=$(t70_read_direct "$(t70_url https "$u" "$canon" "${spell_raw[$i]}" GET)")
        [[ "$r" == "200:A" ]] || direct_bad="${direct_bad} ${spell_lbl[$i]}=${r}"
    done
    mis0=$(t70_metric "$T70_READER" cache_misses)
    for i in 0 1 2 3 4 5; do
        r=$(t70_read "$T70_READER" "${spell_url[$i]}")
        [[ "$r" == "200:A" ]] || proxy_bad="${proxy_bad} ${spell_lbl[$i]}=${r}"
    done
    mis1=$(t70_metric "$T70_READER" cache_misses)
    metas=$(t70_meta_count "${T70_PREFIX}/d/")
    if [[ -n "$direct_bad" ]]; then
        v_d1="apparatus|S3 itself did not serve the old object under every spelling (${direct_bad}), so the spelling or its signature is wrong in this group; the product verdict is UNKNOWN"
        v_d2="notrun|T70e's spellings are not established"
    elif [[ "$m" != OK* ]]; then
        v_d1="notrun|the spelled object's fill never reached the .meta (${m})"
        v_d2="notrun|T70e's fixture is not established"
    elif [[ "$mis0" == "UNREADABLE" || "$mis1" == "UNREADABLE" ]]; then
        v_d1="apparatus|P3's cache.cache_misses is UNREADABLE (${mis0} -> ${mis1}); the product verdict is UNKNOWN"
        v_d2="notrun|T70e's apparatus failed"
    else
        if [[ -z "$proxy_bad" ]] && (( mis1 == mis0 )) && [[ "$metas" == 1 ]]; then
            v_d1="pass|six spellings (${spell_lbl[*]}) read the one cached entry on P3: all 200 with the old bytes, cache.cache_misses ${mis0} -> ${mis1}, one .meta"
        else
            v_d1="fail|the spellings did not share one entry on P3: wrong reads:${proxy_bad:- none}; cache.cache_misses ${mis0} -> ${mis1} (want flat); .meta files ${metas} (want 1)"
        fi
        # The write: a presigned PUT under the lowercase-hex spelling, through P2.
        u=$(t70_url http "$T70_S3_HOST" "/${BUCKET}/${d_can}" "${spell_raw[2]}" PUT)
        code=$(curl -sS --path-as-is --connect-timeout 10 --max-time 60 --proxy "$(dv_px "${T70_WRITER}")" \
            --upload-file "${WORKDIR}/t70-B.bin" -o /dev/null -w '%{http_code}' "$u" 2>/dev/null || true)
        ack=$(t70_ms)
        if [[ "$code" != 200 ]]; then
            v_d2="notrun|the presigned PUT under the lowercase-hex spelling through P2 returned '${code}'"
        elif [[ "$(t70_read_direct "$(t70_url https ${DV_DIRECT_HOST} "/${BUCKET}/${d_can}" "/${BUCKET}/${d_can}" GET)")" != "200:B" ]]; then
            v_d2="notrun|S3 does not hold the new bytes under the canonical spelling after the PUT"
        else
            proxy_bad=""; t70f_ok=""
            for i in 0 1 2 3 4 5; do
                w1=$(t70_wait "$T70_READER" "${spell_url[$i]}" "200:B" "$T70_BOUND" "$ack")
                if [[ "$w1" == OK* ]]; then t70f_ok="${t70f_ok} P3/${spell_lbl[$i]} ${w1};"
                else proxy_bad="${proxy_bad} P3/${spell_lbl[$i]}: ${w1};"; fi
            done
            w2=$(t70_wait "$T70_READER2" "${spell_url[0]}" "200:B" "$T70_BOUND" "$ack")
            if [[ "$w2" == OK* ]]; then t70f_ok="${t70f_ok} P1/cli ${w2};"
            else proxy_bad="${proxy_bad} P1/cli: ${w2};"; fi
            if [[ -z "$proxy_bad" ]]; then
                v_d2="pass|a PUT through P2 under the lowercase-hex spelling replaced the object under all six spellings on P3 and the CLI spelling on P1 within ${T70_BOUND}s of its acknowledgment (${t70f_ok# })"
            else
                v_d2="fail|after a PUT under one spelling, another spelling still served the replaced object past ${T70_BOUND}s:${proxy_bad}"
            fi
        fi
    fi
    # 6. CONTROLS: overwrite ctl-ow and delete ctl-del DIRECT, then read them through both readers.
    local c1 c2 c3 c4
    if [[ "$m" != OK* ]] || ! [[ -z "$pre" ]]; then
        ctl="notrun|the controls were not cached before the arms (${m};${pre})"
    elif ! t70_seed "$k_cow" "${WORKDIR}/t70-B.bin" || ! t70_delete_direct "$k_cdel"; then
        ctl="notrun|the direct overwrite or delete of a control failed"
    elif [[ "$(t70_read_direct "$(t70_directurl "$k_cow")")" != "200:B" || "$(t70_read_direct "$(t70_directurl "$k_cdel")")" != 404:* ]]; then
        ctl="notrun|S3 does not show the controls' direct overwrite and delete"
    else
        rm -f "${WORKDIR}/t70-ctl-why"
        c1=$(t70_read_ctl "$T70_READER" "$u_cow" "ctl-ow P3"); c2=$(t70_read_ctl "$T70_READER2" "$u_cow" "ctl-ow P1")
        c3=$(t70_read_ctl "$T70_READER" "$u_cdel" "ctl-del P3"); c4=$(t70_read_ctl "$T70_READER2" "$u_cdel" "ctl-del P1")
        if [[ -s "${WORKDIR}/t70-ctl-why" ]]; then
            ctl="apparatus|a control read ended with curl failing, so it says nothing about the cache:$(tr '\n' ';' < "${WORKDIR}/t70-ctl-why") (ctl-ow P3 ${c1}, P1 ${c2}; ctl-del P3 ${c3}, P1 ${c4}); T70b-T70f's verdicts are UNKNOWN"
        elif [[ "$c1" == "200:A" && "$c2" == "200:A" && "$c3" == "200:A" && "$c4" == "200:A" ]]; then
            ctl="pass|controls: an object overwritten and one deleted DIRECT to S3 are still served as the old object from cache through P3 and P1 after arms (a)-(d), so those reads came from the cache and no TTL had expired for this prefix"
        else
            ctl="apparatus|controls did not read stale (ctl-ow P3 ${c1}, P1 ${c2}; ctl-del P3 ${c3}, P1 ${c4}): these reads are not served from the cache (a get_ttl rule, an expiry, or a forward), so T70b-T70f's new bodies are not attributable to invalidation; their verdicts are UNKNOWN"
        fi
    fi
    t70_emit "${ctl%%|*}" "T70a: ${ctl#*|}"
    if [[ "${ctl%%|*}" == apparatus ]]; then
        # A pass or fail below rests on reads the control says may not come from the cache.
        for w1 in "b:$v_a" "c:$v_b" "d:$v_c" "e:$v_d1" "f:$v_d2"; do
            x="${w1#?:}"
            [[ "$x" == pass* || "$x" == fail* ]] && x="apparatus|verdict UNKNOWN (T70a control failed); the arm read: ${x#*|}"
            t70_emit "${x%%|*}" "T70${w1%%:*}: ${x#*|}"
        done
    else
        t70_emit "${v_a%%|*}" "T70b: ${v_a#*|}"
        t70_emit "${v_b%%|*}" "T70c: ${v_b#*|}"
        t70_emit "${v_c%%|*}" "T70d: ${v_c#*|}"
        t70_emit "${v_d1%%|*}" "T70e: ${v_d1#*|}"
        t70_emit "${v_d2%%|*}" "T70f: ${v_d2#*|}"
    fi
    return 0
}
echo ""
echo "T70: write ordering across proxies — overwrite, DeleteObjects, form POST and key spellings"
echo "  GROUP_START_EPOCH T70 $(date +%s)"
T70_START_EPOCH=$(date +%s)
t70_run
T70_DEL_N=$(dv_delete_prefix_via_proxy "$T70_READER" "$T70_PREFIX")
t70_cleanup_on_exit
dv_residue_line T70j "t70/" "$T70_DEL_N"
rm -f "${WORKDIR}"/t70-*
echo "  T70 elapsed: $(( $(date +%s) - T70_START_EPOCH ))s (waits bounded at ${T70_BOUND}s from each write's acknowledgment, ${T70_META_BOUND}s for the fills)"
# <<< GROUP T70
