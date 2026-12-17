# DV_GROUP=T56 DV_ORDER=0550 DV_LINES=8 DV_PLACEMENT=core-destructive (header written by split.py)
DV_GROUP=T56
DV_ORDER=0550
DV_LINES=8
# T56a-T56f do not touch the cache volume; T56g and T56h read NOT-RUN naming cache_volume.path without a writable one.
DV_CACHE_VOLUME=per-line
# ── T56: a write-cached object must not be served without Last-Modified ──────
#
# GitHub issue #19, reported by
# James Connor (@megakid).
#
# WHAT WAS BROKEN. S3's PutObject and CompleteMultipartUpload responses carry no
# Last-Modified header, so the write-through cache stores an empty
# object_metadata.last_modified. The first GET after the write-through PUT is a
# cache HIT — it never reaches S3 — so the field is never learned, and the proxy
# holds no AWS credentials to go and fetch it separately. Every GET of that
# object then omits Last-Modified from its response, and every HEAD serves
# without it too (once it enters the residual-hole window this suite's HEAD
# arm targets). The fix makes the first GET after a write-through PUT issue a
# conditional (If-None-Match only — there is no cached Last-Modified to send an
# If-Modified-Since for) and backfill the header from the 304's response.
#
# DISCRIMINATOR. The presence of Last-Modified on the GET response — read via
# `aws s3api get-object`'s JSON output, which surfaces it as the `LastModified`
# key when S3/the proxy returns it and omits the key entirely otherwise (never a
# null or empty string, so "key absent" is the unambiguous signal of the pre-fix
# behaviour).
#
# WHY SEEDED THROUGH THE PROXY, NOT DIRECT TO S3. A direct-to-S3 seed produces a
# READ-cache entry (is_write_cached: false) with Last-Modified learned from S3's
# GetObject/HeadObject response the moment it is first read — the defect never
# manifests, and the group would pass vacuously whether or not the fix exists.
# The seed MUST go through the proxy's signed-PUT / signed-multipart path so the
# entry is genuinely write-cached with no Last-Modified, exactly like T11/T11b's
# multipart trap and T44's read-cache-populated trap before them.
#
# BOTH UPLOAD SHAPES, PER T48a's PRECEDENT. The report arrived via a
# multipart workload; a single-shape group would leave the more common
# single-part PutObject path untested (or vice versa) while looking complete.
# T56e confirms the multipart fixture really is multipart, reading PartsCount
# direct from S3 with --part-number 1, exactly as T48a does — a client or
# threshold change that quietly turns the fixture single-part would otherwise
# convert the multipart arm into an undetected duplicate of the single-part one.
#
# HEAD ARM AND THE RESIDUAL HOLE'S TIME BOUND. A HEAD on a FRESH write-cache entry already
# misses (confirmed by an earlier measurement) — head_expires_at is never set
# by a write-through PUT, so is_head_fresh's `head_expires_at.is_some()` gate
# alone already forces a forward. That is NOT the state this HEAD arm needs to
# test: it needs the RESIDUAL hole, where a prior 304-driven TTL refresh
# set head_expires_at without learning Last-Modified. a time bound makes
# this state time-bounded: it is HEAD-serveable only while created_at is within
# the currently-resolved head_ttl (60s default on this fleet). T56f therefore
# revalidates a HEAD **immediately** after the GET arm has already forced one
# 304-driven revalidation cycle to run (T56b/T56c), while created_at is still
# fresh — waiting past head_ttl before checking would observe an ordinary forward
# via the created_at bound and prove nothing about the guard added with the fix.
#
# KEYS ARE RUN_ID-PREFIXED throughout, or the suite's own find_cache_meta/
# find_cache_bins matcher (scoped_key_pattern) will not find them — the same
# requirement every other group in this file states.
#
# THIS FILE HOLDS THE GROUP ONLY. Showing it failing against a binary older than public 2.8.2,
# re-running T51g/T51h/T51k/T51l/T53 and re-deriving the expected assertion count
# are separate steps. Deploying the fixed binary before the red side is shown
# destroys that evidence permanently.
echo ""
echo "T56: a write-cached object must not be served without Last-Modified (issue #19)"
echo "  GROUP_START_EPOCH T56 $(date +%s)"

T56_PROXY="${T56_PROXY:-${DV_P1}}"
T56_SINGLE_KEY="$(dv_key t55/single-part.bin)"
T56_MULTI_KEY="$(dv_key t55/multipart.bin)"
T56_HEAD_KEY="$(dv_key t55/head-probe.bin)"
T56_SINGLE_SRC="${WORKDIR}/t55-single-src.bin"
T56_MULTI_SRC="${WORKDIR}/t55-multi-src.bin"
T56_HEAD_SRC="${WORKDIR}/t55-head-src.bin"
T56_SINGLE_OUT="${WORKDIR}/t55-single-out.bin"
T56_MULTI_OUT="${WORKDIR}/t55-multi-out.bin"

# 16 MiB in 8 MiB parts = 2 parts, mirroring T48's approach: at S3's 5 MiB
# multipart minimum and large enough that the CLI's default thresholds (set
# explicitly, and restored afterward — same care T48 takes) reliably split it.
T56_MULTI_PART_MIB=8
T56_MULTI_PARTS=2
T56_MULTI_SIZE_MIB=$((T56_MULTI_PART_MIB * T56_MULTI_PARTS))

dd if=/dev/urandom of="$T56_SINGLE_SRC" bs=1M count=1 2>/dev/null
dd if=/dev/urandom of="$T56_MULTI_SRC" bs=1M count="$T56_MULTI_SIZE_MIB" 2>/dev/null
dd if=/dev/urandom of="$T56_HEAD_SRC" bs=1K count=64 2>/dev/null

# ── T56a: single-part PutObject seeded THROUGH the proxy ─────────────────────
T56_SINGLE_PUT_RC=0
HTTP_PROXY="$(dv_px "${T56_PROXY}")" NO_PROXY="169.254.169.254" \
    aws s3api put-object --bucket "$BUCKET" --key "$T56_SINGLE_KEY" \
    --body "$T56_SINGLE_SRC" --endpoint-url "$ENDPOINT" --region "${DV_S3_REGION}" \
    >/dev/null 2>&1 || T56_SINGLE_PUT_RC=$?
if [[ "$T56_SINGLE_PUT_RC" != "0" ]]; then
    fail "T56a: single-part PutObject through the proxy failed (rc=${T56_SINGLE_PUT_RC})"
    for t in T56b T56c; do notrun "${t}: not run, because T56a read FAIL (no seed)"; done
else
    pass "T56a: single-part PutObject seeded through the proxy"

    # ── T56b: the discriminator — GET must carry Last-Modified ──────────────
    T56_SINGLE_GET_JSON=$(HTTP_PROXY="$(dv_px "${T56_PROXY}")" NO_PROXY="169.254.169.254" \
        aws s3api get-object --bucket "$BUCKET" --key "$T56_SINGLE_KEY" \
        --endpoint-url "$ENDPOINT" --region "${DV_S3_REGION}" "$T56_SINGLE_OUT" 2>&1 || echo "FAILED")
    if [[ "$T56_SINGLE_GET_JSON" == "FAILED" ]]; then
        fail "T56b: GET of the write-through-PUT single-part object failed"
        notrun "T56c: skipped — GET did not return"
    else
        T56_SINGLE_LM=$(echo "$T56_SINGLE_GET_JSON" | python3 -c \
            'import sys,json
try:
    d=json.load(sys.stdin)
    print(d["LastModified"] if "LastModified" in d else "ABSENT")
except Exception:
    print("UNREADABLE")' 2>/dev/null || echo "UNREADABLE")
        if [[ "$T56_SINGLE_LM" != "ABSENT" && "$T56_SINGLE_LM" != "UNREADABLE" ]]; then
            pass "T56b: single-part write-through-cached GET carries Last-Modified (${T56_SINGLE_LM})"
        else
            fail "T56b: single-part write-through-cached GET has NO Last-Modified (state=${T56_SINGLE_LM}). This is issue #19: the first GET after a write-through PUT is a cache hit that never reaches S3, so the field is never learned. Full response: ${T56_SINGLE_GET_JSON}"
        fi

        # ── T56c: byte-exactness — the revalidation must not corrupt the serve ──
        assert_file_eq "T56c: single-part object reads back byte-exact after the revalidating GET" \
            "$T56_SINGLE_SRC" "$T56_SINGLE_OUT"
    fi
fi

# ── T56d/T56e/T56f: multipart shape, seeded through the proxy ───────────────
# The part size is set on a run-scoped copy of the CLI config (dv_cli_config_scoped),
# never on the operator's own file, as in T48.
dv_cli_config_scoped t56
HTTP_PROXY="$(dv_px "${T56_PROXY}")" NO_PROXY="169.254.169.254" \
    aws configure set default.s3.multipart_threshold "${T56_MULTI_PART_MIB}MB" 2>/dev/null || true
HTTP_PROXY="$(dv_px "${T56_PROXY}")" NO_PROXY="169.254.169.254" \
    aws configure set default.s3.multipart_chunksize "${T56_MULTI_PART_MIB}MB" 2>/dev/null || true

T56_MULTI_PUT_RC=0
HTTP_PROXY="$(dv_px "${T56_PROXY}")" NO_PROXY="169.254.169.254" \
    aws s3 cp "$T56_MULTI_SRC" "s3://${BUCKET}/${T56_MULTI_KEY}" \
    --endpoint-url "$ENDPOINT" --region "${DV_S3_REGION}" --quiet 2>/dev/null || T56_MULTI_PUT_RC=$?

if [[ "$T56_MULTI_PUT_RC" != "0" ]]; then
    fail "T56d: multipart upload through the proxy failed (rc=${T56_MULTI_PUT_RC})"
    for t in T56e T56f_multi; do notrun "${t}: not run, because T56d read FAIL (no seed)"; done
else
    # T56e: confirm the fixture really IS multipart, read direct from S3, per
    # T48a's precedent — otherwise a threshold change silently turns this arm
    # into a duplicate of T56b/T56c with the suite still green.
    if dv_part_head_absent; then
        T56_MULTI_PARTS_ACTUAL=$(dv_etag_parts "$(HTTP_PROXY= HTTPS_PROXY= NO_PROXY="*" aws s3api head-object \
            --bucket "$BUCKET" --key "$T56_MULTI_KEY" \
            --endpoint-url "${DV_DIRECT_EP}" --region "${DV_S3_REGION}" \
            --query 'ETag' --output text 2>/dev/null || echo "none")")
    else
        T56_MULTI_PARTS_ACTUAL=$(HTTP_PROXY= HTTPS_PROXY= NO_PROXY="*" aws s3api head-object \
            --bucket "$BUCKET" --key "$T56_MULTI_KEY" --part-number 1 \
            --endpoint-url "${DV_DIRECT_EP}" --region "${DV_S3_REGION}" \
            --query 'PartsCount' --output text 2>/dev/null || echo "none")
    fi
    assert_eq "T56e: multipart fixture is a ${T56_MULTI_PARTS}-part object (precondition, $(dv_direct_parts_how))" \
        "$T56_MULTI_PARTS" "$T56_MULTI_PARTS_ACTUAL"

    # T56d: the discriminator, multipart arm.
    T56_MULTI_GET_JSON=$(HTTP_PROXY="$(dv_px "${T56_PROXY}")" NO_PROXY="169.254.169.254" \
        aws s3api get-object --bucket "$BUCKET" --key "$T56_MULTI_KEY" \
        --endpoint-url "$ENDPOINT" --region "${DV_S3_REGION}" "$T56_MULTI_OUT" 2>&1 || echo "FAILED")
    if [[ "$T56_MULTI_GET_JSON" == "FAILED" ]]; then
        fail "T56d: GET of the write-through-cached multipart object failed"
    else
        T56_MULTI_LM=$(echo "$T56_MULTI_GET_JSON" | python3 -c \
            'import sys,json
try:
    d=json.load(sys.stdin)
    print(d["LastModified"] if "LastModified" in d else "ABSENT")
except Exception:
    print("UNREADABLE")' 2>/dev/null || echo "UNREADABLE")
        if [[ "$T56_MULTI_LM" != "ABSENT" && "$T56_MULTI_LM" != "UNREADABLE" ]]; then
            pass "T56d: multipart write-through-cached GET carries Last-Modified (${T56_MULTI_LM})"
        else
            fail "T56d: multipart write-through-cached GET has NO Last-Modified (state=${T56_MULTI_LM}). Neither upload shape may be privileged — this is the multipart half of issue #19, the shape the report actually arrived through. Full response: ${T56_MULTI_GET_JSON}"
        fi
        assert_file_eq "T56f: multipart object reads back byte-exact after the revalidating GET" \
            "$T56_MULTI_SRC" "$T56_MULTI_OUT"
    fi
fi

# Later groups read the operator's own CLI config again, unchanged, as after T48.
dv_cli_config_restore

# ── T56g/T56h: HEAD arm — the residual hole, not the already-narrow fresh-entry case ─
#
# A HEAD on a FRESH write-cache entry already misses today — head_expires_at
# is never set by a write-through PUT, so `is_head_fresh`'s own gate alone already
# forces a forward. That state is NOT what this arm needs: it would pass on an
# unfixed binary too, since any forward rewrites the entry via a real S3
# HeadObject, which always carries Last-Modified (measured) and heals
# the entry regardless of whether the lookup guard exists.
#
# The residual hole itself — head_expires_at set by a PRIOR 304-driven TTL refresh
# while last_modified stayed empty — cannot be reached by driving real traffic
# end-to-end EITHER: with this fix's backfill wired ahead of refresh_cache_ttl in
# every 304 arm, a successful GET revalidation learns Last-Modified in the SAME
# operation that would otherwise set head_expires_at bare, so the natural flow
# closes the hole before it opens. This is exactly the method caveat the
# measurement behind it records: "this proves the serve behaviour, not the
# route into the state ... reachable only from the three coalescing-waiter 304
# sites, which a local single-client probe cannot drive reliably." The fleet
# group is in the same position and uses the SAME method — construct the state
# directly on shared storage — rather than a route no traffic pattern reaches.
#
# CACHE_DIR must be the SAME shared mount the three proxies write to (same
# precondition as T21/T44/T45), or this edit lands somewhere none of them read.
if [[ -n "$(dv_cache_volume_why write)" ]]; then
    notrun "T56g: PRECONDITION MISSING — $(dv_cache_volume_why write), so the residual-hole state cannot be constructed directly on shared storage"
    notrun "T56h: skipped — depends on T56g's fixture"
else
    # ── the seed itself has a precondition ────────────────────────────────────
    # This PUT is PINNED to T56_PROXY (the AWS CLI honours the uppercase
    # HTTP_PROXY; curl does not — see the --proxy rule in the pre-push
    # checklist), so the per-instance counter is read on that one proxy rather
    # than summed. t56_head_seed PUTs one key and polls up to 60 s for its .meta;
    # the caller runs it at most twice, the second time under a fresh key, and
    # only when the counter says the first setup was abandoned.
    t56_head_seed() {
        local key="$(dv_scope "$1")" frag="$2" rc=0 i
        T56_HEAD_ABANDONED_BEFORE=$(wt_setup_abandoned "$T56_PROXY")
        HTTP_PROXY="$(dv_px "${T56_PROXY}")" NO_PROXY="169.254.169.254" \
            aws s3api put-object --bucket "$BUCKET" --key "$key" \
            --body "$T56_HEAD_SRC" --endpoint-url "$ENDPOINT" --region "${DV_S3_REGION}" \
            >/dev/null 2>&1 || rc=$?
        T56_HEAD_ABANDONED_AFTER=$(wt_setup_abandoned "$T56_PROXY")
        T56_HEAD_PUT_RC="$rc"
        T56_HEAD_META=""
        [[ "$rc" == "0" ]] || return 1
        for i in $(seq 1 12); do
            T56_HEAD_META=$(find_cache_meta "$frag" | head -1)
            [[ -n "$T56_HEAD_META" ]] && break
            sleep 5
        done
        [[ -n "$T56_HEAD_META" ]]
    }

    T56_HEAD_RESEEDED=""
    if ! t56_head_seed "$T56_HEAD_KEY" "t55/head-probe.bin" \
        && [[ "$T56_HEAD_PUT_RC" == "0" ]] \
        && [[ "$(wt_setup_verdict "$T56_HEAD_ABANDONED_BEFORE" "$T56_HEAD_ABANDONED_AFTER")" == "ABANDONED" ]]; then
        # ONE re-seed, fresh key. Never a retry over $T56_HEAD_KEY: that would
        # invalidate whatever the first attempt cached and leave the verdict
        # unreadable.
        T56_HEAD_RESEED_KEY="$(dv_key t55/head-probe-reseed.bin)"
        T56_HEAD_RESEED_NOTE=" [RE-SEEDED ONCE under ${T56_HEAD_RESEED_KEY} after the first attempt's write-cache setup was abandoned at the 5 s bound (setup_abandoned_total_put on ${T56_PROXY} ${T56_HEAD_ABANDONED_BEFORE}->${T56_HEAD_ABANDONED_AFTER})]"
        if t56_head_seed "$T56_HEAD_RESEED_KEY" "t55/head-probe-reseed.bin"; then
            T56_HEAD_KEY="$T56_HEAD_RESEED_KEY"
            T56_HEAD_RESEEDED="$T56_HEAD_RESEED_NOTE"
        else
            T56_HEAD_RESEEDED="$T56_HEAD_RESEED_NOTE, and the re-seed's .meta did not appear either"
        fi
    fi

    if [[ "$T56_HEAD_PUT_RC" != "0" ]]; then
        fail "T56g: HEAD-arm PutObject through the proxy failed (rc=${T56_HEAD_PUT_RC})"
        notrun "T56h: skipped — no seed to construct the residual-hole state from"
    else
        if [[ -z "$T56_HEAD_META" ]]; then
            fail "T56g: PRECONDITION MISSING — no .meta appeared for ${T56_HEAD_KEY} within 60s. $(wt_setup_note "$(wt_setup_verdict "$T56_HEAD_ABANDONED_BEFORE" "$T56_HEAD_ABANDONED_AFTER")" "$T56_HEAD_ABANDONED_BEFORE" "$T56_HEAD_ABANDONED_AFTER" "${T56_PROXY} (pinned)")${T56_HEAD_RESEEDED}"
            notrun "T56h: skipped — no .meta to construct the residual-hole state from"
        else
            # Construct the residual-hole state directly: set head_expires_at (as
            # update_metadata_expiration_unified would on a 304) and
            # head_cached_at to NOW — fresh, per the time bound, so the
            # created_at-bound arm of is_head_fresh does not itself force a
            # forward and mask the guard. last_modified stays empty, which is the
            # hole itself.
            T56_HEAD_PATCH_OK=$(python3 - "$T56_HEAD_META" <<'T56PY'
import json, sys, time
path = sys.argv[1]
try:
    with open(path) as f:
        m = json.load(f)
    now = time.time()
    m["head_expires_at"] = {"secs_since_epoch": int(now) + 60, "nanos_since_epoch": 0}
    m["head_cached_at"] = {"secs_since_epoch": int(now), "nanos_since_epoch": 0}
    m["object_metadata"]["last_modified"] = ""
    with open(path, "w") as f:
        json.dump(m, f)
    print("OK")
except Exception as e:
    print(f"ERROR: {e}")
T56PY
)
            if [[ "$T56_HEAD_PATCH_OK" != "OK" ]]; then
                apparatus "T56g: PRECONDITION MISSING — could not construct the residual-hole state on ${T56_HEAD_META}: ${T56_HEAD_PATCH_OK}"
                notrun "T56h: skipped — residual-hole state not constructed"
            else
                pass "T56g: the residual hole constructed directly on shared storage (head_expires_at set, head_cached_at fresh, last_modified empty) on ${T56_HEAD_KEY}${T56_HEAD_RESEEDED}"

                # THE assertion. On the unfixed binary the lookup guard does not
                # exist, is_head_fresh reports fresh (head_cached_at is seconds
                # old, well within head_ttl), and the entry serves from cache
                # with no Last-Modified. On the fixed binary the lookup guard
                # reports a miss regardless of freshness, forces a forward, and
                # the real S3 HeadObject response (which does carry the header,
                # as measured) heals the entry.
                T56_HEAD2_JSON=$(HTTP_PROXY="$(dv_px "${T56_PROXY}")" NO_PROXY="169.254.169.254" \
                    aws s3api head-object --bucket "$BUCKET" --key "$T56_HEAD_KEY" \
                    --endpoint-url "$ENDPOINT" --region "${DV_S3_REGION}" 2>&1 || echo "FAILED")
                if [[ "$T56_HEAD2_JSON" == "FAILED" ]]; then
                    fail "T56h: proxied HEAD against the constructed residual-hole state failed"
                else
                    T56_HEAD2_LM=$(echo "$T56_HEAD2_JSON" | python3 -c \
                        'import sys,json
try:
    d=json.load(sys.stdin)
    print(d["LastModified"] if "LastModified" in d else "ABSENT")
except Exception:
    print("UNREADABLE")' 2>/dev/null || echo "UNREADABLE")
                    if [[ "$T56_HEAD2_LM" != "ABSENT" && "$T56_HEAD2_LM" != "UNREADABLE" ]]; then
                        pass "T56h: HEAD against the constructed residual hole forwards and returns Last-Modified (${T56_HEAD2_LM}) — the lookup guard reported a miss rather than serving the poisoned entry"
                    else
                        fail "T56h: HEAD against the constructed residual hole has NO Last-Modified (state=${T56_HEAD2_LM}). Without the lookup guard, an entry whose head_expires_at was set without last_modified being learned is HEAD-serveable with the header missing — this is the residual hole described above. Full response: ${T56_HEAD2_JSON}"
                    fi
                fi
            fi
        fi
    fi
fi

rm -f "$T56_SINGLE_SRC" "$T56_MULTI_SRC" "$T56_HEAD_SRC" "$T56_SINGLE_OUT" "$T56_MULTI_OUT"


